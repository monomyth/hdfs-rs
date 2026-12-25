//! Double-buffered edit-log group commit, matching Hadoop 3.5.0
//! `FSEditLog.logSync`.
//!
//! Callers assign transaction ids and append encoded edits while they hold
//! the namesystem write lock. They drop that lock before [`GroupCommit::log_sync`].
//! One thread flushes the ready buffer; other threads append to the next
//! buffer and wait until their txid is durable.

use std::sync::{Condvar, Mutex};

use hdfs_proto::HdfsError;

/// Encoded edits waiting to be journaled as one batch.
#[derive(Clone, Debug, Default)]
pub(crate) struct EditBuf {
    pub first_txid: u64,
    pub last_txid: u64,
    pub txns: u32,
    pub records: Vec<u8>,
}

impl EditBuf {
    pub fn is_empty(&self) -> bool {
        self.txns == 0
    }

    pub fn append(&mut self, txid: u64, encoded: &[u8]) -> Result<(), HdfsError> {
        if self.is_empty() {
            self.first_txid = txid;
        } else if txid != self.last_txid.saturating_add(1) {
            return Err(HdfsError::Protocol(format!(
                "edit txid {txid} is not one past {}",
                self.last_txid
            )));
        }
        self.records.extend_from_slice(encoded);
        self.last_txid = txid;
        self.txns = self
            .txns
            .checked_add(1)
            .ok_or_else(|| HdfsError::InvalidArgument("edit batch txn count overflowed".into()))?;
        Ok(())
    }

    pub fn take(&mut self) -> Self {
        std::mem::take(self)
    }
}

struct CommitState {
    synced_txid: u64,
    running: bool,
    abort: Option<String>,
}

/// Waiters sleep here until `synced_txid` covers their transaction.
pub(crate) struct GroupCommit {
    state: Mutex<CommitState>,
    cv: Condvar,
}

impl GroupCommit {
    pub fn new(synced_txid: u64) -> Self {
        Self {
            state: Mutex::new(CommitState {
                synced_txid,
                running: false,
                abort: None,
            }),
            cv: Condvar::new(),
        }
    }

    pub fn synced_txid(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .synced_txid
    }

    pub fn abort(&self, message: impl Into<String>) {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.abort.is_none() {
            state.abort = Some(message.into());
        }
        self.cv.notify_all();
    }

    /// Block until `txid` is durable. `flush` runs on the thread that becomes
    /// the syncer and must return the last txid stored by that flush.
    pub fn log_sync(
        &self,
        txid: u64,
        mut flush: impl FnMut() -> Result<u64, HdfsError>,
    ) -> Result<(), HdfsError> {
        loop {
            let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
            if let Some(message) = state.abort.clone() {
                return Err(HdfsError::Protocol(message));
            }
            if state.synced_txid >= txid {
                return Ok(());
            }
            if state.running {
                drop(self.cv.wait(state).unwrap_or_else(|err| err.into_inner()));
                continue;
            }
            state.running = true;
            drop(state);
            let flushed = flush();
            let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
            state.running = false;
            match flushed {
                Ok(synced) => {
                    if synced > state.synced_txid {
                        state.synced_txid = synced;
                    }
                }
                Err(err) => {
                    let message = err.to_string();
                    state.abort = Some(message);
                    self.cv.notify_all();
                    return Err(err);
                }
            }
            self.cv.notify_all();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn append_requires_consecutive_txids() {
        let mut buf = EditBuf::default();
        buf.append(2, b"a").unwrap();
        buf.append(3, b"b").unwrap();
        assert_eq!(buf.first_txid, 2);
        assert_eq!(buf.last_txid, 3);
        assert_eq!(buf.txns, 2);
        let err = buf.append(5, b"c").unwrap_err();
        assert!(err.to_string().contains("not one past"), "{err}");
    }

    #[test]
    fn waiters_wake_when_their_txid_is_synced_and_one_flushes_the_next_buffer() {
        let commit = Arc::new(GroupCommit::new(1));
        let current = Arc::new(Mutex::new(EditBuf::default()));
        let flushes = Arc::new(AtomicUsize::new(0));
        let last_batch = Arc::new(AtomicU64::new(0));
        current.lock().unwrap().append(2, b"one").unwrap();

        let syncer_commit = Arc::clone(&commit);
        let syncer_buf = Arc::clone(&current);
        let syncer_flushes = Arc::clone(&flushes);
        let syncer_last = Arc::clone(&last_batch);
        let first = thread::spawn(move || {
            syncer_commit
                .log_sync(2, || {
                    syncer_flushes.fetch_add(1, Ordering::SeqCst);
                    let batch = syncer_buf.lock().unwrap().take();
                    syncer_last.store(u64::from(batch.txns), Ordering::SeqCst);
                    thread::sleep(Duration::from_millis(80));
                    Ok(batch.last_txid)
                })
                .unwrap();
        });
        let start = std::time::Instant::now();
        while flushes.load(Ordering::SeqCst) == 0 {
            if start.elapsed() > Duration::from_secs(2) {
                panic!("first syncer did not start");
            }
            thread::sleep(Duration::from_millis(1));
        }
        current.lock().unwrap().append(3, b"two").unwrap();
        current.lock().unwrap().append(4, b"three").unwrap();

        let waiter_commit = Arc::clone(&commit);
        let waiter_buf = Arc::clone(&current);
        let waiter_flushes = Arc::clone(&flushes);
        let waiter = thread::spawn(move || {
            waiter_commit
                .log_sync(4, || {
                    waiter_flushes.fetch_add(1, Ordering::SeqCst);
                    let batch = waiter_buf.lock().unwrap().take();
                    Ok(if batch.is_empty() {
                        waiter_commit.synced_txid()
                    } else {
                        batch.last_txid
                    })
                })
                .unwrap();
        });
        first.join().unwrap();
        waiter.join().unwrap();
        assert_eq!(commit.synced_txid(), 4);
        assert_eq!(flushes.load(Ordering::SeqCst), 2);
        assert_eq!(last_batch.load(Ordering::SeqCst), 1);
    }
}
