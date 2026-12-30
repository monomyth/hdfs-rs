//! Event-driven lifetime tracking for short-circuit shared-memory sockets.
//! One thread watches every idle control socket, as Hadoop's DomainSocketWatcher does.

use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use rustix::event::{poll, PollFd, PollFlags};

use crate::domain::OwnedShm;

pub(crate) const WATCHER_THREAD: &str = "shm-watcher";

struct Watched {
    stream: UnixStream,
    owned: OwnedShm,
}

impl Drop for Watched {
    fn drop(&mut self) {
        let registry = &self.owned.registry;
        for id in self.owned.ids.drain(..) {
            registry.drop_segment(id);
        }
        // The stream closes after the segment and its slots are removed.
    }
}

#[derive(Default)]
struct Pending {
    items: Vec<Watched>,
    kicked: bool,
}

struct Watcher {
    pending: Mutex<Pending>,
    wake_tx: UnixStream,
    wake_rx: UnixStream,
}

static WATCHER: Mutex<Option<Arc<Watcher>>> = Mutex::new(None);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|err| err.into_inner())
}

impl Watcher {
    fn start() -> io::Result<Arc<Self>> {
        let (wake_tx, wake_rx) = UnixStream::pair()?;
        wake_tx.set_nonblocking(true)?;
        wake_rx.set_nonblocking(true)?;
        let watcher = Arc::new(Self {
            pending: Mutex::new(Pending::default()),
            wake_tx,
            wake_rx,
        });
        let background = watcher.clone();
        std::thread::Builder::new()
            .name(WATCHER_THREAD.into())
            .stack_size(128 * 1024)
            .spawn(move || background.run())?;
        Ok(watcher)
    }

    fn run(&self) {
        let mut entries: Vec<Watched> = Vec::new();
        loop {
            {
                let mut pending = lock(&self.pending);
                let mut buf = [0u8; 64];
                loop {
                    match (&self.wake_rx).read(&mut buf) {
                        Ok(0) => break,
                        Ok(_) => {}
                        Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                        Err(_) => break,
                    }
                }
                pending.kicked = false;
                entries.append(&mut pending.items);
            }

            let events = PollFlags::IN | PollFlags::HUP | PollFlags::ERR;
            let mut fds = Vec::with_capacity(entries.len() + 1);
            fds.push(PollFd::new(&self.wake_rx, events));
            for entry in &entries {
                fds.push(PollFd::new(&entry.stream, events));
            }
            match poll(&mut fds, None) {
                Ok(_) => {}
                Err(rustix::io::Errno::INTR) => continue,
                Err(err) => {
                    tracing::warn!(%err, "shared-memory socket watcher poll failed");
                    std::thread::sleep(Duration::from_millis(100));
                    continue;
                }
            }
            let ready: Vec<bool> = fds[1..].iter().map(|fd| !fd.revents().is_empty()).collect();
            drop(fds);

            let mut index = 0;
            entries.retain(|entry| {
                let is_ready = ready[index];
                index += 1;
                if !is_ready {
                    return true;
                }
                // Like Hadoop, close the segment on disconnect, error, or unexpected data.
                let mut buf = [0u8; 1];
                loop {
                    match (&entry.stream).read(&mut buf) {
                        Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                        Err(err) if err.kind() == io::ErrorKind::WouldBlock => return true,
                        Ok(_) | Err(_) => return false,
                    }
                }
            });
        }
    }
}

pub(crate) fn watch(stream: UnixStream, owned: OwnedShm) -> io::Result<()> {
    let watched = Watched { stream, owned };
    watched.stream.set_nonblocking(true)?;
    let watcher = {
        let mut global = lock(&WATCHER);
        if global.is_none() {
            *global = Some(Watcher::start()?);
        }
        global.as_ref().expect("watcher started").clone()
    };
    let mut pending = lock(&watcher.pending);
    pending.items.push(watched);
    if !pending.kicked {
        loop {
            match (&watcher.wake_tx).write(&[1]) {
                Ok(_) => {
                    pending.kicked = true;
                    break;
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    pending.kicked = true;
                    break;
                }
                Err(err) => {
                    // Fail closed: remove the segment rather than leave it unwatched.
                    let unwatched = pending.items.pop();
                    drop(pending);
                    drop(unwatched);
                    return Err(err);
                }
            }
        }
    }
    Ok(())
}
