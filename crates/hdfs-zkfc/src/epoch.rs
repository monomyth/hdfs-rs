//! QJM epoch fence.
//!
//! Hadoop 3.5.0 `QuorumJournalManager.createNewUniqueEpoch` (pinned
//! `dbcc7cd797100e6b32cd84f85b53a5193a5f9af0`) reads `getJournalState` from a
//! write quorum, then calls `newEpoch(maxPromised + 1)` and waits for a write
//! quorum. `Journal.newEpoch` stores that epoch only when it is strictly above
//! `lastPromisedEpoch`. `Journal.checkRequest` then rejects a journal call
//! whose epoch is lower, so the demoted writer cannot append.
//!
//! A minority promise is not a fence: the previous epoch can still reach a
//! quorum on the journals that did not store the new one.

use std::fs;
use std::io::ErrorKind;
use std::net::{TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::time::Duration;

use hdfs_datanode::RpcClient;
use hdfs_proto::vendor::hadoop::hdfs::qjournal as qj;
use hdfs_proto::vendor::hadoop::hdfs::{NamespaceInfoProto, StorageInfoProto};
use prost::Message;

use crate::ZkfcError;

const QJM_PROTOCOL: &str = "org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocol";
const QJM_PROTOCOL_VERSION: u64 = 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalMember {
    pub host: String,
    pub port: u16,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EditStream {
    pub members: Vec<JournalMember>,
    pub journal_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NameVersion {
    pub namespace_id: i32,
    pub cluster_id: String,
    pub layout_version: i32,
    pub ctime: u64,
    pub block_pool_id: String,
}

pub trait PromisedJournal {
    fn last_promised_epoch(&self) -> Result<u64, ZkfcError>;
    fn promise(&mut self, epoch: u64) -> Result<(), ZkfcError>;
}

#[must_use]
pub fn majority(len: usize) -> usize {
    len / 2 + 1
}

/// Promise `max(lastPromised) + 1` on a write quorum.
///
/// `Ok` means a demoted writer at every previously promised epoch can no
/// longer get a quorum of journals to accept `journal`. `Err` means that
/// writer might still be able to.
pub fn fence_epoch<J: PromisedJournal + Send + Sync>(journals: &mut [J]) -> Result<u64, ZkfcError> {
    if journals.is_empty() {
        return Err(ZkfcError::msg(
            "no journals for the epoch fence; refusing to become active",
        ));
    }
    let need = majority(journals.len());
    // Phase 1: query getJournalState across all journals in parallel, then wait
    // for all phase-1 results before choosing `next` (strict phase barrier).
    let phase1: Vec<Result<u64, ZkfcError>> = if journals.len() <= 1 {
        journals
            .iter()
            .map(PromisedJournal::last_promised_epoch)
            .collect()
    } else {
        std::thread::scope(|scope| {
            let handles: Vec<_> = journals
                .iter()
                .map(|journal| scope.spawn(|| journal.last_promised_epoch()))
                .collect();
            handles
                .into_iter()
                .map(|h| {
                    h.join().unwrap_or_else(|_| {
                        Err(ZkfcError::msg("epoch fence query thread panicked"))
                    })
                })
                .collect()
        })
    };
    let mut seen = Vec::with_capacity(journals.len());
    for res in phase1 {
        match res {
            Ok(epoch) => seen.push(epoch),
            Err(err) => tracing::warn!(error = %err, "getJournalState failed during epoch fence"),
        }
    }
    if seen.len() < need {
        return Err(ZkfcError::msg(format!(
            "epoch fence saw {} of {} journals; need {need}",
            seen.len(),
            journals.len()
        )));
    }
    let highest = seen.into_iter().max().unwrap_or(0);
    let next = highest.checked_add(1).ok_or_else(|| {
        ZkfcError::msg(format!(
            "journal epoch {highest} cannot increase; refusing to become active"
        ))
    })?;
    // Phase 2: promise `next` across all journals in parallel.
    let phase2: Vec<Result<(), ZkfcError>> = if journals.len() <= 1 {
        journals.iter_mut().map(|j| j.promise(next)).collect()
    } else {
        std::thread::scope(|scope| {
            let handles: Vec<_> = journals
                .iter_mut()
                .map(|journal| scope.spawn(move || journal.promise(next)))
                .collect();
            handles
                .into_iter()
                .map(|h| {
                    h.join().unwrap_or_else(|_| {
                        Err(ZkfcError::msg("epoch fence promise thread panicked"))
                    })
                })
                .collect()
        })
    };
    let mut stored = 0usize;
    for res in phase2 {
        match res {
            Ok(()) => stored += 1,
            Err(err) => {
                tracing::warn!(error = %err, epoch = next, "newEpoch rejected during epoch fence")
            }
        }
    }
    if stored < need {
        return Err(ZkfcError::msg(format!(
            "epoch fence stored {stored} of {} journals at epoch {next}; need {need}",
            journals.len()
        )));
    }
    tracing::info!(
        epoch = next,
        stored,
        need,
        "promised a higher journal epoch"
    );
    Ok(next)
}

pub fn parse_shared_edits(value: &str) -> Result<Vec<EditStream>, ZkfcError> {
    let mut streams = Vec::new();
    for item in value.split(',') {
        let item = item.trim();
        if item.is_empty() {
            continue;
        }
        streams.push(parse_qjournal(item)?);
    }
    if streams.is_empty() {
        return Err(ZkfcError::msg(
            "dfs.namenode.shared.edits.dir is empty; refusing to start",
        ));
    }
    Ok(streams)
}

fn parse_qjournal(value: &str) -> Result<EditStream, ZkfcError> {
    let rest = value.strip_prefix("qjournal://").ok_or_else(|| {
        ZkfcError::msg(format!(
            "dfs.namenode.shared.edits.dir must be a qjournal URI, not {value}"
        ))
    })?;
    let (authority, id) = rest.split_once('/').ok_or_else(|| {
        ZkfcError::msg(format!(
            "qjournal URI {value} has no journal id; refusing to start"
        ))
    })?;
    let journal_id = id.trim().trim_matches('/');
    if journal_id.is_empty() || journal_id.contains('/') || journal_id.starts_with('.') {
        return Err(ZkfcError::msg(format!(
            "journal id in {value} is not usable; refusing to start"
        )));
    }
    let mut members = Vec::new();
    for hostport in authority.split(';') {
        let hostport = hostport.trim();
        if hostport.is_empty() {
            continue;
        }
        let (host, port) = hostport.rsplit_once(':').ok_or_else(|| {
            ZkfcError::msg(format!(
                "journal address {hostport} must be host:port; refusing to start"
            ))
        })?;
        if host.is_empty() {
            return Err(ZkfcError::msg(format!(
                "journal address {hostport} has no host; refusing to start"
            )));
        }
        let port = port.parse::<u16>().map_err(|_| {
            ZkfcError::msg(format!(
                "journal port in {hostport} is invalid; refusing to start"
            ))
        })?;
        if port == 0 {
            return Err(ZkfcError::msg(format!(
                "journal port in {hostport} is invalid; refusing to start"
            )));
        }
        members.push(JournalMember {
            host: host.to_string(),
            port,
        });
    }
    if members.is_empty() {
        return Err(ZkfcError::msg(format!(
            "qjournal URI {value} has no journals; refusing to start"
        )));
    }
    Ok(EditStream {
        members,
        journal_id: journal_id.to_string(),
    })
}

pub fn read_name_version(spec: &str) -> Result<NameVersion, ZkfcError> {
    let mut tried = Vec::new();
    for token in spec.split(',') {
        let token = token.trim();
        if token.is_empty() {
            continue;
        }
        let path = name_dir(token).join("current").join("VERSION");
        tried.push(path.clone());
        match fs::read_to_string(&path) {
            Ok(text) => return parse_version(&path, &text),
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            Err(err) => {
                return Err(ZkfcError::msg(format!(
                    "cannot read {}: {err}",
                    path.display()
                )))
            }
        }
    }
    Err(ZkfcError::msg(format!(
        "name directory has no VERSION ({}); refusing to fence",
        tried
            .iter()
            .map(|path| path.display().to_string())
            .collect::<Vec<_>>()
            .join(", ")
    )))
}

fn name_dir(token: &str) -> PathBuf {
    let token = token.trim();
    let token = if let Some(rest) = token.strip_prefix('[') {
        rest.split_once(']')
            .map(|(_, path)| path.trim())
            .unwrap_or(token)
    } else {
        token
    };
    let path = token
        .strip_prefix("file://")
        .or_else(|| token.strip_prefix("file:"))
        .unwrap_or(token);
    PathBuf::from(path)
}

fn parse_version(path: &Path, text: &str) -> Result<NameVersion, ZkfcError> {
    let namespace_id = version_i32(text, "namespaceID", path)?;
    let layout_version = version_i32(text, "layoutVersion", path)?;
    let cluster_id = version_field(text, "clusterID")
        .ok_or_else(|| {
            ZkfcError::msg(format!(
                "{} has no clusterID; refusing to fence",
                path.display()
            ))
        })?
        .to_string();
    let ctime = version_field(text, "cTime")
        .unwrap_or("0")
        .parse::<u64>()
        .map_err(|_| {
            ZkfcError::msg(format!(
                "{} cTime is not an unsigned integer; refusing to fence",
                path.display()
            ))
        })?;
    let block_pool_id = version_field(text, "blockpoolID")
        .filter(|value| !value.is_empty())
        .unwrap_or("BP-0")
        .to_string();
    if cluster_id.is_empty() {
        return Err(ZkfcError::msg(format!(
            "{} has no clusterID; refusing to fence",
            path.display()
        )));
    }
    Ok(NameVersion {
        namespace_id,
        cluster_id,
        layout_version,
        ctime,
        block_pool_id,
    })
}

fn version_field<'a>(text: &'a str, key: &str) -> Option<&'a str> {
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some((name, value)) = line.split_once('=') {
            if name.trim() == key {
                return Some(value.trim());
            }
        }
    }
    None
}

fn version_i32(text: &str, key: &str, path: &Path) -> Result<i32, ZkfcError> {
    version_field(text, key)
        .ok_or_else(|| {
            ZkfcError::msg(format!(
                "{} has no {key}; refusing to fence",
                path.display()
            ))
        })?
        .parse::<i32>()
        .map_err(|_| {
            ZkfcError::msg(format!(
                "{} {key} is not an int; refusing to fence",
                path.display()
            ))
        })
}

/// Fence every shared edit stream. Each stream uses its own epoch.
pub fn fence_streams(
    streams: &[EditStream],
    nameservice: &str,
    version: &NameVersion,
    user: &str,
    timeout: Duration,
) -> Result<u64, ZkfcError> {
    if streams.is_empty() {
        return Err(ZkfcError::msg(
            "no journal quorum for the epoch fence; refusing to become active",
        ));
    }
    let mut highest = 0u64;
    for stream in streams {
        let epoch = fence_remote(stream, nameservice, version, user, timeout)?;
        highest = highest.max(epoch);
    }
    Ok(highest)
}

fn fence_remote(
    stream: &EditStream,
    nameservice: &str,
    version: &NameVersion,
    user: &str,
    timeout: Duration,
) -> Result<u64, ZkfcError> {
    let mut journals: Vec<RemoteJournal> = stream
        .members
        .iter()
        .map(|member| RemoteJournal {
            address: format!("{}:{}", member.host, member.port),
            journal_id: stream.journal_id.clone(),
            nameservice: nameservice.to_string(),
            version: version.clone(),
            user: user.to_string(),
            timeout,
        })
        .collect();
    fence_epoch(&mut journals)
}

struct RemoteJournal {
    address: String,
    journal_id: String,
    nameservice: String,
    version: NameVersion,
    user: String,
    timeout: Duration,
}

impl PromisedJournal for RemoteJournal {
    fn last_promised_epoch(&self) -> Result<u64, ZkfcError> {
        let response: qj::GetJournalStateResponseProto = self.rpc(
            "getJournalState",
            &qj::GetJournalStateRequestProto {
                jid: self.jid(),
                name_service_id: Some(self.nameservice.clone()),
            },
        )?;
        Ok(response.last_promised_epoch)
    }

    fn promise(&mut self, epoch: u64) -> Result<(), ZkfcError> {
        let _: qj::NewEpochResponseProto = self.rpc(
            "newEpoch",
            &qj::NewEpochRequestProto {
                jid: self.jid(),
                ns_info: self.namespace_info(),
                epoch,
                name_service_id: Some(self.nameservice.clone()),
            },
        )?;
        Ok(())
    }
}

impl RemoteJournal {
    fn jid(&self) -> qj::JournalIdProto {
        qj::JournalIdProto {
            identifier: self.journal_id.clone(),
        }
    }

    fn namespace_info(&self) -> NamespaceInfoProto {
        NamespaceInfoProto {
            build_version: "3.5.0".into(),
            unused: 0,
            block_pool_id: self.version.block_pool_id.clone(),
            storage_info: StorageInfoProto {
                layout_version: u32::from_ne_bytes(self.version.layout_version.to_ne_bytes()),
                namespce_id: u32::from_ne_bytes(self.version.namespace_id.to_ne_bytes()),
                cluster_id: self.version.cluster_id.clone(),
                c_time: self.version.ctime,
            },
            software_version: "3.5.0".into(),
            capabilities: None,
            state: None,
        }
    }

    fn rpc<Req, Resp>(&self, method: &str, request: &Req) -> Result<Resp, ZkfcError>
    where
        Req: Message,
        Resp: Message + Default,
    {
        let addr = self
            .address
            .to_socket_addrs()
            .map_err(|err| ZkfcError::msg(format!("{}: {err}", self.address)))?
            .next()
            .ok_or_else(|| ZkfcError::msg(format!("{} did not resolve", self.address)))?;
        let stream = TcpStream::connect_timeout(&addr, self.timeout)
            .map_err(|err| ZkfcError::msg(format!("{}: {err}", self.address)))?;
        let _ = stream.set_nodelay(true);
        stream
            .set_read_timeout(Some(self.timeout))
            .map_err(|err| ZkfcError::msg(err.to_string()))?;
        stream
            .set_write_timeout(Some(self.timeout))
            .map_err(|err| ZkfcError::msg(err.to_string()))?;
        let mut client = RpcClient::handshake(
            stream,
            &self.user,
            [0x66; 16],
            QJM_PROTOCOL,
            QJM_PROTOCOL_VERSION,
        )
        .map_err(|err| ZkfcError::msg(err.to_string()))?;
        let bytes = client
            .call(method, &request.encode_to_vec())
            .map_err(|err| ZkfcError::msg(format!("{method} {}: {err}", self.address)))?;
        Resp::decode(bytes.as_slice())
            .map_err(|err| ZkfcError::msg(format!("{method} {} response: {err}", self.address)))
    }
}

#[cfg(test)]
pub(crate) struct DiskJournal {
    pub journal: std::sync::Arc<hdfs_journalnode::Journal>,
}

#[cfg(test)]
impl PromisedJournal for DiskJournal {
    fn last_promised_epoch(&self) -> Result<u64, ZkfcError> {
        Ok(self.journal.last_promised_epoch())
    }

    fn promise(&mut self, epoch: u64) -> Result<(), ZkfcError> {
        let id = self.journal.state().journal_id.clone();
        self.journal
            .new_epoch(hdfs_journalnode::Epoch::new(epoch), &id)
            .map_err(|err| ZkfcError::msg(err.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hdfs_journalnode::{
        encode_edit, encode_marker, Epoch, Journal, JournalFormat, SegmentMarker,
    };
    use hdfs_proto::HdfsError;
    use std::sync::Arc;

    struct Gated {
        inner: DiskJournal,
        fail: bool,
    }

    impl PromisedJournal for Gated {
        fn last_promised_epoch(&self) -> Result<u64, ZkfcError> {
            self.inner.last_promised_epoch()
        }

        fn promise(&mut self, epoch: u64) -> Result<(), ZkfcError> {
            if self.fail {
                return Err(ZkfcError::msg("journal did not store the epoch"));
            }
            self.inner.promise(epoch)
        }
    }

    fn scratch(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "hdfs-zkfc-{name}-{}-{}",
            std::process::id(),
            name.len()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        path
    }

    fn open_journal(dir: &Path) -> Arc<Journal> {
        Journal::open(dir, "ns1", &JournalFormat::hadoop_3_5(7, "CID-ns1")).unwrap()
    }

    fn edit_body(txid: u64) -> Vec<u8> {
        let mut body = Vec::new();
        let src = "/a";
        body.extend(u16::try_from(src.len()).unwrap().to_be_bytes());
        body.extend(src.as_bytes());
        body.extend(0o755u16.to_be_bytes());
        encode_edit(7, txid, &body).unwrap()
    }

    fn writer_batch() -> Vec<u8> {
        let mut records = encode_marker(SegmentMarker::Start, 1);
        records.extend(edit_body(2));
        records
    }

    fn write_epoch_one(journal: &Journal) -> u64 {
        journal.new_epoch(Epoch::new(1), "ns1").unwrap();
        journal.start_segment(Epoch::new(1), 1).unwrap();
        journal
            .journal(Epoch::new(1), 1, 1, &writer_batch())
            .unwrap()
    }

    #[test]
    fn parses_one_or_more_qjournal_uris() {
        let streams = parse_shared_edits(
            "qjournal://jn1:8485;jn2:8485;jn3:8485/chip-hdfs, qjournal://a:1/other",
        )
        .unwrap();
        assert_eq!(streams.len(), 2);
        assert_eq!(streams[0].journal_id, "chip-hdfs");
        assert_eq!(streams[0].members.len(), 3);
        assert_eq!(streams[0].members[1].port, 8485);
        assert_eq!(streams[1].journal_id, "other");
        assert!(parse_shared_edits("file:///tmp/edits").is_err());
        assert!(parse_shared_edits("qjournal://jn1:8485").is_err());
        assert!(parse_shared_edits("qjournal://jn1/ns").is_err());
        assert!(parse_shared_edits("qjournal://jn1:0/ns").is_err());
    }

    #[test]
    fn reads_the_namenode_version_file() {
        let dir = scratch("version");
        let current = dir.join("current");
        fs::create_dir_all(&current).unwrap();
        fs::write(
            current.join("VERSION"),
            "namespaceID=7\nclusterID=CID-ns1\nlayoutVersion=-67\ncTime=0\nblockpoolID=BP-1\n",
        )
        .unwrap();
        let version = read_name_version(&format!("[DISK]file://{}", dir.display())).unwrap();
        assert_eq!(version.namespace_id, 7);
        assert_eq!(version.cluster_id, "CID-ns1");
        assert_eq!(version.layout_version, -67);
        assert_eq!(version.block_pool_id, "BP-1");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_demoted_writer_cannot_append_after_a_quorum_promise() {
        let root = scratch("quorum");
        let journals: Vec<Arc<Journal>> = (0..3)
            .map(|index| open_journal(&root.join(format!("jn{index}"))))
            .collect();
        let mut highest = 0u64;
        for journal in &journals {
            highest = write_epoch_one(journal);
        }
        let mut gated: Vec<Gated> = journals
            .iter()
            .map(|journal| Gated {
                inner: DiskJournal {
                    journal: Arc::clone(journal),
                },
                fail: false,
            })
            .collect();
        let promised = fence_epoch(&mut gated).unwrap();
        assert_eq!(promised, 2);
        for journal in &journals {
            let stale = journal.journal(Epoch::new(1), 1, highest + 1, &edit_body(highest + 1));
            assert!(
                matches!(
                    stale,
                    Err(HdfsError::StaleEpoch {
                        offered: 1,
                        current: 2
                    })
                ),
                "{stale:?}"
            );
            assert_eq!(journal.highest_txid(), highest);
        }
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a_minority_promise_is_not_a_fence() {
        let root = scratch("minority");
        let journals: Vec<Arc<Journal>> = (0..3)
            .map(|index| open_journal(&root.join(format!("jn{index}"))))
            .collect();
        let mut highest = 0u64;
        for journal in &journals {
            highest = write_epoch_one(journal);
        }
        let mut gated: Vec<Gated> = journals
            .iter()
            .enumerate()
            .map(|(index, journal)| Gated {
                inner: DiskJournal {
                    journal: Arc::clone(journal),
                },
                fail: index != 0,
            })
            .collect();
        let err = fence_epoch(&mut gated).unwrap_err();
        assert!(err.to_string().contains("stored 1"), "{err}");
        let mut accepted = 0usize;
        for journal in &journals {
            if journal
                .journal(Epoch::new(1), 1, highest + 1, &edit_body(highest + 1))
                .is_ok()
            {
                accepted += 1;
            }
        }
        assert!(
            accepted >= majority(journals.len()),
            "old epoch was fenced without a quorum, accepted {accepted}"
        );
        let _ = fs::remove_dir_all(&root);
    }
}
