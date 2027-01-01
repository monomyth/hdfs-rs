use hdfs_proto::HdfsError;
use prost::Message;

pub struct Peer<R> {
    pub id: String,
    /// Empty when this peer is the only NameNode. Otherwise the
    /// `dfs.nameservices` id it belongs to.
    pub nameservice: String,
    pub rpc: R,
}

pub trait Rpc {
    fn call(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError>;
}

pub type AuthorityDial = dyn FnMut(&str) -> Result<Box<dyn Rpc>, HdfsError>;

pub struct Names<'a, R> {
    pub client_name: &'a str,
    pub user: &'a str,
    pub nameservice: &'a str,
    pub peers: &'a mut [Peer<R>],
    pub open_authority: Option<&'a mut AuthorityDial>,
    pub direct: Option<Box<dyn Rpc>>,
}

pub const CLIENT_PROTOCOL: &str = "org.apache.hadoop.hdfs.protocol.ClientProtocol";
pub const CLIENT_PROTOCOL_VERSION: u64 = 1;
pub const HA_PROTOCOL: &str = "org.apache.hadoop.ha.HAServiceProtocol";
pub const HA_PROTOCOL_VERSION: u64 = 1;
pub const ZKFC_PROTOCOL: &str = "org.apache.hadoop.ha.ZKFCProtocol";
pub const ZKFC_PROTOCOL_VERSION: u64 = 1;

pub fn call_active<R: Rpc>(
    peers: &mut [Peer<R>],
    nameservice: &str,
    method: &str,
    request: &[u8],
) -> Result<Vec<u8>, HdfsError> {
    if peers.is_empty() {
        return Err(HdfsError::InvalidArgument("no namenode address".into()));
    }
    let mut failover = None;
    let mut saw_peer = false;
    for peer in peers.iter_mut() {
        if !in_nameservice(&peer.nameservice, nameservice) {
            continue;
        }
        saw_peer = true;
        match peer.rpc.call(method, request) {
            Ok(body) => return Ok(body),
            Err(err) if is_failover(&err) => failover = Some(err),
            Err(err) => return Err(classify(err)),
        }
    }
    if !saw_peer {
        return Err(HdfsError::InvalidArgument("no namenode address".into()));
    }
    match failover {
        Some(err) => Err(err),
        None => Err(HdfsError::Protocol("no active namenode".into())),
    }
}

pub(crate) fn in_nameservice(peer_ns: &str, nameservice: &str) -> bool {
    peer_ns.is_empty() || nameservice.is_empty() || peer_ns == nameservice
}

pub(crate) struct Resolved {
    pub path: String,
    pub authority: Option<String>,
}

pub(crate) fn request<R, M>(
    names: &mut Names<'_, R>,
    method: &str,
    message: &impl Message,
) -> Result<M, HdfsError>
where
    R: Rpc,
    M: Message + Default,
{
    let bytes = message.encode_to_vec();
    let body = if let Some(rpc) = names.direct.as_mut() {
        rpc.call(method, &bytes).map_err(classify)?
    } else {
        call_active(names.peers, names.nameservice, method, &bytes)?
    };
    M::decode(body.as_slice()).map_err(|err| HdfsError::Protocol(err.to_string()))
}

pub(crate) fn resolve_path(user: &str, raw: &str) -> Result<Resolved, HdfsError> {
    if let Some(rest) = raw.strip_prefix("hdfs://") {
        let (authority, path) = match rest.find('/') {
            Some(0) => (None, rest.to_string()),
            Some(index) => {
                let authority = rest[..index].to_string();
                let path = rest[index..].to_string();
                (Some(authority), path)
            }
            None => (
                if rest.is_empty() {
                    None
                } else {
                    Some(rest.to_string())
                },
                "/".to_string(),
            ),
        };
        return Ok(Resolved {
            path: if path.is_empty() {
                "/".to_string()
            } else {
                path
            },
            authority,
        });
    }
    if raw.is_empty() || raw.starts_with('/') {
        return Ok(Resolved {
            path: if raw.is_empty() {
                "/".to_string()
            } else {
                raw.to_string()
            },
            authority: None,
        });
    }
    Ok(Resolved {
        path: home_path(user, raw),
        authority: None,
    })
}

pub(crate) fn hdfs_path(user: &str, path: &str) -> Result<String, HdfsError> {
    Ok(resolve_path(user, path)?.path)
}

pub(crate) fn bind_authority<R>(
    names: &mut Names<'_, R>,
    authority: Option<&str>,
) -> Result<(), HdfsError> {
    names.direct = None;
    let Some(authority) = authority.filter(|value| !value.is_empty()) else {
        return Ok(());
    };
    if authority_is_nameservice(names.nameservice, authority) {
        return Ok(());
    }
    let address = rpc_address(authority);
    let rpc = {
        let open = names
            .open_authority
            .as_mut()
            .ok_or_else(|| HdfsError::InvalidArgument(format!("no route to {address}")))?;
        open(&address)?
    };
    names.direct = Some(rpc);
    Ok(())
}

fn authority_is_nameservice(nameservice: &str, authority: &str) -> bool {
    !nameservice.is_empty() && authority == nameservice
}

fn rpc_address(authority: &str) -> String {
    match authority.rsplit_once(':') {
        Some((_, port)) if !port.is_empty() && port.bytes().all(|byte| byte.is_ascii_digit()) => {
            authority.to_string()
        }
        _ => format!("{authority}:8020"),
    }
}

fn home_path(user: &str, relative: &str) -> String {
    let mut parts = vec!["user".to_string(), user.to_string()];
    for part in relative.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            other => parts.push(other.to_string()),
        }
    }
    if parts.is_empty() {
        "/".to_string()
    } else {
        format!("/{}", parts.join("/"))
    }
}

fn is_failover(err: &HdfsError) -> bool {
    matches!(
        err,
        HdfsError::Remote { class, .. }
            if class.ends_with("StandbyException")
                || class.ends_with("ObserverRetryOnActiveException")
                || class.ends_with("RetriableException")
    )
}

fn classify(err: HdfsError) -> HdfsError {
    let HdfsError::Remote { class, message } = &err else {
        return err;
    };
    if class.ends_with("FileNotFoundException") {
        HdfsError::NotFound(message.clone())
    } else if class.ends_with("FileAlreadyExistsException")
        || class.ends_with("AlreadyBeingCreatedException")
    {
        HdfsError::AlreadyExists(message.clone())
    } else if class.ends_with("ParentNotDirectoryException") {
        HdfsError::NotADirectory(message.clone())
    } else {
        err
    }
}

#[cfg(test)]
type CallFn = Box<dyn FnMut(&str, &[u8]) -> Result<Vec<u8>, HdfsError>>;

#[cfg(test)]
pub(crate) struct Seq {
    pub calls: Vec<String>,
    f: CallFn,
}

#[cfg(test)]
impl Seq {
    pub(crate) fn new(f: impl FnMut(&str, &[u8]) -> Result<Vec<u8>, HdfsError> + 'static) -> Self {
        Self {
            calls: Vec::new(),
            f: Box::new(f),
        }
    }
}

#[cfg(test)]
impl<T: Rpc + ?Sized> Rpc for &mut T {
    fn call(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
        (**self).call(method, request)
    }
}

#[cfg(test)]
impl Rpc for Seq {
    fn call(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
        self.calls.push(method.to_string());
        (self.f)(method, request)
    }
}
