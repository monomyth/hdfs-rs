use hdfs_proto::HdfsError;
use prost::Message;

pub struct Peer<R> {
    pub id: String,
    pub rpc: R,
}

pub trait Rpc {
    fn call(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError>;
}

pub struct Names<'a, R> {
    pub client_name: &'a str,
    pub peers: &'a mut [Peer<R>],
}

pub const CLIENT_PROTOCOL: &str = "org.apache.hadoop.hdfs.protocol.ClientProtocol";
pub const CLIENT_PROTOCOL_VERSION: u64 = 1;
pub const HA_PROTOCOL: &str = "org.apache.hadoop.ha.HAServiceProtocol";
pub const HA_PROTOCOL_VERSION: u64 = 1;

pub fn call_active<R: Rpc>(
    peers: &mut [Peer<R>],
    method: &str,
    request: &[u8],
) -> Result<Vec<u8>, HdfsError> {
    if peers.is_empty() {
        return Err(HdfsError::InvalidArgument("no namenode address".into()));
    }
    let mut standby = None;
    for peer in peers.iter_mut() {
        match peer.rpc.call(method, request) {
            Ok(body) => return Ok(body),
            Err(err) if is_standby(&err) => standby = Some(err),
            Err(err) => return Err(classify(err)),
        }
    }
    match standby {
        Some(err) => Err(err),
        None => Err(HdfsError::Protocol("no active namenode".into())),
    }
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
    let body = call_active(names.peers, method, &message.encode_to_vec())?;
    M::decode(body.as_slice()).map_err(|err| HdfsError::Protocol(err.to_string()))
}

pub(crate) fn hdfs_path(path: &str) -> Result<String, HdfsError> {
    if let Some(rest) = path.strip_prefix("hdfs://") {
        return Ok(match rest.find('/') {
            Some(index) => rest[index..].to_string(),
            None => "/".to_string(),
        });
    }
    if path.is_empty() {
        return Ok("/".to_string());
    }
    if path.starts_with('/') {
        return Ok(path.to_string());
    }
    Ok(format!("/{path}"))
}

fn is_standby(err: &HdfsError) -> bool {
    matches!(err, HdfsError::Remote { class, .. } if class.ends_with("StandbyException"))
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
