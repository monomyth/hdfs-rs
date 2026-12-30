//! PQE DataTransfer handshake and byte-stream wrapping.
//!
//! After TCP connect, peers exchange length-prefixed `PqeSessionHandshake`
//! messages. Later DataTransfer bytes travel as length-prefixed AEAD frames.
//! Plaintext version 28 on a required-encryption socket is a downgrade.

use std::io::{self, BufReader, IoSlice, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use crate::channel::{PqeChannel, PqeReceiver, PqeSender, NONCE_LEN, TAG_LEN};
use crate::error::PqeError;
use crate::handshake::PqeSessionHandshake;
use crate::policy::{AlgorithmValidator, PqeCipher};
use crate::security::RpcSecurity;

const MAX_FRAME: usize = 64 * 1024 * 1024;
const DATA_TRANSFER_VERSION: u16 = 28;
const READER_BUF_CAPACITY: usize = 512 * 1024;

/// Process-wide DataTransfer security. Defaults keep tokens and encryption off.
#[derive(Clone)]
pub struct TransferSecurity {
    pub tokens_enabled: bool,
    pub encrypt: bool,
    pub cipher: PqeCipher,
    pub identity: Option<std::sync::Arc<crate::identity::PqeIdentityKeypair>>,
    pub trust: Option<std::sync::Arc<crate::trust::PqeTrustStore>>,
}

impl Default for TransferSecurity {
    fn default() -> Self {
        Self {
            tokens_enabled: false,
            encrypt: false,
            cipher: PqeCipher::Aes256Gcm,
            identity: None,
            trust: None,
        }
    }
}

impl TransferSecurity {
    #[must_use]
    pub fn from_rpc(
        tokens_enabled: bool,
        encrypt: bool,
        cipher: PqeCipher,
        rpc: &RpcSecurity,
    ) -> Self {
        Self {
            tokens_enabled,
            encrypt,
            cipher,
            identity: rpc.identity.clone(),
            trust: rpc.trust.clone(),
        }
    }

    fn handshake(&self) -> Result<PqeSessionHandshake<'_>, PqeError> {
        let identity = self
            .identity
            .as_deref()
            .ok_or_else(|| PqeError::config("PQE DataTransfer identity is not loaded"))?;
        let trust = self
            .trust
            .as_deref()
            .ok_or_else(|| PqeError::config("PQE DataTransfer trust store is not loaded"))?;
        Ok(PqeSessionHandshake::new(identity, trust, self.cipher))
    }
}

static TRANSFER: std::sync::RwLock<Option<TransferSecurity>> = std::sync::RwLock::new(None);

/// Install process-wide DataTransfer security.
pub fn install_transfer_security(security: TransferSecurity) {
    *TRANSFER.write().unwrap_or_else(|err| err.into_inner()) = Some(security);
}

/// Current DataTransfer security. Uninstalled processes stay unencrypted.
#[must_use]
pub fn current_transfer_security() -> TransferSecurity {
    TRANSFER
        .read()
        .unwrap_or_else(|err| err.into_inner())
        .clone()
        .unwrap_or_default()
}

/// Accept only AES-256-GCM or ChaCha20-Poly1305 cipher-suite lists.
pub fn parse_cipher_suites(raw: &str) -> Result<PqeCipher, PqeError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(PqeCipher::Aes256Gcm);
    }
    let mut chosen = None;
    for part in trimmed.split(',') {
        let name = part.trim();
        if name.is_empty() {
            continue;
        }
        AlgorithmValidator::reject_weak(name)?;
        let cipher = AlgorithmValidator::cipher(name)?;
        chosen = Some(cipher);
    }
    chosen.ok_or_else(|| {
        PqeError::policy("dfs.encrypt.data.transfer.cipher.suites is empty after parsing")
    })
}

/// Client handshake. Returns the encrypted channel.
pub fn client_transfer_handshake<S: Read + Write>(
    stream: &mut S,
    security: &TransferSecurity,
) -> Result<PqeChannel, PqeError> {
    let handshake = security.handshake()?;
    let hello = handshake.client_hello()?;
    write_frame(stream, &hello.bytes).map_err(|err| PqeError::io(err.to_string()))?;
    let server_hello = read_frame(stream).map_err(|err| PqeError::io(err.to_string()))?;
    let (finish, result) = handshake.client_finish(hello, &server_hello)?;
    write_frame(stream, &finish).map_err(|err| PqeError::io(err.to_string()))?;
    Ok(result.channel)
}

/// Server handshake. Rejects a plaintext DataTransfer version preface.
pub fn server_transfer_handshake<S: Read + Write>(
    stream: &mut S,
    security: &TransferSecurity,
) -> Result<PqeChannel, PqeError> {
    let handshake = security.handshake()?;
    let mut prefix = [0u8; 2];
    stream
        .read_exact(&mut prefix)
        .map_err(|err| PqeError::io(err.to_string()))?;
    if u16::from_be_bytes(prefix) == DATA_TRANSFER_VERSION {
        return Err(PqeError::handshake(
            "plaintext DataTransfer downgrade is rejected while dfs.encrypt.data.transfer=true",
        ));
    }
    let mut len_tail = [0u8; 2];
    stream
        .read_exact(&mut len_tail)
        .map_err(|err| PqeError::io(err.to_string()))?;
    let len = u32::from_be_bytes([prefix[0], prefix[1], len_tail[0], len_tail[1]]) as usize;
    if len == 0 || len > MAX_FRAME {
        return Err(PqeError::handshake(
            "PQE DataTransfer ClientHello length is invalid",
        ));
    }
    let mut first = vec![0u8; len];
    stream
        .read_exact(&mut first)
        .map_err(|err| PqeError::io(err.to_string()))?;
    // Valid PQE ClientHello fields are random binary data and can coincidentally
    // contain the bytes of a classical cipher name. The parser checks the
    // cipher ID of those messages; keep the specific error for other frames.
    if !crate::handshake::is_pqe_client_hello(&first) && looks_like_weak_encryptor(&first) {
        return Err(PqeError::policy(
            "classical DataTransfer encryption handshake is rejected",
        ));
    }
    let (server_hello, pending) = handshake.server_respond(&first)?;
    write_frame(stream, &server_hello).map_err(|err| PqeError::io(err.to_string()))?;
    let finish = read_frame(stream).map_err(|err| PqeError::io(err.to_string()))?;
    let done = handshake.server_finish(&first, &server_hello, &finish, pending)?;
    Ok(done.channel)
}

struct SharedTcp(Arc<TcpStream>);

impl Read for SharedTcp {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        (&*self.0).read(buf)
    }
}

impl Write for SharedTcp {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        (&*self.0).write(buf)
    }

    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        (&*self.0).write_vectored(bufs)
    }

    fn flush(&mut self) -> io::Result<()> {
        (&*self.0).flush()
    }
}

struct PqeTransferReader {
    inner: BufReader<SharedTcp>,
    receiver: PqeReceiver,
    buf: Vec<u8>,
    pos: usize,
    end: usize,
}

impl PqeTransferReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        while self.pos >= self.end {
            let Some(frame_len) = read_frame_opt_no_zero(&mut self.inner, &mut self.buf)? else {
                return Ok(0);
            };
            let plain_len = self
                .receiver
                .open_in_place(&mut self.buf[..frame_len])
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
            self.pos = NONCE_LEN;
            self.end = NONCE_LEN + plain_len;
        }
        let available = &self.buf[self.pos..self.end];
        let n = available.len().min(out.len());
        out[..n].copy_from_slice(&available[..n]);
        self.pos += n;
        Ok(n)
    }

    fn has_buffered(&self) -> bool {
        self.pos < self.end || !self.inner.buffer().is_empty()
    }
}

struct PqeTransferWriter {
    inner: SharedTcp,
    sender: PqeSender,
    seal_buf: Vec<u8>,
}

impl PqeTransferWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let take = buf.len().min(MAX_FRAME);
        self.sender
            .seal_len_prefixed_into(&buf[..take], &mut self.seal_buf)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
        self.inner.write_all(&self.seal_buf)?;
        Ok(take)
    }

    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        let total = bufs
            .iter()
            .try_fold(0usize, |acc, b| acc.checked_add(b.len()));
        if total == Some(0) {
            return Ok(0);
        }
        if total.is_some_and(|n| n <= MAX_FRAME) {
            let sealed_plain = self
                .sender
                .seal_vectored_len_prefixed_into(bufs, &mut self.seal_buf)
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
            self.inner.write_all(&self.seal_buf)?;
            return Ok(sealed_plain);
        }
        for slice in bufs {
            if !slice.is_empty() {
                return self.write(slice);
            }
        }
        Ok(0)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// Direct, zero-thread, zero-loopback encrypted DataTransfer TCP stream.
///
/// Cloning shares the independent read and write halves so a pipeline writer
/// and ACK reader can operate concurrently on the same connection without
/// contention or extra OS threads.
#[derive(Clone)]
pub struct PqeTransferStream {
    raw: Arc<TcpStream>,
    reader: Arc<Mutex<PqeTransferReader>>,
    writer: Arc<Mutex<PqeTransferWriter>>,
}

impl PqeTransferStream {
    pub fn new(stream: TcpStream, channel: PqeChannel) -> io::Result<Self> {
        let raw = Arc::new(stream);
        let (sender, receiver) = channel.split();
        Ok(Self {
            reader: Arc::new(Mutex::new(PqeTransferReader {
                inner: BufReader::with_capacity(READER_BUF_CAPACITY, SharedTcp(Arc::clone(&raw))),
                receiver,
                buf: Vec::new(),
                pos: 0,
                end: 0,
            })),
            writer: Arc::new(Mutex::new(PqeTransferWriter {
                inner: SharedTcp(Arc::clone(&raw)),
                sender,
                seal_buf: Vec::new(),
            })),
            raw,
        })
    }

    pub fn try_clone(&self) -> io::Result<Self> {
        Ok(self.clone())
    }

    pub fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        self.raw.set_nodelay(nodelay)
    }

    pub fn set_read_timeout(&self, dur: Option<Duration>) -> io::Result<()> {
        self.raw.set_read_timeout(dur)
    }

    pub fn set_write_timeout(&self, dur: Option<Duration>) -> io::Result<()> {
        self.raw.set_write_timeout(dur)
    }

    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        self.raw.shutdown(how)
    }

    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.raw.peer_addr()
    }

    #[must_use]
    pub fn has_buffered_read(&self) -> bool {
        self.reader
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .has_buffered()
    }
}

impl Read for PqeTransferStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.reader
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .read(buf)
    }
}

impl Write for PqeTransferStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.writer
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .write(buf)
    }

    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        self.writer
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .write_vectored(bufs)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.writer
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .flush()
    }
}

#[cfg(unix)]
impl std::os::fd::AsFd for PqeTransferStream {
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        self.raw.as_fd()
    }
}

/// Plaintext or PQE-encrypted DataTransfer TCP stream.
pub enum TransferStream {
    Plain(TcpStream),
    Pqe(PqeTransferStream),
}

impl TransferStream {
    #[must_use]
    pub fn plain(stream: TcpStream) -> Self {
        Self::Plain(stream)
    }

    pub fn try_clone(&self) -> io::Result<Self> {
        match self {
            Self::Plain(stream) => Ok(Self::Plain(stream.try_clone()?)),
            Self::Pqe(stream) => Ok(Self::Pqe(stream.try_clone()?)),
        }
    }

    pub fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        match self {
            Self::Plain(stream) => stream.set_nodelay(nodelay),
            Self::Pqe(stream) => stream.set_nodelay(nodelay),
        }
    }

    pub fn set_read_timeout(&self, dur: Option<Duration>) -> io::Result<()> {
        match self {
            Self::Plain(stream) => stream.set_read_timeout(dur),
            Self::Pqe(stream) => stream.set_read_timeout(dur),
        }
    }

    pub fn set_write_timeout(&self, dur: Option<Duration>) -> io::Result<()> {
        match self {
            Self::Plain(stream) => stream.set_write_timeout(dur),
            Self::Pqe(stream) => stream.set_write_timeout(dur),
        }
    }

    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        match self {
            Self::Plain(stream) => stream.shutdown(how),
            Self::Pqe(stream) => stream.shutdown(how),
        }
    }

    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Self::Plain(stream) => stream.peer_addr(),
            Self::Pqe(stream) => stream.peer_addr(),
        }
    }

    #[must_use]
    pub fn has_buffered_read(&self) -> bool {
        match self {
            Self::Plain(_) => false,
            Self::Pqe(stream) => stream.has_buffered_read(),
        }
    }

    #[must_use]
    pub fn is_encrypted(&self) -> bool {
        matches!(self, Self::Pqe(_))
    }

    pub fn as_plain_tcp_mut(&mut self) -> Option<&mut TcpStream> {
        match self {
            Self::Plain(stream) => Some(stream),
            Self::Pqe(_) => None,
        }
    }
}

impl Read for TransferStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.read(buf),
            Self::Pqe(stream) => stream.read(buf),
        }
    }
}

impl Write for TransferStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.write(buf),
            Self::Pqe(stream) => stream.write(buf),
        }
    }

    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.write_vectored(bufs),
            Self::Pqe(stream) => stream.write_vectored(bufs),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(stream) => stream.flush(),
            Self::Pqe(stream) => stream.flush(),
        }
    }
}

impl Read for &PqeTransferStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.reader
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .read(buf)
    }
}

impl Write for &PqeTransferStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.writer
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .write(buf)
    }

    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        self.writer
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .write_vectored(bufs)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.writer
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .flush()
    }
}

impl Read for &TransferStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            TransferStream::Plain(stream) => (&*stream).read(buf),
            TransferStream::Pqe(stream) => (&*stream).read(buf),
        }
    }
}

impl Write for &TransferStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            TransferStream::Plain(stream) => (&*stream).write(buf),
            TransferStream::Pqe(stream) => (&*stream).write(buf),
        }
    }

    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        match self {
            TransferStream::Plain(stream) => (&*stream).write_vectored(bufs),
            TransferStream::Pqe(stream) => (&*stream).write_vectored(bufs),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            TransferStream::Plain(stream) => (&*stream).flush(),
            TransferStream::Pqe(stream) => (&*stream).flush(),
        }
    }
}

#[cfg(unix)]
impl std::os::fd::AsFd for TransferStream {
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        match self {
            Self::Plain(stream) => stream.as_fd(),
            Self::Pqe(stream) => stream.as_fd(),
        }
    }
}

/// Wrap an encrypted TCP socket so existing plaintext DataTransfer code can run.
pub fn wrap_encrypted_tcp(real: TcpStream, channel: PqeChannel) -> io::Result<TcpStream> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let local = TcpStream::connect(addr)?;
    let (peer, _) = listener.accept()?;
    local.set_nodelay(true)?;
    peer.set_nodelay(true)?;
    let _ = real.set_nodelay(true);
    let (sender, receiver) = channel.split();
    let real_read = real.try_clone()?;
    let peer_read = peer.try_clone()?;
    thread::Builder::new()
        .name("pqe-xfer-out".into())
        .spawn(move || pump_plain_to_sealed(peer_read, real, sender))?;
    thread::Builder::new()
        .name("pqe-xfer-in".into())
        .spawn(move || pump_sealed_to_plain(real_read, peer, receiver))?;
    Ok(local)
}

thread_local! {
    static CLIENT_TRANSFER: std::cell::RefCell<Option<TransferSecurity>> =
        const { std::cell::RefCell::new(None) };
}

/// Override DataTransfer security for client ops on this thread.
pub fn set_client_transfer_security(security: Option<TransferSecurity>) {
    CLIENT_TRANSFER.with(|slot| *slot.borrow_mut() = security);
}

fn client_security() -> TransferSecurity {
    CLIENT_TRANSFER
        .with(|slot| slot.borrow().clone())
        .unwrap_or_else(current_transfer_security)
}

/// Client connect helper returning a direct [`TransferStream`] (no proxy threads).
pub fn maybe_encrypt_client_stream(stream: TcpStream) -> Result<TransferStream, PqeError> {
    maybe_encrypt_client_stream_with(stream, &client_security())
}

/// Server accept helper returning a direct [`TransferStream`] (no proxy threads).
pub fn maybe_encrypt_server_stream(stream: TcpStream) -> Result<TransferStream, PqeError> {
    maybe_encrypt_server_stream_with(stream, &current_transfer_security())
}

pub fn maybe_encrypt_client_stream_with(
    stream: TcpStream,
    security: &TransferSecurity,
) -> Result<TransferStream, PqeError> {
    if !security.encrypt {
        return Ok(TransferStream::Plain(stream));
    }
    let mut stream = stream;
    let channel = client_transfer_handshake(&mut stream, security)?;
    PqeTransferStream::new(stream, channel)
        .map(TransferStream::Pqe)
        .map_err(|err| PqeError::io(err.to_string()))
}

pub fn maybe_encrypt_server_stream_with(
    stream: TcpStream,
    security: &TransferSecurity,
) -> Result<TransferStream, PqeError> {
    if !security.encrypt {
        return Ok(TransferStream::Plain(stream));
    }
    let mut stream = stream;
    let channel = server_transfer_handshake(&mut stream, security)?;
    PqeTransferStream::new(stream, channel)
        .map(TransferStream::Pqe)
        .map_err(|err| PqeError::io(err.to_string()))
}

/// Client connect helper: handshake and wrap when encryption is required.
pub fn maybe_encrypt_client(stream: TcpStream) -> Result<TcpStream, PqeError> {
    maybe_encrypt_client_with(stream, &client_security())
}

/// Server accept helper: handshake and wrap when encryption is required.
pub fn maybe_encrypt_server(stream: TcpStream) -> Result<TcpStream, PqeError> {
    maybe_encrypt_server_with(stream, &current_transfer_security())
}

pub fn maybe_encrypt_client_with(
    stream: TcpStream,
    security: &TransferSecurity,
) -> Result<TcpStream, PqeError> {
    if !security.encrypt {
        return Ok(stream);
    }
    let mut stream = stream;
    let channel = client_transfer_handshake(&mut stream, security)?;
    wrap_encrypted_tcp(stream, channel).map_err(|err| PqeError::io(err.to_string()))
}

pub fn maybe_encrypt_server_with(
    stream: TcpStream,
    security: &TransferSecurity,
) -> Result<TcpStream, PqeError> {
    if !security.encrypt {
        return Ok(stream);
    }
    let mut stream = stream;
    let channel = server_transfer_handshake(&mut stream, security)?;
    wrap_encrypted_tcp(stream, channel).map_err(|err| PqeError::io(err.to_string()))
}

fn pump_plain_to_sealed(mut plain: TcpStream, mut sealed: TcpStream, mut sender: PqeSender) {
    let mut buf = vec![0u8; 128 * 1024];
    let mut wire = Vec::with_capacity(128 * 1024 + 32);
    loop {
        match plain.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if sender.seal_len_prefixed_into(&buf[..n], &mut wire).is_err() {
                    break;
                }
                if sealed.write_all(&wire).is_err() {
                    break;
                }
            }
        }
    }
}

fn pump_sealed_to_plain(sealed: TcpStream, mut plain: TcpStream, mut receiver: PqeReceiver) {
    let mut reader = BufReader::with_capacity(READER_BUF_CAPACITY, sealed);
    let mut frame = Vec::new();
    while read_frame_into(&mut reader, &mut frame).is_ok() {
        let Ok(plain_len) = receiver.open_in_place(&mut frame) else {
            break;
        };
        if plain
            .write_all(&frame[NONCE_LEN..NONCE_LEN + plain_len])
            .is_err()
        {
            break;
        }
    }
}

fn write_frame(output: &mut impl Write, payload: &[u8]) -> io::Result<()> {
    let len = u32::try_from(payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "PQE frame is too large"))?;
    let mut framed = Vec::with_capacity(4 + payload.len());
    framed.extend_from_slice(&len.to_be_bytes());
    framed.extend_from_slice(payload);
    output.write_all(&framed)?;
    output.flush()
}

fn read_frame(input: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut body = Vec::new();
    read_frame_into(input, &mut body)?;
    Ok(body)
}

fn read_frame_into(input: &mut impl Read, body: &mut Vec<u8>) -> io::Result<()> {
    if !read_frame_opt_into(input, body)? {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "PQE DataTransfer stream closed",
        ));
    }
    Ok(())
}

/// Reads one length-prefixed frame into `body`. Returns `Ok(false)` on clean
/// EOF at a frame boundary and `Err(UnexpectedEof)` on a truncated frame.
/// Reads one length-prefixed frame into `body[..len]`, growing `body` only
/// when needed so subsequent smaller or equal frames never zero-fill.
fn read_frame_opt_no_zero(input: &mut impl Read, body: &mut Vec<u8>) -> io::Result<Option<usize>> {
    let mut len_buf = [0u8; 4];
    loop {
        match input.read(&mut len_buf[..1]) {
            Ok(0) => return Ok(None),
            Ok(_) => break,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    input.read_exact(&mut len_buf[1..])?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_FRAME + NONCE_LEN + TAG_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PQE DataTransfer frame length is invalid",
        ));
    }
    if body.len() < len {
        body.resize(len, 0);
    }
    input.read_exact(&mut body[..len])?;
    Ok(Some(len))
}

fn read_frame_opt_into(input: &mut impl Read, body: &mut Vec<u8>) -> io::Result<bool> {
    let mut len_buf = [0u8; 4];
    loop {
        match input.read(&mut len_buf[..1]) {
            Ok(0) => return Ok(false),
            Ok(_) => break,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    input.read_exact(&mut len_buf[1..])?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_FRAME + NONCE_LEN + TAG_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PQE DataTransfer frame length is invalid",
        ));
    }
    body.resize(len, 0);
    input.read_exact(body)?;
    Ok(true)
}

fn looks_like_weak_encryptor(bytes: &[u8]) -> bool {
    let text = String::from_utf8_lossy(bytes).to_ascii_lowercase();
    text.contains("aes/ctr")
        || text.contains("aes-128")
        || text.contains("3des")
        || text.contains("rc4")
        || text.contains("aes_ctr_nopadding")
}

/// Reject a cipher name used on DataTransfer.
pub fn reject_transfer_cipher(name: &str) -> Result<PqeCipher, PqeError> {
    AlgorithmValidator::reject_weak(name)?;
    AlgorithmValidator::cipher(name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::PqeIdentityKeypair;
    use crate::trust::PqeTrustStore;
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::time::Instant;

    fn security(cipher: PqeCipher) -> (TransferSecurity, TransferSecurity) {
        let client = PqeIdentityKeypair::generate();
        let server = PqeIdentityKeypair::generate();
        let mut client_trust = PqeTrustStore::new();
        client_trust.pin(server.public_key().clone());
        let mut server_trust = PqeTrustStore::new();
        server_trust.pin(client.public_key().clone());
        let client_rpc = RpcSecurity::pqe(client, client_trust, cipher).unwrap();
        let server_rpc = RpcSecurity::pqe(server, server_trust, cipher).unwrap();
        (
            TransferSecurity::from_rpc(false, true, cipher, &client_rpc),
            TransferSecurity::from_rpc(false, true, cipher, &server_rpc),
        )
    }

    fn round_trip(cipher: PqeCipher) {
        let (client_sec, server_sec) = security(cipher);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut stream = stream;
            let channel = server_transfer_handshake(&mut stream, &server_sec).unwrap();
            let mut wrapped = wrap_encrypted_tcp(stream, channel).unwrap();
            let mut buf = [0u8; 4];
            wrapped.read_exact(&mut buf).unwrap();
            wrapped.write_all(&buf).unwrap();
        });
        let stream = TcpStream::connect(addr).unwrap();
        let mut stream = stream;
        let channel = client_transfer_handshake(&mut stream, &client_sec).unwrap();
        let mut wrapped = wrap_encrypted_tcp(stream, channel).unwrap();
        wrapped.write_all(b"ping").unwrap();
        let mut buf = [0u8; 4];
        wrapped.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"ping");
        server.join().unwrap();
    }

    #[test]
    fn aes_and_chacha_transfer_round_trip() {
        round_trip(PqeCipher::Aes256Gcm);
        round_trip(PqeCipher::ChaCha20Poly1305);
    }

    #[test]
    fn direct_transfer_stream_and_vectored_interop_with_proxy() {
        for cipher in [PqeCipher::Aes256Gcm, PqeCipher::ChaCha20Poly1305] {
            let (client_sec, server_sec) = security(cipher);
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let server = thread::spawn(move || {
                let (stream, _) = listener.accept().unwrap();
                let mut wrapped = maybe_encrypt_server_with(stream, &server_sec).unwrap();
                let mut buf = [0u8; 11];
                wrapped.read_exact(&mut buf).unwrap();
                assert_eq!(&buf, b"hello world");
                wrapped.write_all(b"pong!").unwrap();
            });
            let stream = TcpStream::connect(addr).unwrap();
            let mut direct = maybe_encrypt_client_stream_with(stream, &client_sec).unwrap();
            let mut cloned_rx = direct.try_clone().unwrap();
            let slices = [IoSlice::new(b"hello "), IoSlice::new(b"world")];
            let n = direct.write_vectored(&slices).unwrap();
            assert_eq!(n, 11);
            let mut buf = [0u8; 5];
            cloned_rx.read_exact(&mut buf).unwrap();
            assert_eq!(&buf, b"pong!");
            server.join().unwrap();
        }
    }

    #[test]
    fn cipher_suites_reject_classical_names() {
        assert!(parse_cipher_suites("AES/CTR/NoPadding").is_err());
        assert!(parse_cipher_suites("AES-128-GCM").is_err());
        assert!(parse_cipher_suites("3DES").is_err());
        assert!(parse_cipher_suites("RC4").is_err());
        assert_eq!(
            parse_cipher_suites("AES-256-GCM").unwrap(),
            PqeCipher::Aes256Gcm
        );
        assert_eq!(
            parse_cipher_suites("CHACHA20-POLY1305").unwrap(),
            PqeCipher::ChaCha20Poly1305
        );
    }

    #[test]
    fn pqe_transfer_stream_clean_eof_and_truncated_frame() {
        let (client_sec, server_sec) = security(PqeCipher::Aes256Gcm);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut s = maybe_encrypt_server_stream_with(stream, &server_sec).unwrap();
            s.write_all(b"done").unwrap();
            s.flush().unwrap();
        });
        let stream = TcpStream::connect(addr).unwrap();
        let mut client = maybe_encrypt_client_stream_with(stream, &client_sec).unwrap();
        let mut out = Vec::new();
        client.read_to_end(&mut out).unwrap();
        assert_eq!(out, b"done");
        server.join().unwrap();

        // Truncated frame must still return UnexpectedEof.
        let keys = crate::channel::SessionKeys {
            client_to_server: [3u8; 32],
            server_to_client: [4u8; 32],
        };
        let cch = PqeChannel::new(PqeCipher::Aes256Gcm, keys, true).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut raw, _) = listener.accept().unwrap();
            raw.write_all(&100u32.to_be_bytes()).unwrap();
            raw.write_all(&[1u8; 10]).unwrap();
        });
        let raw_client = TcpStream::connect(addr).unwrap();
        let mut direct = PqeTransferStream::new(raw_client, cch).unwrap();
        let mut buf = [0u8; 16];
        let err = direct.read(&mut buf).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        server.join().unwrap();
    }

    #[test]
    fn pqe_transfer_stream_tampered_frame_never_releases_plaintext() {
        for cipher in [PqeCipher::Aes256Gcm, PqeCipher::ChaCha20Poly1305] {
            let keys = crate::channel::SessionKeys {
                client_to_server: [5u8; 32],
                server_to_client: [6u8; 32],
            };
            let cch = PqeChannel::new(cipher, keys.clone(), true).unwrap();
            let mut sch = PqeChannel::new(cipher, keys, false).unwrap();
            let mut wire = Vec::new();
            sch.seal_len_prefixed_into(b"top secret", &mut wire)
                .unwrap();
            let last = wire.len() - 1;
            wire[last] ^= 0x01;

            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let server = thread::spawn(move || {
                let (mut raw, _) = listener.accept().unwrap();
                raw.write_all(&wire).unwrap();
            });
            let raw_client = TcpStream::connect(addr).unwrap();
            let mut direct = PqeTransferStream::new(raw_client, cch).unwrap();
            let mut out = [0xCCu8; 16];
            let err = direct.read(&mut out).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            assert_eq!(out, [0xCCu8; 16]);
            server.join().unwrap();
        }
    }

    #[test]
    fn pqe_transfer_stream_concurrent_cloned_writers_preserve_nonces() {
        for cipher in [PqeCipher::Aes256Gcm, PqeCipher::ChaCha20Poly1305] {
            let (client_sec, server_sec) = security(cipher);
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let threads = 4usize;
            let per_thread = 64usize;
            let msg_len = 32usize;
            let total_bytes = threads * per_thread * msg_len;

            let server = thread::spawn(move || {
                let (stream, _) = listener.accept().unwrap();
                let mut s = maybe_encrypt_server_stream_with(stream, &server_sec).unwrap();
                let mut got = Vec::with_capacity(total_bytes);
                s.read_to_end(&mut got).unwrap();
                assert_eq!(got.len(), total_bytes);
            });

            let stream = TcpStream::connect(addr).unwrap();
            let direct = maybe_encrypt_client_stream_with(stream, &client_sec).unwrap();
            thread::scope(|scope| {
                for tid in 0..threads {
                    let mut handle = direct.try_clone().unwrap();
                    scope.spawn(move || {
                        let payload = vec![tid as u8; msg_len];
                        for _ in 0..per_thread {
                            handle.write_all(&payload).unwrap();
                        }
                    });
                }
            });
            drop(direct);
            server.join().unwrap();
        }
    }

    /// A clone blocked in `read` must not stop another clone from writing on
    /// the same PQE connection (pipelined packet writer vs ACK reader), and
    /// `shutdown(Both)` from a third clone must wake the blocked reader.
    #[test]
    fn blocked_pqe_read_does_not_block_write_and_shutdown_wakes_reader() {
        let (client_sec, server_sec) = security(PqeCipher::Aes256Gcm);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut s = maybe_encrypt_server_stream_with(stream, &server_sec).unwrap();
            let mut buf = [0u8; 5];
            s.read_exact(&mut buf).unwrap();
            assert_eq!(&buf, b"hello");
            // Send nothing until told, so the client reader stays blocked.
            let _ = release_rx.recv_timeout(Duration::from_secs(10));
            let _ = s.write_all(b"late");
        });
        let stream = TcpStream::connect(addr).unwrap();
        let direct = maybe_encrypt_client_stream_with(stream, &client_sec).unwrap();
        let mut reader = direct.try_clone().unwrap();
        let mut writer = direct.try_clone().unwrap();
        let reader_thread = thread::spawn(move || {
            let mut buf = [0u8; 16];
            reader.read(&mut buf)
        });
        thread::sleep(Duration::from_millis(200));
        let started = Instant::now();
        writer.write_all(b"hello").unwrap();
        writer.flush().unwrap();
        let write_elapsed = started.elapsed();
        assert!(
            write_elapsed < Duration::from_secs(2),
            "write waited {write_elapsed:?} behind a blocked read"
        );
        thread::sleep(Duration::from_millis(200));
        assert!(
            !reader_thread.is_finished(),
            "reader should still be blocked"
        );
        let started = Instant::now();
        direct.shutdown(Shutdown::Both).unwrap();
        let read_result = reader_thread.join().unwrap();
        let wake_elapsed = started.elapsed();
        assert!(
            wake_elapsed < Duration::from_secs(2),
            "shutdown did not wake blocked reader in {wake_elapsed:?}"
        );
        assert!(
            matches!(&read_result, Ok(0) | Err(_)),
            "unexpected read result {read_result:?}"
        );
        let _ = release_tx.send(());
        server.join().unwrap();
    }

    #[test]
    fn binary_client_hello_may_contain_cipher_name_bytes() {
        let patterns: [&[u8]; 6] = [
            b"rc4",
            b"RC4",
            b"3DES",
            b"AES/CTR/NoPadding",
            b"AES-128",
            b"AES_CTR_NoPadding",
        ];
        for cipher in [PqeCipher::Aes256Gcm, PqeCipher::ChaCha20Poly1305] {
            let (client_sec, server_sec) = security(cipher);
            for pattern in patterns {
                let (client_stream, server_stream) = {
                    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
                    let client_stream = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
                    let (server_stream, _) = listener.accept().unwrap();
                    (client_stream, server_stream)
                };
                let server_sec = server_sec.clone();
                let server = thread::spawn(move || {
                    let mut server_stream = server_stream;
                    let channel = server_transfer_handshake(&mut server_stream, &server_sec)?;
                    let mut wrapped = wrap_encrypted_tcp(server_stream, channel).unwrap();
                    let mut buf = [0u8; 4];
                    wrapped.read_exact(&mut buf).unwrap();
                    wrapped.write_all(&buf).unwrap();
                    Ok::<(), PqeError>(())
                });
                let mut client_stream = client_stream;
                let handshake = client_sec.handshake().unwrap();
                let mut hello = handshake.client_hello().unwrap();
                hello.set_nonce_prefix(pattern);
                write_frame(&mut client_stream, &hello.bytes).unwrap();
                let server_hello = match read_frame(&mut client_stream) {
                    Ok(frame) => frame,
                    Err(err) => {
                        let result = server.join().unwrap();
                        panic!("server rejected binary ClientHello: {result:?}; {err}");
                    }
                };
                let (finish, result) = handshake.client_finish(hello, &server_hello).unwrap();
                write_frame(&mut client_stream, &finish).unwrap();
                let mut wrapped = wrap_encrypted_tcp(client_stream, result.channel).unwrap();
                wrapped.write_all(b"ping").unwrap();
                let mut buf = [0u8; 4];
                wrapped.read_exact(&mut buf).unwrap();
                assert_eq!(&buf, b"ping");
                server.join().unwrap().unwrap();
            }
        }
    }

    #[test]
    fn classical_and_invalid_cipher_client_hellos_are_rejected() {
        let (client_sec, server_sec) = security(PqeCipher::Aes256Gcm);
        let check = |frame: &[u8]| {
            let mut input = Vec::new();
            write_frame(&mut input, frame).unwrap();
            let mut stream = io::Cursor::new(input);
            match server_transfer_handshake(&mut stream, &server_sec) {
                Ok(_) => panic!("invalid ClientHello was accepted"),
                Err(err) => err,
            }
        };
        for classical in [
            b"AES/CTR/NoPadding".as_slice(),
            b"AES-128".as_slice(),
            b"3DES".as_slice(),
            b"RC4".as_slice(),
            b"AES_CTR_NoPadding".as_slice(),
        ] {
            assert_eq!(
                check(classical),
                PqeError::policy("classical DataTransfer encryption handshake is rejected")
            );
        }
        let handshake = client_sec.handshake().unwrap();
        let mut hello = handshake.client_hello().unwrap().bytes;
        hello[5] = 0;
        assert!(matches!(check(&hello), PqeError::Policy(_)));

        let mut wrong_magic = handshake.client_hello().unwrap().bytes;
        wrong_magic[..4].copy_from_slice(b"XXXX");
        wrong_magic[6..9].copy_from_slice(b"rc4");
        assert_eq!(
            check(&wrong_magic),
            PqeError::policy("classical DataTransfer encryption handshake is rejected")
        );
        let mut trailing = handshake.client_hello().unwrap().bytes;
        trailing.extend_from_slice(b"RC4");
        assert_eq!(
            check(&trailing),
            PqeError::policy("classical DataTransfer encryption handshake is rejected")
        );

        let untrusted = PqeIdentityKeypair::generate();
        let mut trust = PqeTrustStore::new();
        trust.pin(server_sec.identity.as_ref().unwrap().public_key().clone());
        let untrusted_hs = PqeSessionHandshake::new(&untrusted, &trust, PqeCipher::Aes256Gcm);
        let mut hello = untrusted_hs.client_hello().unwrap();
        hello.set_nonce_prefix(b"rc4");
        assert!(matches!(check(&hello.bytes), PqeError::Trust(_)));
    }
}
