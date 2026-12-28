use std::io::{self, Read, Write};

use crate::channel::{PqeChannel, PqeReceiver, PqeSender};
use crate::error::PqeError;

const MAX_RPC_FRAME: usize = 64 * 1024 * 1024;

/// Plain Hadoop RPC or a PQE-wrapped stream.
pub enum RpcIo<S> {
    Plain(S),
    Pqe(PqeStream<S>),
}

impl<S: Read + Write> RpcIo<S> {
    #[must_use]
    pub fn plain(inner: S) -> Self {
        Self::Plain(inner)
    }

    #[must_use]
    pub fn pqe(inner: S, channel: crate::channel::PqeChannel) -> Self {
        Self::Pqe(PqeStream::new(inner, channel))
    }
}

impl<S: Read + Write> Read for RpcIo<S> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.read(buf),
            Self::Pqe(stream) => stream.read(buf),
        }
    }
}

impl<S: Read + Write> Write for RpcIo<S> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.write(buf),
            Self::Pqe(stream) => stream.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(stream) => stream.flush(),
            Self::Pqe(stream) => stream.flush(),
        }
    }
}

/// Transparent RPC framing: each length-prefixed Hadoop frame is sealed.
pub struct PqeStream<S> {
    inner: S,
    channel: PqeChannel,
    read_buf: Vec<u8>,
    read_pos: usize,
    write_buf: Vec<u8>,
}

impl<S> PqeStream<S> {
    #[must_use]
    pub fn new(inner: S, channel: PqeChannel) -> Self {
        Self {
            inner,
            channel,
            read_buf: Vec::new(),
            read_pos: 0,
            write_buf: Vec::new(),
        }
    }

    pub fn into_inner(self) -> S {
        self.inner
    }

    pub fn into_parts(self) -> (S, PqeChannel) {
        (self.inner, self.channel)
    }

    pub fn get_ref(&self) -> &S {
        &self.inner
    }

    pub fn get_mut(&mut self) -> &mut S {
        &mut self.inner
    }
}

impl<S: Read + Write> Read for PqeStream<S> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.read_pos >= self.read_buf.len() {
            self.fill_read()?;
        }
        let available = &self.read_buf[self.read_pos..];
        let n = available.len().min(buf.len());
        buf[..n].copy_from_slice(&available[..n]);
        self.read_pos += n;
        Ok(n)
    }
}

impl<S: Read + Write> Write for PqeStream<S> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.write_buf.extend_from_slice(buf);
        self.flush_frames()?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flush_frames()?;
        self.inner.flush()
    }
}

impl<S: Read + Write> PqeStream<S> {
    fn fill_read(&mut self) -> io::Result<()> {
        let sealed = read_len_prefixed(&mut self.inner)?;
        let plain = self
            .channel
            .open(&sealed)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
        self.read_buf.clear();
        self.read_buf
            .extend_from_slice(&(plain.len() as u32).to_be_bytes());
        self.read_buf.extend_from_slice(&plain);
        self.read_pos = 0;
        Ok(())
    }

    fn flush_frames(&mut self) -> io::Result<()> {
        loop {
            if self.write_buf.len() < 4 {
                return Ok(());
            }
            let len = u32::from_be_bytes(self.write_buf[..4].try_into().unwrap()) as usize;
            if len > MAX_RPC_FRAME {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "RPC frame is too large",
                ));
            }
            if self.write_buf.len() < 4 + len {
                return Ok(());
            }
            let payload = self.write_buf[4..4 + len].to_vec();
            self.write_buf.drain(..4 + len);
            let sealed = self
                .channel
                .seal(&payload)
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
            write_len_prefixed(&mut self.inner, &sealed)?;
        }
    }
}

/// Read half for a cloned socket.
pub struct PqeRead<R> {
    inner: R,
    recv: PqeReceiver,
    buf: Vec<u8>,
    pos: usize,
}

impl<R: Read> PqeRead<R> {
    #[must_use]
    pub fn new(inner: R, recv: PqeReceiver) -> Self {
        Self {
            inner,
            recv,
            buf: Vec::new(),
            pos: 0,
        }
    }
}

impl<R: Read> Read for PqeRead<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pos >= self.buf.len() {
            let sealed = read_len_prefixed(&mut self.inner)?;
            let plain = self
                .recv
                .open(&sealed)
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
            self.buf.clear();
            self.buf
                .extend_from_slice(&(plain.len() as u32).to_be_bytes());
            self.buf.extend_from_slice(&plain);
            self.pos = 0;
        }
        let available = &self.buf[self.pos..];
        let n = available.len().min(buf.len());
        buf[..n].copy_from_slice(&available[..n]);
        self.pos += n;
        Ok(n)
    }
}

/// Write half for a cloned socket.
pub struct PqeWrite<W> {
    inner: W,
    send: PqeSender,
    buf: Vec<u8>,
}

impl<W: Write> PqeWrite<W> {
    #[must_use]
    pub fn new(inner: W, send: PqeSender) -> Self {
        Self {
            inner,
            send,
            buf: Vec::new(),
        }
    }
}

impl<W: Write> Write for PqeWrite<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.buf.extend_from_slice(buf);
        loop {
            if self.buf.len() < 4 {
                break;
            }
            let len = u32::from_be_bytes(self.buf[..4].try_into().unwrap()) as usize;
            if len > MAX_RPC_FRAME {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "RPC frame is too large",
                ));
            }
            if self.buf.len() < 4 + len {
                break;
            }
            let payload = self.buf[4..4 + len].to_vec();
            self.buf.drain(..4 + len);
            let sealed = self
                .send
                .seal(&payload)
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
            write_len_prefixed(&mut self.inner, &sealed)?;
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

fn read_len_prefixed(input: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    input.read_exact(&mut len_buf)?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_RPC_FRAME + 12 + 16 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PQE frame length is invalid",
        ));
    }
    let mut body = vec![0u8; len];
    input.read_exact(&mut body)?;
    Ok(body)
}

fn write_len_prefixed(output: &mut impl Write, payload: &[u8]) -> io::Result<()> {
    let len = u32::try_from(payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "PQE frame is too large"))?;
    output.write_all(&len.to_be_bytes())?;
    output.write_all(payload)?;
    Ok(())
}

impl From<PqeError> for io::Error {
    fn from(err: PqeError) -> Self {
        io::Error::new(io::ErrorKind::InvalidData, err.to_string())
    }
}
