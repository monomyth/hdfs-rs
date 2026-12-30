use std::io::{self, BufReader, Read, Write};

use crate::channel::{PqeChannel, PqeReceiver, PqeSender, NONCE_LEN, TAG_LEN};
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
    read_end: usize,
    write_buf: Vec<u8>,
    write_pos: usize,
    seal_buf: Vec<u8>,
}

impl<S> PqeStream<S> {
    #[must_use]
    pub fn new(inner: S, channel: PqeChannel) -> Self {
        Self {
            inner,
            channel,
            read_buf: Vec::new(),
            read_pos: 0,
            read_end: 0,
            write_buf: Vec::new(),
            write_pos: 0,
            seal_buf: Vec::new(),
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
        if self.read_pos >= self.read_end {
            self.fill_read()?;
        }
        let available = &self.read_buf[self.read_pos..self.read_end];
        let n = available.len().min(buf.len());
        buf[..n].copy_from_slice(&available[..n]);
        self.read_pos += n;
        Ok(n)
    }
}

impl<S: Read + Write> Write for PqeStream<S> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        // Fast path: empty write buffer and input starts with one or more complete frames.
        if self.write_pos == self.write_buf.len() {
            let mut offset = 0usize;
            while buf.len() - offset >= 4 {
                let len = u32::from_be_bytes(buf[offset..offset + 4].try_into().unwrap()) as usize;
                if len > MAX_RPC_FRAME {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "RPC frame is too large",
                    ));
                }
                if buf.len() - offset < 4 + len {
                    break;
                }
                self.channel
                    .seal_len_prefixed_into(&buf[offset + 4..offset + 4 + len], &mut self.seal_buf)
                    .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
                self.inner.write_all(&self.seal_buf)?;
                offset += 4 + len;
            }
            if offset < buf.len() {
                self.write_buf.clear();
                self.write_pos = 0;
                self.write_buf.extend_from_slice(&buf[offset..]);
            }
            return Ok(buf.len());
        }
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
        read_len_prefixed_into(&mut self.inner, &mut self.read_buf)?;
        let plain_len = self
            .channel
            .open_in_place(&mut self.read_buf)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
        let prefix_start = NONCE_LEN - 4;
        self.read_buf[prefix_start..NONCE_LEN].copy_from_slice(&(plain_len as u32).to_be_bytes());
        self.read_pos = prefix_start;
        self.read_end = NONCE_LEN + plain_len;
        Ok(())
    }

    fn flush_frames(&mut self) -> io::Result<()> {
        loop {
            let pending = self.write_buf.len() - self.write_pos;
            if pending < 4 {
                break;
            }
            let len = u32::from_be_bytes(
                self.write_buf[self.write_pos..self.write_pos + 4]
                    .try_into()
                    .unwrap(),
            ) as usize;
            if len > MAX_RPC_FRAME {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "RPC frame is too large",
                ));
            }
            if pending < 4 + len {
                break;
            }
            let payload_start = self.write_pos + 4;
            let payload_end = payload_start + len;
            self.channel
                .seal_len_prefixed_into(
                    &self.write_buf[payload_start..payload_end],
                    &mut self.seal_buf,
                )
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
            self.inner.write_all(&self.seal_buf)?;
            self.write_pos = payload_end;
        }
        if self.write_pos == self.write_buf.len() {
            self.write_buf.clear();
            self.write_pos = 0;
        } else if self.write_pos > 4096 {
            self.write_buf.drain(..self.write_pos);
            self.write_pos = 0;
        }
        Ok(())
    }
}

/// Read half for a cloned socket.
pub struct PqeRead<R> {
    inner: BufReader<R>,
    recv: PqeReceiver,
    buf: Vec<u8>,
    pos: usize,
    end: usize,
}

impl<R: Read> PqeRead<R> {
    #[must_use]
    pub fn new(inner: R, recv: PqeReceiver) -> Self {
        Self {
            inner: BufReader::new(inner),
            recv,
            buf: Vec::new(),
            pos: 0,
            end: 0,
        }
    }
}

impl<R: Read> Read for PqeRead<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pos >= self.end {
            read_len_prefixed_into(&mut self.inner, &mut self.buf)?;
            let plain_len = self
                .recv
                .open_in_place(&mut self.buf)
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
            let prefix_start = NONCE_LEN - 4;
            self.buf[prefix_start..NONCE_LEN].copy_from_slice(&(plain_len as u32).to_be_bytes());
            self.pos = prefix_start;
            self.end = NONCE_LEN + plain_len;
        }
        let available = &self.buf[self.pos..self.end];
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
    pos: usize,
    seal_buf: Vec<u8>,
}

impl<W: Write> PqeWrite<W> {
    #[must_use]
    pub fn new(inner: W, send: PqeSender) -> Self {
        Self {
            inner,
            send,
            buf: Vec::new(),
            pos: 0,
            seal_buf: Vec::new(),
        }
    }
}

impl<W: Write> Write for PqeWrite<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.pos == self.buf.len() {
            let mut offset = 0usize;
            while buf.len() - offset >= 4 {
                let len = u32::from_be_bytes(buf[offset..offset + 4].try_into().unwrap()) as usize;
                if len > MAX_RPC_FRAME {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "RPC frame is too large",
                    ));
                }
                if buf.len() - offset < 4 + len {
                    break;
                }
                self.send
                    .seal_len_prefixed_into(&buf[offset + 4..offset + 4 + len], &mut self.seal_buf)
                    .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
                self.inner.write_all(&self.seal_buf)?;
                offset += 4 + len;
            }
            if offset < buf.len() {
                self.buf.clear();
                self.pos = 0;
                self.buf.extend_from_slice(&buf[offset..]);
            }
            return Ok(buf.len());
        }
        self.buf.extend_from_slice(buf);
        loop {
            let pending = self.buf.len() - self.pos;
            if pending < 4 {
                break;
            }
            let len =
                u32::from_be_bytes(self.buf[self.pos..self.pos + 4].try_into().unwrap()) as usize;
            if len > MAX_RPC_FRAME {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "RPC frame is too large",
                ));
            }
            if pending < 4 + len {
                break;
            }
            let payload_start = self.pos + 4;
            let payload_end = payload_start + len;
            self.send
                .seal_len_prefixed_into(&self.buf[payload_start..payload_end], &mut self.seal_buf)
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
            self.inner.write_all(&self.seal_buf)?;
            self.pos = payload_end;
        }
        if self.pos == self.buf.len() {
            self.buf.clear();
            self.pos = 0;
        } else if self.pos > 4096 {
            self.buf.drain(..self.pos);
            self.pos = 0;
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

fn read_len_prefixed_into(input: &mut impl Read, out: &mut Vec<u8>) -> io::Result<()> {
    let mut len_buf = [0u8; 4];
    input.read_exact(&mut len_buf)?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_RPC_FRAME + NONCE_LEN + TAG_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PQE frame length is invalid",
        ));
    }
    out.resize(len, 0);
    input.read_exact(out)?;
    Ok(())
}

impl From<PqeError> for io::Error {
    fn from(err: PqeError) -> Self {
        io::Error::new(io::ErrorKind::InvalidData, err.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::SessionKeys;
    use crate::policy::PqeCipher;
    use std::net::{TcpListener, TcpStream};
    use std::thread;

    #[test]
    fn pqe_stream_handles_fragmented_and_batched_frames() {
        for cipher in [PqeCipher::Aes256Gcm, PqeCipher::ChaCha20Poly1305] {
            let keys = SessionKeys {
                client_to_server: [11u8; 32],
                server_to_client: [22u8; 32],
            };
            let cch = PqeChannel::new(cipher, keys.clone(), true).unwrap();
            let sch = PqeChannel::new(cipher, keys, false).unwrap();

            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let server = thread::spawn(move || {
                let (s, _) = listener.accept().unwrap();
                let (send, recv) = sch.split();
                let mut r = PqeRead::new(s.try_clone().unwrap(), recv);
                let mut w = PqeWrite::new(s, send);
                for expected in [
                    b"alpha".as_slice(),
                    b"beta-second-frame".as_slice(),
                    b"gamma".as_slice(),
                ] {
                    let mut len_buf = [0u8; 4];
                    r.read_exact(&mut len_buf).unwrap();
                    let len = u32::from_be_bytes(len_buf) as usize;
                    let mut body = vec![0u8; len];
                    r.read_exact(&mut body).unwrap();
                    assert_eq!(body, expected);
                    // Reply in two separate writes to exercise buffered framing path.
                    w.write_all(&len_buf).unwrap();
                    w.write_all(&body).unwrap();
                    w.flush().unwrap();
                }
            });

            let c = TcpStream::connect(addr).unwrap();
            let mut s = PqeStream::new(c, cch);

            // Frame 1: fragmented across 2-byte chunks
            let mut f1 = Vec::new();
            f1.extend_from_slice(&(5u32).to_be_bytes());
            f1.extend_from_slice(b"alpha");
            for chunk in f1.chunks(2) {
                s.write_all(chunk).unwrap();
            }
            s.flush().unwrap();

            // Frames 2 and 3: batched in a single write call
            let mut f23 = Vec::new();
            f23.extend_from_slice(&(17u32).to_be_bytes());
            f23.extend_from_slice(b"beta-second-frame");
            f23.extend_from_slice(&(5u32).to_be_bytes());
            f23.extend_from_slice(b"gamma");
            s.write_all(&f23).unwrap();
            s.flush().unwrap();

            for expected in [
                b"alpha".as_slice(),
                b"beta-second-frame".as_slice(),
                b"gamma".as_slice(),
            ] {
                let mut len_buf = [0u8; 4];
                s.read_exact(&mut len_buf).unwrap();
                let len = u32::from_be_bytes(len_buf) as usize;
                let mut body = vec![0u8; len];
                s.read_exact(&mut body).unwrap();
                assert_eq!(body, expected);
            }
            server.join().unwrap();
        }
    }
}
