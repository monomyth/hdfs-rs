//! Microbenchmarks for the packet codec and checksums.
//!
//! These run on the build machine (`cargo bench -p hdfs-datanode`). They do
//! not talk to the cluster. A cross `cargo check --benches` for armv7 only
//! typechecks them.

use std::hint::black_box;
use std::io::{self, Write};

use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use hdfs_datanode::{ChecksumKind, PacketReader, PacketWriter};

fn checksums(c: &mut Criterion) {
    let data = vec![0x5au8; 64 * 1024];
    let mut group = c.benchmark_group("checksum");
    group.throughput(Throughput::Bytes(data.len() as u64));
    group.bench_function("crc32c-64kib", |b| {
        b.iter(|| {
            hdfs_datanode::checksum_bytes(ChecksumKind::Crc32c, 512, black_box(&data));
        });
    });
    group.finish();
}

fn packets(c: &mut Criterion) {
    let data = vec![0x5au8; 1024 * 1024];
    let mut group = c.benchmark_group("packet");
    group.throughput(Throughput::Bytes(data.len() as u64));
    group.bench_function("write-1mib-64kib-packets", |b| {
        b.iter(|| {
            let mut writer =
                PacketWriter::with_packet_size(Drain, ChecksumKind::Crc32c, 512, 64 * 1024)
                    .unwrap();
            writer
                .write_from(&mut io::Cursor::new(black_box(data.as_slice())))
                .unwrap();
            writer.finish(false).unwrap();
        });
    });
    group.bench_function("roundtrip-1mib", |b| {
        b.iter(|| {
            let buf = {
                let mut buf = Vec::new();
                {
                    let mut writer = PacketWriter::with_packet_size(
                        &mut buf,
                        ChecksumKind::Crc32c,
                        512,
                        64 * 1024,
                    )
                    .unwrap();
                    writer
                        .write_from(&mut io::Cursor::new(black_box(data.as_slice())))
                        .unwrap();
                    writer.finish(false).unwrap();
                }
                buf
            };
            let mut reader =
                PacketReader::new(io::Cursor::new(buf), ChecksumKind::Crc32c, 512).unwrap();
            let mut out = Vec::new();
            while let Some(packet) = reader.read_packet().unwrap() {
                out.extend_from_slice(packet.data());
            }
            black_box(out.len());
        });
    });
    group.finish();
}

struct Drain;

impl Write for Drain {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

criterion_group!(codec, checksums, packets);
criterion_main!(codec);
