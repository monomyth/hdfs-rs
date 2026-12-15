//! Embedded `Quorum::start_segment` on a directory shared with the differential
//! harness. Java's `startLogSegment` is the other side.
use std::env;
use std::fs;
use std::path::PathBuf;

use hdfs_journalnode::{encode_marker, Epoch, JournalFormat, Quorum, SegmentMarker};

fn main() {
    let edits = PathBuf::from(env::args().nth(1).expect("edits dir"));
    let format = JournalFormat::hadoop_3_5(11, "CID-diff");
    padded(&edits, &format);
    short(&edits, &format);
}

fn padded(edits: &PathBuf, format: &JournalFormat) {
    let quorum = Quorum::open(std::slice::from_ref(edits), "pad", format).unwrap();
    // The directory was promised by the RPC daemon. A new process is not
    // admitted until `newEpoch` runs here, the same fence `Quorum::journal` uses.
    quorum.new_epoch(Epoch::new(2), "pad").unwrap();
    let result = quorum.start_segment(Epoch::new(2), 1);
    let paxos = edits.join("pad").join("current").join("paxos").join("1");
    let (exit, detail) = match &result {
        Ok(()) => ("ok", String::new()),
        Err(err) => ("err", err.to_string()),
    };
    println!(
        "rust padded paxos={} exit={} detail={detail}",
        if paxos.is_file() { "present" } else { "absent" },
        exit
    );
}

fn short(edits: &PathBuf, format: &JournalFormat) {
    let quorum = Quorum::open(std::slice::from_ref(edits), "short", format).unwrap();
    quorum.new_epoch(Epoch::new(2), "short").unwrap();
    let result = quorum.start_segment(Epoch::new(2), 1);
    let file = edits
        .join("short")
        .join("current")
        .join("edits_inprogress_1");
    let after = fs::read(&file).unwrap_or_default();
    let kept = after
        .windows(17)
        .any(|window| window == encode_marker(SegmentMarker::Start, 2).as_slice());
    println!(
        "rust short exit={} tx2={}",
        if result.is_ok() { "ok" } else { "err" },
        if kept { "present" } else { "absent" }
    );
}
