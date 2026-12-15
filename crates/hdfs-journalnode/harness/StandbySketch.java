/**
 * The runnable check is crates/hdfs-namenode/harness/run-standby-compare.sh.
 * This class is not compiled.
 *
 * <p>PR 13 NameNode standby, compared with a Java standby on the same
 * QJournalProtocol journal:
 *
 * <ol>
 * <li>Point both standbys at one Rust or Java JournalNode quorum that already
 * has a formatted namespace and a finalized segment.
 * <li>Tail from txid 1. Compare each applied op's txid and opcode. Stop at the
 * first mismatch.
 * <li>Write one more finalized segment on the journal. Both standbys tail it.
 * Compare the new highest applied txid.
 * <li>Checkpoint. Compare the image's layout version, namespace id, cluster id,
 * and last applied txid. Do not compare fsimage bytes until the image writer
 * matches Java's section order.
 * <li>Do not format, fail over, or install either standby. Read the journal
 * and write the checkpoint only under a temp directory.
 * </ol>
 */
final class StandbySketch {
    private StandbySketch() {}
}
