//! Hadoop 3.5.0 `NamenodeFsck` summary for the NameNode `/fsck` page.
//!
//! Counts come from the namespace and the block map. Open files are skipped,
//! matching the default `NamenodeFsck` options. A readable under-replicated
//! file stays `HEALTHY`. Missing or corrupt blocks make the result `CORRUPT`.

use crate::client::FileInfo;
use crate::process::NameNodeProcess;

const MIN_REPLICATION: u32 = 1;

struct Counts {
    dirs: u64,
    files: u64,
    symlinks: u64,
    size: u64,
    blocks: u64,
    min_replicated: u64,
    over_replicated: u64,
    under_replicated: u64,
    mis_replicated: u64,
    missing_blocks: u64,
    corrupt_blocks: u64,
    missing_replicas: u64,
    total_replicas: u64,
}

impl Counts {
    fn healthy(&self) -> bool {
        self.missing_blocks == 0 && self.corrupt_blocks == 0
    }

    fn average_replication(&self) -> f32 {
        if self.blocks == 0 {
            0.0
        } else {
            self.total_replicas as f32 / self.blocks as f32
        }
    }
}

pub(crate) fn report(nn: &mut NameNodeProcess, path: &str) -> String {
    let path = normalize(path);
    nn.absorb_published();
    let live = nn.stats().5;
    let racks = nn.rack_count().max(1);
    let defaults = nn.configured_defaults();
    if !nn.path_exists(&path).unwrap_or(false) {
        return format!("\n\nPath '{path}' does not exist");
    }
    let mut counts = Counts {
        dirs: 0,
        files: 0,
        symlinks: 0,
        size: 0,
        blocks: 0,
        min_replicated: 0,
        over_replicated: 0,
        under_replicated: 0,
        mis_replicated: 0,
        missing_blocks: 0,
        corrupt_blocks: 0,
        missing_replicas: 0,
        total_replicas: 0,
    };
    let mut notes = Vec::new();
    if let Err(err) = walk(nn, &path, &mut counts, &mut notes) {
        return format!(
            "FSCK started for path {path}\n\n{}\n\nFsck on path '{path}' FAILED\n",
            err
        );
    }
    let status = if counts.healthy() {
        "HEALTHY"
    } else {
        "CORRUPT"
    };
    let mut out = format!(
        "FSCK started for path {path}\n\nStatus: {status}\n Number of data-nodes:\t{live}\n Number of racks:\t\t{racks}\n Total dirs:\t\t\t{}\n Total symlinks:\t\t{}\n\nReplicated Blocks:\n Total size:\t{} B\n Total files:\t{}\n Total blocks (validated):\t{}\n Minimally replicated blocks:\t{}\n Over-replicated blocks:\t{}\n Under-replicated blocks:\t{}\n Mis-replicated blocks:\t\t{}\n Default replication factor:\t{}\n Average block replication:\t{}\n Missing blocks:\t\t{}\n Corrupt blocks:\t\t{}\n Missing replicas:\t\t{}\n",
        counts.dirs,
        counts.symlinks,
        counts.size,
        counts.files,
        counts.blocks,
        counts.min_replicated,
        counts.over_replicated,
        counts.under_replicated,
        counts.mis_replicated,
        defaults.replication,
        format_replication(counts.average_replication()),
        counts.missing_blocks,
        counts.corrupt_blocks,
        counts.missing_replicas,
    );
    if racks <= 1 {
        if live > 0 {
            out.push_str(
                " Mis-replicated placement: every registered DataNode is on one rack, so a single-rack policy is satisfied.\n",
            );
        } else {
            out.push_str(" Mis-replicated placement: rack topology has a single rack.\n");
        }
    }
    for note in notes {
        out.push_str(&note);
        out.push('\n');
    }
    out.push_str(&format!(
        "\nThe filesystem under path '{path}' is {status}\n"
    ));
    out
}

fn walk(
    nn: &NameNodeProcess,
    path: &str,
    counts: &mut Counts,
    notes: &mut Vec<String>,
) -> Result<(), String> {
    let info = nn
        .get_file_info(path)
        .map_err(|err| err.to_string())?
        .ok_or_else(|| format!("{path} disappeared during fsck"))?;
    match info.kind {
        "dir" => {
            counts.dirs += 1;
            let names = nn.list_names(path).map_err(|err| err.to_string())?;
            for name in names {
                let child = if path == "/" {
                    format!("/{name}")
                } else {
                    format!("{path}/{name}")
                };
                walk(nn, &child, counts, notes)?;
            }
        }
        "symlink" => counts.symlinks += 1,
        "file" => check_file(nn, path, &info, counts, notes)?,
        other => notes.push(format!("{path}: inode kind {other} is not checked")),
    }
    Ok(())
}

fn check_file(
    nn: &NameNodeProcess,
    path: &str,
    info: &FileInfo,
    counts: &mut Counts,
    notes: &mut Vec<String>,
) -> Result<(), String> {
    if info.under_construction {
        return Ok(());
    }
    counts.files += 1;
    counts.size = counts.size.saturating_add(info.len);
    let blocks = nn.file_blocks(path).map_err(|err| err.to_string())?;
    counts.blocks += blocks.len() as u64;
    let target = info.replication;
    for block in blocks {
        if !nn.block_complete_flag(block.id) {
            continue;
        }
        let census = nn.replica_census(block.id);
        let total = census.total() as u32;
        let live = census.live as u32;
        counts.total_replicas += u64::from(total);
        let corrupt = nn.block_corrupt(block.id);
        let missing = total == 0 && !corrupt;
        if total >= MIN_REPLICATION {
            counts.min_replicated += 1;
        }
        if live > target {
            counts.over_replicated += 1;
        }
        if corrupt {
            counts.corrupt_blocks += 1;
            notes.push(format!("{path}: CORRUPT block {}", block.id));
        }
        if missing {
            counts.missing_blocks += 1;
            notes.push(format!("{path}: MISSING block {}", block.id));
        }
        if total < target && !missing && !corrupt {
            counts.under_replicated += 1;
            counts.missing_replicas += u64::from(target - total);
            notes.push(format!(
                "{path}: Under replicated block {}. Target Replicas is {target} but found {live} live replica(s).",
                block.id
            ));
        }
    }
    Ok(())
}

fn normalize(path: &str) -> String {
    let trimmed = path.trim();
    if trimmed.is_empty() {
        return "/".to_string();
    }
    if trimmed != "/" {
        trimmed.trim_end_matches('/').to_string()
    } else {
        "/".to_string()
    }
}

fn format_replication(value: f32) -> String {
    if (value - value.round()).abs() < f32::EPSILON {
        format!("{:.1}", value)
    } else {
        format!("{value}")
    }
}

#[cfg(test)]
mod tests {
    use crate::process::NameNodeProcess;
    use hdfs_config::HdfsSettings;

    fn active() -> NameNodeProcess {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn
    }

    fn live_dn(nn: &mut NameNodeProcess, uuid: &str) {
        nn.register(uuid);
        nn.heartbeat(uuid, 1_000_000_000, 0, 1_000_000_000);
    }

    fn closed_file(
        nn: &mut NameNodeProcess,
        path: &str,
        replication: u32,
        holders: &[&str],
        bytes: u64,
    ) -> (u64, u64) {
        nn.create(path, "client", replication, 0o644, true, 134_217_728)
            .unwrap();
        let (block, _, _) = nn.add_block(path, "client", None).unwrap();
        for holder in holders {
            nn.received(holder, "s1", block.id, bytes, block.gen_stamp)
                .unwrap();
        }
        let (closed, _) = nn.complete(path, "client", Some(bytes)).unwrap();
        assert!(closed, "{path} did not close");
        (block.id, block.gen_stamp)
    }

    #[test]
    fn healthy_directory_reports_real_counts() {
        let mut nn = active();
        live_dn(&mut nn, "dn-a");
        nn.mkdirs("/data", 0o755).unwrap();
        closed_file(&mut nn, "/data/ok", 1, &["dn-a"], 10);
        let report = nn.fsck_report("/data");
        assert!(report.contains("Status: HEALTHY"), "{report}");
        assert!(report.contains("Total size:\t10 B"), "{report}");
        assert!(report.contains("Total dirs:\t\t\t1"), "{report}");
        assert!(report.contains("Total files:\t1"), "{report}");
        assert!(report.contains("Total blocks (validated):\t1"), "{report}");
        assert!(
            report.contains("Default replication factor:\t3"),
            "{report}"
        );
        assert!(
            report.contains("The filesystem under path '/data' is HEALTHY"),
            "{report}"
        );
        assert!(!report.contains("Total size:\t0 B"), "{report}");
    }

    #[test]
    fn under_replicated_readable_file_stays_healthy() {
        let mut nn = active();
        live_dn(&mut nn, "dn-a");
        nn.mkdirs("/data", 0o755).unwrap();
        closed_file(&mut nn, "/data/under", 3, &["dn-a"], 8);
        let report = nn.fsck_report("/data/under");
        assert!(report.contains("Status: HEALTHY"), "{report}");
        assert!(report.contains("Under-replicated blocks:\t1"), "{report}");
        assert!(report.contains("Missing replicas:\t\t2"), "{report}");
        assert!(report.contains("Missing blocks:\t\t0"), "{report}");
        assert!(
            report.contains("The filesystem under path '/data/under' is HEALTHY"),
            "{report}"
        );
    }

    #[test]
    fn corrupt_replica_makes_fsck_corrupt() {
        let mut nn = active();
        live_dn(&mut nn, "dn-a");
        nn.mkdirs("/data", 0o755).unwrap();
        let (block, stamp) = closed_file(&mut nn, "/data/bad", 1, &["dn-a"], 10);
        nn.received("dn-a", "s1", block, 9, stamp).unwrap();
        assert!(nn.block_corrupt(block));
        let report = nn.fsck_report("/data/bad");
        assert!(report.contains("Status: CORRUPT"), "{report}");
        assert!(report.contains("Corrupt blocks:\t\t1"), "{report}");
        assert!(
            report.contains("The filesystem under path '/data/bad' is CORRUPT"),
            "{report}"
        );
    }

    #[test]
    fn missing_block_with_zero_readable_copies_is_corrupt() {
        let mut nn = active();
        live_dn(&mut nn, "dn-a");
        nn.mkdirs("/data", 0o755).unwrap();
        let (block, stamp) = closed_file(&mut nn, "/data/gone", 1, &["dn-a"], 10);
        nn.deleted("dn-a", "s1", block, 10, stamp).unwrap();
        let report = nn.fsck_report("/data/gone");
        assert!(report.contains("Status: CORRUPT"), "{report}");
        assert!(report.contains("Missing blocks:\t\t1"), "{report}");
        assert!(
            report.contains("The filesystem under path '/data/gone' is CORRUPT"),
            "{report}"
        );
    }

    #[test]
    fn nonexistent_path_is_not_healthy() {
        let mut nn = active();
        let report = nn.fsck_report("/no/such");
        assert!(
            report.contains("Path '/no/such' does not exist"),
            "{report}"
        );
        assert!(!report.contains("HEALTHY"), "{report}");
    }

    #[test]
    fn configured_default_replication_is_reported() {
        let mut nn = active();
        let settings = HdfsSettings {
            dfs_replication: 2,
            ..HdfsSettings::default()
        };
        nn.apply_settings(&settings);
        nn.mkdirs("/empty", 0o755).unwrap();
        let report = nn.fsck_report("/empty");
        assert!(
            report.contains("Default replication factor:\t2"),
            "{report}"
        );
        assert!(report.contains("Status: HEALTHY"), "{report}");
    }
}
