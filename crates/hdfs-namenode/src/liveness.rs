//! Standby DataNode liveness and stale-storage clearing.
//!
//! Hadoop 3.5.0 `DatanodeManager.getNumLiveDataNodes` counts a node live
//! when `isDatanodeDead` is false: the last heartbeat is inside the expire
//! interval. `HeartbeatManager` runs from `startCommonServices`, so a
//! standby expires silent nodes as well. Storages marked stale at
//! `startActiveServices` stay stale until a heartbeat and then a full
//! block report (`DatanodeStorageInfo.receivedBlockReport`).

use crate::process::NameNodeProcess;

/// Twenty seeds. Each seed heartbeats two DataNodes on a standby, stops
/// one, checks the live count, promotes, and clears stale storages with a
/// heartbeat and a full block report.
#[must_use]
pub fn liveness_walk() -> String {
    let mut lines = Vec::new();
    let mut step = 0usize;
    let mut coverage = std::collections::BTreeMap::<&str, u32>::new();
    for seed in 1u32..=20 {
        let mut nn = NameNodeProcess::new();
        nn.set_heartbeat_timing(50, 0);
        let live = format!("dn-live-{seed}");
        let quiet = format!("dn-quiet-{seed}");
        let live_store = format!("DS-live-{seed}");
        let quiet_store = format!("DS-quiet-{seed}");

        report(&mut nn, &live, &live_store);
        report(&mut nn, &quiet, &quiet_store);
        bump(&mut coverage, "standby-report");
        push(
            &mut lines,
            &mut step,
            seed,
            "standby-report",
            &nn.stats().5.to_string(),
        );

        nn.advance_ms(200);
        nn.heartbeat(&live, 1_000, 0, 1_000);
        nn.note_storages(&live, std::slice::from_ref(&live_store));
        nn.heartbeat_tick();
        let live_count = nn.stats().5;
        assert_eq!(
            live_count, 1,
            "standby live count stayed {live_count} after {quiet} stopped"
        );
        bump(&mut coverage, "standby-dead");
        push(
            &mut lines,
            &mut step,
            seed,
            "standby-dead",
            &live_count.to_string(),
        );

        nn.prepare_active_services(false)
            .expect("prepare active services");
        nn.become_active_logged().expect("become active");
        let stale = nn.stale_storages();
        assert!(
            stale >= 1,
            "promotion left no stale storage for seed {seed}"
        );
        bump(&mut coverage, "stale-marked");
        push(
            &mut lines,
            &mut step,
            seed,
            "stale-marked",
            &stale.to_string(),
        );

        nn.heartbeat(&live, 1_000, 0, 1_000);
        nn.note_storages(&live, std::slice::from_ref(&live_store));
        nn.full_report(&live, &live_store, &[])
            .expect("full report");
        nn.noted_block_report(&live, &live_store);
        let cleared = nn.stale_storages();
        assert_eq!(
            cleared, 0,
            "stale storages remained after heartbeat and report: {cleared}"
        );
        bump(&mut coverage, "stale-cleared");
        push(
            &mut lines,
            &mut step,
            seed,
            "stale-cleared",
            &cleared.to_string(),
        );

        let dead_stale = nn.stale_storages();
        assert_eq!(dead_stale, 0, "dead storage counted as stale");
        bump(&mut coverage, "dead-stale");
        push(
            &mut lines,
            &mut step,
            seed,
            "dead-stale",
            &dead_stale.to_string(),
        );
    }
    for (name, count) in coverage {
        lines.push(format!("live coverage {name}={count}"));
    }
    lines.push(format!("live steps={step}"));
    lines.join("\n")
}

fn report(nn: &mut NameNodeProcess, uuid: &str, storage: &str) {
    nn.register(uuid);
    nn.heartbeat(uuid, 1_000, 0, 1_000);
    nn.note_storages(uuid, &[storage.to_string()]);
    nn.full_report(uuid, storage, &[]).expect("standby report");
    nn.noted_block_report(uuid, storage);
}

fn push(lines: &mut Vec<String>, step: &mut usize, seed: u32, kind: &str, detail: &str) {
    *step += 1;
    lines.push(format!("LIVE {seed} {step} {kind} {detail}"));
}

fn bump(coverage: &mut std::collections::BTreeMap<&str, u32>, name: &'static str) {
    *coverage.entry(name).or_insert(0) += 1;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blockmap::BlockManager;

    #[test]
    fn standby_live_count_drops_when_heartbeats_stop() {
        let mut nn = NameNodeProcess::new();
        nn.set_heartbeat_timing(50, 0);
        report(&mut nn, "dn-a", "DS-a");
        report(&mut nn, "dn-b", "DS-b");
        assert_eq!(nn.stats().5, 2);
        nn.advance_ms(200);
        nn.heartbeat("dn-a", 1_000, 0, 1_000);
        nn.note_storages("dn-a", &["DS-a".into()]);
        assert_eq!(
            nn.stats().5,
            1,
            "standby still counted a DataNode whose heartbeat expired"
        );
    }

    #[test]
    fn standby_reports_then_promotion_clears_stale_after_heartbeat_and_report() {
        let mut nn = NameNodeProcess::new();
        report(&mut nn, "dn-a", "DS-a");
        nn.prepare_active_services(false).unwrap();
        nn.become_active_logged().unwrap();
        assert_eq!(nn.stale_storages(), 1);
        nn.heartbeat("dn-a", 1_000, 0, 1_000);
        nn.note_storages("dn-a", &["DS-a".into()]);
        assert_eq!(
            nn.stale_storages(),
            1,
            "heartbeat alone must not clear stale"
        );
        nn.full_report("dn-a", "DS-a", &[]).unwrap();
        nn.noted_block_report("dn-a", "DS-a");
        assert_eq!(nn.stale_storages(), 0);
    }

    #[test]
    fn dead_node_stale_storage_is_not_counted() {
        let mut blocks = BlockManager::new(1).with_heartbeat(50, 0);
        blocks.register_datanode("dn-a");
        blocks.remember_storages("dn-a", &["DS-a".into()]);
        blocks.mark_all_storages_stale();
        assert_eq!(blocks.stale_storage_count(), 1);
        blocks.advance_ms(200);
        blocks.expire_dead();
        assert_eq!(blocks.node_alive("dn-a"), Some(false));
        assert_eq!(
            blocks.stale_storage_count(),
            0,
            "kill_node left a dead storage in NumStaleStorages"
        );
    }

    #[test]
    fn liveness_walk_meets_the_floors() {
        let trace = liveness_walk();
        println!("{trace}");
        let steps: usize = trace
            .lines()
            .find_map(|line| line.strip_prefix("live steps="))
            .unwrap()
            .parse()
            .unwrap();
        assert!(steps >= 100, "live steps {steps}");
        for name in [
            "standby-report",
            "standby-dead",
            "stale-marked",
            "stale-cleared",
            "dead-stale",
        ] {
            let count: u32 = trace
                .lines()
                .find_map(|line| line.strip_prefix(&format!("live coverage {name}=")))
                .unwrap()
                .parse()
                .unwrap();
            assert!(count >= 20, "live coverage {name} {count}");
        }
    }
}
