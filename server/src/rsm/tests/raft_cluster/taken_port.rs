//! A raft port that another process still has when the node starts.

use super::*;
use crate::rsm::tests::ports::free_port_runs;

/// The last process still has the raft port for a moment: the node waits for
/// it, then opens and leads. Until 2026-12-23 the open failed at once and the
/// broker exited on it. Both ports a group binds: the node's base port (group
/// 0's) and a group's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_opens_once_its_raft_port_is_free() {
    let _one = serial().await;
    tokio::task::block_in_place(|| {
        for group in [0, 1] {
            let dir = scratch("taken-port");
            let ports = free_port_runs(1, 2);
            let cluster = cluster_config(&ports, 1)
                .for_group(group)
                .expect("the group's addresses");
            let last = std::net::TcpListener::bind(&cluster.listen).expect("the last process's");
            let opening = {
                let dir = dir.clone();
                std::thread::spawn(move || open_node_in(&dir, 1, cluster, test_opts()))
            };
            // The port comes right after the store. An open that does not wait
            // has failed long before this lets the port go.
            let end = Instant::now() + Duration::from_secs(60);
            while !dir.join("store").exists() {
                assert!(Instant::now() < end, "group {group}: no store within 60 s");
                std::thread::sleep(Duration::from_millis(10));
            }
            std::thread::sleep(Duration::from_secs(1));
            assert!(
                !opening.is_finished(),
                "group {group} did not wait for its raft port"
            );
            drop(last);
            let mut nodes = vec![Some(opening.join().expect("the group opens"))];
            assert_eq!(leader_of(&nodes), 0);
            let _ = close(nodes.remove(0).expect("the node"));
            let _ = std::fs::remove_dir_all(dir);
        }
    });
}
