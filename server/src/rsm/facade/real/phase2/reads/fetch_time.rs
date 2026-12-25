//! A fetch whose time is over before it has read all that it may answer, as on a
//! slow disk. The time is none here: each call is over with the first record it
//! has read.

use std::time::Duration;

use super::*;
use crate::rsm::facade::{Deadline, PushReq, RecordFetch, RecordsFetched, Rsm, RsmBuildCtx};

const TENANT: &str = crate::config::DEFAULT_TENANT;
const PARTITIONS: [&str; 2] = ["p0", "p1"];
const PUSHES: u64 = 3;
/// The messages of one push, which are one record of the log.
const EACH: u64 = 2;

fn ctx() -> ReqCtx {
    ReqCtx::new(TENANT, Deadline::after(Duration::from_secs(20)))
}

/// Read each partition from its offset in `from`, in this order, for no longer
/// than `time`.
async fn read(f: &RaftFacade, from: &[(&str, u64)], time: Option<Duration>) -> Vec<RecordsFetched> {
    let ask = |(partition, offset): &(&str, u64)| RecordFetch {
        queue: "orders".into(),
        partition: partition.to_string(),
        offset: *offset,
        max_bytes: 1 << 20,
    };
    let asks: Vec<RecordFetch> = from.iter().map(ask).collect();
    let room = FetchRoom {
        time,
        ..FetchRoom::IN_PROCESS
    };
    let read = f.fetch_wait(&ctx(), &asks, 0, 0, false, room).await;
    read.expect("a fetch").entries
}

fn offsets(e: &RecordsFetched) -> Vec<u64> {
    e.records.iter().map(|r| r.offset).collect()
}

/// It answers what it has read. A partition it did not come to says how far it
/// goes, and a client that goes on from what it got, as a Kafka consumer does,
/// gets every message once. Until 2026-12-25 the call read on for as long as it
/// took, and a client that had given up by then got nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_whose_time_is_over_answers_what_it_has_read() {
    std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
    let dir = std::env::temp_dir().join(format!("queen-fetch-time-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let f = RaftFacade::open(&RsmBuildCtx {
        data_dir: dir.display().to_string(),
        notifier: crate::notify::Notifier::new(false),
        disk_high_pct: 99.0,
        disk_low_pct: 98.0,
    })
    .expect("open");
    for _ in 0..PUSHES {
        for partition in PARTITIONS {
            let one = json!({"queue": "orders", "partition": partition, "payload": {}});
            let items = vec![one; EACH as usize];
            let raw = json!({ "items": items }).to_string().into_bytes();
            let out = f.push(ctx(), PushReq { raw }).await.expect("a push");
            assert!(out.body.contains("queued"), "{}", out.body);
        }
    }
    let all: Vec<u64> = (0..PUSHES * EACH).collect();
    let start = PARTITIONS.map(|p| (p, 0));

    let whole = read(&f, &start, None).await;
    assert!(whole.iter().all(|e| offsets(e) == all), "{whole:?}");

    let mut next = start.to_vec();
    let mut got = HashMap::<&str, Vec<u64>>::new();
    for call in 1..=PUSHES * 2 {
        let read = read(&f, &next, Some(Duration::ZERO)).await;
        assert!(read.iter().all(|e| e.error.is_none()), "{read:?}");
        let ends: Vec<u64> = read.iter().map(|e| e.high_watermark).collect();
        assert_eq!(ends, [PUSHES * EACH; 2], "how far each partition goes");
        let sizes: Vec<usize> = read.iter().map(|e| e.records.len()).collect();
        assert_eq!(sizes, [EACH as usize, 0], "call {call}: one record, whole");
        let (partition, from) = next.remove(0);
        got.entry(partition).or_default().extend(offsets(&read[0]));
        // A consumer asks last for the partition that it just got.
        next.push((partition, from + EACH));
    }
    assert!(PARTITIONS.iter().all(|p| got[p] == all), "{got:?}");

    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Who asks from outside can give up, and has a time. The S3 sink of this
/// process cannot, and has none.
#[test]
fn a_clients_fetch_has_a_time() {
    let of_clients = [
        FetchRoom::route(),
        FetchRoom::kafka(0),
        FetchRoom::kafka(500),
    ];
    let times = of_clients.map(|room| room.time);
    assert_eq!(times, [Some(Duration::from_millis(500)); 3]);
    assert_eq!(FetchRoom::IN_PROCESS.time, None);
}
