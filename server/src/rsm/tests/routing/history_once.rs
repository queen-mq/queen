//! A reading queue reads the history of a source once: when a configure that
//! says `start: "all"` adds the source (GH#167).
//!
//! `mode: replace` builds a queue's configuration from nothing, and until
//! 2026-12-30 the place of the reading went with the old one. With
//! `start: "all"` each replacement read the whole history again; without, during
//! a reading, it was refused for ever, as a lost leader lease. A merge did the
//! first half when the list of sources changed in any way.
//!
//! The sources here have no dedup window, and neither has a queue that reads
//! them: a message read twice is in the queue twice.

use super::*;
use crate::rsm::effect::{Effect, QueueConfig, RouteCfg, SourceRule};
use crate::rsm::store::TypedReads;

const TENANT: &str = crate::config::DEFAULT_TENANT;
const MODES: [&str; 2] = ["merge", "replace"];

async fn source(facade: &RaftFacade, queue: &str, ids: std::ops::Range<u32>) {
    let body = json!({"queue": queue, "options": {"dedupWindowSeconds": 0}});
    let (status, out) = configure(facade, body).await;
    assert_eq!(status, 200, "{out}");
    say(facade, queue, ids).await;
}

/// A source with the usual dedup window, for the tests where two calls read a
/// history at the same time: each links it, and the window keeps one of the two.
async fn source_with_window(facade: &RaftFacade, queue: &str, ids: std::ops::Range<u32>) {
    let (status, out) = configure(facade, json!({"queue": queue})).await;
    assert_eq!(status, 200, "{out}");
    say(facade, queue, ids).await;
}

/// Messages `<queue>-<n>` into the one partition of `queue`.
pub(super) async fn say(facade: &RaftFacade, queue: &str, ids: std::ops::Range<u32>) {
    let items: Vec<Value> = ids
        .map(|n| {
            json!({"queue": queue, "partition": "p0", "transactionId": format!("{queue}-{n}"),
                   "payload": {}})
        })
        .collect();
    let out = push(facade, Value::Array(items)).await;
    for one in out.as_array().expect("one answer an item") {
        assert_eq!(one["status"], "queued", "{out}");
    }
}

/// Configure `queue` with `options`, which must be taken, and end any reading
/// at once.
async fn set(facade: &RaftFacade, mode: &str, queue: &str, options: Value) {
    let body = json!({"queue": queue, "mode": mode, "options": options});
    let (status, out) = configure(facade, body).await;
    assert_eq!(status, 200, "{mode} {queue}: {out}");
    assert_eq!(out["catchingUp"], false, "{mode} {queue}: {out}");
}

/// The ids of what `queue` holds, popped and acked, sorted.
async fn holds(facade: &RaftFacade, queue: &str) -> Vec<String> {
    let mut ids: Vec<String> = drain(facade, queue)
        .await
        .iter()
        .map(|m| m["transactionId"].as_str().expect("an id").to_string())
        .collect();
    ids.sort();
    ids
}

fn pid(facade: &RaftFacade, queue: &str) -> u64 {
    facade
        .with_store_for_test(|r| r.pid_of(TENANT, queue, "p0"))
        .expect("the partition")
}

pub(super) async fn config(facade: &RaftFacade, queue: &str) -> QueueConfig {
    facade
        .queue_config_of(TENANT, queue)
        .await
        .expect("a read")
        .expect("the queue")
}

fn rule(source: &str) -> SourceRule {
    SourceRule {
        queue: source.to_string(),
        where_json: condition(""),
    }
}

/// `text`, a `where`, as a queue's row keeps it.
fn condition(text: &str) -> String {
    use crate::rsm::route::cond;
    let conds = match text {
        "" => Vec::new(),
        _ => cond::parse_value(&json!(text), &cond::Rules::route()).expect("a where"),
    };
    cond::to_json(&conds).to_string()
}

fn reading(like: &QueueConfig, source: &str) -> QueueConfig {
    let mut cfg = like.clone();
    cfg.route = Some(Box::new(RouteCfg {
        sources: vec![rule(source)],
        catching_up: true,
        ..Default::default()
    }));
    cfg
}

/// `queue` as a reading that ran out of its ten seconds leaves it: it reads
/// `source`, has got to message `to`, and has more to read.
pub(super) async fn half_read(facade: &RaftFacade, source: &str, queue: &str, to: u64) {
    let upsert = |cfg: QueueConfig| {
        vec![Effect::QueueUpsert {
            tenant: TENANT.to_string(),
            queue: queue.to_string(),
            cfg,
        }]
    };
    let made = reading(&config(facade, source).await, source);
    let sent = facade.submit_effects_for_test(&ctx(), upsert(made)).await;
    sent.expect("a queue that reads");
    let mut cfg = config(facade, queue).await;
    cfg.route_mut().marks = vec![(pid(facade, source), to)];
    let sent = facade.submit_effects_for_test(&ctx(), upsert(cfg)).await;
    sent.expect("where it got to");
    let is = config(facade, queue).await;
    let route = is.route().expect("a reader");
    assert!(route.catching_up && route.marks.len() == 1, "{route:?}");
}

/// The case of the issue: the same replacement, sent again.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_replacement_reads_no_history_twice() {
    let (facade, _dir) = open("once-replace").await;
    source(&facade, "src", 0..3).await;
    for mode in MODES {
        let rd = format!("rd-{mode}");
        let options = json!({"from": "src", "start": "all"});
        set(&facade, mode, &rd, options.clone()).await;
        assert_eq!(
            holds(&facade, &rd).await,
            ["src-0", "src-1", "src-2"],
            "{mode}: the first configure reads the history"
        );
        for _ in 0..2 {
            set(&facade, mode, &rd, options.clone()).await;
            assert!(
                holds(&facade, &rd).await.is_empty(),
                "{mode}: the same configure reads the history again"
            );
        }
    }
    say(&facade, "src", 3..4).await;
    for mode in MODES {
        let rd = format!("rd-{mode}");
        assert_eq!(holds(&facade, &rd).await, ["src-3"], "{mode}: a live one");
    }
}

/// A replacement during a reading goes on from where it is, whether it asks for
/// the history again or not, and takes live messages after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_replacement_goes_on_with_an_unfinished_reading() {
    let (facade, _dir) = open("once-unfinished").await;
    source(&facade, "src", 0..3).await;
    let mut queues = Vec::new();
    for mode in MODES {
        for options in [
            json!({"from": "src"}),
            json!({"from": "src", "start": "now"}),
            json!({"from": "src", "start": "all"}),
        ] {
            let rd = format!("rd-{}", queues.len());
            half_read(&facade, "src", &rd, 2).await;
            set(&facade, mode, &rd, options.clone()).await;
            assert_eq!(
                holds(&facade, &rd).await,
                ["src-2"],
                "{mode} {options}: only what was left"
            );
            queues.push(rd);
        }
    }
    say(&facade, "src", 3..4).await;
    for rd in queues {
        assert_eq!(holds(&facade, &rd).await, ["src-3"], "{rd}: a live one");
    }
}

/// `start: "all"` with a list that has one more source reads that source alone.
/// What comes to the others meanwhile is in the queue once.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn only_an_added_source_is_read_from_its_start() {
    let (facade, _dir) = open("once-added").await;
    for mode in MODES {
        let (a, b, rd) = (
            format!("a-{mode}"),
            format!("b-{mode}"),
            format!("rd-{mode}"),
        );
        source(&facade, &a, 0..2).await;
        source(&facade, &b, 0..2).await;
        set(&facade, mode, &rd, json!({"from": a, "start": "all"})).await;
        assert_eq!(holds(&facade, &rd).await.len(), 2);
        say(&facade, &a, 2..3).await;
        set(&facade, mode, &rd, json!({"from": [a, b], "start": "all"})).await;
        say(&facade, &a, 3..4).await;
        say(&facade, &b, 2..3).await;
        let want = [
            format!("{a}-2"),
            format!("{a}-3"),
            format!("{b}-0"),
            format!("{b}-1"),
            format!("{b}-2"),
        ];
        assert_eq!(holds(&facade, &rd).await, want, "{mode}");
    }
}

/// The same sources in another order, or fewer of them, are no new ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_removed_or_reordered_source_reads_nothing_again() {
    let (facade, _dir) = open("once-fewer").await;
    source(&facade, "a", 0..2).await;
    source(&facade, "b", 0..2).await;
    for mode in MODES {
        let rd = format!("rd-{mode}");
        set(
            &facade,
            mode,
            &rd,
            json!({"from": ["a", "b"], "start": "all"}),
        )
        .await;
        assert_eq!(holds(&facade, &rd).await.len(), 4);
        for from in [json!(["b", "a"]), json!(["a"])] {
            set(&facade, mode, &rd, json!({"from": from, "start": "all"})).await;
            assert!(
                holds(&facade, &rd).await.is_empty(),
                "{mode}, from {from}: read again"
            );
        }
        // One that comes back is new: nothing says that it was read before.
        set(
            &facade,
            mode,
            &rd,
            json!({"from": ["a", "b"], "start": "all"}),
        )
        .await;
        assert_eq!(holds(&facade, &rd).await, ["b-0", "b-1"], "{mode}");
    }
}

/// A source added without `start` is read from that moment on, also while the
/// queue still reads the history of another.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_source_added_without_start_during_a_reading_begins_now() {
    let (facade, _dir) = open("once-added-now").await;
    source(&facade, "a", 0..3).await;
    source(&facade, "b", 0..2).await;
    for mode in MODES {
        let rd = format!("rd-{mode}");
        half_read(&facade, "a", &rd, 1).await;
        set(&facade, mode, &rd, json!({"from": ["a", "b"]})).await;
        assert_eq!(holds(&facade, &rd).await, ["a-1", "a-2"], "{mode}");
    }
    say(&facade, "b", 2..3).await;
    for mode in MODES {
        let rd = format!("rd-{mode}");
        assert_eq!(holds(&facade, &rd).await, ["b-2"], "{mode}: a live one");
    }
}

/// The sources of `queue` as its page and the list of queues show them, each
/// with whether its messages come here.
async fn shown_sources(facade: &RaftFacade, queue: &str) -> Vec<(String, bool)> {
    let path = format!("/api/v1/resources/queues/{queue}");
    let (status, page) = api(facade, "GET", &path, None, Value::Null).await;
    assert_eq!(status, 200, "{page}");
    let (status, list) = api(facade, "GET", "/api/v1/resources/queues", None, Value::Null).await;
    assert_eq!(status, 200, "{list}");
    let rows = list["queues"].as_array().expect("queues");
    let row = rows.iter().find(|r| r["name"] == queue).expect("its row");
    let of = |route: &Value| -> Vec<(String, bool)> {
        route["from"]
            .as_array()
            .unwrap_or_else(|| panic!("no sources in {route}"))
            .iter()
            .map(|s| {
                let name = s["queue"].as_str().expect("a name").to_string();
                (name, s.get("linked") != Some(&json!(false)))
            })
            .collect()
    };
    let page_route = page.get("route").or_else(|| page["queue"].get("route"));
    let shown = of(page_route.unwrap_or_else(|| panic!("no route in {page}")));
    assert_eq!(shown, of(&row["route"]), "the page and the list");
    shown
}

/// A source that was deleted (`force`) and made again is another queue: what
/// was read of the first one says nothing about it, and until somebody
/// configures the reader its messages do not come there.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_source_deleted_and_made_again_is_new() {
    let (facade, _dir) = open("once-again").await;
    source(&facade, "kept", 0..1).await;
    for mode in MODES {
        let (src, rd) = (format!("src-{mode}"), format!("rd-{mode}"));
        let options = json!({"from": ["kept", src], "start": "all"});
        source(&facade, &src, 0..2).await;
        set(&facade, mode, &rd, options.clone()).await;
        assert_eq!(holds(&facade, &rd).await.len(), 3);

        let path = format!("/api/v1/resources/queues/{src}");
        let (status, out) = api(&facade, "DELETE", &path, Some("force=true"), Value::Null).await;
        assert_eq!(status, 200, "{out}");
        let want = [("kept".to_string(), true), (src.clone(), false)];
        assert_eq!(shown_sources(&facade, &rd).await, want, "gone");
        source(&facade, &src, 5..7).await;
        assert!(holds(&facade, &rd).await.is_empty(), "{mode}: nobody asked");
        assert_eq!(shown_sources(&facade, &rd).await, want, "made again");

        set(&facade, mode, &rd, options.clone()).await;
        let history = [format!("{src}-5"), format!("{src}-6")];
        assert_eq!(holds(&facade, &rd).await, history, "{mode}: its history");
        set(&facade, mode, &rd, options).await;
        assert!(holds(&facade, &rd).await.is_empty(), "{mode}: once");
        say(&facade, &src, 7..8).await;
        let live = [format!("{src}-7")];
        assert_eq!(holds(&facade, &rd).await, live, "{mode}: a live one");
        assert!(shown_sources(&facade, &rd).await.iter().all(|s| s.1));
    }
}

/// A source taken out during a reading takes its place with it. Here that
/// place said "from now on", and the history asked for later never came.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_source_that_comes_back_during_a_reading_is_new() {
    let (facade, _dir) = open("once-back").await;
    source(&facade, "a", 0..3).await;
    source(&facade, "b", 0..2).await;
    let send = |rd: String, sources: &'static [&'static str], place: Vec<(u64, u64)>| {
        let facade = &facade;
        async move {
            let mut cfg = config(facade, &rd).await;
            let r = cfg.route_mut();
            r.sources = sources.iter().map(|q| rule(q)).collect();
            r.marks.extend(place);
            let upsert = Effect::QueueUpsert {
                tenant: TENANT.to_string(),
                queue: rd,
                cfg,
            };
            let sent = facade.submit_effects_for_test(&ctx(), vec![upsert]).await;
            sent.expect("what a configure sends");
        }
    };
    for mode in MODES {
        // What `from: [a, b]` and then `from: a` send while the reading of `a`
        // goes on past their ten seconds.
        let rd = format!("rd-{mode}");
        half_read(&facade, "a", &rd, 1).await;
        send(rd.clone(), &["a", "b"], vec![(pid(&facade, "b"), 2)]).await;
        send(rd.clone(), &["a"], vec![]).await;
        let options = json!({"from": ["a", "b"], "start": "all"});
        set(&facade, mode, &rd, options).await;
        let want = ["a-1", "a-2", "b-0", "b-1"];
        assert_eq!(holds(&facade, &rd).await, want, "{mode}");
    }
}

/// Two calls at the same moment: one adds a source, the other sets an option
/// and was made from the queue as it was before. Both are answered 200, and the
/// source stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_source_added_at_the_same_moment_stays() {
    let (facade, _dir) = open("once-two-calls").await;
    source_with_window(&facade, "a", 0..2).await;
    source_with_window(&facade, "b", 0..2).await;
    for i in 0..30 {
        let rd = format!("rd-{i}");
        set(&facade, "merge", &rd, json!({"from": "a", "start": "all"})).await;
        assert_eq!(holds(&facade, &rd).await.len(), 2);
        let call = |options: Value| configure(&facade, json!({"queue": rd, "options": options}));
        let (added, option) = tokio::join!(
            call(json!({"from": ["a", "b"], "start": "all"})),
            call(json!({"leaseTime": 77}))
        );
        assert_eq!((added.0, option.0), (200, 200), "{added:?} {option:?}");
        assert_eq!(shown_sources(&facade, &rd).await.len(), 2, "round {i}");
        assert_eq!(holds(&facade, &rd).await, ["b-0", "b-1"], "round {i}");
    }
}

/// A source is added while another call reads the history of one that is pushed
/// to all the time, so that the end of the reading is refused again and again.
/// The reading call does not put the older list back.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_source_added_during_a_busy_reading_stays() {
    let (facade, _dir) = open("once-busy").await;
    source_with_window(&facade, "a", 0..5).await;
    source_with_window(&facade, "b", 0..2).await;
    let stop = std::sync::atomic::AtomicBool::new(false);
    // There is always a push that the reading has not seen.
    let pushing = (1..=6).map(|pusher| {
        let (facade, stop) = (&facade, &stop);
        async move {
            let mut n = pusher * 1_000_000;
            while !stop.load(Ordering::Relaxed) {
                say(facade, "a", n..n + 1).await;
                n += 1;
            }
        }
    });
    let pushing = futures_util::future::join_all(pushing);
    let calls = async {
        let one = |i: u64| {
            let facade = &facade;
            async move {
                let rd = format!("rd-{i}");
                let call =
                    |options: Value| configure(facade, json!({"queue": rd, "options": options}));
                let begun = || {
                    let row = facade.with_store_for_test(|r| r.queue(TENANT, &rd));
                    row.is_some_and(|c| c.route().is_some_and(|r| r.catching_up))
                };
                let later = async {
                    while !begun() {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    tokio::time::sleep(Duration::from_millis(3 * i)).await;
                    call(json!({"from": ["a", "b"], "start": "all"})).await
                };
                let (reading, added) =
                    tokio::join!(call(json!({"from": "a", "start": "all"})), later);
                assert_eq!((reading.0, added.0), (200, 200), "{reading:?} {added:?}");
            }
        };
        futures_util::future::join_all((0..24).map(one)).await;
        stop.store(true, Ordering::Relaxed);
    };
    tokio::join!(pushing, calls);
    for i in 0..24 {
        let rd = format!("rd-{i}");
        assert_eq!(shown_sources(&facade, &rd).await.len(), 2, "{rd}");
        // Nothing comes any more: the reading ends.
        set(&facade, "merge", &rd, json!({})).await;
        let got = holds(&facade, &rd).await;
        let of_b: Vec<&String> = got.iter().filter(|id| id.starts_with("b-")).collect();
        assert_eq!(of_b, ["b-0", "b-1"], "{rd}");
    }
}

/// A call that runs out of time in the middle of a long partition records how
/// far it got, and the next one goes on from there, though the `where` has
/// taken no message yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_reading_out_of_time_goes_on_from_where_it_stopped() {
    const RECORDS: u64 = 600;
    let (facade, _dir) = open("once-time").await;
    source(&facade, "src", 0..0).await;
    let one = |n: u64, k: u64| {
        let item = json!({"queue": "src", "partition": "p0", "transactionId": format!("src-{n}"),
                          "payload": {"k": k}});
        push(&facade, json!([item]))
    };
    futures_util::future::join_all((1..RECORDS).map(|n| one(n, 1))).await;
    one(RECORDS, 2).await;
    let mut cfg = reading(&config(&facade, "src").await, "src");
    cfg.route_mut().sources[0].where_json = condition("data.k = 2");
    let upsert = Effect::QueueUpsert {
        tenant: TENANT.to_string(),
        queue: "rd".to_string(),
        cfg,
    };
    let sent = facade.submit_effects_for_test(&ctx(), vec![upsert]).await;
    sent.expect("a queue that reads");

    let mut places: Vec<u64> = Vec::new();
    let few = Duration::from_millis(5);
    while !facade
        .catch_up(&ctx(), "rd", few, None)
        .await
        .expect("read on")
    {
        let cfg = config(&facade, "rd").await;
        places.extend(cfg.route().expect("a reader").marks.iter().map(|m| m.1));
        assert!(places.is_sorted(), "back: {places:?}");
        assert!(places.len() < 5_000, "it does not get on: {places:?}");
    }
    assert!(
        places.iter().any(|to| (1..RECORDS).contains(to)),
        "never stopped inside the partition: {places:?}"
    );
    assert_eq!(holds(&facade, "rd").await, [format!("src-{RECORDS}")]);
}

/// The first pops of a filtered group read the history of its queue. A pop that
/// waits a second reads for half of that, and the next one goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn short_pops_of_a_filtered_group_read_its_history_to_the_end() {
    const PUSHES: u32 = 100;
    let (facade, _dir) = open("once-short-pops").await;
    source(&facade, "big", 0..0).await;
    for at in 0..PUSHES {
        let one = |n: u32| {
            json!({"queue": "big", "partition": "p0", "transactionId": format!("big-{n}"),
                   "payload": {"k": 1}})
        };
        push(&facade, (at * 1_000..(at + 1) * 1_000).map(one).collect()).await;
    }
    let hidden = crate::rsm::route::hidden_queue("big", "g");
    let mut pops = 0;
    loop {
        pops += 1;
        assert!(pops <= 60, "the reading does not end");
        let ask = PopReq {
            queue: "big".into(),
            group: Some("g".into()),
            batch: 10,
            auto_ack: false,
            wait: true,
            timeout_ms: 1_000,
            options: group_options(Some("data.k = 1"), "all"),
        };
        let out = facade
            .pop_wildcard(ReqCtx::new(TENANT, Deadline::for_pop(1_000)), ask)
            .await;
        out.unwrap_or_else(|e| panic!("pop {pops}: {e}"));
        let cfg = config(&facade, &hidden).await;
        if !cfg.route().expect("a reader").catching_up {
            break;
        }
    }
    let held = facade
        .with_store_for_test(|r| r.pid_of(TENANT, &hidden, "p0"))
        .expect("its partition");
    let last = facade.with_store_for_test(|r| Ok(r.partition(held)?.map(|p| p.last_offset)));
    assert_eq!(last, Some(i64::from(PUSHES) * 1_000 - 1), "each one once");
}

/// A merge that sends `start` or `partitionBy` alone leaves each source its own
/// `where`; one that sends a `where` sets it on all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_merge_without_from_keeps_what_each_source_is_read_by() {
    let (facade, _dir) = open("once-where").await;
    source(&facade, "a", 0..0).await;
    source(&facade, "b", 0..0).await;
    let from = json!([{"queue": "a", "where": "data.k = 1"}, {"queue": "b"}]);
    set(&facade, "merge", "rd", json!({"from": from})).await;
    let conditions = || async {
        let cfg = config(&facade, "rd").await;
        let sources = &cfg.route().expect("a reader").sources;
        let of = |s: &SourceRule| (s.queue.clone(), s.where_json.clone());
        sources.iter().map(of).collect::<Vec<_>>()
    };
    let own = [
        ("a".to_string(), condition("data.k = 1")),
        ("b".to_string(), condition("")),
    ];
    assert_eq!(conditions().await, own);
    for options in [
        json!({"start": "all"}),
        json!({"partitionBy": "data.k"}),
        json!({"where": null, "start": "now"}),
    ] {
        set(&facade, "merge", "rd", options.clone()).await;
        assert_eq!(conditions().await, own, "after {options}");
    }
    set(&facade, "merge", "rd", json!({"where": "data.k = 2"})).await;
    let both = ["a", "b"].map(|q| (q.to_string(), condition("data.k = 2")));
    assert_eq!(conditions().await, both);
}

/// A queue that stops reading keeps nothing of the reading.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_queue_that_stops_reading_keeps_no_place() {
    let (facade, _dir) = open("once-stopped").await;
    source(&facade, "src", 0..3).await;
    for (mode, options) in [("merge", json!({"from": null})), ("replace", json!({}))] {
        let rd = format!("rd-{mode}");
        half_read(&facade, "src", &rd, 2).await;
        let body = json!({"queue": rd, "mode": mode, "options": options});
        let (status, out) = configure(&facade, body).await;
        assert_eq!(status, 200, "{mode}: {out}");
        let cfg = config(&facade, &rd).await;
        assert!(cfg.route.is_none(), "{mode}: {:?}", cfg.route);
        let readers = config(&facade, "src").await;
        let readers = readers.route().map(|r| r.readers.clone());
        assert!(
            !readers.unwrap_or_default().contains(&rd),
            "{mode}: still among its source's readers"
        );
    }
}

/// `where`, `partitionBy` and `start` say how to read sources that a
/// replacement does not name.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_replacement_that_names_no_source_says_what_is_missing() {
    let (facade, _dir) = open("once-no-from").await;
    source(&facade, "src", 0..1).await;
    set(&facade, "merge", "rd", json!({"from": "src"})).await;
    for options in [
        json!({"where": "data.a = 1"}),
        json!({"partitionBy": "data.a"}),
        json!({"start": "all"}),
    ] {
        let body = json!({"queue": "rd", "mode": "replace", "options": options});
        let (status, out) = configure(&facade, body).await;
        assert_eq!(status, 400, "{out}");
        assert!(
            out["error"]
                .as_str()
                .unwrap_or_default()
                .contains("name its sources with from"),
            "{options}: {out}"
        );
    }
}

mod planned {
    //! What the planner makes of an upsert, whoever sent it and however old the
    //! copy is that it was made from.

    use super::super::super::planner_harness::{effects, push, qcfg, rid, Cell, BASE_US, TENANT};
    use super::*;
    use crate::rsm::planner::{EffectsCommand, Overlay, Plan, PlanConfig, Planned, Planner};
    use crate::rsm::store::Store;

    fn upsert(queue: &str, cfg: QueueConfig) -> Effect {
        Effect::QueueUpsert {
            tenant: TENANT.to_string(),
            queue: queue.to_string(),
            cfg,
        }
    }

    /// The route the plan gives `queue`.
    fn route_of(plan: &Planned, queue: &str) -> RouteCfg {
        let Ok(Plan::Logged { effects, .. }) = plan else {
            panic!("not planned: {plan:?}");
        };
        effects
            .iter()
            .find_map(|e| match e {
                Effect::QueueUpsert { queue: q, cfg, .. } if q == queue => {
                    Some(cfg.route().cloned().unwrap_or_default())
                }
                _ => None,
            })
            .expect("an upsert of the queue")
    }

    /// Sources `src` and `other`, a message in each, and their partitions.
    fn sources(tag: &str) -> (Cell, u64, u64) {
        let mut c = Cell::new(tag);
        c.run(&[effects(
            1,
            vec![upsert("src", qcfg()), upsert("other", qcfg())],
        )]);
        c.run(&[
            push(2, "src", "p0", &["s0", "s1", "s2"]),
            push(3, "other", "p0", &["o0"]),
        ]);
        let src = c.pid_of("src", "p0").expect("a partition");
        let other = c.pid_of("other", "p0").expect("a partition");
        (c, src, other)
    }

    fn from(
        mut cfg: QueueConfig,
        sources: &[&str],
        reading: bool,
        at: &[(u64, u64)],
    ) -> QueueConfig {
        let r = cfg.route_mut();
        r.sources = sources.iter().map(|q| rule(q)).collect();
        r.catching_up = reading;
        r.marks = at.to_vec();
        cfg
    }

    #[test]
    fn the_place_of_a_reading_only_moves_forward() {
        let (mut c, src, other) = sources("once-place");
        // A new reader has read nothing, whatever the upsert says.
        let first = c.one(effects(
            10,
            vec![upsert("rd", from(qcfg(), &["src"], true, &[(src, 3)]))],
        ));
        let r = route_of(&first, "rd");
        assert!(r.catching_up && r.marks.is_empty(), "{r:?}");
        let began = r.history_us;
        assert!(began > 0, "{r:?}");
        let rd = c.queue("rd").expect("the reader");

        let mut id = 20;
        let mut plan = |c: &mut Cell, cfg: QueueConfig| {
            id += 1;
            c.one(effects(id, vec![upsert("rd", cfg)]))
        };
        let to_2 = plan(&mut c, from(rd.clone(), &["src"], true, &[(src, 2)]));
        assert_eq!(route_of(&to_2, "rd").marks, [(src, 2)]);
        // Older copies, copies without a place, another list of sources.
        for (sources, marks) in [
            (&["src"][..], &[(src, 1)][..]),
            (&["src"][..], &[][..]),
            (&["src", "other"][..], &[][..]),
            (&["src"][..], &[(src, 2)][..]),
        ] {
            let p = plan(&mut c, from(rd.clone(), sources, true, marks));
            let r = route_of(&p, "rd");
            assert!(r.catching_up, "{sources:?} {marks:?}");
            assert_eq!(r.marks, [(src, 2)], "{sources:?} {marks:?}");
        }
        // The place in a queue of this name that was deleted since.
        let mut gone = from(rd.clone(), &["src"], true, &[(src, 3)]);
        gone.id = crate::util::uuidv7_bytes();
        let p = plan(&mut c, gone);
        assert_eq!(route_of(&p, "rd").marks, [(src, 2)]);
        let rd = c.queue("rd").expect("the reader");

        // It does not end before its end, and says what is missing.
        match plan(&mut c, from(rd.clone(), &["src"], false, &[])) {
            Ok(Plan::Refused(refused)) => {
                assert_eq!(refused.code, crate::rsm::planner::route::CATCH_UP_BEHIND);
                assert!(refused.retryable);
                assert!(
                    refused
                        .message
                        .starts_with("rd has not finished reading the history of src ")
                        && refused.message.contains("up to message 2 of 3"),
                    "{}",
                    refused.message
                );
            }
            other => panic!("the reading ended before its end: {other:?}"),
        }
        let ended = plan(&mut c, from(rd.clone(), &["src"], false, &[(src, 3)]));
        let r = route_of(&ended, "rd");
        assert!(!r.catching_up && r.marks.is_empty(), "{r:?}");
        // When, for retention: past every link the reading wrote. It stays,
        // whatever a later upsert says, until history is read again.
        let end = r.history_us;
        assert!(end > began, "began {began}, ended {end}");

        // Ended, it is not opened again for what it has read.
        for marks in [&[][..], &[(src, 2)][..]] {
            let p = plan(&mut c, from(rd.clone(), &["src"], true, marks));
            let r = route_of(&p, "rd");
            assert!(!r.catching_up && r.marks.is_empty(), "{marks:?}: {r:?}");
            assert_eq!(r.history_us, end, "{marks:?}");
        }
        // A source it has not read opens one, for that source.
        let p = plan(&mut c, from(rd, &["other", "src"], true, &[]));
        let r = route_of(&p, "rd");
        assert!(r.catching_up, "{r:?}");
        assert_eq!(r.marks, [(src, 3)], "nothing for {other}: {r:?}");
        assert!(r.history_us > end, "{r:?}");
        // One that reads from now on has none.
        let live = c.one(effects(
            60,
            vec![upsert("live", from(qcfg(), &["src"], false, &[]))],
        ));
        assert_eq!(route_of(&live, "live").history_us, 0);
    }

    /// The refusal of an upsert made from an older copy of the row. It is
    /// answered once the entries that made the copy old are committed: whoever
    /// reads the queue again finds them.
    fn refused(plan: &Planned) {
        match plan {
            Ok(Plan::Refused(r)) => {
                assert_eq!(r.code, crate::rsm::planner::route::CATCH_UP_BEHIND);
                assert!(r.retryable);
                assert!(
                    r.message.starts_with("the sources of rd were changed by"),
                    "{}",
                    r.message
                );
            }
            other => panic!("taken, and a source is lost: {other:?}"),
        }
    }

    /// Whoever knows of no reading, or ends one, made its upsert from the row as
    /// it was then. When the sources are others by now it is refused, and the
    /// source that was added stays.
    #[test]
    fn a_copy_from_before_a_source_was_added_does_not_drop_it() {
        let (mut c, src, other) = sources("once-older-copy");
        let begun = |c: &mut Cell, id: u64, reading: bool| {
            let first = vec![upsert("rd", from(qcfg(), &["src"], reading, &[]))];
            c.run(&[effects(id, first)]);
            let copy = c.queue("rd").expect("the reader");
            let added = from(copy.clone(), &["src", "other"], true, &[]);
            let added = c.one(effects(id + 1, vec![upsert("rd", added)]));
            assert!(route_of(&added, "rd").catching_up);
            copy
        };
        // Another option, set by a call that saw no reading.
        let mut option = begun(&mut c, 10, false);
        option.lease_time = 77;
        refused(&c.one(effects(12, vec![upsert("rd", option)])));
        let has = |c: &Cell, q: &str| c.queue(q).and_then(|q| q.route().cloned());
        assert_eq!(has(&c, "rd").expect("a reader").sources.len(), 2);
        assert_eq!(has(&c, "other").expect("a source").readers, ["rd"]);
        let gone = Effect::QueueDelete {
            tenant: TENANT.to_string(),
            queue: "rd".to_string(),
        };
        c.run(&[effects(13, vec![gone])]);
        // The end of a reading of `src` alone.
        let copy = begun(&mut c, 20, true);
        let end = from(copy, &["src"], false, &[(src, 3), (other, 1)]);
        refused(&c.one(effects(22, vec![upsert("rd", end)])));
        assert_eq!(has(&c, "rd").expect("a reader").sources.len(), 2);
    }

    /// During a reading too: the marks that are left are those of the sources
    /// that are left.
    #[test]
    fn a_source_that_is_taken_out_leaves_no_mark() {
        let (mut c, src, other) = sources("once-out");
        let mut id = 10;
        let mut plan = |c: &mut Cell, sources: &[&str], reading: bool, at: &[(u64, u64)]| {
            id += 1;
            let mut cfg = c.queue("rd").unwrap_or_else(qcfg);
            let mut marks = cfg.route().map(|r| r.marks.clone()).unwrap_or_default();
            marks.extend(at);
            cfg = from(cfg, sources, reading, &marks);
            route_of(&c.one(effects(id, vec![upsert("rd", cfg)])), "rd").marks
        };
        // It read `src` as it came. Now `other` is added whole, so `src` stands
        // at its head; out and in again, it is new.
        plan(&mut c, &["src"], false, &[]);
        assert_eq!(plan(&mut c, &["src", "other"], true, &[]), [(src, 3)]);
        assert_eq!(plan(&mut c, &["other"], true, &[(other, 0)]), [(other, 0)]);
        assert_eq!(plan(&mut c, &["other", "src"], true, &[]), [(other, 0)]);
    }

    /// The marks of the sources a queue goes on reading are their heads as the
    /// entry that adds the new one leaves them: what is in flight before it was
    /// linked live, a partition created in flight too.
    #[test]
    fn an_added_source_leaves_the_others_read_up_to_that_entry() {
        let (mut c, src, _) = sources("once-heads");
        c.run(&[effects(
            10,
            vec![upsert("rd", from(qcfg(), &["src"], false, &[]))],
        )]);
        let rd = c.queue("rd").expect("the reader");
        let cycle = c.run(&[
            push(11, "src", "p0", &["s3"]),
            push(12, "src", "p-new", &["n0"]),
            effects(
                13,
                vec![upsert("rd", from(rd, &["src", "other"], true, &[]))],
            ),
        ]);
        let r = route_of(cycle.plan(2), "rd");
        let new = c.pid_of("src", "p-new").expect("the new partition");
        assert!(r.catching_up);
        assert_eq!(r.marks, [(src, 4), (new, 1)]);
    }

    /// What the planner adds to a configure counts for the size of its entry: a
    /// reading of more partitions than one entry can carry is refused, and
    /// nothing of it is left for the next command.
    #[test]
    fn a_configure_whose_place_does_not_fit_an_entry_changes_nothing() {
        let mut c = Cell::new("once-too-large");
        c.run(&[effects(
            1,
            vec![upsert("src", qcfg()), upsert("other", qcfg())],
        )]);
        let pushes: Vec<_> = (0..100)
            .map(|n| push(100 + n, "src", &format!("p{n}"), &["t"]))
            .collect();
        c.run(&pushes);
        c.run(&[effects(
            2,
            vec![upsert("rd", from(qcfg(), &["src"], false, &[]))],
        )]);
        let rd = c.queue("rd").expect("the reader");
        let cmd = EffectsCommand {
            request_id: rid(3),
            tenant: TENANT.to_string(),
            effects: vec![upsert("rd", from(rd.clone(), &["src", "other"], true, &[]))],
        };
        c.node
            .store()
            .read(|r| {
                let front = crate::rsm::dedup::DedupFront::disabled();
                let cfg = PlanConfig {
                    entry_max_bytes: 1024,
                    ..Default::default()
                };
                let committed = crate::rsm::state::Committed::new(r);
                let p = Planner::new(committed, BASE_US, cfg, &front, None);
                let mut ov = Overlay::new(r.next_pid()?, 1);
                p.check_planned_size(&cmd.effects)
                    .expect("as sent it fits an entry");
                match p.plan_effects(&mut ov, &cmd) {
                    Err(r) => assert_eq!(r.code, "too_large"),
                    other => panic!("expected too_large, got {other:?}"),
                }
                let left = p.queue_cfg(&ov, TENANT, "rd").expect("a read");
                assert_eq!(left.as_ref(), Some(&rd));
                Ok(())
            })
            .expect("the store");
    }
}
