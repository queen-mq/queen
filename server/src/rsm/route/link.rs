//! Reading through a link (PLAN_ROUTING.md §3.4).
//!
//! A reading queue's partition holds LINK frames: each has the id and the
//! transaction id of the message it stands for, maybe headers of its own, and,
//! in place of a payload, the message's address in its source queue's log
//! (`crate::frames::LinkRef`). A reader turns a record of such frames back
//! into messages with [`resolve`] right after it reads the record, before it
//! unpacks it: every frame that resolves is replaced by the source message
//! (its payload, trace id, producer and encryption flag), under the link's id
//! and transaction id, with the source's headers overlaid by the link's own.
//!
//! A link whose message is gone stays a link: below the source partition's
//! retention watermark (`retained` answers it), or not readable at all. The
//! reader skips it, as it skips a message whose TTL ran out, and the frame
//! count of the record never changes, so frame `i` is still offset
//! `base + i`.
//!
//! The source record of consecutive links is read and unpacked once.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::frames::{pack_frames, unpack_frames_ref, FrameIn, LinkRef};
use crate::rsm::qlog::set::QLogReader;

/// Links read through, and links found gone, since the process started (the
/// `queen_link_reads_total` / `queen_link_expired_at_source_total` counters).
pub static LINK_READS: AtomicU64 = AtomicU64::new(0);
pub static LINK_EXPIRED: AtomicU64 = AtomicU64::new(0);

/// A record of the source, read once per [`resolve`] call.
struct Source {
    base: u64,
    /// The record's stamp: when its messages were pushed.
    created_at_us: i64,
    payload: Vec<u8>,
}

/// What [`resolve_window`] rebuilt: the frames, where the next window
/// starts, whether this was the last, and each frame's own stamp.
pub struct Window {
    pub blob: Vec<u8>,
    pub next: usize,
    pub last: bool,
    /// Per frame of `blob`: the stamp of the source record a link was read
    /// through to, when its message was pushed (the link's record is stamped
    /// when it was written, a catch-up's long after); `None` for a frame that
    /// is no link, or a link left as it is.
    pub stamps: Vec<Option<i64>>,
}

/// `blob` with every link that still resolves replaced by its message.
/// `retained(pid)` is the source partition's retention watermark (`None`: the
/// partition is gone); a link below it is left as it is. A blob with no link
/// is returned untouched, without a copy.
pub fn resolve(
    ql: &QLogReader,
    blob: Vec<u8>,
    retained: &mut dyn FnMut(u64) -> Option<u64>,
) -> Vec<u8> {
    if !crate::frames::any_link(&blob) {
        return blob;
    }
    let Some(frames) = unpack_frames_ref(&blob) else {
        return blob;
    };
    // Each source record read for this blob, by (pid, base offset), and the
    // record that holds a (pid, offset) once it has been found.
    let mut records: Vec<Source> = Vec::new();
    let mut by_offset: HashMap<(u64, u64), usize> = HashMap::new();
    let mut out = Vec::with_capacity(blob.len() * 4);
    for f in &frames {
        resolve_frame(ql, f, retained, &mut records, &mut by_offset, &mut out);
    }
    out
}

/// [`resolve`] for the frames `from..` of `blob` only, until the rebuilt
/// frames weigh `max_bytes` (at least one frame), with the index of the
/// first frame left out and whether it was the last window (2.12). A record
/// of a thousand links to large messages is rebuilt a window at a time, and
/// the source records a window read are dropped with it: never every linked
/// message of the record in memory at once.
pub fn resolve_window(
    ql: &QLogReader,
    blob: &[u8],
    retained: &mut dyn FnMut(u64) -> Option<u64>,
    from: usize,
    max_bytes: usize,
) -> Window {
    let Some(frames) = unpack_frames_ref(blob) else {
        return Window {
            blob: Vec::new(),
            next: from,
            last: true,
            stamps: Vec::new(),
        };
    };
    let mut records: Vec<Source> = Vec::new();
    let mut by_offset: HashMap<(u64, u64), usize> = HashMap::new();
    let mut out = Vec::new();
    let mut stamps = Vec::new();
    let mut i = from;
    while i < frames.len() {
        if i > from && out.len() >= max_bytes {
            return Window {
                blob: out,
                next: i,
                last: false,
                stamps,
            };
        }
        stamps.push(resolve_frame(
            ql,
            &frames[i],
            retained,
            &mut records,
            &mut by_offset,
            &mut out,
        ));
        i += 1;
    }
    Window {
        blob: out,
        next: i,
        last: true,
        stamps,
    }
}

/// One frame of a blob into `out`: as it is, or a link replaced by the
/// message it points at, and then the stamp of that message's record.
fn resolve_frame(
    ql: &QLogReader,
    f: &crate::frames::FrameRef<'_>,
    retained: &mut dyn FnMut(u64) -> Option<u64>,
    records: &mut Vec<Source>,
    by_offset: &mut HashMap<(u64, u64), usize>,
    out: &mut Vec<u8>,
) -> Option<i64> {
    let Some(link) = f.link else {
        crate::frames::repack_into(out, f);
        return None;
    };
    match source_message(ql, link, retained, records, by_offset) {
        Some((rec_idx, frame_idx)) => {
            let rec = &records[rec_idx];
            // The record was unpacked when it was found; it unpacks again
            // here so its frames borrow from `records`, which outlives them.
            let src = unpack_frames_ref(&rec.payload).and_then(|v| v.into_iter().nth(frame_idx));
            match src {
                Some(src) if !src.is_link() => {
                    let headers = crate::frames::overlay_headers(src.headers, f.headers);
                    out.extend_from_slice(&pack_frames(&[FrameIn {
                        message_id: f.message_id,
                        txn: f.txn,
                        trace_id: src.trace_id,
                        producer_sub: src.producer_sub,
                        payload: src.payload,
                        encrypted: src.encrypted,
                        headers: headers.as_deref(),
                        link: None,
                    }]));
                    LINK_READS.fetch_add(1, Ordering::Relaxed);
                    Some(rec.created_at_us)
                }
                _ => {
                    LINK_EXPIRED.fetch_add(1, Ordering::Relaxed);
                    crate::frames::repack_into(out, f);
                    None
                }
            }
        }
        None => {
            LINK_EXPIRED.fetch_add(1, Ordering::Relaxed);
            crate::frames::repack_into(out, f);
            None
        }
    }
}

/// Where the message a link points at is: (index into `records`, frame index
/// in that record). `None` when it is below the source's watermark or cannot
/// be read.
fn source_message(
    ql: &QLogReader,
    link: LinkRef,
    retained: &mut dyn FnMut(u64) -> Option<u64>,
    records: &mut Vec<Source>,
    by_offset: &mut HashMap<(u64, u64), usize>,
) -> Option<(usize, usize)> {
    match retained(link.pid) {
        Some(start) if link.offset >= start => {}
        _ => return None,
    }
    // A record already read that holds the offset.
    if let Some(&i) = by_offset.get(&(link.pid, link.offset)) {
        let r = &records[i];
        return Some((i, (link.offset - r.base) as usize));
    }
    let rec = ql.read_owned(link.qid, link.pid, link.offset).ok()??;
    if link.offset < rec.base_offset || link.offset >= rec.base_offset + u64::from(rec.count) {
        return None;
    }
    let idx = records.len();
    for o in rec.base_offset..rec.base_offset + u64::from(rec.count) {
        by_offset.insert((link.pid, o), idx);
    }
    let frame_idx = (link.offset - rec.base_offset) as usize;
    records.push(Source {
        base: rec.base_offset,
        created_at_us: rec.created_at_us,
        payload: rec.payload,
    });
    Some((idx, frame_idx))
}

/// A `retained` for [`resolve`] over a store: each partition's committed
/// `log_start`, read once per partition and remembered.
pub fn retained_from<S>(store: &S) -> impl FnMut(u64) -> Option<u64> + '_
where
    S: crate::rsm::store::Store,
{
    use crate::rsm::store::TypedReads;
    let mut seen: HashMap<u64, Option<u64>> = HashMap::new();
    move |pid| {
        *seen.entry(pid).or_insert_with(|| {
            store
                .read(|r| r.partition(pid))
                .ok()
                .flatten()
                .map(|p| p.log_start)
        })
    }
}
