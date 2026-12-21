//! What a standby asks its source and what it gets back.
//!
//! One call: "the application entries after this one". The standby names the
//! last source entry it applied by index AND term; the source checks that its
//! own log holds that entry (raft log matching: one index and term, one entry
//! of one log) before it answers with what follows, so a standby that replayed
//! another log is told so instead of being fed entries that do not continue
//! its state.
//!
//! # The request
//!
//! JSON, small and read by people in a capture:
//!
//! ```json
//! {"after":41233,"afterTerm":7,"maxBytes":8388608,"waitMs":2000,"reader":"standby-5e1f09c2"}
//! ```
//!
//! With `"holdOnly":true` the source reads nothing and only notes how far the
//! standby has got ([`Request::hold_only`]).
//!
//! # The answer
//!
//! Binary, little-endian (the entries are megabytes of payload):
//!
//! ```text
//! "QLNK" | version:u8 | status:u8 | applied:u64 | purged:u64 | a:u64 | b:u64
//!        | n:u32 | n × ( index:u64 | term:u64 | len:u32 | entry[len] )
//! ```
//!
//! - `status` 0, [`Answer::Entries`]: `n` application entries above `after`,
//!   ascending. Consensus-internal entries are not among them, so the indexes
//!   have gaps; `a` is `upto`, the last index the answer covers, internal
//!   entries included. `applied` is how far the answering node has applied,
//!   so `applied - upto` is what the standby has still to read — zero for a
//!   standby that holds everything, whatever internal entries end the
//!   source's log.
//! - `status` 1, [`Answer::Purged`]: the source's log starts above `after`
//!   (`purged` is the last index it dropped). The standby needs a new seed.
//! - `status` 2, [`Answer::Mismatch`]: the source's entry at `after` (`a`) has
//!   term `b`, not the standby's (`u64::MAX`: the source's log does not reach
//!   it). The standby followed another log.
//!
//! An entry travels in the STORED form a follower of the source receives
//! ([`crate::rsm::replicator::raft`]'s wire): the payload-free entry and every
//! `Append` payload as the queue logs hold it, compressed or raw. The source
//! sends what it reads, with no encode and no codec; [`full_entry`] rebuilds
//! the planned entry on the standby.
//!
//! # The seed
//!
//! A second call, made once in a seeded standby's life ([`super::seed`]): "your
//! snapshot". The standby says who it is ([`SeedRequest`]), the answer is the
//! snapshot stream a follower of the source receives, and the node that sends
//! it keeps its log from the snapshot's position for that reader until the
//! standby's first read takes the hold over.
//!
//! ```json
//! {"reader":"standby-5e1f09c2"}
//! ```
//!
//! # Several raft groups
//!
//! Both calls are made of ONE raft group of the source, by the standby's
//! group of the same number, and carry which group that is and how the
//! standby places its tenants ([`Placement`], a header). A source group
//! answers 409 to a standby that is not its counterpart.

use std::io;

use bytes::Bytes;

use crate::rsm::effect::{Effect, Reader, Writer};
use crate::rsm::entry::{decode_entry, Entry};

/// The route of a source node's Raft RPC server that a standby reads.
pub const READ_PATH: &str = "/link/v1/read";
/// The route that streams a source node's snapshot to a standby's seed
/// ([`super::seed`]).
pub const SNAPSHOT_PATH: &str = "/link/v1/snapshot";
/// The route a standby cluster's catalog leader polls on the source's catalog
/// group (`/g/4095/link/v1/catalog`) to mirror logical catalog rows (`home/*`,
/// `default-home`, `flag/*`, `quota/*`) without copying physical cluster
/// topology (`node/*`, `sub/*`).
pub const CATALOG_PATH: &str = "/link/v1/catalog";
/// The header that carries the link's token: the source's `QUEEN_LINK_TOKEN`,
/// which a standby holds as `QUEEN_LINK_SOURCE_TOKEN`. Not the source's
/// cluster token: it lets a standby read, and nothing else.
pub const TOKEN_HEADER: &str = "x-queen-link-token";

/// The header a standby states its [`Placement`] in, on both calls, and a
/// source its own, on every answer.
pub const PLACEMENT_HEADER: &str = "x-queen-link-placement";

/// The one way this build places a tenant in a group
/// ([`crate::rsm::facade::groups::group_of`]): the pin, else the xxh3 of its
/// name modulo the groups. A build that places them another way names another
/// scheme, and the two do not link.
const PLACEMENT_SCHEME: &str = "v1";

/// Which of a cluster's raft groups a link call is about, and how that
/// cluster places its tenants over its groups.
///
/// A cluster with several raft groups (`QUEEN_RAFT_GROUPS`) is as many logs,
/// and a standby replays each with its own group of the same number: group
/// `g` of the standby reads group `g` of the source, on the source's Raft
/// port plus `g`. The standby's router then finds a tenant where the source's
/// had it only while both clusters place tenants the same way: as many
/// groups, and the same pins (`QUEEN_TENANT_GROUPS`). Nothing in the
/// replicated state says how a cluster places them — it is each cluster's
/// configuration — so every call states it ([`PLACEMENT_HEADER`]) and a
/// source answers only a standby whose placement is its own
/// ([`Placement::admits`]). A promoted standby that placed tenants otherwise
/// would look for each of them in a group that never held it.
///
/// ```text
/// x-queen-link-placement: v1 group=1 groups=3 pins=9f2c0a11d4e5b6c7
/// ```
///
/// A call without the header is one group's: what every standby was before
/// a standby could have several, and what a standby of one group still
/// sends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Placement {
    /// This group's number, from 0.
    pub group: usize,
    /// How many groups the cluster places tenants over
    /// (`QUEEN_RAFT_GROUPS`).
    pub groups: usize,
    /// How many namespace groups the cluster runs after those
    /// (`QUEEN_NAMESPACE_GROUPS`, `crate::namespaces`), numbered from
    /// `groups`. A standby replays each with its own group of the same
    /// number, as it does a tenant group.
    pub nsgroups: usize,
    /// The tenants the cluster pins to another group than their name's, as a
    /// digest ([`crate::rsm::facade::groups::placement`]). Empty: none.
    pub pins: String,
}

impl Default for Placement {
    fn default() -> Placement {
        Placement::single()
    }
}

impl std::fmt::Display for Placement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "raft group {} of {}", self.group, self.groups)?;
        if self.nsgroups > 0 {
            write!(f, "+{} namespace groups", self.nsgroups)?;
        }
        match self.pins.as_str() {
            "" => write!(f, " (no tenant pinned)"),
            pins => write!(f, " (tenant pins {pins})"),
        }
    }
}

impl Placement {
    /// The only group of a cluster that runs one.
    pub fn single() -> Placement {
        Placement {
            group: 0,
            groups: 1,
            nsgroups: 0,
            pins: String::new(),
        }
    }

    /// Whether this is [`Placement::single`]: the placement a call without
    /// the header states.
    pub fn is_single(&self) -> bool {
        *self == Placement::single()
    }

    /// The header's value.
    pub fn header(&self) -> String {
        let mut out = format!(
            "{PLACEMENT_SCHEME} group={} groups={}",
            self.group, self.groups
        );
        // Only when there are any: a cluster without namespace groups states
        // what every release before them stated.
        if self.nsgroups > 0 {
            out.push_str(&format!(" nsgroups={}", self.nsgroups));
        }
        if !self.pins.is_empty() {
            out.push_str(" pins=");
            out.push_str(&self.pins);
        }
        out
    }

    /// The placement a header states; [`Placement::single`] without one.
    pub fn parse(header: Option<&str>) -> Result<Placement, String> {
        let Some(value) = header else {
            return Ok(Placement::single());
        };
        let mut words = value.split_ascii_whitespace();
        match words.next() {
            Some(PLACEMENT_SCHEME) => {}
            other => {
                return Err(format!(
                    "{PLACEMENT_HEADER}: `{}` is not a placement scheme this build knows \
                     ({PLACEMENT_SCHEME})",
                    other.unwrap_or_default()
                ))
            }
        }
        let (mut group, mut groups, mut nsgroups, mut pins) = (None, None, 0, String::new());
        for word in words {
            let number = |v: &str| {
                v.parse::<usize>()
                    .map_err(|_| format!("{PLACEMENT_HEADER}: `{word}` is not a number"))
            };
            match word.split_once('=') {
                Some(("group", v)) => group = Some(number(v)?),
                Some(("groups", v)) => groups = Some(number(v)?),
                Some(("nsgroups", v)) => nsgroups = number(v)?,
                Some(("pins", v)) => pins = v.to_string(),
                // What a later build adds under the same scheme does not
                // change where a tenant lives.
                _ => {}
            }
        }
        match (group, groups) {
            (Some(group), Some(groups)) if group < groups.saturating_add(nsgroups) => {
                Ok(Placement {
                    group,
                    groups,
                    nsgroups,
                    pins,
                })
            }
            _ => Err(format!(
                "{PLACEMENT_HEADER}: `{value}` names no group of a number of groups"
            )),
        }
    }

    /// Whether a standby that states `asked` may read the group whose
    /// placement this is: only when the two are one. `Err`: why not, for the
    /// standby's operator.
    pub fn admits(&self, asked: &Placement) -> Result<(), String> {
        if self == asked {
            return Ok(());
        }
        // Short: a standby shows its operator the start of what a source
        // answers, and the two settings are what they need to read.
        Err(format!(
            "this source node is {self} and the standby reads it as {asked}: both clusters need \
             the same QUEEN_RAFT_GROUPS, QUEEN_NAMESPACE_GROUPS and QUEEN_TENANT_GROUPS"
        ))
    }

    /// Whether the source that answered with `header` is the group this
    /// standby group replays, placed as this standby places its own. A
    /// standby of one group asks nothing of its source's answer: a source
    /// that states no placement is every release before this check, and one
    /// that has several groups has refused the call already.
    pub fn check_answer(&self, header: Option<&str>) -> Result<(), String> {
        if self.is_single() {
            return Ok(());
        }
        let Some(header) = header else {
            return Err(format!(
                "the source did not state its tenant placement, and this standby reads as \
                 {self}: the source runs a release that does not check a standby's raft groups. \
                 A standby of several groups needs a source of this release or a later one"
            ));
        };
        let theirs = Placement::parse(Some(header))?;
        if theirs == *self {
            return Ok(());
        }
        Err(format!(
            "the source answered as {theirs}, and this standby reads as {self}: both clusters \
             need the same QUEEN_RAFT_GROUPS, QUEEN_NAMESPACE_GROUPS and QUEEN_TENANT_GROUPS"
        ))
    }
}

/// The most a source reads into one answer unless the standby asks for less.
/// One entry is always sent whole, however large.
pub const MAX_BYTES_DEFAULT: usize = 8 << 20;
/// The longest a source holds a call that has nothing to send.
pub const WAIT_MS_MAX: u64 = 30_000;

/// The standby's call.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Request {
    /// The source index of the last entry the standby applied (0: none).
    pub after: u64,
    /// Its term in the source's log (0 with `after` 0).
    #[serde(rename = "afterTerm")]
    pub after_term: u64,
    /// Stop adding entries to the answer past this many bytes.
    #[serde(rename = "maxBytes", default)]
    pub max_bytes: u64,
    /// With nothing to send, wait this long for the source to apply more.
    #[serde(rename = "waitMs", default)]
    pub wait_ms: u64,
    /// Who asks: a name for the source's log and its hold on the entries this
    /// standby still needs.
    #[serde(default)]
    pub reader: String,
    /// Read nothing: only tell this node how far the standby has got, so it
    /// keeps the entries after that. A standby reads ONE source node and
    /// tells the others this way, so any of them can take over the reads.
    #[serde(
        rename = "holdOnly",
        default,
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub hold_only: bool,
}

/// The seed's call ([`SNAPSHOT_PATH`]).
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SeedRequest {
    /// Who asks: the name the seeded standby will read under
    /// ([`Request::reader`]). The node that sends the snapshot holds its log
    /// for that name from the snapshot's position on. Empty (or no body at
    /// all): nobody reads after this snapshot, and nothing is held.
    #[serde(default)]
    pub reader: String,
}

/// A standby catalog leader's call ([`CATALOG_PATH`]).
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CatalogRequest {
    /// Return logical catalog rows with version strictly above `since`.
    #[serde(default)]
    pub since: u64,
}

/// The source catalog member's answer to [`CatalogRequest`].
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct CatalogAnswer {
    pub version: u64,
    #[serde(default)]
    pub rows: Vec<crate::rsm::catalog::CatalogRow>,
}

/// One application entry of the source's log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceEntry {
    pub index: u64,
    pub term: u64,
    /// The entry in stored form ([`full_entry`] reads it).
    pub stored: Bytes,
}

/// The source's answer. See the module header.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    Entries {
        entries: Vec<SourceEntry>,
        /// Every application entry at or below this index is in `entries` or
        /// was read before.
        upto: u64,
        applied: u64,
        purged: u64,
    },
    Purged {
        purged: u64,
        applied: u64,
    },
    Mismatch {
        index: u64,
        /// `None`: the source's log does not reach `index`.
        source_term: Option<u64>,
        applied: u64,
        purged: u64,
    },
}

const MAGIC: &[u8; 4] = b"QLNK";
const VERSION: u8 = 1;
const STATUS_ENTRIES: u8 = 0;
const STATUS_PURGED: u8 = 1;
const STATUS_MISMATCH: u8 = 2;

fn bad(what: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.into())
}

impl Answer {
    pub fn encode(&self) -> Vec<u8> {
        let (status, applied, purged, a, b, entries): (u8, u64, u64, u64, u64, &[SourceEntry]) =
            match self {
                Answer::Entries {
                    entries,
                    upto,
                    applied,
                    purged,
                } => (STATUS_ENTRIES, *applied, *purged, *upto, 0, entries),
                Answer::Purged { purged, applied } => (STATUS_PURGED, *applied, *purged, 0, 0, &[]),
                Answer::Mismatch {
                    index,
                    source_term,
                    applied,
                    purged,
                } => (
                    STATUS_MISMATCH,
                    *applied,
                    *purged,
                    *index,
                    source_term.unwrap_or(u64::MAX),
                    &[],
                ),
            };
        let size: usize = entries.iter().map(|e| 20 + e.stored.len()).sum();
        let mut w = Writer::with_capacity(4 + 2 + 32 + 4 + size);
        for byte in MAGIC {
            w.u8(*byte);
        }
        w.u8(VERSION);
        w.u8(status);
        w.u64(applied);
        w.u64(purged);
        w.u64(a);
        w.u64(b);
        w.u32(entries.len() as u32);
        for e in entries {
            w.u64(e.index);
            w.u64(e.term);
            w.blob(&e.stored);
        }
        w.into_inner()
    }

    /// Read an answer. The entries are slices of `bytes` (no copy).
    pub fn decode(bytes: &Bytes) -> io::Result<Answer> {
        let field = |e| bad(format!("link answer: {e:?}"));
        let mut r = Reader::new(bytes);
        for byte in MAGIC {
            if r.u8("magic").map_err(field)? != *byte {
                return Err(bad("link answer: not a link answer"));
            }
        }
        let version = r.u8("version").map_err(field)?;
        if version != VERSION {
            return Err(bad(format!(
                "link answer: version {version}, and this build reads {VERSION}"
            )));
        }
        let status = r.u8("status").map_err(field)?;
        let applied = r.u64("applied").map_err(field)?;
        let purged = r.u64("purged").map_err(field)?;
        let a = r.u64("a").map_err(field)?;
        let b = r.u64("b").map_err(field)?;
        let n = r.u32("count").map_err(field)? as usize;
        let mut entries = Vec::with_capacity(n.min(4096));
        for _ in 0..n {
            let index = r.u64("entry index").map_err(field)?;
            let term = r.u64("entry term").map_err(field)?;
            let len = r.u32("entry len").map_err(field)? as usize;
            if len > r.remaining() {
                return Err(bad("link answer: an entry runs past the answer"));
            }
            let at = bytes.len() - r.remaining();
            r.skip(len, "entry").map_err(field)?;
            entries.push(SourceEntry {
                index,
                term,
                stored: bytes.slice(at..at + len),
            });
        }
        if !r.done() {
            return Err(bad("link answer: trailing bytes"));
        }
        match status {
            STATUS_ENTRIES => Ok(Answer::Entries {
                entries,
                upto: a,
                applied,
                purged,
            }),
            STATUS_PURGED if entries.is_empty() => Ok(Answer::Purged { purged, applied }),
            STATUS_MISMATCH if entries.is_empty() => Ok(Answer::Mismatch {
                index: a,
                source_term: (b != u64::MAX).then_some(b),
                applied,
                purged,
            }),
            other => Err(bad(format!("link answer: status {other}"))),
        }
    }
}

/// The planned entry of a stored-form entry:
///
/// ```text
/// pf_len:u32 | payload-free entry | n:u32 | n × ( zstd:u8 | len:u32 | bytes )
/// ```
///
/// The payload-free entry is decoded (its checksum and every field checked),
/// and each `Append` takes its payload back, decompressed when it was stored
/// compressed. A payload-free `Append` carries the length of the frame its
/// payload makes; a payload that does not make that length is refused, so a
/// payload attached to the wrong append is an error here and never a message
/// on the standby.
pub fn full_entry(stored: &[u8]) -> io::Result<Entry> {
    /// The bytes still to read.
    struct Rest<'a>(&'a [u8]);
    impl<'a> Rest<'a> {
        fn take(&mut self, n: usize) -> io::Result<&'a [u8]> {
            if n > self.0.len() {
                return Err(bad("stored entry truncated"));
            }
            let (head, tail) = self.0.split_at(n);
            self.0 = tail;
            Ok(head)
        }
        fn u32(&mut self) -> io::Result<usize> {
            let b = self.take(4)?;
            Ok(u32::from_le_bytes(b.try_into().expect("4 bytes")) as usize)
        }
    }
    let mut rest = Rest(stored);

    let pf_len = rest.u32()?;
    let mut entry = decode_entry(rest.take(pf_len)?)
        .map_err(|e| bad(format!("stored entry does not decode: {e:?}")))?;
    let n = rest.u32()?;
    let appends = entry
        .effects
        .iter()
        .filter(|e| matches!(e, Effect::Append { .. }))
        .count();
    if n != appends {
        return Err(bad(format!(
            "stored entry: {n} payloads for {appends} appends"
        )));
    }
    for eff in entry.effects.iter_mut() {
        let Effect::Append { count, blob, .. } = eff else {
            continue;
        };
        let zstd = match rest.take(1)?[0] {
            0 => false,
            1 => true,
            other => return Err(bad(format!("stored entry: payload flag {other}"))),
        };
        let len = rest.u32()?;
        let bytes = rest.take(len)?;
        let payload = if zstd {
            crate::rsm::qlog::codec::decompress(bytes)?
        } else {
            bytes.to_vec()
        };
        let want = match <[u8; 4]>::try_from(blob.as_slice()) {
            Ok(b) => u32::from_le_bytes(b) as usize,
            Err(_) => return Err(bad("stored entry: an append is not payload-free")),
        };
        if crate::rsm::segments::frame::encoded_len(*count, payload.len()) != want {
            return Err(bad(
                "stored entry: a payload is not the length its append names",
            ));
        }
        *blob = payload;
    }
    if !rest.0.is_empty() {
        return Err(bad("stored entry has trailing bytes"));
    }
    Ok(entry)
}

/// What a rebuilt entry weighs in memory, near enough: its payloads, and a
/// little for each effect.
pub fn entry_weight(e: &Entry) -> usize {
    e.effects
        .iter()
        .map(|eff| match eff {
            Effect::Append { blob, .. } => 64 + blob.len(),
            _ => 64,
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(index: u64, len: usize) -> SourceEntry {
        SourceEntry {
            index,
            term: 3,
            stored: Bytes::from(vec![index as u8; len]),
        }
    }

    #[test]
    fn every_answer_round_trips() {
        for a in [
            Answer::Entries {
                entries: vec![entry(5, 0), entry(9, 300), entry(10, 1)],
                upto: 11,
                applied: 12,
                purged: 2,
            },
            Answer::Entries {
                entries: Vec::new(),
                upto: 4,
                applied: 4,
                purged: 0,
            },
            Answer::Purged {
                purged: 900,
                applied: 1_000,
            },
            Answer::Mismatch {
                index: 41,
                source_term: Some(6),
                applied: 50,
                purged: 3,
            },
            Answer::Mismatch {
                index: 41,
                source_term: None,
                applied: 30,
                purged: 0,
            },
        ] {
            let bytes = Bytes::from(a.encode());
            assert_eq!(Answer::decode(&bytes).expect("decode"), a);
        }
    }

    #[test]
    fn a_damaged_answer_is_an_error() {
        let whole = Answer::Entries {
            entries: vec![entry(5, 64)],
            upto: 5,
            applied: 5,
            purged: 0,
        }
        .encode();
        for cut in [0, 3, 5, 20, whole.len() - 1] {
            assert!(
                Answer::decode(&Bytes::copy_from_slice(&whole[..cut])).is_err(),
                "an answer cut at {cut} was read"
            );
        }
        let mut other = whole.clone();
        other[4] = VERSION + 1;
        assert!(Answer::decode(&Bytes::from(other)).is_err());
        let mut longer = whole;
        longer.push(0);
        assert!(Answer::decode(&Bytes::from(longer)).is_err());
    }

    fn placed(group: usize, groups: usize, pins: &str) -> Placement {
        Placement {
            group,
            groups,
            nsgroups: 0,
            pins: pins.to_string(),
        }
    }

    #[test]
    fn a_namespace_group_states_its_count_and_an_older_cluster_reads_none() {
        let ns = Placement {
            group: 2,
            groups: 1,
            nsgroups: 2,
            pins: String::new(),
        };
        let h = ns.header();
        assert_eq!(h, "v1 group=2 groups=1 nsgroups=2");
        assert_eq!(Placement::parse(Some(&h)).unwrap(), ns);
        // Without namespace groups the header is what it always was.
        assert_eq!(placed(1, 3, "").header(), "v1 group=1 groups=3");
        // A group past every group is refused, with them or without.
        assert!(Placement::parse(Some("v1 group=3 groups=1 nsgroups=2")).is_err());
        assert!(Placement::parse(Some("v1 group=1 groups=1")).is_err());
        // Two clusters that differ only in namespace groups do not link.
        let other = Placement {
            nsgroups: 3,
            ..ns.clone()
        };
        assert!(ns.admits(&other).is_err());
    }

    #[test]
    fn a_placement_round_trips_and_no_header_is_one_group() {
        assert_eq!(Placement::parse(None).unwrap(), Placement::single());
        assert!(Placement::single().is_single());
        for p in [
            Placement::single(),
            placed(0, 3, ""),
            placed(2, 3, ""),
            placed(1, 4, "9f2c0a11d4e5b6c7"),
        ] {
            assert_eq!(Placement::parse(Some(&p.header())).unwrap(), p, "{p}");
        }
        assert_eq!(placed(1, 3, "ab").header(), "v1 group=1 groups=3 pins=ab");
        // A word a later build adds is not this build's to refuse.
        assert_eq!(
            Placement::parse(Some("v1 group=1 groups=3 epoch=7")).unwrap(),
            placed(1, 3, "")
        );
        for bad in [
            "",
            "v2 group=0 groups=1",
            "v1",
            "v1 group=1",
            "v1 groups=3",
            "v1 group=3 groups=3",
            "v1 group=0 groups=0",
            "v1 group=x groups=3",
        ] {
            assert!(Placement::parse(Some(bad)).is_err(), "`{bad}` was read");
        }
    }

    #[test]
    fn a_source_group_admits_only_its_counterpart() {
        let source = placed(1, 3, "ab");
        assert!(source.admits(&placed(1, 3, "ab")).is_ok());
        for other in [
            Placement::single(),
            placed(0, 3, "ab"),
            placed(1, 2, "ab"),
            placed(1, 3, ""),
            placed(1, 3, "cd"),
        ] {
            let why = source.admits(&other).expect_err("another placement");
            assert!(why.contains("QUEEN_RAFT_GROUPS"), "{why}");
        }
        // One group on both sides, as every link was: nothing is asked.
        assert!(Placement::single().admits(&Placement::single()).is_ok());
        // A standby of one group pointed at a source of several.
        assert!(placed(0, 3, "").admits(&Placement::single()).is_err());
    }

    #[test]
    fn a_standby_of_several_groups_needs_its_source_to_say_where_it_is() {
        let standby = placed(1, 3, "");
        assert!(standby.check_answer(Some("v1 group=1 groups=3")).is_ok());
        assert!(standby.check_answer(Some("v1 group=1 groups=4")).is_err());
        assert!(standby.check_answer(Some("v1 group=0 groups=3")).is_err());
        assert!(standby
            .check_answer(Some("v1 group=1 groups=3 pins=ab"))
            .is_err());
        assert!(standby.check_answer(Some("v2 group=1 groups=3")).is_err());
        // A source of a release before the check says nothing.
        let why = standby.check_answer(None).expect_err("no placement stated");
        assert!(why.contains("did not state"), "{why}");
        // A standby of one group reads such a source as it always did.
        assert!(Placement::single().check_answer(None).is_ok());
        assert!(Placement::single()
            .check_answer(Some("v1 group=0 groups=1"))
            .is_ok());
    }
}
