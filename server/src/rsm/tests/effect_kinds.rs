//! A change type ([`Effect`]) added later is met wherever one is told from
//! another: every size counts what it holds, and every `match` names it.
//!
//! Until 2026-12-22 most of those places ended in `_ =>`, four of them sizes,
//! so a new type compiled with all of them as they were. A move's rows
//! (`ImportRows`) weighed 64 bytes a page in the raft log's cache, and
//! `CountersRaise` was left out of the planner's own numbers until a
//! sub-cluster stopped on it.

use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;

use super::samples;
use crate::rsm::effect::{Effect, ImportedRow};
use crate::rsm::entry::Entry;
use crate::rsm::link::wire::entry_weight;
use crate::rsm::replicator::raft::log_store;
use crate::rsm::replicator::raft::types::AppEntry;
use crate::rsm::store::{keys, Keyspace};

const MIB: usize = 1 << 20;

fn entry_of(effects: Vec<Effect>) -> Entry {
    let mut e = Entry::new(1_768_000_000_000_000, 1, 1);
    e.effects = effects;
    e
}

/// One page of a move's rows: 2 MiB of them (`QUEEN_MOVE_PAGE_BYTES`).
fn page_of_rows() -> Entry {
    let row = |i: usize| ImportedRow {
        ks: Keyspace::Kv.slot() as u8,
        key: keys::kv(samples::T0, "billing", &format!("row-{i}")),
        value: Some(vec![7; 2048]),
    };
    entry_of(vec![Effect::ImportRows {
        rows: (0..1024).map(row).collect(),
    }])
}

/// The raft log keeps in memory what a node that lags still needs, up to
/// `QUEEN_RAFT_LOG_CACHE_MB`. With a page counted as 64 bytes, a node that
/// came back during a move let the cache take the whole copy.
#[test]
fn a_page_of_a_moves_rows_counts_in_the_log_cache() {
    let page = Arc::new(page_of_rows());
    let held = AppEntry::recovered(page.clone()).mem_bytes();
    assert!((2 * MIB..3 * MIB).contains(&held), "{held} B");
    // The leader's own, with the encodings it is about to get.
    let held = AppEntry::proposed(page, Vec::new()).mem_bytes();
    assert!((4 * MIB..6 * MIB).contains(&held), "{held} B");
}

/// The log writer syncs at most 4 MiB of entries in one group, on the leader
/// too: its own entries are not encoded yet when they are counted.
#[test]
fn a_page_of_a_moves_rows_counts_in_the_log_writers_group() {
    let page = Arc::new(page_of_rows());
    let bytes = log_store::app_size(&AppEntry::proposed(page, Vec::new()));
    assert!((2 * MIB..3 * MIB).contains(&bytes), "{bytes} B");
}

/// A standby rebuilds at most 64 MiB of its source's entries ahead of apply.
#[test]
fn a_page_of_a_moves_rows_weighs_in_the_standbys_window() {
    let weight = entry_weight(&page_of_rows());
    assert!((2 * MIB..3 * MIB).contains(&weight), "{weight} B");
}

/// Every size starts from the encoder's own count, so what a type or a field
/// writes is counted: the count is the length of what is written.
#[test]
fn every_change_is_counted_as_it_is_written() {
    for (kind, change) in samples::all_effect_samples() {
        assert_eq!(change.encoded_len(), change.encode_body().len(), "{kind:?}");
    }
}

/// `source` with every comment, string and character literal blanked. Each
/// other byte stays where it is, and so does each line.
fn code_of(source: &str) -> Vec<u8> {
    let mut code = source.as_bytes().to_vec();
    let mut at = 0;
    while at < code.len() {
        let in_word = at > 0 && is_word(code[at - 1]);
        let len = not_code(&code[at..], in_word);
        for c in &mut code[at..at + len] {
            if *c != b'\n' {
                *c = b' ';
            }
        }
        at += len.max(1);
    }
    code
}

fn is_word(c: u8) -> bool {
    c.is_ascii_alphanumeric() || c == b'_'
}

/// How much of the start of `rest` is a comment or a literal.
fn not_code(rest: &[u8], in_word: bool) -> usize {
    let past = |from: usize, end: &[u8]| {
        let found = rest[from..].windows(end.len()).position(|w| w == end);
        found.map_or(rest.len(), |p| from + p + end.len())
    };
    match rest[0] {
        b'/' if rest.starts_with(b"//") => past(0, b"\n"),
        b'/' if rest.starts_with(b"/*") => past(2, b"*/"),
        b'"' => {
            let mut at = 1;
            while at < rest.len() && rest[at] != b'"' {
                at += if rest[at] == b'\\' { 2 } else { 1 };
            }
            (at + 1).min(rest.len())
        }
        // `'\n'` or `'x'`; `'a` alone is a lifetime.
        b'\'' if rest.get(1) == Some(&b'\\') => past(3, b"'"),
        b'\'' => (2..=5)
            .find(|n| rest.get(*n) == Some(&b'\''))
            .filter(|n| std::str::from_utf8(&rest[1..*n]).is_ok_and(|s| s.chars().count() == 1))
            .map_or(0, |n| n + 1),
        b'r' | b'b' if !in_word => {
            let r = if rest[0] == b'b' { 1 } else { 0 };
            let hashes = rest[(r + 1).min(rest.len())..]
                .iter()
                .take_while(|c| **c == b'#')
                .count();
            let open = r + 1 + hashes;
            if rest.get(r) != Some(&b'r') || rest.get(open) != Some(&b'"') {
                return 0;
            }
            past(open + 1, format!("\"{}", "#".repeat(hashes)).as_bytes())
        }
        _ => 0,
    }
}

/// The first position in `within` where `stop` holds outside every bracket
/// opened there; its end when there is none.
fn outside_brackets(code: &[u8], within: Range<usize>, stop: impl Fn(&[u8]) -> bool) -> usize {
    let mut depth = 0i32;
    for at in within.clone() {
        if depth == 0 && stop(&code[at..]) {
            return at;
        }
        match code[at] {
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => depth -= 1,
            _ => {}
        }
    }
    within.end
}

/// A `match` that tells changes apart.
#[derive(Debug, PartialEq)]
struct Told {
    line: usize,
    /// How many types its arms name.
    named: usize,
    /// The line of the arm that takes every other one.
    rest: Option<usize>,
}

fn told_apart(source: &str) -> Vec<Told> {
    let code = code_of(source);
    let line = |at: usize| 1 + code[..at].iter().filter(|c| **c == b'\n').count();
    let mut out = Vec::new();
    for at in 0..code.len() {
        if !code[at..].starts_with(b"match")
            || (at > 0 && is_word(code[at - 1]))
            || code.get(at + 5).is_some_and(|c| is_word(*c))
        {
            continue;
        }
        let open = outside_brackets(&code, at + 5..code.len(), |c| c[0] == b'{');
        if open == code.len() {
            continue;
        }
        let end = outside_brackets(&code, open + 1..code.len(), |c| c[0] == b'}');
        let (mut named, mut rest) = (BTreeSet::new(), None);
        let mut arm = open + 1;
        loop {
            let arrow = outside_brackets(&code, arm..end, |c| c.starts_with(b"=>"));
            if arrow == end {
                break;
            }
            let pattern = String::from_utf8_lossy(&code[arm..arrow]).into_owned();
            let pattern = pattern.split(" if ").next().unwrap_or_default();
            named.extend(pattern.split("Effect::").skip(1).map(|name| {
                name.split(|c: char| !c.is_alphanumeric())
                    .next()
                    .unwrap_or_default()
                    .to_string()
            }));
            // `_`, or a name for whatever comes.
            let whole = pattern.trim();
            if whole.starts_with(|c: char| c == '_' || c.is_lowercase())
                && whole.bytes().all(is_word)
            {
                rest = Some(line(arrow));
            }
            // Past its body: a block, or all up to a comma.
            let body = outside_brackets(&code, arrow + 2..end, |c| !c[0].is_ascii_whitespace());
            arm = if code[body] == b'{' {
                let past = outside_brackets(&code, body + 1..end, |c| c[0] == b'}') + 1;
                let next = outside_brackets(&code, past..end, |c| !c[0].is_ascii_whitespace());
                next + usize::from(code[next] == b',')
            } else {
                outside_brackets(&code, body..end, |c| c[0] == b',') + 1
            };
            if arm >= end {
                break;
            }
        }
        if !named.is_empty() {
            out.push(Told {
                line: line(at),
                named: named.len(),
                rest,
            });
        }
    }
    out
}

/// A `match` that gives four types or more an arm of their own decides
/// something for each type: it names them all, so the compiler asks about the
/// next one. One that picks out up to three may leave the others to `_`.
#[test]
fn a_match_that_tells_changes_apart_names_every_one() {
    // The scan sees what it is for.
    let old = r##"
        fn size(e: &Effect) -> usize {
            // Effect::TimerUpsert { .. } => 1, and `match e { _ => 0 }`
            match e {
                Effect::Append { blob, .. } => blob.len(),
                Effect::KvPut { value: v, .. } | Effect::DlqInsert { payload: v, .. } => v.len(),
                Effect::FlagSet { key, value } if key != "=> {" => {
                    match value.first() { Some(b'{') => 1, _ => r#"_ => ""#.len() }
                }
                _ => 64,
            }
        }"##;
    let told = |rest| {
        vec![Told {
            line: 4,
            named: 4,
            rest,
        }]
    };
    assert_eq!(told_apart(old), told(Some(10)));
    let bound = old.replace("_ => 64", "other => other.len()");
    assert_eq!(told_apart(&bound), told(Some(10)));
    let named = old.replace("_ => 64", "Effect::KvPut { .. } => 64");
    assert_eq!(told_apart(&named), told(None));

    let mut files = Vec::new();
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    crate::config::tests::sources(&src, &mut files);
    let (mut all_named, mut bad) = (0, Vec::new());
    for (file, source) in files.iter().filter(|(_, s)| s.contains("Effect::")) {
        for t in told_apart(source) {
            match t.rest {
                None => all_named += usize::from(t.named >= 30),
                Some(rest) if t.named >= 4 => bad.push(format!(
                    "{file}:{rest}: a match (line {}) that names {} types leaves the others to this arm",
                    t.line, t.named
                )),
                Some(_) => {}
            }
        }
    }
    // It reads the sources too: it finds the ones known to be whole.
    assert!(all_named >= 7, "the scan found {all_named} whole matches");
    assert!(
        bad.is_empty(),
        "name every type, so that the compiler asks about the next one:\n{}",
        bad.join("\n")
    );
}
