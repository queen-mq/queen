//! Whether a list joined from several groups has every namespace, once.
//!
//! A list asks every group once, and each leaves out the namespaces that it
//! does not serve ([`crate::rsm::moving::Asleep`]). While a namespace changes
//! hands, nobody may have it in its part, or two:
//!
//! - its old group has given it away, and its new one has not taken it yet;
//! - the two were read at two moments, each while the other one had it, or each
//!   while it had it itself;
//! - the node that answered for one of them is behind, and does not know yet
//!   that the namespace came or left, however long ago the move was over.
//!
//! So each part says which namespaces it has, and where the others live by its
//! own rows ([`Lives`]). The router puts that together ([`unsettled`]) and asks
//! again for the parts that do not fit; then the list is marked
//! ([`crate::rsm::facade::ApiOut::missing`]). During the copy the old group alone
//! has the namespace, and the list is whole.
//!
//! Until 2026-12-28 nobody looked: the list came without the queues of that
//! namespace, as if they were deleted, or had them twice.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::namespaces::{GroupPlace, CATALOG_KV_NS};
use crate::rsm::moving::{Here, OwnerRow};
use crate::rsm::store::{Reads, Result as StoreResult, TypedReads};

/// Where a namespace of a tenant lives, by the rows of one group.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Lives {
    /// "" is the tenant's home.
    pub namespace: String,
    pub group: usize,
    /// Of the owner row that says so. A higher one is a later word.
    pub version: u64,
    /// It lives in the group that says this, and its part has it.
    pub here: bool,
    /// It came or left while the part was read, which may have it or not.
    pub changed: bool,
}

/// What the rows of this group say of the namespaces of `tenant`.
pub fn lives_in<R: Reads + ?Sized>(
    r: &R,
    place: &GroupPlace,
    tenant: &str,
) -> StoreResult<Vec<Lives>> {
    let me = place.group;
    let mut out: Vec<Lives> = Vec::new();
    r.scan_kv(
        tenant,
        CATALOG_KV_NS,
        "ns/",
        None,
        usize::MAX,
        &mut |key, row| {
            let row = serde_json::from_slice(&row.value)
                .ok()
                .and_then(|v: serde_json::Value| OwnerRow::from_json(&v));
            if let (Some(ns), Some(row)) = (key.strip_prefix("ns/"), row) {
                let (group, version, here) = match row.here(me) {
                    Here::Active | Here::Frozen { .. } => (me, row.version, true),
                    // The row has the version the namespace will have here.
                    Here::Arriving { from } => (from, row.version.saturating_sub(1), false),
                    Here::Moved { to } | Here::Elsewhere { group: to } => (to, row.version, false),
                };
                out.push(Lives {
                    namespace: ns.to_string(),
                    group,
                    version,
                    here,
                    changed: false,
                });
            }
            true
        },
    )?;
    // A home that never moved has no row.
    if place.default_group(tenant) == me && !out.iter().any(|l| l.namespace.is_empty()) {
        out.push(Lives {
            namespace: String::new(),
            group: me,
            version: 1,
            here: true,
            changed: false,
        });
    }
    Ok(out)
}

/// What one group says, by namespace.
struct Said<'a>(BTreeMap<&'a str, &'a Lives>);

impl<'a> Said<'a> {
    fn of(lives: &'a [Lives]) -> Said<'a> {
        Said(lives.iter().map(|l| (l.namespace.as_str(), l)).collect())
    }

    /// The home has a namespace of which it says nothing: one without a row
    /// lives there.
    fn has_unsaid(&self, ns: &str) -> bool {
        !self.0.contains_key(ns) && self.0.get("").is_some_and(|home| home.here)
    }

    /// The version at which this group has `ns`. One without a row is at 1.
    fn has(&self, ns: &str) -> Option<u64> {
        match self.0.get(ns) {
            Some(l) => l.here.then_some(l.version),
            None => self.has_unsaid(ns).then_some(1),
        }
    }
}

/// What a group says of a part that it read between `before` and `after`.
pub fn throughout(before: &[Lives], after: Vec<Lives>) -> Vec<Lives> {
    if before == after {
        return after;
    }
    let (was, is) = (Said::of(before), Said::of(&after));
    let gone = before.iter().filter(|l| !is.0.contains_key(&*l.namespace));
    let said = after.iter().chain(gone).map(|l| {
        let changed = was.has(&l.namespace) != is.has(&l.namespace);
        Lives {
            here: l.here && !changed,
            changed,
            ..l.clone()
        }
    });
    said.collect()
}

/// The groups whose parts of a list do not fit together.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Unsettled {
    /// To ask again: each should have a namespace that nobody has, or may have
    /// one that another group has.
    pub groups: BTreeSet<usize>,
    /// Those of them whose part has a namespace that is another group's by now.
    pub behind: BTreeSet<usize>,
}

/// `parts`: what each group that answered said, `None` for one of a release
/// before 2026-12-28, which does not say.
pub fn unsettled(parts: &[(usize, Option<&[Lives]>)]) -> Unsettled {
    let mut out = Unsettled::default();
    let said: BTreeMap<usize, Option<Said>> = parts
        .iter()
        .map(|(g, lives)| (*g, lives.map(Said::of)))
        .collect();
    let said_of = |g: usize| said.get(&g).and_then(Option::as_ref);
    // Each namespace that somebody names, with the latest word on it.
    let mut words: BTreeMap<&str, &Lives> = BTreeMap::new();
    for (g, lives) in parts {
        for l in lives.iter().copied().flatten() {
            let word = words.entry(&l.namespace).or_insert(l);
            if (l.here, l.version) > (word.here, word.version) {
                *word = l;
            }
            if l.changed {
                out.groups.insert(*g);
            }
        }
    }
    for (ns, word) in words {
        if word.here {
            let older = said.iter().filter(|(_, said)| {
                let has = said.as_ref().and_then(|said| said.has(ns));
                has.is_some_and(|version| version < word.version)
            });
            out.behind.extend(older.map(|(g, _)| *g));
        } else if !said_of(word.group).is_some_and(|said| said.has_unsaid(ns))
            && !matches!(said.get(&word.group), Some(None))
        {
            out.groups.insert(word.group);
        }
    }
    out.groups.extend(&out.behind);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(namespace: &str, group: usize, version: u64, here: bool) -> Lives {
        Lives {
            namespace: namespace.into(),
            group,
            version,
            here,
            changed: false,
        }
    }

    /// The groups to ask again, and those of them that are behind, by what
    /// groups 0, 1 and so on said. Group 0 is the tenant's home.
    fn of(parts: &[Option<Vec<Lives>>]) -> (Vec<usize>, Vec<usize>) {
        let parts: Vec<_> = parts
            .iter()
            .map(|said| said.as_deref())
            .enumerate()
            .collect();
        let out = unsettled(&parts);
        let list = |set: BTreeSet<usize>| set.into_iter().collect();
        (list(out.groups), list(out.behind))
    }

    const FITS: (Vec<usize>, Vec<usize>) = (Vec::new(), Vec::new());

    #[test]
    fn a_namespace_that_somebody_names_and_nobody_has_is_asked_for() {
        let home = || at("", 0, 1, true);
        let placed = || Some(vec![home(), at("a", 1, 2, false)]);
        assert_eq!(of(&[placed(), Some(vec![at("a", 1, 2, true)])]), FITS);
        // Group 1 answered, and does not know of it; or gave no answer.
        assert_eq!(of(&[placed(), Some(vec![])]), (vec![1], vec![]));
        assert_eq!(of(&[placed()]), (vec![1], vec![]));
        // It is of a release that does not say what it has.
        assert_eq!(of(&[placed(), None]), FITS);
        // It arrives in group 1 from the home, which has it without a row, and
        // then from group 2, which has it no more.
        let arrives = |from| Some(vec![at("a", from, 1, false)]);
        assert_eq!(of(&[Some(vec![home()]), arrives(0)]), FITS);
        let from_2 = [Some(vec![home()]), arrives(2), Some(vec![])];
        assert_eq!(of(&from_2), (vec![2], vec![]));
        // Given away and not taken: the later word names who should have it.
        let given = Some(vec![at("a", 1, 2, false)]);
        let gap = [Some(vec![]), arrives(2), given];
        assert_eq!(of(&gap), (vec![1], vec![]));
        // The home itself.
        let given = Some(vec![at("", 1, 2, false)]);
        let arrives = Some(vec![at("", 0, 1, false)]);
        assert_eq!(of(&[given, arrives]), (vec![1], vec![]));
    }

    #[test]
    fn of_two_groups_that_have_a_namespace_the_older_one_is_behind() {
        let home = || at("", 0, 1, true);
        let has = |g: usize, version| Some(vec![at("a", g, version, true)]);
        let placed = Some(vec![home(), at("a", 1, 2, false)]);
        assert_eq!(of(&[placed, has(1, 2), has(2, 3)]), (vec![1], vec![1]));
        // The home had it without a row, or never moved.
        let old = || Some(vec![home()]);
        assert_eq!(of(&[old(), has(1, 2)]), (vec![0], vec![0]));
        let took = Some(vec![at("", 1, 2, true)]);
        assert_eq!(of(&[old(), took]), (vec![0], vec![0]));
        // Placed there from its start, and not yet, or never, in the home's list.
        assert_eq!(of(&[old(), has(1, 1)]), FITS);
    }

    #[test]
    fn a_part_that_a_namespace_came_to_or_left_meanwhile_is_asked_for_again() {
        let (a, b) = (at("a", 1, 2, true), at("b", 1, 1, true));
        let both = || vec![a.clone(), b.clone()];
        assert_eq!(throughout(&both(), both()), both());
        let changed = |l: &Lives| Lives {
            here: false,
            changed: true,
            ..l.clone()
        };
        // It came, or it left and came back, which raises its version.
        let came = throughout(&[b.clone()], both());
        assert_eq!(came, [changed(&a), b.clone()]);
        let back = at("a", 1, 4, true);
        let after = vec![back.clone(), b.clone()];
        assert_eq!(throughout(&both(), after), [changed(&back), b.clone()]);
        // It left: its row says where to, or is gone.
        let left = at("a", 2, 3, false);
        let after = vec![left.clone(), b.clone()];
        let left = [changed(&left), b.clone()];
        assert_eq!(throughout(&both(), after), left);
        let gone = throughout(&both(), vec![b.clone()]);
        assert_eq!(gone, [b.clone(), changed(&a)]);
        // From the home, which had no row of it.
        let home = at("", 1, 1, true);
        let after = vec![home.clone(), at("a", 2, 2, false)];
        let from_home = throughout(&[home.clone()], after.clone());
        assert_eq!(from_home, [home.clone(), changed(&after[1])]);
        // A copy that begins to come in, and a freeze, change nothing.
        let copy = vec![b.clone(), at("a", 2, 1, false)];
        assert_eq!(throughout(&[b.clone()], copy.clone()), copy);
        let frozen = vec![home.clone(), at("a", 1, 1, true)];
        assert_eq!(throughout(&[home], frozen.clone()), frozen);
        // Whoever else has it, this part may have it too.
        let it = at("a", 2, 3, true);
        assert_eq!(
            of(&[None, Some(left.into()), Some(vec![it])]),
            (vec![1], vec![])
        );
    }
}
