//! Which member of a group on other nodes a call asks first.
//!
//! Any member can take any call: one that does not lead sends it on to the
//! leader, or says that it cannot. So a call asks one member, and the next one
//! only when that did not take it.
//!
//! A node whose process is stopped, or whose machine hangs, takes the
//! connection and never answers. The call to it runs into its deadline, and
//! what that showed is for the calls after it: they ask this member last, until
//! it has answered again. The first one they ask is the leader, when it is
//! known.
//!
//! Until 2026-12-23 every call began with the member that had answered last,
//! and a call without an answer changed nothing in that. While one node hung,
//! every call through this node to its group ran into its deadline, although
//! the group had a new leader after a second or two.

use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicU64, AtomicUsize};

/// The members of one group, by their index, in the order a call asks them.
/// Every call reads it and says what came of it. No call waits for another.
pub(super) struct Asking {
    /// The one to begin with.
    first: AtomicUsize,
    members: Vec<Member>,
}

#[derive(Default)]
struct Member {
    /// How many calls it has answered.
    answers: AtomicU64,
    /// A call that begins after `n` answers waits for answer `n + 1` or a later
    /// one. The highest number that a call waited for in vain.
    owed: AtomicU64,
}

impl Asking {
    pub(super) fn new(members: usize) -> Asking {
        Asking {
            first: AtomicUsize::new(0),
            members: (0..members).map(|_| Member::default()).collect(),
        }
    }

    /// Every member once: from the first one on, and the silent ones last.
    pub(super) fn order(&self) -> Vec<usize> {
        let n = self.members.len();
        let first = self.first.load(Relaxed);
        let (silent, mut order): (Vec<usize>, Vec<usize>) = (0..n)
            .map(|k| (first + k) % n)
            .partition(|&i| self.is_silent(i));
        order.extend(silent);
        order
    }

    /// Calls begin with member `i` from now on.
    pub(super) fn start_with(&self, i: usize) {
        self.first.store(i, Relaxed);
    }

    /// Whether member `i` has answered no call since one got no answer from it.
    pub(super) fn is_silent(&self, i: usize) -> bool {
        let member = &self.members[i];
        member.owed.load(Relaxed) > member.answers.load(Relaxed)
    }

    /// A call to member `i` begins. To be taken before the first wait of the
    /// call: a caller that gives up drops it with the rest.
    pub(super) fn begin(&self, i: usize) -> Unanswered<'_> {
        let member = &self.members[i];
        Unanswered {
            member,
            waits_for: member.answers.load(Relaxed) + 1,
        }
    }
}

/// A call to a member that has not answered it yet. One that ends so makes the
/// member a silent one, unless it has answered another call meanwhile.
///
/// That a client gives up its wait for a message is normal, and says nothing of
/// the member it waited at. Where that member had no other call to answer, it is
/// taken for silent all the same: the calls after it go by another member, which
/// sends them on.
pub(super) struct Unanswered<'a> {
    member: &'a Member,
    /// See [`Member::owed`].
    waits_for: u64,
}

impl Unanswered<'_> {
    /// The member answered, whatever it said.
    pub(super) fn answered(self) {
        self.member.answers.fetch_add(1, Relaxed);
    }
}

impl Drop for Unanswered<'_> {
    fn drop(&mut self) {
        // After an answer, to this call or to a later one, it is not owed.
        self.member.owed.fetch_max(self.waits_for, Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A member that gave no answer is asked last, by every call until it has
    /// answered one. Until 2026-12-23 each call began with the member that had
    /// answered last, also when that did not answer any more.
    #[test]
    fn a_member_that_gave_no_answer_is_asked_last_until_it_answers() {
        let asking = Asking::new(3);
        assert_eq!(asking.order(), [0, 1, 2]);
        asking.begin(0).answered();
        assert_eq!(asking.order(), [0, 1, 2]);
        drop(asking.begin(0));
        assert_eq!(asking.order(), [1, 2, 0]);
        asking.begin(1).answered();
        assert_eq!(asking.order(), [1, 2, 0], "what 1 says tells nothing of 0");
        asking.begin(0).answered();
        assert_eq!(asking.order(), [0, 1, 2]);
    }

    /// A client that gives up its wait for a message changes nothing at a
    /// member that has answered others since the wait began, and a wait from
    /// before does not hide that it is silent now.
    #[test]
    fn a_wait_that_is_given_up_tells_only_of_the_time_since_it_began() {
        let asking = Asking::new(3);
        let (early, late) = (asking.begin(0), asking.begin(0));
        asking.begin(0).answered();
        drop(early);
        assert_eq!(asking.order(), [0, 1, 2]);
        drop(asking.begin(0));
        assert_eq!(asking.order(), [1, 2, 0]);
        drop(late);
        assert_eq!(asking.order(), [1, 2, 0]);
        asking.begin(0).answered();
        assert_eq!(asking.order(), [0, 1, 2]);
    }

    /// The leader is asked first, also after others have answered. One that is
    /// silent is not, whoever names it.
    #[test]
    fn the_named_member_is_the_first_unless_it_is_silent() {
        let asking = Asking::new(3);
        asking.start_with(2);
        assert_eq!(asking.order(), [2, 0, 1]);
        asking.begin(0).answered();
        assert_eq!(asking.order(), [2, 0, 1]);
        drop(asking.begin(2));
        asking.start_with(2);
        assert_eq!(asking.order(), [0, 1, 2]);
        asking.begin(2).answered();
        assert_eq!(asking.order(), [2, 0, 1]);
    }

    /// When none of them answers, each is asked as before.
    #[test]
    fn a_group_of_silent_members_is_asked_all_the_same() {
        let asking = Asking::new(3);
        for i in 0..3 {
            drop(asking.begin(i));
        }
        assert_eq!(asking.order(), [0, 1, 2]);
        assert!(Asking::new(0).order().is_empty());
    }
}
