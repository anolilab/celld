//! The ids that `newUniqueId` drew in this process moments ago.
//!
//! The first claim of such an id has no record to read and nothing under its
//! `ltx/` prefix to list: it has 128 random bits and is seconds old, and a claim
//! made elsewhere in those seconds leaves a marker that the claim here loses
//! against. The create-only write of the record also replaces the read. The claim
//! path skips both while every live lease writes the marker (see
//! `BucketOwnership::skips_reads_of_fresh_id`); this module only remembers which
//! ids are fresh.
//!
//! An id is taken once. A create that was rejected sends the cell through the
//! ordinary read, which finds what was written.

use std::collections::{HashMap, VecDeque};
use std::sync::{LazyLock, Mutex};

/// How long an id counts as fresh.
pub(crate) const FRESH_MS: u64 = 5_000;

/// The most ids remembered. Past it the oldest are forgotten, and their claims read
/// and list as they always did.
pub(crate) const FRESH_CAP: usize = 65_536;

type Id = [u8; 32];

#[derive(Default)]
struct Fresh {
    at: HashMap<Id, u64>,
    order: VecDeque<(Id, u64)>,
}

/// The ids of one process. Tests use their own, since the process's is shared.
#[derive(Default)]
pub(crate) struct FreshIds(Mutex<Fresh>);

impl FreshIds {
    fn note(&self, id: Id, now_ms: u64) {
        let mut fresh = self.0.lock().expect("fresh ids poisoned");
        fresh.at.insert(id, now_ms);
        fresh.order.push_back((id, now_ms));
        // What is old, or beyond the bound, is forgotten from the front. An entry
        // that a claim took leaves a stale pair in `order`, dropped here unnoticed.
        while let Some(&(oldest, at)) = fresh.order.front() {
            let expired = now_ms.saturating_sub(at) >= FRESH_MS;
            if !expired && fresh.order.len() <= FRESH_CAP {
                break;
            }
            fresh.order.pop_front();
            if fresh.at.get(&oldest) == Some(&at) {
                fresh.at.remove(&oldest);
            }
        }
    }

    fn take(&self, id: &Id, now_ms: u64) -> bool {
        self.0
            .lock()
            .expect("fresh ids poisoned")
            .at
            .remove(id)
            .is_some_and(|at| now_ms.saturating_sub(at) < FRESH_MS)
    }
}

static GLOBAL: LazyLock<FreshIds> = LazyLock::new(FreshIds::default);

/// An id was drawn by `newUniqueId` at `now_ms` (monotonic).
pub(crate) fn note(id: Id, now_ms: u64) {
    GLOBAL.note(id, now_ms);
}

/// Take the id: whether it was drawn here less than [`FRESH_MS`] ago, and not taken
/// before.
pub(crate) fn take(id: &Id, now_ms: u64) -> bool {
    GLOBAL.take(id, now_ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(n: u8) -> Id {
        [n; 32]
    }

    #[test]
    fn an_id_is_fresh_for_five_seconds_and_taken_once() {
        let ids = FreshIds::default();
        ids.note(id(1), 1_000);
        assert!(ids.take(&id(1), 5_999), "inside the window");
        assert!(!ids.take(&id(1), 5_999), "taken once");

        ids.note(id(2), 1_000);
        assert!(!ids.take(&id(2), 6_000), "the window is over");
        assert!(!ids.take(&id(3), 1_000), "never drawn here");
    }

    #[test]
    fn the_ids_remembered_are_bounded_and_old_ones_go() {
        let ids = FreshIds::default();
        let many = |n: usize| {
            let mut bytes = [0xee; 32];
            bytes[..8].copy_from_slice(&(n as u64).to_be_bytes());
            bytes
        };
        for n in 0..(FRESH_CAP + 10) {
            ids.note(many(n), 1_000);
        }
        assert_eq!(ids.0.lock().unwrap().order.len(), FRESH_CAP);
        assert!(!ids.take(&many(0), 1_000), "the oldest were forgotten");
        assert!(ids.take(&many(FRESH_CAP + 9), 1_000), "the newest are kept");
        // A later note drops what is past the window.
        ids.note(id(9), 1_000 + FRESH_MS + 1);
        let held = ids.0.lock().unwrap();
        assert_eq!(held.order.len(), 1);
        assert_eq!(held.at.len(), 1);
    }
}
