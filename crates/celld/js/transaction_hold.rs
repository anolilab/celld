// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The transactions that are open on cells, and the finished operations of
//! other events that wait for them to end.
//!
//! An event that is inside a cell resumes when one of its operations finishes.
//! The events of a cell share its one database connection, so while another
//! event holds a transaction open the finished operation waits, and its event
//! resumes after it. [`celld_logic::gate::TransactionHold`] decides; this is
//! the map from cells to it, and the wakes.
//!
//! An object that is reset inside a transaction fails what waits for it: the
//! operation resumes its event with the reason, since the object it would go on
//! in is gone.
//!
//! A place outlives neither its operation nor its event: dropping it gives it
//! up and wakes the next, so an event that is ended while it waits does not
//! hold back those behind it.

use celld_logic::gate::{Caller, Place, Resume, TransactionHold};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};
use tokio::sync::oneshot;

#[derive(Default)]
struct Hold {
    core: TransactionHold,
    wakes: HashMap<Place, oneshot::Sender<()>>,
    /// Why the object was reset under the operations that waited then.
    resets: HashMap<Place, String>,
}

/// What a finished operation is told.
pub(super) enum Resumes {
    Now,
    /// Resume its event with this error.
    Failed(String),
    /// Ask again when this resolves.
    Later(oneshot::Receiver<()>),
}

impl Hold {
    fn wake(&mut self, place: Option<Place>) {
        if let Some(wake) = place.and_then(|place| self.wakes.remove(&place)) {
            let _ = wake.send(());
        }
    }
}

/// How many cells the map names, so a turn of a process with no transaction
/// open costs one relaxed load.
static HELD_CELLS: AtomicUsize = AtomicUsize::new(0);

fn holds() -> &'static Mutex<HashMap<String, Hold>> {
    static HOLDS: OnceLock<Mutex<HashMap<String, Hold>>> = OnceLock::new();
    HOLDS.get_or_init(Mutex::default)
}

/// Run `act` on the hold of `cell`, and forget the hold once it is idle.
fn with_hold<T>(cell: &str, act: impl FnOnce(&mut Hold) -> T) -> Option<T> {
    let mut holds = holds().lock().unwrap();
    let hold = holds.get_mut(cell)?;
    let result = act(hold);
    if hold.core.is_idle() {
        holds.remove(cell);
        HELD_CELLS.fetch_sub(1, Ordering::Relaxed);
    }
    Some(result)
}

/// Whether a transaction is open, or an operation still waits, on any cell.
pub(super) fn any() -> bool {
    HELD_CELLS.load(Ordering::Relaxed) != 0
}

/// `holder` opened a transaction on `cell`.
pub(super) fn opened(cell: &str, holder: Caller) {
    let mut holds = holds().lock().unwrap();
    let hold = holds.entry(cell.to_string()).or_insert_with(|| {
        HELD_CELLS.fetch_add(1, Ordering::Relaxed);
        Hold::default()
    });
    for place in hold.core.open(holder) {
        hold.wake(Some(place));
    }
}

/// Whether a transaction is open on `cell` that `caller` is no part of.
pub(super) fn excludes(cell: &str, caller: Caller) -> bool {
    holds()
        .lock()
        .unwrap()
        .get(cell)
        .is_some_and(|hold| hold.core.excludes(&caller))
}

/// The transaction on `cell` ended, if one was open.
pub(super) fn ended(cell: &str) {
    if !any() {
        return;
    }
    with_hold(cell, |hold| {
        if hold.core.is_open() {
            let next = hold.core.end();
            hold.wake(next);
        }
    });
}

/// The object of `cell` is reset inside its transaction.
pub(super) fn reset(cell: &str, reason: &str) {
    with_hold(cell, |hold| {
        for place in hold.core.places() {
            hold.resets.insert(place, reason.to_string());
        }
    });
}

/// How many operations wait for the transaction on `cell` to end, or `None`
/// when none is open.
pub(super) fn waiting(cell: &str) -> Option<usize> {
    let holds = holds().lock().unwrap();
    let core = &holds.get(cell)?.core;
    core.is_open().then(|| core.places().len())
}

/// The place of an operation that waits, given up when this is dropped.
pub(super) struct HeldPlace {
    cell: String,
    place: Place,
}

impl Drop for HeldPlace {
    fn drop(&mut self) {
        with_hold(&self.cell, |hold| {
            hold.wakes.remove(&self.place);
            hold.resets.remove(&self.place);
            let next = hold.core.leave(self.place);
            hold.wake(next);
        });
    }
}

/// Whether an operation of `caller` in `cell` may resume its event now. When
/// it may not, `held` keeps its place, and the answer resolves when it is to
/// ask again.
pub(super) fn resume(cell: &str, caller: Caller, held: &mut Option<HeldPlace>) -> Resumes {
    with_hold(cell, |hold| {
        let place = held.as_ref().map(|held| held.place);
        match hold.core.resume(caller, place) {
            Resume::Now => match place.and_then(|place| hold.resets.remove(&place)) {
                Some(reason) => Resumes::Failed(reason),
                None => Resumes::Now,
            },
            Resume::Wait(place) => {
                let (wake, woken) = oneshot::channel();
                hold.wakes.insert(place, wake);
                if held.is_none() {
                    *held = Some(HeldPlace {
                        cell: cell.to_string(),
                        place,
                    });
                }
                Resumes::Later(woken)
            }
        }
    })
    .unwrap_or(Resumes::Now)
}

#[cfg(test)]
mod tests {
    use super::*;

    const fn event(event: u64) -> Caller {
        Caller { event, block: None }
    }

    fn later(cell: &str, caller: u64, place: &mut Option<HeldPlace>) -> oneshot::Receiver<()> {
        match resume(cell, event(caller), place) {
            Resumes::Later(woken) => woken,
            Resumes::Now | Resumes::Failed(_) => panic!("event {caller} did not wait"),
        }
    }

    fn waits_for(cell: &str) -> Option<usize> {
        holds()
            .lock()
            .unwrap()
            .get(cell)
            .map(|hold| hold.core.places().len())
    }

    #[test]
    fn an_event_that_is_gone_gives_its_place_to_the_next() {
        let cell = "transaction_hold::gone";
        opened(cell, event(1));
        let (mut first, mut second) = (None, None);
        let mut first_woken = later(cell, 2, &mut first);
        let mut second_woken = later(cell, 3, &mut second);
        ended(cell);
        assert!(first_woken.try_recv().is_ok());
        assert!(second_woken.try_recv().is_err());
        drop(first);
        assert!(second_woken.try_recv().is_ok());
        assert!(matches!(resume(cell, event(3), &mut second), Resumes::Now));
        drop(second);
        assert_eq!(waits_for(cell), None, "an idle cell is forgotten");
    }

    #[test]
    fn a_reset_fails_what_waited_and_not_what_comes_after() {
        let cell = "transaction_hold::reset";
        opened(cell, event(1));
        let mut place = None;
        let _woken = later(cell, 2, &mut place);
        reset(cell, "the reason");
        ended(cell);
        assert!(matches!(
            resume(cell, event(2), &mut place),
            Resumes::Failed(reason) if reason == "the reason"
        ));
        drop(place);
        assert!(matches!(resume(cell, event(2), &mut None), Resumes::Now));
    }
}
