// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The input gate, reified sans-IO.
//!
//! A cell serves several requests at once — that is the Durable Object
//! contract, and D1 restores it by deleting the per-cell thread that
//! accidentally forbade it. Concurrency is only safe if a handler that
//! must not be interrupted cannot be, or it would resume to find its own
//! state changed underneath it by whatever ran while it waited.
//!
//! workerd's rule (`io-gate.h`): while the gate is held, **no incoming
//! event of any kind is delivered** to that cell except the event holding
//! it. Not just new requests — a subrequest's response, a timer, a stream
//! read. Anything that would run JS and observe state.
//!
//! **What holds it here is not storage.** In workerd the async KV API
//! (`actor-state.h:49`, `jsg::Promise<...> get`) can genuinely suspend on an
//! `ActorCache` miss, so storage is what gates; the SQL API (`sql.h:41`,
//! `exec` returning a `Cursor`) is synchronous and does not. In celld every
//! storage path is local SQLite underneath, including the async-shaped one,
//! whose `await Promise.resolve()` drains in the same microtask checkpoint.
//! A read or a write therefore completes inside the turn that started it and
//! never yields to another event, so there is no window for the gate to
//! close.
//!
//! Its user is **`blockConcurrencyWhile`** (`harness.js:1001`), which holds
//! across arbitrary user code — including real awaits like `fetch` — and
//! whose entire purpose is that nothing else runs meanwhile.
//!
//! # Why there is no queue here
//!
//! An earlier version of this file parked refused events in a `VecDeque` and
//! returned them from `release`. That mirrored a queue the shell already
//! owns: a cell's events arrive on its job channel, and an event the gate
//! refuses is simply **left there**, in arrival order, until a later
//! delivery attempt takes it. Modelling it twice bought nothing and cost the
//! two structures agreeing.
//!
//! # Acquiring and releasing a hold
//!
//! [`acquire`](InputGate::acquire) refuses an event while another event
//! holds the gate. The shell queues the refused caller and retries when
//! the gate opens. Nested holds within one event are counted, so releasing
//! an inner hold does not admit another event into the outer section.
//!
//! Abandoning a hold invalidates its event id. A delayed release for that
//! id changes nothing, even when another event has acquired the gate.
//!
//! This is the decision half. The shell owns the delivery points and asks
//! [`is_open`](InputGate::is_open) at each one; it never decides who runs.
//!
//! # An event that resumes
//!
//! `is_open` is asked for an event that begins. An event that is already
//! inside the cell and resumes, from a timer, a call or a stream, asks
//! [`TransactionHold::resume`], which holds it back while another event's
//! transaction is open. The events of a cell share one database connection, so
//! what it wrote would belong to that transaction and end with its rollback.
//! A block that opened no transaction does not hold back an event that
//! resumes, which workerd's gate does.

use std::collections::VecDeque;

/// An event delivered to a cell: a request turn, an alarm, a subrequest
/// response, a stream wakeup. The shell assigns the ids and only needs them
/// to be unique among a cell's live events.
pub type EventId = u64;

/// One cell's input gate.
///
/// Default is open, which is the common case: a cell with nothing blocking
/// delivers everything immediately and this costs a branch.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InputGate {
    /// The event holding the gate, if any.
    holder: Option<EventId>,
    /// How many holds the holder has taken at once.
    ///
    /// `blockConcurrencyWhile` nests. Opening the gate when the innermost
    /// block ends would admit another event while the outer ones still run,
    /// which a boolean would do.
    outstanding: u32,
}

impl InputGate {
    pub fn new() -> Self {
        Self::default()
    }

    /// May an event that is not already running be delivered now?
    ///
    /// The one question a delivery point asks. The holder never asks it: it
    /// is already running, and its own continuations are not deliveries.
    pub fn is_open(&self) -> bool {
        self.holder.is_none()
    }

    /// `event` entered a `blockConcurrencyWhile`. Shuts the gate, and
    /// answers whether it got it.
    ///
    /// `false` means another event holds it and this one must wait. That
    /// used to be impossible: while a cell's events came off one channel
    /// only one ran at a time, and a delivery point had already found the
    /// gate open. Events are independent tasks now, several are in flight
    /// at once by design, so two can reach a block together.
    #[must_use]
    pub fn acquire(&mut self, event: EventId) -> bool {
        match self.holder {
            None => {
                self.holder = Some(event);
                self.outstanding = 1;
                true
            }
            Some(holder) if holder == event => {
                self.outstanding += 1;
                true
            }
            Some(_) => false,
        }
    }

    /// One of `event`'s blocks ended. Return true only if it opens the gate.
    ///
    /// A callback can finish after its hold was abandoned, including after
    /// another event took the gate. That stale release changes nothing:
    /// panicking can abort the process from a JS callback, and decrementing
    /// the new holder's count would admit events into its critical section.
    #[must_use]
    pub fn release(&mut self, event: EventId) -> bool {
        if self.holder != Some(event) {
            return false;
        }
        self.outstanding -= 1;
        if self.outstanding == 0 {
            self.holder = None;
            return true;
        }
        false
    }

    /// `event` died — terminated, cancelled, or timed out — and will never
    /// release. Answers whether it was the holder that this call abandoned.
    ///
    /// Without this a request killed mid-block shuts its cell's gate
    /// forever, and the cell accepts nothing again. The event identity is
    /// required because another event can already be running when the holder
    /// dies. Abandoning that other event must not open this gate.
    #[must_use]
    pub fn abandon(&mut self, event: EventId) -> bool {
        if self.holder != Some(event) {
            return false;
        }
        self.holder = None;
        self.outstanding = 0;
        true
    }
}

/// Who runs a piece of a cell's code.
///
/// Code belongs to a block when it runs for the event whose caller opened the
/// block, or in a call of a stub that the block minted, whichever event makes
/// that call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Caller {
    /// The event whose code it is.
    pub event: u64,
    /// The block that the call's stub belongs to, or the block itself.
    pub block: Option<EventId>,
}

impl Caller {
    fn belongs_to(&self, holder: &Caller) -> bool {
        self.event == holder.event || (self.block.is_some() && self.block == holder.block)
    }
}

/// The place of a finished operation that waits for a transaction to end.
pub type Place = u64;

/// Whether the event an operation belongs to may resume.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Resume {
    Now,
    /// It keeps this place until it resumes or its event is gone.
    Wait(Place),
}

/// The transaction that is open on a cell, and the finished operations of
/// other events behind it, in the order in which they finished.
///
/// One operation resumes at a time: the shell delivers it, gives its place up
/// with [`leave`](Self::leave) and wakes the next. An operation that finishes
/// while places are still taken goes behind them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TransactionHold {
    holder: Option<Caller>,
    waiting: VecDeque<(Place, Caller)>,
    next: Place,
}

impl TransactionHold {
    /// `holder` opened a transaction. Answers the places that belong to it and
    /// are to be woken: the transaction can wait for them.
    #[must_use]
    pub fn open(&mut self, holder: Caller) -> Vec<Place> {
        self.holder = Some(holder);
        self.waiting
            .iter()
            .filter(|(_, caller)| caller.belongs_to(&holder))
            .map(|(place, _)| *place)
            .collect()
    }

    /// The transaction ended. Answers the place to wake.
    #[must_use]
    pub fn end(&mut self) -> Option<Place> {
        self.holder = None;
        self.first()
    }

    /// An operation of `caller` finished, or the one at `place` was woken.
    #[must_use]
    pub fn resume(&mut self, caller: Caller, place: Option<Place>) -> Resume {
        let free = match &self.holder {
            Some(holder) => caller.belongs_to(holder),
            None => self.waiting.is_empty() || (place.is_some() && self.first() == place),
        };
        if free {
            return Resume::Now;
        }
        Resume::Wait(place.unwrap_or_else(|| {
            let place = self.next;
            self.next += 1;
            self.waiting.push_back((place, caller));
            place
        }))
    }

    /// The operation at `place` resumed, or its event is gone. Answers the
    /// place to wake.
    #[must_use]
    pub fn leave(&mut self, place: Place) -> Option<Place> {
        let first = self.first() == Some(place);
        self.waiting.retain(|(waiting, _)| *waiting != place);
        (first && self.holder.is_none())
            .then(|| self.first())
            .flatten()
    }

    fn first(&self) -> Option<Place> {
        self.waiting.front().map(|(place, _)| *place)
    }

    /// The places that are taken, in order.
    pub fn places(&self) -> impl ExactSizeIterator<Item = Place> + '_ {
        self.waiting.iter().map(|(place, _)| *place)
    }

    /// Whether a transaction is open that `caller` is no part of.
    pub fn excludes(&self, caller: &Caller) -> bool {
        self.holder
            .is_some_and(|holder| !caller.belongs_to(&holder))
    }

    /// Whether a transaction is open.
    pub fn is_open(&self) -> bool {
        self.holder.is_some()
    }

    /// Nothing is open and nothing waits, so the shell can forget this.
    pub fn is_idle(&self) -> bool {
        self.holder.is_none() && self.waiting.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::{Caller, InputGate, Resume, TransactionHold};

    #[test]
    fn a_call_of_a_stub_the_block_minted_belongs_to_its_transaction() {
        let block = |event, block| Caller { event, block };
        let mut hold = TransactionHold::default();
        assert!(hold.open(block(1, Some(7))).is_empty());
        assert_eq!(hold.resume(block(2, Some(7)), None), Resume::Now);
        assert_eq!(hold.resume(block(1, None), None), Resume::Now);
        assert_eq!(hold.resume(block(2, Some(6)), None), Resume::Wait(0));
        assert_eq!(hold.resume(block(3, None), None), Resume::Wait(1));
        assert!(!hold.excludes(&block(2, Some(7))));
        assert!(hold.excludes(&block(2, Some(6))));
        assert_eq!(hold.end(), Some(0));
        assert!(!hold.excludes(&block(3, None)));
    }

    #[test]
    fn a_hold_refuses_every_other_event_until_released() {
        let mut gate = InputGate::new();
        assert!(gate.is_open());
        assert!(gate.acquire(1));
        assert!(!gate.is_open());
        assert!(!gate.acquire(2));
        assert!(gate.release(1));
        assert!(gate.is_open());
        assert!(gate.acquire(2));
    }

    #[test]
    fn nested_holds_open_the_gate_only_when_the_outermost_ends() {
        let mut gate = InputGate::new();
        assert!(gate.acquire(1));
        assert!(gate.acquire(1));
        assert!(!gate.release(1));
        assert!(!gate.is_open());
        assert!(!gate.acquire(2));
        assert!(gate.release(1));
        assert!(gate.is_open());
    }

    #[test]
    fn a_stale_release_leaves_the_new_holder_in_place() {
        let mut gate = InputGate::new();
        assert!(gate.acquire(1));
        assert!(gate.abandon(1));
        assert!(gate.acquire(2));
        assert!(!gate.release(1));
        assert!(!gate.is_open());
        assert!(gate.release(2));
    }

    #[test]
    fn abandoning_another_event_does_not_open_the_gate() {
        let mut gate = InputGate::new();
        assert!(gate.acquire(1));
        assert!(gate.acquire(1));
        assert!(!gate.abandon(2));
        assert!(!gate.is_open());
        assert!(gate.abandon(1));
        assert!(gate.is_open());
    }
}
