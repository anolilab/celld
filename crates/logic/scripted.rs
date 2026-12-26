//! A scripted shell for lifecycle tests of the core.
//!
//! The shell plays the executor for the effects that need no decision: it
//! answers owner reads from the records it has seen, grants every claim, and
//! restores, starts and publishes on request. Every other effect stays in the
//! inbox for the test to answer in the order it wants. `on_event` validates
//! the state after every event in a test build, so a broken invariant panics
//! inside `send`.

use crate::*;

pub(crate) struct Shell {
    pub state: State,
    /// Effects the shell has not answered.
    pub inbox: Vec<Effect>,
    owners: BTreeMap<CellId, Epoch>,
    /// Restores of these cells fail, as when the replica cannot be read.
    pub failing_restores: BTreeSet<CellId>,
    /// Cells whose same-epoch resume fails while every other restore works.
    pub failing_resumes: BTreeSet<CellId>,
    /// Runtime starts of these cells fail, as when the application will not load.
    pub failing_starts: BTreeSet<CellId>,
    /// Runtime starts of these cells wait in the inbox for the test to answer.
    pub held_starts: BTreeSet<CellId>,
    next_request: RequestId,
    /// The monotonic and wall clock, in milliseconds, advanced per event.
    pub now: u64,
}

impl Shell {
    pub(crate) fn new(config: Config) -> Self {
        let config = Config {
            // The lease protocol is not under test, and a node that needs one
            // refuses every request until a lease write completes.
            require_node_lease: false,
            ..config
        };
        Self {
            state: State::new("node", config),
            inbox: Vec::new(),
            owners: BTreeMap::new(),
            failing_restores: BTreeSet::new(),
            failing_resumes: BTreeSet::new(),
            failing_starts: BTreeSet::new(),
            held_starts: BTreeSet::new(),
            next_request: 1,
            now: 1_000_000,
        }
    }

    /// A shell whose node holds a live lease, and so has begun confirming
    /// the cells on its disk: the `ReadLocalCells` effect waits in the inbox.
    pub(crate) fn leased(config: Config) -> Self {
        Self::leased_after(config, None)
    }

    /// A node that replaces the process `generation` left a lease behind for,
    /// as a clean reload does: it adopts the cells on disk without reading
    /// their records, and `ReadLocalCells` waits in the inbox.
    pub(crate) fn reloaded(config: Config) -> Self {
        Self::leased_after(config, Some("previous"))
    }

    fn leased_after(config: Config, predecessor: Option<&str>) -> Self {
        let mut shell = Self {
            state: State::new("node", config),
            inbox: Vec::new(),
            owners: BTreeMap::new(),
            failing_restores: BTreeSet::new(),
            failing_resumes: BTreeSet::new(),
            failing_starts: BTreeSet::new(),
            held_starts: BTreeSet::new(),
            next_request: 1,
            now: 1_000_000,
        };
        let now = shell.now;
        shell.send(Event::StartNodeLease {
            now_ms: now,
            now_mono_ms: now,
            spec: NodeLeaseSpec {
                addr: "node:8081".into(),
                peer_protocol: 1,
                generation: "g".into(),
                resume_generation: predecessor.map(str::to_owned),
                ttl_ms: 30_000,
            },
        });
        let op = shell.expect("a self lease read", |effect| match effect {
            Effect::ReadSelfNodeLease { op, .. } => Some(*op),
            _ => None,
        });
        shell.send(Event::SelfNodeLeaseRead {
            op,
            now_ms: now,
            now_mono_ms: now,
            result: Ok(predecessor.map(|generation| NodeLeaseRecord {
                node: "node".into(),
                addr: "node:8081".into(),
                expires_ms: now + 30_000,
                peer_protocol: 1,
                generation: generation.into(),
                log_state: None,
                tags: Vec::new(),
                etag: "previous-etag".into(),
            })),
        });
        let op = shell.expect("a lease write", |effect| match effect {
            Effect::CasNodeLease { op, .. } => Some(*op),
            _ => None,
        });
        shell.send(Event::NodeLeaseCasCompleted {
            op,
            now_mono_ms: now,
            now_ms: now,
            result: Ok(LeaseCasOutcome::Applied { etag: "e".into() }),
            stamped_log_state: None,
        });
        assert!(shell.state.node_authoritative());
        shell
    }

    /// Report the cells found on disk after the lease, as live local epochs.
    pub(crate) fn local_cells(&mut self, cells: &[(&str, Epoch)]) {
        self.expect("a local inventory read", |effect| {
            matches!(effect, Effect::ReadLocalCells).then_some(())
        });
        self.send(Event::LocalCellsRead {
            result: Ok(cells
                .iter()
                .map(|(id, epoch)| LocalCell {
                    id: (*id).into(),
                    epoch: *epoch,
                    live: true,
                })
                .collect()),
        });
    }

    pub(crate) fn send(&mut self, event: Event) -> Vec<Effect> {
        let effects = on_event(&mut self.state, event);
        self.inbox.extend(effects.iter().cloned());
        effects
    }

    /// The clock now.
    pub(crate) fn now_mono_ms(&self) -> u64 {
        self.now
    }

    /// Advance the clock and return it.
    pub(crate) fn tick(&mut self, ms: u64) -> u64 {
        self.now += ms;
        self.now
    }

    /// Route a new request to `cell` and answer the activation it causes.
    pub(crate) fn request(&mut self, cell: &str) -> RequestId {
        let request = self.next_request;
        self.next_request += 1;
        let now_mono_ms = self.tick(1);
        self.send(Event::RequestAt {
            request,
            cell: cell.into(),
            now_mono_ms,
        });
        self.settle();
        request
    }

    /// End a request's activity, as the shell does when the response is done.
    pub(crate) fn finish(&mut self, request: RequestId) {
        self.send(Event::ActivityFinished { request });
        self.settle();
    }

    /// Answer activation effects until none is left.
    pub(crate) fn settle(&mut self) {
        loop {
            let held = &self.held_starts;
            let Some(index) = self.inbox.iter().position(|effect| match effect {
                Effect::StartRuntime { cell, .. } => !held.contains(cell),
                effect => matches!(
                    effect,
                    Effect::ReadOwner { .. }
                        | Effect::CasOwner { .. }
                        | Effect::Restore { .. }
                        | Effect::Publish { .. }
                ),
            }) else {
                return;
            };
            let reply = match self.inbox.remove(index) {
                Effect::ReadOwner { op, cell } => Event::OwnerRead {
                    op,
                    now_ms: self.now,
                    result: Ok(self.owners.get(&cell).map(|epoch| OwnerRecord {
                        node: Some(self.state.node().to_string()),
                        epoch: *epoch,
                        by: None,
                        etag: format!("etag-{epoch}"),
                    })),
                },
                Effect::CasOwner {
                    op, cell, epoch, ..
                } => {
                    self.owners.insert(cell, epoch);
                    Event::OwnerCasCompleted {
                        op,
                        result: Ok(CasOutcome::Applied),
                    }
                }
                Effect::Restore { op, cell, spec } => Event::RestoreCompleted {
                    now_mono_ms: self.now,
                    op,
                    result: if self.failing_restores.contains(&cell)
                        || (spec.resume.is_some() && self.failing_resumes.contains(&cell))
                    {
                        Err(Failure::Definite)
                    } else {
                        Ok(RestoreOutcome {
                            restored: false,
                            alarm: None,
                        })
                    },
                },
                Effect::StartRuntime { op, cell, .. } => Event::RuntimeStarted {
                    now_mono_ms: self.now,
                    op,
                    isolate: None,
                    generation: 0,
                    result: if self.failing_starts.contains(&cell) {
                        Err(Failure::Definite)
                    } else {
                        Ok(())
                    },
                },
                Effect::Publish { op, .. } => Event::Published { op, result: Ok(()) },
                _ => unreachable!("only answerable effects are selected"),
            };
            self.send(reply);
        }
    }

    /// Remove and return the first unanswered effect `pick` accepts.
    pub(crate) fn take<T>(&mut self, pick: impl Fn(&Effect) -> Option<T>) -> Option<T> {
        let index = self
            .inbox
            .iter()
            .position(|effect| pick(effect).is_some())?;
        let effect = self.inbox.remove(index);
        pick(&effect)
    }

    /// Like [`Shell::take`], but the effect must be there.
    pub(crate) fn expect<T>(&mut self, what: &str, pick: impl Fn(&Effect) -> Option<T>) -> T {
        match self.take(pick) {
            Some(found) => found,
            None => panic!("expected {what}; unanswered effects: {:?}", self.inbox),
        }
    }

    /// Carry an eviction that has begun on `cell` through its proof and stop.
    pub(crate) fn finish_eviction(&mut self, cell: &str) {
        let op = self.expect("an eviction proof", |effect| match effect {
            Effect::EnsureDurable { op, cell: c, .. } if c == cell => Some(*op),
            _ => None,
        });
        self.send(Event::DurabilityChecked { op, result: Ok(()) });
        let op = self.expect("an eviction stop", |effect| match effect {
            Effect::StopRuntime { op, cell: c, .. } if c == cell => Some(*op),
            _ => None,
        });
        self.send(Event::RuntimeStopped { op });
        self.settle();
    }
}
