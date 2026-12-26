//! The first claim of an own id, explored exhaustively.
//!
//! The model of the lazy-birth protocol decides the grant and appends its mark
//! in one step. In `read` mode the node does it in three: it decides that the id
//! is a birth (B1 holds), writes the birth-form record with a create-only PUT,
//! and only then appends the `Grant` mark and waits for a fleet proof. The cell
//! may act, and its writes be acknowledged, only after that proof; a birth-form
//! record that no grant covers is refused by every other node. An id that was
//! waived takes the standard path: its record carries no grant, and the cell may
//! act only on evidence that the session's header was open after the record
//! applied. This model keeps the steps of both apart, with an adversary that
//!
//! - loses and restores the ensemble that proves marks (B1) between any two steps,
//! - seals the header of the session between any two steps,
//! - lands the PUT late, or answers it with an error, whether it applied or not,
//! - makes the core give the claim up after its deadline and read the record back,
//!   while the claim is still waiting, and
//! - cancels the claim at any step.
//!
//! Two invariants: no write is acknowledged for a cell that has neither a proven
//! grant nor the evidence of an open header, and an id whose grant is proven (or
//! whose evidence is read) is never left pending, so that an error the claim still
//! returns after its step is done does not refuse the agent for the life of the
//! session. The rules under test:
//!
//! - the request asks B1 again at the append and waits for the ensemble a bounded
//!   time (a wait, never a waive: the record is already in the bucket);
//! - the id is *settling* from before the PUT until the claim is answered, and a
//!   read of its record for a claim is refused meanwhile, for a waived id as well;
//! - a claim that ends in an error, a failed proof or a cancel leaves the id
//!   pending, unless its step is done; an error that leaves it unknown whether the
//!   record applied (the read-back does not see it) leaves it pending too.
//!
//! What is not modelled: other nodes, the sealed chunk and the takeover rules
//! (the main model has them), time (a deadline is an action that may happen at
//! any step), and more than one id.

use crate::explorer::{Model, Step, Violation};

/// The rules of the claim. `rev` is the design; each mutant turns one off.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Design {
    /// A read of the record for a claim is refused while the claim settles.
    pub settling_refuses_reads: bool,
    /// A claim that is cancelled or ends in an error leaves the id pending.
    pub unfinished_claim_marks_pending: bool,
    /// A wait that ends without an ensemble, a proof that does not come, and a
    /// header read as sealed leave the id pending.
    pub failed_wait_marks_pending: bool,
    /// The cell acts only after the proof of its mark.
    pub activation_needs_proof: bool,
    /// B1 is asked again at the append. Off: the mark is appended whatever
    /// became of the ensemble (it is then dropped at ship time and the proof
    /// never comes, which the other rules must still handle).
    pub ask_again_at_append: bool,
    /// An error that the claim still returns after its step is done (the grant is
    /// proven, the evidence read) does not leave the id pending.
    pub done_step_survives_an_error: bool,
    /// A write whose answer was an error and that the read-back does not see may
    /// still land: the id is left pending.
    pub unseen_write_pends: bool,
    /// A waived id settles like a birth.
    pub settle_waived: bool,
}

impl Design {
    pub(crate) fn rev() -> Self {
        Self {
            settling_refuses_reads: true,
            unfinished_claim_marks_pending: true,
            failed_wait_marks_pending: true,
            activation_needs_proof: true,
            ask_again_at_append: true,
            done_step_survives_an_error: true,
            unseen_write_pends: true,
            settle_waived: true,
        }
    }

    /// Mutant `n`: one rule removed.
    pub(crate) fn mutant(n: u8) -> Self {
        let mut d = Self::rev();
        match n {
            1 => d.settling_refuses_reads = false,
            2 => d.unfinished_claim_marks_pending = false,
            3 => d.failed_wait_marks_pending = false,
            4 => d.activation_needs_proof = false,
            5 => d.ask_again_at_append = false,
            6 => d.done_step_survives_an_error = false,
            7 => d.unseen_write_pends = false,
            _ => d.settle_waived = false,
        }
        d
    }
}

/// What the id is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// Decided as a birth: its grant is appended after its record and proven.
    Birth,
    /// Waived: the standard path, with the evidence of an open header.
    Waived,
}

/// The create-only write of the record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Put {
    /// Sent, not applied: it may land at any later step.
    InFlight,
    /// In the bucket, whether or not the claim has seen the answer.
    Applied,
}

/// Where the claim of the request is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    /// Waiting for the answer of the PUT.
    Put,
    /// The PUT answered: a birth asks B1 again and waits for the ensemble, a waived
    /// id reads its header.
    Step,
    /// The mark is appended; waiting for its proof.
    Proof,
    /// Answered, the claim returned normally.
    Granted,
    /// Answered with an error, or cancelled.
    Ended,
}

#[derive(Clone, Debug)]
pub(crate) struct World {
    put: Put,
    stage: Stage,
    /// B1 now: the installed ensemble can prove a mark.
    b1: bool,
    /// The header of the session is sealed.
    sealed: bool,
    appended: bool,
    proven: bool,
    /// A waived id: the header was read as open after the record applied.
    evidence: bool,
    /// The claim will return an error although its step may be done: the answer of
    /// its PUT was an error and the read-back saw the record.
    error_after: bool,
    /// The id is settling: its claim has not been answered.
    settling: bool,
    pending: bool,
    /// The cell runs, because a claim returned or a read of the record said so.
    active: bool,
    acknowledged: bool,
    flips: u8,
    gave_up: u8,
}

pub(crate) struct BirthClaim(pub Design, pub Kind);

#[derive(Clone, Debug)]
pub(crate) enum Action {
    /// The PUT lands in the bucket.
    PutLands,
    /// The PUT answers.
    PutAnswers,
    /// The PUT answers with an error; the read-back follows.
    PutFails,
    FlipEnsemble,
    Seal,
    /// A birth asks B1 again: append, or wait.
    Append,
    /// The wait for the ensemble ran out.
    WaitEnds,
    Proof,
    ProofTimesOut,
    /// A waived id reads its header.
    ReadHeader,
    Cancel,
    /// The core gave the claim up after its deadline and reads the record back.
    CoreReads,
    Acknowledge,
}

impl Model for BirthClaim {
    type World = World;
    type Action = Action;

    fn init(&self) -> World {
        // The id was decided with B1 true; the settling mark is set before the PUT is
        // sent.
        World {
            put: Put::InFlight,
            stage: Stage::Put,
            b1: true,
            sealed: false,
            appended: false,
            proven: false,
            evidence: false,
            error_after: false,
            settling: self.0.settling_refuses_reads
                && (self.1 == Kind::Birth || self.0.settle_waived),
            pending: false,
            active: false,
            acknowledged: false,
            flips: 0,
            gave_up: 0,
        }
    }

    fn actions(&self, w: &World) -> Vec<Action> {
        let mut out = Vec::new();
        if w.put == Put::InFlight {
            out.push(Action::PutLands);
        }
        let running = matches!(w.stage, Stage::Put | Stage::Step | Stage::Proof);
        if w.stage == Stage::Put {
            if w.put == Put::Applied {
                out.push(Action::PutAnswers);
            }
            out.push(Action::PutFails);
        }
        if w.flips < 3 {
            out.push(Action::FlipEnsemble);
        }
        if !w.sealed {
            out.push(Action::Seal);
        }
        if w.stage == Stage::Step {
            match self.1 {
                Kind::Birth => {
                    if w.b1 || !self.0.ask_again_at_append {
                        out.push(Action::Append);
                    }
                    out.push(Action::WaitEnds);
                }
                Kind::Waived => out.push(Action::ReadHeader),
            }
        }
        if w.stage == Stage::Proof {
            if w.b1 {
                out.push(Action::Proof);
            }
            out.push(Action::ProofTimesOut);
        }
        if running {
            out.push(Action::Cancel);
        }
        if w.gave_up < 2 && !w.active {
            out.push(Action::CoreReads);
        }
        if w.active && !w.acknowledged {
            out.push(Action::Acknowledge);
        }
        out
    }

    fn apply(&self, before: &World, action: &Action) -> Step<World> {
        let d = self.0;
        let mut w = before.clone();
        let mut labels = Vec::new();
        match action {
            Action::PutLands => w.put = Put::Applied,
            Action::PutAnswers => w.stage = Stage::Step,
            Action::PutFails => {
                labels.push("put_failed");
                if w.put == Put::Applied {
                    // The read-back sees the record: the step goes on, and the claim
                    // still returns the error once it is done.
                    labels.push("read_back_saw_the_record");
                    w.error_after = true;
                    w.stage = Stage::Step;
                } else {
                    // The read-back sees nothing, and the write may land later.
                    w.stage = Stage::Ended;
                    w.settling = false;
                    if d.unseen_write_pends {
                        w.pending = true;
                    }
                }
            }
            Action::FlipEnsemble => {
                w.b1 = !w.b1;
                w.flips += 1;
                labels.push(if w.b1 {
                    "ensemble_back"
                } else {
                    "ensemble_lost"
                });
            }
            Action::Seal => {
                w.sealed = true;
                labels.push("sealed");
            }
            Action::Append => {
                w.appended = true;
                w.stage = Stage::Proof;
                if !w.b1 {
                    labels.push("appended_without_ensemble");
                }
                if !d.activation_needs_proof {
                    // The cell acts on the append alone.
                    w.active = true;
                    w.settling = false;
                }
            }
            Action::WaitEnds => {
                labels.push("wait_ended");
                self.fail(&mut w);
            }
            Action::Proof => self.done(&mut w, true),
            Action::ProofTimesOut => {
                labels.push("proof_timed_out");
                self.fail(&mut w);
            }
            Action::ReadHeader => {
                if w.sealed {
                    labels.push("header_read_sealed");
                    self.fail(&mut w);
                } else {
                    self.done(&mut w, false);
                }
            }
            Action::Cancel => {
                labels.push("cancelled");
                w.stage = Stage::Ended;
                if d.unfinished_claim_marks_pending {
                    w.pending = true;
                }
                w.settling = false;
            }
            Action::CoreReads => {
                w.gave_up += 1;
                // The record names this process at epoch 1: the read activates the
                // cell unless the id is refused.
                let refused = w.pending || (d.settling_refuses_reads && w.settling);
                if w.put == Put::Applied && !refused {
                    labels.push("activated_by_a_read");
                    w.active = true;
                } else if refused {
                    labels.push("read_refused");
                }
            }
            Action::Acknowledge => w.acknowledged = true,
        }
        Step { world: w, labels }
    }

    fn check(&self, w: &World) -> Vec<Violation> {
        let mut found = Vec::new();
        if w.acknowledged && !(w.proven || w.evidence) {
            found.push(Violation::new(
                "write_acknowledged_without_a_proven_grant",
                "a write was acknowledged for a cell that has neither a proven grant nor the \
                 evidence of an open header",
            ));
        }
        if w.pending && (w.proven || w.evidence) {
            found.push(Violation::new(
                "a_done_step_is_refused",
                "an id whose grant is proven, or whose evidence is read, is left pending",
            ));
        }
        found
    }
}

impl BirthClaim {
    /// The step failed: no ensemble in time, no proof, a sealed header.
    fn fail(&self, w: &mut World) {
        w.stage = Stage::Ended;
        if self.0.failed_wait_marks_pending {
            w.pending = true;
        }
        w.settling = false;
    }

    /// The step is done: the grant is proven, or the header was read as open. The
    /// claim returns normally, or with the error of its PUT, which leaves the id
    /// pending unless the done step is taken into account.
    fn done(&self, w: &mut World, proof: bool) {
        if proof {
            w.proven = true;
        } else {
            w.evidence = true;
        }
        w.settling = false;
        if w.error_after {
            w.stage = Stage::Ended;
            if !self.0.done_step_survives_an_error {
                w.pending = true;
            }
        } else {
            w.stage = Stage::Granted;
            w.active = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::explorer::{explore, Limits};

    fn run(design: Design, kind: Kind, stop: bool) -> crate::explorer::Report {
        explore(
            &BirthClaim(design, kind),
            Limits {
                max_states: 200_000,
                max_depth: 40,
                stop_at_first: stop,
                expected: &[],
            },
        )
    }

    #[test]
    fn no_write_is_acknowledged_without_a_proven_grant_or_the_evidence_of_an_open_header() {
        for kind in [Kind::Birth, Kind::Waived] {
            let report = run(Design::rev(), kind, false);
            eprintln!("{}", report.summary(&format!("claim of a {kind:?}")));
            report.print_violations();
            assert!(report.passed());
            assert!(report.complete(), "the run hit a bound");
            let mut labels = vec![
                "sealed",
                "cancelled",
                "put_failed",
                "read_back_saw_the_record",
                "read_refused",
                "activated_by_a_read",
            ];
            labels.extend(match kind {
                Kind::Birth => vec![
                    "ensemble_lost",
                    "ensemble_back",
                    "wait_ended",
                    "proof_timed_out",
                ],
                Kind::Waived => vec!["header_read_sealed"],
            });
            for label in labels {
                assert!(
                    report.labels.contains_key(label),
                    "the adversary never reached {label} for {kind:?}"
                );
            }
        }
    }

    /// Each rule has a mutant that an invariant catches.
    #[test]
    fn each_rule_of_the_claim_has_a_mutant_that_breaks_it() {
        for (n, kind, what) in [
            (
                1,
                Kind::Birth,
                "a read of the record is not refused while the claim settles",
            ),
            (
                2,
                Kind::Birth,
                "a claim that is cancelled does not leave the id pending",
            ),
            (
                3,
                Kind::Birth,
                "a wait or a proof that fails does not leave the id pending",
            ),
            (
                3,
                Kind::Waived,
                "a header read as sealed does not leave the id pending",
            ),
            (
                4,
                Kind::Birth,
                "the cell acts on the append, before the proof",
            ),
            (
                6,
                Kind::Birth,
                "an error after the proof leaves a proven grant pending",
            ),
            (
                6,
                Kind::Waived,
                "an error after the evidence leaves the id pending",
            ),
            (
                7,
                Kind::Birth,
                "a write that the read-back does not see does not pend",
            ),
            (8, Kind::Waived, "a waived id does not settle"),
        ] {
            let report = run(Design::mutant(n), kind, true);
            assert!(
                !report.passed(),
                "mutant {n} ({what}) was not caught: {}",
                report.summary("mutant")
            );
        }
    }

    /// Asking B1 again at the append is a rule of liveness: without it the mark is
    /// appended to an ensemble that cannot prove it, the proof does not come, and
    /// the id ends pending. It is never a way to act without a grant.
    #[test]
    fn appending_without_asking_again_is_not_a_way_to_act_without_a_grant() {
        let report = run(Design::mutant(5), Kind::Birth, false);
        assert!(report.passed(), "{}", report.summary("no second ask"));
        assert!(report.labels.contains_key("appended_without_ensemble"));
    }
}
