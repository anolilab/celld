//! The claim of an id decided as a birth, explored exhaustively.
//!
//! The model of the lazy-birth protocol decides the grant and appends its mark
//! in one step. In `read` mode the node does it in three: it decides that the id
//! is a birth (B1 holds), writes the birth-form record with a create-only PUT,
//! and only then appends the `Grant` mark and waits for a fleet proof. The cell
//! may act, and its writes be acknowledged, only after that proof; a birth-form
//! record that no grant covers is refused by every other node. This model keeps
//! those three steps apart, with an adversary that
//!
//! - loses and restores the ensemble that proves marks (B1) between any two steps,
//! - lands the PUT late, or answers it with an error after it applied,
//! - makes the core give the claim up after its deadline and read the record back,
//!   while the claim is still waiting, and
//! - cancels the claim at any step.
//!
//! The invariant is that no write is acknowledged for a cell whose grant was not
//! proven. The rules under test:
//!
//! - the request asks B1 again at the append and waits for the ensemble a bounded
//!   time (a wait, never a waive: the record is already in the bucket);
//! - the id is *settling* from before the PUT until the claim is answered, and a
//!   read of its record for a claim is refused meanwhile;
//! - a claim that ends in an error, a failed proof or a cancel leaves the id
//!   pending, and a pending id is refused.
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
    /// A wait that ends without an ensemble, and a proof that does not come,
    /// leave the id pending.
    pub failed_wait_marks_pending: bool,
    /// The cell acts only after the proof of its mark.
    pub activation_needs_proof: bool,
    /// B1 is asked again at the append. Off: the mark is appended whatever
    /// became of the ensemble (it is then dropped at ship time and the proof
    /// never comes, which the other rules must still handle).
    pub ask_again_at_append: bool,
}

impl Design {
    pub(crate) fn rev() -> Self {
        Self {
            settling_refuses_reads: true,
            unfinished_claim_marks_pending: true,
            failed_wait_marks_pending: true,
            activation_needs_proof: true,
            ask_again_at_append: true,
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
            _ => d.ask_again_at_append = false,
        }
        d
    }
}

/// The create-only write of the birth-form record.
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
    /// The PUT answered: asking B1 again, waiting for the ensemble.
    Ensemble,
    /// The mark is appended; waiting for its proof.
    Proof,
    /// Answered: the grant is proven.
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
    appended: bool,
    proven: bool,
    /// The id is settling: its claim has not been answered.
    settling: bool,
    pending: bool,
    /// The cell runs, because a claim returned or a read of the record said so.
    active: bool,
    acknowledged: bool,
    flips: u8,
    gave_up: u8,
}

pub(crate) struct BirthClaim(pub Design);

#[derive(Clone, Debug)]
pub(crate) enum Action {
    /// The PUT lands in the bucket.
    PutLands,
    /// The PUT answers: applied, or an error that says nothing.
    PutAnswers,
    PutFails,
    FlipEnsemble,
    /// The claim asks B1 again: append, or wait.
    Append,
    /// The wait for the ensemble ran out.
    WaitEnds,
    Proof,
    ProofTimesOut,
    Cancel,
    /// The core gave the claim up after its deadline and reads the record back.
    CoreReads,
    Acknowledge,
}

impl Model for BirthClaim {
    type World = World;
    type Action = Action;

    fn init(&self) -> World {
        // The id was decided as a birth with B1 true, the settling mark is set
        // before the PUT is sent.
        World {
            put: Put::InFlight,
            stage: Stage::Put,
            b1: true,
            appended: false,
            proven: false,
            settling: self.0.settling_refuses_reads,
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
        let running = matches!(w.stage, Stage::Put | Stage::Ensemble | Stage::Proof);
        if w.stage == Stage::Put {
            if w.put == Put::Applied {
                out.push(Action::PutAnswers);
            }
            out.push(Action::PutFails);
        }
        if w.flips < 3 {
            out.push(Action::FlipEnsemble);
        }
        if w.stage == Stage::Ensemble {
            if w.b1 || !self.0.ask_again_at_append {
                out.push(Action::Append);
            }
            out.push(Action::WaitEnds);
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
            Action::PutAnswers => w.stage = Stage::Ensemble,
            Action::PutFails => {
                // The error may follow a write that applied.
                w.stage = Stage::Ended;
                labels.push("put_failed");
                self.end_unfinished(&mut w);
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
            Action::Append => {
                w.appended = true;
                w.stage = Stage::Proof;
                if !w.b1 {
                    labels.push("appended_without_ensemble");
                }
                if !d.activation_needs_proof {
                    // The cell acts on the append alone.
                    w.proven = false;
                    w.active = true;
                    w.settling = false;
                }
            }
            Action::WaitEnds => {
                labels.push("wait_ended");
                w.stage = Stage::Ended;
                if d.failed_wait_marks_pending {
                    w.pending = true;
                }
                w.settling = false;
            }
            Action::Proof => {
                w.proven = true;
                w.stage = Stage::Granted;
                w.active = true;
                w.settling = false;
            }
            Action::ProofTimesOut => {
                labels.push("proof_timed_out");
                w.stage = Stage::Ended;
                if d.failed_wait_marks_pending {
                    w.pending = true;
                }
                w.settling = false;
            }
            Action::Cancel => {
                labels.push("cancelled");
                w.stage = Stage::Ended;
                self.end_unfinished(&mut w);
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
        if w.acknowledged && !w.proven {
            found.push(Violation::new(
                "write_acknowledged_without_a_proven_grant",
                "a write was acknowledged for a cell whose grant no fleet proof covers",
            ));
        }
        found
    }
}

impl BirthClaim {
    /// The claim ended without being answered with a proven grant.
    fn end_unfinished(&self, w: &mut World) {
        if self.0.unfinished_claim_marks_pending {
            w.pending = true;
        }
        w.settling = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::explorer::{explore, Limits};

    fn run(design: Design, stop: bool) -> crate::explorer::Report {
        explore(
            &BirthClaim(design),
            Limits {
                max_states: 200_000,
                max_depth: 40,
                stop_at_first: stop,
                expected: &[],
            },
        )
    }

    #[test]
    fn no_write_is_acknowledged_for_a_cell_whose_grant_was_not_proven() {
        let report = run(Design::rev(), false);
        eprintln!("{}", report.summary("birth claim"));
        report.print_violations();
        assert!(report.passed());
        assert!(report.complete(), "the run hit a bound");
        for label in [
            "ensemble_lost",
            "ensemble_back",
            "wait_ended",
            "proof_timed_out",
            "cancelled",
            "put_failed",
            "read_refused",
        ] {
            assert!(
                report.labels.contains_key(label),
                "the adversary never reached {label}"
            );
        }
    }

    /// Each rule has a mutant that the invariant catches.
    #[test]
    fn each_rule_of_the_claim_has_a_mutant_that_breaks_it() {
        for (n, what) in [
            (
                1,
                "a read of the record is not refused while the claim settles",
            ),
            (
                2,
                "a claim that is cancelled or fails does not leave the id pending",
            ),
            (
                3,
                "a wait or a proof that fails does not leave the id pending",
            ),
            (4, "the cell acts on the append, before the proof"),
        ] {
            let report = run(Design::mutant(n), true);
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
        let report = run(Design::mutant(5), false);
        assert!(report.passed(), "{}", report.summary("no second ask"));
        assert!(report.labels.contains_key("appended_without_ensemble"));
    }
}
