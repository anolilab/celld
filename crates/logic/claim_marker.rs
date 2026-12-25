//! The claim marker: the second trace that a first claim leaves, as pure steps.
//!
//! A cell's first claim writes its ownership record, and then a marker,
//! `cells/<cell>/ltx/claim.json`, that carries the same random nonce. The cell
//! acts only after the marker is confirmed, so a record that is lost before the
//! cell has LTX still leaves a trace that a claimer refuses over. This module
//! holds the decisions on the reader side, which the owner of the I/O gathers
//! facts for and carries out:
//!
//! - [`Listing`]: what the one listing of `cells/<cell>/ltx/` says, in three
//!   answers. Only [`Listing::ltx`] says that the cell has LTX; the registry
//!   and the cell directory are compared with that and never with the marker.
//! - [`need`], [`confirm`] and [`finished`]: whether a record's claim must be
//!   confirmed against the marker before a claim over it, and what the marker
//!   said.
//! - [`promoted`] and [`copied`]: the two fields a record body carries, for a
//!   claim over a record and for a release or a re-tag.
//!
//! The ownership model (`ownership_model`) takes these same decisions, so the
//! exploration covers the code that runs.

/// The name of the marker below `cells/<cell>/ltx/`. It sorts before every
/// `e<epoch>/` prefix, so a listing meets it first.
pub const MARKER_NAME: &str = "claim.json";

/// What the listing of `cells/<cell>/ltx/` found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Listing {
    /// Nothing is under the prefix.
    Empty,
    /// The marker is the only object under it.
    MarkerOnly,
    /// Any object but the marker: LTX, or what a cell leaves beside it.
    Ltx,
}

impl Listing {
    /// Classify the first objects of the listing, by their names below
    /// `cells/<cell>/ltx/`. Two names are enough: the marker is one object, so a
    /// second name is never the marker. A store that lists out of order is
    /// still classified right, because any name but the marker makes the
    /// answer [`Listing::Ltx`].
    pub fn classify<'a>(names: impl IntoIterator<Item = &'a str>) -> Self {
        let mut marker = false;
        for name in names {
            if name == MARKER_NAME {
                marker = true;
            } else {
                return Self::Ltx;
            }
        }
        if marker {
            Self::MarkerOnly
        } else {
            Self::Empty
        }
    }

    /// The cell was claimed before: the marker or LTX is there.
    pub fn claimed(self) -> bool {
        self != Self::Empty
    }

    /// The cell has LTX. The registry, the cell directory and the audits of
    /// both are compared with this and with nothing else.
    pub fn ltx(self) -> bool {
        self == Self::Ltx
    }
}

/// The two fields of an ownership record that concern the marker.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Marks {
    /// The nonce of a first claim whose marker the record does not confirm yet.
    pub claim: Option<String>,
    /// Permanent proof of the claim exists: the marker, or the session chunk.
    pub marked: bool,
}

/// What a claim over a record must do before its compare-and-swap.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Need {
    /// Nothing: the record says that proof exists.
    Nothing,
    /// Read the marker and compare it with this nonce.
    Marker(String),
    /// The record names neither field: an older binary wrote it, or a claim whose
    /// proof is in a session's chunk. Write the marker create-only, whatever is
    /// there already, unless the chunk is the proof; the claim then says `marked`.
    Backfill,
}

pub fn need(marks: &Marks) -> Need {
    match (&marks.claim, marks.marked) {
        (_, true) => Need::Nothing,
        (Some(nonce), false) => Need::Marker(nonce.clone()),
        (None, false) => Need::Backfill,
    }
}

/// What a read of the marker found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MarkerRead {
    Absent,
    Holds(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Confirm {
    /// The marker holds the nonce of the record: the claim is proven.
    Proven,
    /// The marker is absent: the claimer of the record never finished, so this
    /// node writes it with the record's nonce (create-only) and goes on.
    Finish,
    /// The marker holds another nonce: the record is not the claim that the
    /// marker proves, so the cell is refused.
    Refuse,
    /// The create-only write was rejected and the marker is not there: a
    /// rejection that says nothing (a conflict that is not "exists"). Nothing is
    /// proven and nothing is lost, so the step is tried again.
    Unsettled,
}

pub fn confirm(nonce: &str, read: &MarkerRead) -> Confirm {
    match read {
        MarkerRead::Absent => Confirm::Finish,
        MarkerRead::Holds(held) if held == nonce => Confirm::Proven,
        MarkerRead::Holds(_) => Confirm::Refuse,
    }
}

/// The create-only write of the marker finished. Applied, it holds the nonce.
/// Rejected, the object exists, and the read that follows says whose it is.
/// An absent object after a rejection says nothing: it is no proof and no loss.
pub fn finished(nonce: &str, applied: bool, read_after: &MarkerRead) -> Confirm {
    if applied {
        return Confirm::Proven;
    }
    match read_after {
        MarkerRead::Holds(held) if held == nonce => Confirm::Proven,
        MarkerRead::Holds(_) => Confirm::Refuse,
        MarkerRead::Absent => Confirm::Unsettled,
    }
}

/// Whether the birth registry made an error when its audit's listing found `listing`
/// and the record was still absent after a second read: it called a cell new that has
/// LTX. A claim marker alone is none: a registration follows the claim by seconds,
/// and may never come for a cell that never writes. The same rule keeps a marker out
/// of `registry_mismatch`, `registry_incomplete` and the directory's comparison.
pub fn registry_missed(audited: bool, listing: Listing) -> bool {
    audited && listing.ltx()
}

/// Whether every live lease of the fleet writes the claim marker at a first
/// claim, judged at the instant of the sample. No live lease at all is `false`: a
/// node that has not seen the fleet does not know who is in it, and the checks
/// that the marker replaces are always safe to make.
///
/// A claim by a node that writes no marker leaves nothing under `ltx/` until its
/// first LTX, so while one lives, a cell must still be looked for there before it
/// is claimed as new.
pub fn fleet_writes_markers(peers: &[crate::CapacityPeer], now_ms: u64) -> bool {
    let mut live = peers
        .iter()
        .filter(|peer| peer.expires_ms > now_ms)
        .peekable();
    live.peek().is_some() && live.all(|peer| peer.claim_marker)
}

/// The fields of the record that a claim writes over a record with `marks`.
/// `proven` is set when this claim read the marker with the record's nonce or
/// wrote it. `marked` is written only from a record that says so, or from
/// proof that this claim has just confirmed: a record that names neither field
/// stays so, and the next claim that can backfill the marker does.
pub fn promoted(marks: &Marks, proven: bool) -> Marks {
    Marks {
        claim: None,
        marked: marks.marked || (marks.claim.is_some() && proven),
    }
}

/// The fields of the record that a release or a re-tag writes: the ones it
/// read. Neither may promote, because the process that writes it may not have
/// seen the marker: a preserved restart resumes a cell an older binary claimed,
/// and a `marked: true` written there would hide that no marker exists.
pub fn copied(marks: &Marks) -> Marks {
    marks.clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_listing_has_three_answers_and_only_ltx_is_ltx() {
        assert_eq!(Listing::classify([]), Listing::Empty);
        assert_eq!(Listing::classify(["claim.json"]), Listing::MarkerOnly);
        assert_eq!(Listing::classify(["e1/0000/0001.ltx"]), Listing::Ltx);
        assert_eq!(
            Listing::classify(["claim.json", "e1/0000/0001.ltx"]),
            Listing::Ltx
        );
        assert_eq!(
            Listing::classify(["claim.json", "retired.json"]),
            Listing::Ltx,
            "any other object counts as it did before the marker"
        );
        assert_eq!(
            Listing::classify(["e1/x", "claim.json"]),
            Listing::Ltx,
            "a store that lists out of order"
        );
        assert!(!Listing::Empty.claimed());
        assert!(Listing::MarkerOnly.claimed() && !Listing::MarkerOnly.ltx());
        assert!(Listing::Ltx.claimed() && Listing::Ltx.ltx());
    }

    #[test]
    fn only_a_record_with_an_unconfirmed_claim_needs_the_marker() {
        let nothing = |claim: Option<&str>, marked| {
            need(&Marks {
                claim: claim.map(str::to_string),
                marked,
            })
        };
        assert_eq!(nothing(None, false), Need::Backfill, "an older binary");
        assert_eq!(nothing(None, true), Need::Nothing);
        assert_eq!(nothing(Some("n"), true), Need::Nothing);
        assert_eq!(nothing(Some("n"), false), Need::Marker("n".into()));
    }

    #[test]
    fn the_marker_is_compared_and_never_only_looked_for() {
        assert_eq!(
            confirm("n", &MarkerRead::Holds("n".into())),
            Confirm::Proven
        );
        assert_eq!(confirm("n", &MarkerRead::Absent), Confirm::Finish);
        assert_eq!(
            confirm("n", &MarkerRead::Holds("m".into())),
            Confirm::Refuse
        );
        assert_eq!(finished("n", true, &MarkerRead::Absent), Confirm::Proven);
        assert_eq!(
            finished("n", false, &MarkerRead::Holds("n".into())),
            Confirm::Proven,
            "it exists, and it is ours"
        );
        assert_eq!(
            finished("n", false, &MarkerRead::Holds("m".into())),
            Confirm::Refuse
        );
        assert_eq!(
            finished("n", false, &MarkerRead::Absent),
            Confirm::Unsettled,
            "a rejection that left nothing behind is not a loss"
        );
    }

    fn peer(node: &str, expires_ms: u64, claim_marker: bool) -> crate::CapacityPeer {
        crate::CapacityPeer {
            node: node.into(),
            addr: format!("{node}:8081"),
            expires_ms,
            peer_protocol: 1,
            sampled_ms: 0,
            owned_cells: None,
            placement_weight: None,
            bucket_format: None,
            resident_cells: 0,
            host_websockets: 0,
            rss_bytes: 0,
            in_use_bytes: None,
            pressured: false,
            memory_headroom: None,
            restoring: 0,
            paced_handoff: true,
            rebalance_paused: false,
            draining: false,
            ingress_only: false,
            registry_enforced: false,
            claim_marker,
            generation: String::new(),
        }
    }

    #[test]
    fn a_marker_alone_is_no_error_of_the_registry() {
        assert!(registry_missed(true, Listing::Ltx));
        assert!(!registry_missed(true, Listing::MarkerOnly));
        assert!(!registry_missed(true, Listing::Empty));
        assert!(
            !registry_missed(false, Listing::Ltx),
            "no audit, no verdict"
        );
    }

    #[test]
    fn the_marker_is_relied_on_only_while_every_live_lease_writes_it() {
        let now = 1_000;
        assert!(
            !fleet_writes_markers(&[], now),
            "a node that has not seen the fleet knows nothing"
        );
        assert!(fleet_writes_markers(&[peer("a", 2_000, true)], now));
        assert!(fleet_writes_markers(
            &[peer("a", 2_000, true), peer("b", 3_000, true)],
            now
        ));
        assert!(
            !fleet_writes_markers(&[peer("a", 2_000, true), peer("old", 2_000, false)], now),
            "one live lease of a build that writes none"
        );
        assert!(
            fleet_writes_markers(&[peer("a", 2_000, true), peer("gone", 900, false)], now),
            "an expired lease is not live"
        );
        assert!(
            !fleet_writes_markers(&[peer("gone", 900, true)], now),
            "no live lease at all"
        );
    }

    #[test]
    fn marked_is_written_only_from_a_record_that_says_so_or_from_proof() {
        let claim = Marks {
            claim: Some("n".into()),
            marked: false,
        };
        let marked = Marks {
            claim: None,
            marked: true,
        };
        let neither = Marks::default();
        assert_eq!(promoted(&marked, false), marked);
        assert_eq!(promoted(&claim, true), marked);
        assert_eq!(
            promoted(&claim, false),
            neither,
            "no proof: nothing is promoted"
        );
        assert_eq!(promoted(&neither, true), neither, "proof of nothing");
        assert_eq!(copied(&claim), claim);
        assert_eq!(copied(&marked), marked);
        assert_eq!(copied(&neither), neither);
    }
}
