// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Sans-I/O policy for the fleet drain token.
//!
//! One well-known bucket object serializes concurrent donors: a draining
//! node claims the token before it releases cells, so simultaneous stop
//! signals (a node drain, a cluster upgrade, a spot reclaim) hand off one
//! node at a time instead of flooding the survivors. A fresh node combines the
//! token with the load in live node leases for its first readiness. The gate
//! requires successor publication, memory headroom, bounded restoration, and
//! bounded ownership skew before the fleet loses another node.
//!
//! The token is advisory for donor serialization. A donor that cannot claim it
//! within a bounded wait proceeds unserialized, and a dead holder's claim
//! lapses by TTL. Readiness stays fail-closed when the token or fleet capacity
//! is unsettled, so the orchestrator's rollout deadline bounds that wait.

/// The fleet drain token as stored at its well-known bucket key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DrainToken {
    pub node: String,
    pub expires_ms: u64,
    /// The live nodes' cold-work levels immediately before this donor began.
    /// A released token keeps this snapshot for the replacement readiness gate.
    pub restoration_baseline: Vec<RestorationBaseline>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestorationBaseline {
    pub node: String,
    pub restoring: u64,
}

/// Whether another node holds a live claim. A claim is live while
/// `expires_ms > now_ms`, matching the node-lease liveness rule.
pub fn held_by_another(existing: Option<&DrainToken>, node: &str, now_ms: u64) -> bool {
    existing.is_some_and(|token| token.node != node && token.expires_ms > now_ms)
}

/// Whether a draining node may claim the token: it is absent, expired, or
/// already its own, so a restarted logical node resumes its earlier claim.
pub fn may_claim(existing: Option<&DrainToken>, node: &str, now_ms: u64) -> bool {
    !held_by_another(existing, node, now_ms)
}

/// Why the first-readiness gate cannot open yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FleetUnsettled {
    Drain,
    Unreadable,
    SelfUnpublished,
    MemoryHeadroom { node: String },
    Restoration { current: u64, maximum: u64 },
    OwnershipSkew { current: usize, maximum: usize },
}

/// Whether the joining node can receive ownership during the next paced
/// drain. The node contributes only when its lease is live, it advertises the
/// handoff protocol, and it owns less than the busiest incumbent.
pub fn joining_contributes_successor_capacity(
    peers: &[crate::CapacityPeer],
    node: &str,
    now_ms: u64,
) -> bool {
    let live = peers
        .iter()
        .filter(|peer| peer.expires_ms > now_ms)
        .collect::<Vec<_>>();
    live.iter()
        .find(|peer| peer.node == node)
        .is_some_and(|joining| {
            joining.paced_handoff
                && !joining.ingress_only
                && live
                    .iter()
                    .filter(|peer| peer.node != node)
                    .map(|peer| peer.resident_cells)
                    .max()
                    .is_some_and(|maximum| joining.resident_cells < maximum)
        })
}

/// Evaluate the drain token and the successor capacity published in live node
/// leases. The joining node must publish itself. Every live peer must have
/// memory headroom, each live node must return to its pre-donor restore
/// baseline, and incumbent ownership must fit the successor-share envelope.
pub fn fleet_status(
    existing: Option<&DrainToken>,
    node: &str,
    now_ms: u64,
    peers: &[crate::CapacityPeer],
    max_restoring: u64,
) -> Result<(), FleetUnsettled> {
    if held_by_another(existing, node, now_ms) {
        return Err(FleetUnsettled::Drain);
    }

    let live = peers
        .iter()
        .filter(|peer| peer.expires_ms > now_ms)
        .collect::<Vec<_>>();
    if !live.iter().any(|peer| peer.node == node) {
        return Err(FleetUnsettled::SelfUnpublished);
    }
    if let Some(node) = live
        .iter()
        .filter(|peer| peer.pressured || peer.memory_headroom == Some(false))
        .map(|peer| &peer.node)
        .min()
    {
        return Err(FleetUnsettled::MemoryHeadroom { node: node.clone() });
    }

    // `restoring` includes ordinary cold activations, and their healthy level
    // can be nonzero under continuous load. With no token there was no donor,
    // so there is no rollout recovery backlog to gate. A donor snapshots the
    // healthy level before it releases ownership. Its replacement gets one
    // local activation budget of slack above each node's baseline; anything
    // more must settle before the fleet spends another donor. An older token
    // has an empty snapshot and therefore retains the conservative zero
    // baseline during a mixed-version rollout.
    let blocked_restoration = existing.and_then(|token| {
        live.iter()
            .filter_map(|peer| {
                let baseline = token
                    .restoration_baseline
                    .iter()
                    .find(|baseline| baseline.node == peer.node)
                    .map_or(0, |baseline| baseline.restoring);
                let maximum = baseline.saturating_add(max_restoring);
                (peer.restoring > maximum).then_some((&peer.node, peer.restoring, maximum))
            })
            .min_by(|left, right| left.0.cmp(right.0))
    });
    if let Some((_, current, maximum)) = blocked_restoration {
        return Err(FleetUnsettled::Restoration { current, maximum });
    }

    // A paced joining node publishes its peer endpoint before readiness and
    // accepts ownership-only handoffs without restoring a runtime. When that
    // node holds less ownership than the busiest incumbent, it is usable
    // successor capacity for the next donor. Requiring the incumbents to
    // rebalance first creates a closed loop: idle fleets move ownership only
    // during a handoff, while the orchestrator waits for readiness before it
    // starts that handoff.
    let joining_can_absorb_skew = joining_contributes_successor_capacity(peers, node, now_ms);

    // An unpaced or already-full joining node cannot repair ownership during
    // the next drain. Its incumbents must therefore remain within one equal
    // successor share above their mean.
    let incumbents = live
        .iter()
        .filter(|peer| peer.node != node && !peer.ingress_only)
        .collect::<Vec<_>>();
    let count = incumbents.len();
    // An ingress-only joiner takes no cells, so the skew is no reason to hold
    // its rollout: its predecessor has nothing to hand it.
    let joining_hosts = live
        .iter()
        .any(|peer| peer.node == node && !peer.ingress_only);
    if count > 1 && joining_hosts {
        let total = incumbents
            .iter()
            .fold(0_usize, |sum, peer| sum.saturating_add(peer.resident_cells));
        let count = count as u128;
        let numerator = (total as u128).saturating_mul(count.saturating_add(1));
        let denominator = count.saturating_mul(count);
        let maximum = numerator
            .saturating_add(denominator - 1)
            .checked_div(denominator)
            .unwrap_or_default()
            .min(usize::MAX as u128) as usize;
        let current = incumbents
            .iter()
            .map(|peer| peer.resident_cells)
            .max()
            .unwrap_or_default();
        if current > maximum && !joining_can_absorb_skew {
            return Err(FleetUnsettled::OwnershipSkew { current, maximum });
        }
    }
    Ok(())
}

#[cfg(test)]
mod fleet_tests {
    use super::*;
    use crate::CapacityPeer;

    fn peer(node: &str, resident: usize, ingress_only: bool) -> CapacityPeer {
        CapacityPeer {
            node: node.into(),
            addr: format!("{node}:8081"),
            expires_ms: 100_000,
            peer_protocol: 1,
            sampled_ms: 10_000,
            owned_cells: Some(resident),
            placement_weight: None,
            bucket_format: None,
            resident_cells: resident,
            host_websockets: 0,
            rss_bytes: 0,
            in_use_bytes: None,
            pressured: false,
            memory_headroom: None,
            restoring: 0,
            paced_handoff: true,
            rebalance_paused: false,
            draining: false,
            ingress_only,
            registry_enforced: false,
            claim_marker: true,
            generation: String::new(),
        }
    }

    #[test]
    fn a_joining_ingress_only_node_is_no_successor_capacity() {
        let hosting = [
            peer("a", 10, false),
            peer("b", 10, false),
            peer("new", 0, false),
        ];
        assert!(joining_contributes_successor_capacity(
            &hosting, "new", 50_000
        ));
        let ingress = [
            peer("a", 10, false),
            peer("b", 10, false),
            peer("new", 0, true),
        ];
        assert!(!joining_contributes_successor_capacity(
            &ingress, "new", 50_000
        ));
    }

    #[test]
    fn an_ingress_only_joiner_is_not_held_by_a_skew_it_cannot_repair() {
        let skewed = |joiner: CapacityPeer| {
            [
                peer("a", 90, false),
                peer("b", 10, false),
                peer("c", 10, false),
                joiner,
            ]
        };
        assert_eq!(
            fleet_status(None, "new", 50_000, &skewed(peer("new", 0, true)), 8),
            Ok(())
        );
        // A hosting joiner that is full still has to wait for the skew to settle.
        assert!(matches!(
            fleet_status(None, "new", 50_000, &skewed(peer("new", 90, false)), 8),
            Err(FleetUnsettled::OwnershipSkew { .. })
        ));
    }

    #[test]
    fn an_ingress_only_incumbent_is_left_out_of_the_skew_mean() {
        // The joiner is full, so it cannot absorb skew. Without the ingress
        // nodes the hosting pair is within its share.
        let peers = [
            peer("a", 12, false),
            peer("b", 10, false),
            peer("edge", 0, true),
            peer("edge2", 0, true),
            peer("new", 12, false),
        ];
        assert_eq!(fleet_status(None, "new", 50_000, &peers, 8), Ok(()));
    }
}
