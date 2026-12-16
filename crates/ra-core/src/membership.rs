use shared::{is_valid_node_id, FaultMode, NodeId, MAJORITY_QUORUM};
use std::collections::{BTreeSet, HashSet};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct EpochState {
    pub mode: FaultMode,
    pub epoch: u64,
    pub active_members: BTreeSet<NodeId>,
    /// Quorum proof (unique valid NodeIds >= MAJORITY_QUORUM) that ratified `epoch`.
    pub epoch_voters: BTreeSet<NodeId>,
    pub is_synced: bool,
    pub join_acks: HashSet<NodeId>,
    /// Unique nonce for the current in-progress Dynamic Re-join attempt (FD_LEASE).
    pub rejoin_nonce: Option<Uuid>,
}

impl EpochState {
    pub fn new(mode: FaultMode, members: impl IntoIterator<Item = NodeId>) -> Self {
        let active_members: BTreeSet<NodeId> = members
            .into_iter()
            .filter(|&id| is_valid_node_id(id))
            .collect();
        let epoch_voters = active_members.clone();
        Self {
            mode,
            epoch: 1,
            active_members,
            epoch_voters,
            is_synced: true,
            join_acks: HashSet::new(),
            rejoin_nonce: None,
        }
    }

    /// Node has majority ONLY when it is itself a member of `active_members`
    /// AND `active_members.len() >= MAJORITY_QUORUM` (3/4).
    pub fn has_majority(&self, self_id: NodeId) -> bool {
        self.active_members.contains(&self_id) && self.active_members.len() >= MAJORITY_QUORUM
    }

    pub fn other_active_peers(&self, self_id: NodeId) -> Vec<NodeId> {
        self.active_members
            .iter()
            .copied()
            .filter(|&id| id != self_id)
            .collect()
    }

    pub fn expected_replies(&self, self_id: NodeId) -> usize {
        self.other_active_peers(self_id).len()
    }
}
