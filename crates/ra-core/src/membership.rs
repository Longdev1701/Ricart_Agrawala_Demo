use shared::{FaultMode, NodeId, MAJORITY_QUORUM};
use std::collections::{BTreeSet, HashSet};

#[derive(Debug, Clone)]
pub struct EpochState {
    pub mode: FaultMode,
    pub epoch: u64,
    pub active_members: BTreeSet<NodeId>,
    pub is_synced: bool,
    pub suspect_timeout_ms: u64,
    pub lease_ttl_ms: u64,
    pub join_acks: HashSet<NodeId>,
}

impl EpochState {
    pub fn new(mode: FaultMode, members: impl IntoIterator<Item = NodeId>) -> Self {
        Self {
            mode,
            epoch: 1,
            active_members: members.into_iter().collect(),
            is_synced: true,
            suspect_timeout_ms: 3000,
            lease_ttl_ms: 5000,
            join_acks: HashSet::new(),
        }
    }

    pub fn quorum_size(&self) -> usize {
        MAJORITY_QUORUM
    }

    pub fn has_majority(&self) -> bool {
        self.active_members.len() >= self.quorum_size()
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
