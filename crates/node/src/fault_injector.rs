use shared::{FaultKind, NodeId};
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Clone)]
pub struct FaultConfig {
    pub kind: FaultKind,
    pub delay_ms: u64,
    pub drop_rate: f32,
    pub blocked_peers: HashSet<NodeId>,
    pub had_dead_crash: bool,
}

impl Default for FaultConfig {
    fn default() -> Self {
        Self {
            kind: FaultKind::None,
            delay_ms: 0,
            drop_rate: 0.0,
            blocked_peers: HashSet::new(),
            had_dead_crash: false,
        }
    }
}

static RNG_STATE: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);

fn next_unit_f32() -> f32 {
    let mut cur = RNG_STATE.load(Ordering::Relaxed);
    loop {
        let next = cur
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        if RNG_STATE
            .compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            return ((next >> 40) as f32) / ((1u32 << 24) as f32);
        }
        cur = RNG_STATE.load(Ordering::Relaxed);
    }
}

impl FaultConfig {
    pub fn is_dead(&self) -> bool {
        self.kind == FaultKind::Dead
    }

    pub fn blocks_peer(&self, peer_id: NodeId) -> bool {
        match self.kind {
            FaultKind::Dead => true,
            FaultKind::Partition => self.blocked_peers.contains(&peer_id),
            _ => false,
        }
    }

    pub fn should_drop_packet(&self) -> bool {
        if self.kind == FaultKind::PacketLoss || self.kind == FaultKind::LagTimeout {
            self.drop_rate > 0.0 && next_unit_f32() < self.drop_rate
        } else {
            false
        }
    }
}
