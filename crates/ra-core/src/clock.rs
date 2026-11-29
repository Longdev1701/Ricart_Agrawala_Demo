use shared::MAX_LAMPORT_TS;

/// Per-process logical Lamport Clock (u64), initialized to 0 per run_id.
/// Bounded by `MAX_LAMPORT_TS` (2^32 - 1) so fencing tokens remain strictly monotonic.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LamportClock(u64);

impl LamportClock {
    pub fn new() -> Self {
        Self(0)
    }

    pub fn value(&self) -> u64 {
        self.0
    }

    /// Checked local event or send event: `clock += 1 <= MAX_LAMPORT_TS`.
    pub fn try_tick(&mut self) -> Result<u64, &'static str> {
        let next = self.0.checked_add(1).ok_or("lamport clock u64 overflow")?;
        if next > MAX_LAMPORT_TS {
            return Err("lamport clock exceeded MAX_LAMPORT_TS");
        }
        self.0 = next;
        Ok(self.0)
    }

    /// Checked receive update: `clock = max(clock, remote_clock) + 1 <= MAX_LAMPORT_TS`.
    pub fn try_on_receive(&mut self, remote_clock: u64) -> Result<u64, &'static str> {
        if remote_clock >= MAX_LAMPORT_TS {
            return Err("remote lamport clock exceeds MAX_LAMPORT_TS");
        }
        let next = self
            .0
            .max(remote_clock)
            .checked_add(1)
            .ok_or("lamport clock u64 overflow")?;
        if next > MAX_LAMPORT_TS {
            return Err("lamport clock exceeded MAX_LAMPORT_TS");
        }
        self.0 = next;
        Ok(self.0)
    }

    /// Saturating tick (bounded at MAX_LAMPORT_TS) for internal bookkeeping events.
    pub fn tick(&mut self) -> u64 {
        self.0 = self.0.saturating_add(1).min(MAX_LAMPORT_TS);
        self.0
    }

    /// Saturating receive update (bounded at MAX_LAMPORT_TS).
    pub fn on_receive(&mut self, remote_clock: u64) -> u64 {
        self.0 = self
            .0
            .max(remote_clock.min(MAX_LAMPORT_TS.saturating_sub(1)))
            .saturating_add(1)
            .min(MAX_LAMPORT_TS);
        self.0
    }

    /// Reset to 0 ONLY on coordinated session reset (new run_id).
    pub fn reset(&mut self) {
        self.0 = 0;
    }
}
