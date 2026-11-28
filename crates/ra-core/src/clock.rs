/// Per-process logical Lamport Clock (u64), initialized to 0 per run_id.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LamportClock(u64);

impl LamportClock {
    pub fn new() -> Self {
        Self(0)
    }

    pub fn value(&self) -> u64 {
        self.0
    }

    /// Local event or send event: clock += 1
    pub fn tick(&mut self) -> u64 {
        self.0 += 1;
        self.0
    }

    /// Valid message receive event: clock = max(clock, remote_clock) + 1
    pub fn on_receive(&mut self, remote_clock: u64) -> u64 {
        self.0 = self.0.max(remote_clock) + 1;
        self.0
    }

    /// Reset to 0 ONLY on coordinated session reset (new run_id).
    pub fn reset(&mut self) {
        self.0 = 0;
    }
}
