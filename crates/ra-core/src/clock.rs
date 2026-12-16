use shared::MAX_LAMPORT_TS;
use thiserror::Error;

#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum ClockError {
    #[error("incoming lamport clock must be within 1..=MAX_LAMPORT_TS")]
    InvalidRemoteClock,
    #[error("lamport clock overflow beyond MAX_LAMPORT_TS")]
    Overflow,
}

/// Per-process logical Lamport Clock (`u64`), initialized to `0` per `run_id`.
/// Strictly monotonic and bounded by `MAX_LAMPORT_TS` (`2^32 - 1`) so fencing tokens remain
/// strictly ordered without bit wrap-around.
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
    pub fn try_tick(&mut self) -> Result<u64, ClockError> {
        if self.0 >= MAX_LAMPORT_TS {
            return Err(ClockError::Overflow);
        }
        self.0 += 1;
        Ok(self.0)
    }

    /// Checks whether `try_on_receive(incoming_ts)` followed by `extra_ticks` ticks will stay
    /// within `MAX_LAMPORT_TS` without mutating the clock.
    pub fn check_receive_headroom(
        &self,
        incoming_ts: u64,
        extra_ticks: u64,
    ) -> Result<u64, ClockError> {
        if incoming_ts == 0 || incoming_ts > MAX_LAMPORT_TS {
            return Err(ClockError::InvalidRemoteClock);
        }
        let after_recv = self
            .0
            .max(incoming_ts)
            .checked_add(1)
            .ok_or(ClockError::Overflow)?;
        let final_ts = after_recv
            .checked_add(extra_ticks)
            .ok_or(ClockError::Overflow)?;
        if final_ts > MAX_LAMPORT_TS {
            return Err(ClockError::Overflow);
        }
        Ok(final_ts)
    }

    /// Checks whether `ticks` consecutive `try_tick()` calls can succeed without overflowing.
    pub fn check_tick_headroom(&self, ticks: u64) -> Result<(), ClockError> {
        let final_ts = self.0.checked_add(ticks).ok_or(ClockError::Overflow)?;
        if final_ts > MAX_LAMPORT_TS {
            return Err(ClockError::Overflow);
        }
        Ok(())
    }

    /// Checked receive update: `clock = max(clock, incoming_ts) + 1 <= MAX_LAMPORT_TS`.
    pub fn try_on_receive(&mut self, incoming_ts: u64) -> Result<u64, ClockError> {
        let next = self.check_receive_headroom(incoming_ts, 0)?;
        self.0 = next;
        Ok(self.0)
    }

    /// Reset to `0` on coordinated session reset (new `run_id`) or simulated crash RAM loss.
    pub fn reset(&mut self) {
        self.0 = 0;
    }

    #[cfg(test)]
    pub(crate) fn set_for_test(&mut self, value: u64) {
        self.0 = value;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clock_boundary_send_and_receive_are_consistent() {
        let mut c = LamportClock::new();
        c.set_for_test(MAX_LAMPORT_TS - 1);
        assert_eq!(c.try_tick(), Ok(MAX_LAMPORT_TS));
        assert_eq!(c.try_tick(), Err(ClockError::Overflow));
        assert_eq!(c.value(), MAX_LAMPORT_TS);

        let mut r = LamportClock::new();
        assert_eq!(r.try_on_receive(0), Err(ClockError::InvalidRemoteClock));
        assert_eq!(
            r.try_on_receive(MAX_LAMPORT_TS + 1),
            Err(ClockError::InvalidRemoteClock)
        );
        assert_eq!(r.try_on_receive(MAX_LAMPORT_TS), Err(ClockError::Overflow));
        assert_eq!(r.value(), 0);

        assert_eq!(r.try_on_receive(MAX_LAMPORT_TS - 1), Ok(MAX_LAMPORT_TS));
        assert_eq!(r.value(), MAX_LAMPORT_TS);
    }
}
