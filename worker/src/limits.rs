//! The owner's limits, enforced on this machine only.

use std::time::Duration;

use sysinfo::{Pid, ProcessesToUpdate, System};

/// Calm readings in a row needed before work resumes.
const CALM_READINGS: u8 = 3;

/// How long to rest after working for `busy`, to average `max_cpu` % of one core.
pub fn duty_sleep(busy: Duration, max_cpu: u8) -> Duration {
    let percent = u32::from(max_cpu.clamp(1, 100));
    busy * (100 - percent) / percent
}

/// Pauses at once when the machine is busy; resumes only after it stays calm.
pub struct BusyGate {
    threshold: f32,
    calm: u8,
}

impl BusyGate {
    /// Starts paused, until the machine has been seen to be calm.
    pub fn new(threshold: u8) -> Self {
        Self {
            threshold: f32::from(threshold),
            calm: 0,
        }
    }

    /// Takes one reading and says whether to stay paused.
    pub fn paused(&mut self, other_cpu: f32) -> bool {
        self.calm = if other_cpu > self.threshold {
            0
        } else {
            self.calm.saturating_add(1).min(CALM_READINGS)
        };
        self.calm < CALM_READINGS
    }
}

/// CPU used by everything except this worker, as a share of the whole machine.
pub(crate) struct OtherCpu {
    system: Option<System>,
    own: Pid,
}

impl OtherCpu {
    pub(crate) fn new() -> Self {
        Self {
            system: System::new().ok(),
            own: Pid::from_u32(std::process::id()),
        }
    }

    /// Measures since the previous call, so call it about once a second.
    /// Reports fully busy if it cannot measure, so the owner is protected.
    pub(crate) fn read(&mut self) -> f32 {
        let Some(system) = self.system.as_mut() else {
            return 100.0;
        };
        system.refresh_cpu_usage();
        system.refresh_processes(ProcessesToUpdate::Some(&[self.own]), true);
        let cores = system.cpus().len().max(1) as f32;
        let mine = system.process(self.own).map_or(0.0, |p| p.cpu_usage());
        (system.global_cpu_usage() - mine / cores).max(0.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rest_time_matches_the_cap() {
        let ten = Duration::from_millis(10);
        assert_eq!(duty_sleep(ten, 100), Duration::ZERO);
        assert_eq!(duty_sleep(ten, 50), ten);
        assert_eq!(duty_sleep(ten, 25), ten * 3);
        assert_eq!(duty_sleep(ten, 0), ten * 99);
    }

    #[test]
    fn pauses_at_once_and_resumes_after_three_calm_readings() {
        let mut gate = BusyGate::new(50);
        assert!(gate.paused(5.0));
        assert!(gate.paused(5.0));
        assert!(!gate.paused(5.0));
        assert!(gate.paused(80.0));
        assert!(gate.paused(5.0));
        assert!(gate.paused(5.0));
        assert!(!gate.paused(5.0));
    }
}
