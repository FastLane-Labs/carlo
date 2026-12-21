//! Deterministic offline [`ReplayRunner`] executing the exact production [`EngineCore`] and
//! [`Strategy`] over recorded or synthetic [`Event`] streams with zero Tokio runtime and zero
//! network I/O.

use crate::core::EngineCore;
use crate::protocol::{Command, Event};
use crate::strategy::Strategy;
use std::time::Instant;

/// One recorded/replayed step output emitted by [`ReplayRunner`].
pub struct ReplayStep {
    pub step_index: usize,
    pub now: Instant,
    pub now_unix_ns: u64,
    pub commands: Vec<Command>,
}

/// Summary statistics from a deterministic replay run.
#[derive(Clone, Debug, Default)]
pub struct ReplaySummary {
    pub steps_processed: usize,
    pub total_commands: usize,
    pub tx_dispatches: usize,
    pub epoch_bumps: usize,
    pub resnapshots_requested: usize,
}

/// Drives [`EngineCore<S>`] synchronously over a deterministic stream of `(Instant, u64, Event)`.
pub struct ReplayRunner<S: Strategy> {
    pub core: EngineCore<S>,
    pub steps: Vec<ReplayStep>,
    pub summary: ReplaySummary,
}

impl<S: Strategy> ReplayRunner<S> {
    pub fn new(core: EngineCore<S>) -> Self {
        Self {
            core,
            steps: Vec::new(),
            summary: ReplaySummary::default(),
        }
    }

    /// Feeds one timestamped [`Event`] into `EngineCore` and captures all emitted [`Command`]s.
    pub fn push(&mut self, now: Instant, now_unix_ns: u64, event: Event) -> &[Command] {
        let commands = self.core.step(event, now, now_unix_ns);
        self.summary.steps_processed += 1;
        self.summary.total_commands += commands.len();
        for cmd in &commands {
            match cmd {
                Command::SubmitTx(_) => self.summary.tx_dispatches += 1,
                Command::SubmitBatch(b) => self.summary.tx_dispatches += b.len(),
                Command::BumpEpoch(_) => self.summary.epoch_bumps += 1,
                Command::Resnapshot { .. } => self.summary.resnapshots_requested += 1,
                _ => {}
            }
        }
        let step_index = self.steps.len();
        self.steps.push(ReplayStep {
            step_index,
            now,
            now_unix_ns,
            commands,
        });
        &self.steps[step_index].commands
    }

    /// Runs an entire recorded `(Instant, u64, Event)` iterator to completion.
    pub fn run_all(&mut self, events: impl IntoIterator<Item = (Instant, u64, Event)>) {
        for (now, unix_ns, ev) in events {
            self.push(now, unix_ns, ev);
            if self.core.fatal_error().is_some() {
                break;
            }
        }
    }
}
