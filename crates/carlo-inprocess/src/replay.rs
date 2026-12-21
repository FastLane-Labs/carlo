//! Packet-level deterministic replay runner tying Monte's real `MonteSignalProcessor` directly
//! to Carlo's [`EngineCore`] with injected clocks (zero Tokio, zero NATS, zero wall-clock drift).
//!
//! Runs the exact same inline signal graph, feed silence/staleness guards, observers, and strategy
//! logic as live and local shadow mode — streaming emitted [`Command`]s to a caller callback or
//! collecting them for regression assertions.

use crate::monte_processor::{
    BatchFlushObserver, DirectMarketPacket, MonteSignalProcessor, SignalObserver,
};
use crate::plan::{DoctorReport, ValidatedMontePlan};
use anyhow::Result;
use carlo_bot::core::EngineCore;
use carlo_bot::protocol::{Command, Event};
use carlo_bot::runtime::InlineEventProcessor;
use carlo_bot::strategy::Strategy;
use carlo_bot::world::WorldState;
use carlo_core::chain_feed::ChainFeedCapabilities;
use carlo_core::config::{BotConfig, ShadowMode};
use carlo_core::sender_pool::SenderPool;
use monte_engine::MarketDataPacket;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

/// Single deterministic input event fed into [`InProcessReplayRunner`].
pub enum ReplayStepInput {
    /// Raw Monte [`MarketDataPacket`] processed inline at deterministic `(at, unix_ns)`.
    MarketPacket {
        at: Instant,
        unix_ns: u64,
        packet: MarketDataPacket,
        /// Explicit stale override (`None` computes staleness from packet age vs. `unix_ns`;
        /// `Some(false)` forces fresh for synthetic/offline fixtures).
        stale_override: Option<bool>,
    },
    /// Coalesced micro-batch of raw Monte packets flushed together before invoking the strategy ONCE
    /// (mirrors live `poll_direct` micro-batch coalescing boundaries!).
    MarketBatch {
        at: Instant,
        unix_ns: u64,
        packets: Vec<(u64, MarketDataPacket)>,
        stale_override: Option<bool>,
    },
    /// Any Carlo Core [`Event`] (`Event::Chain`, `Event::TimerTick`, `Event::SignalDelta`, etc.).
    CoreEvent {
        at: Instant,
        unix_ns: u64,
        event: Box<Event>,
    },
}

impl ReplayStepInput {
    #[inline]
    pub fn market_packet(
        at: Instant,
        unix_ns: u64,
        packet: MarketDataPacket,
        stale_override: Option<bool>,
    ) -> Self {
        Self::MarketPacket {
            at,
            unix_ns,
            packet,
            stale_override,
        }
    }

    #[inline]
    pub fn market_batch(
        at: Instant,
        unix_ns: u64,
        packets: Vec<(u64, MarketDataPacket)>,
        stale_override: Option<bool>,
    ) -> Self {
        Self::MarketBatch {
            at,
            unix_ns,
            packets,
            stale_override,
        }
    }

    #[inline]
    pub fn core_event(at: Instant, unix_ns: u64, event: Event) -> Self {
        Self::CoreEvent {
            at,
            unix_ns,
            event: Box::new(event),
        }
    }
}

/// Summary statistics returned by [`InProcessReplayRunner::run_streaming`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReplaySummary {
    pub inputs_processed: usize,
    pub market_packets_processed: usize,
    pub commands_emitted: usize,
}

/// Deterministic offline runner executing Monte's inline `MarketDataEngine` + Carlo's
/// [`EngineCore`] together on the caller's thread with injected clocks.
pub struct InProcessReplayRunner<S: Strategy> {
    pub core: EngineCore<S>,
    processor: MonteSignalProcessor,
    cmds_buf: Vec<Command>,
    step_scratch: Vec<Command>,
}

impl<S: Strategy> InProcessReplayRunner<S> {
    /// Constructs a deterministic replay runner from a [`BotConfig`], a [`ValidatedMontePlan`],
    /// and a [`Strategy`] instance.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        cfg: BotConfig,
        plan: ValidatedMontePlan,
        shadow_mode: ShadowMode,
        senders: Option<SenderPool>,
        feed_caps: ChainFeedCapabilities,
        strategy: S,
        start_at: Instant,
        start_unix_ns: u64,
        signal_observer: Option<SignalObserver>,
        batch_observer: Option<BatchFlushObserver>,
    ) -> Result<Self> {
        plan.validate_config_compatibility(&cfg)?;
        let mut world = WorldState::new(
            Arc::new(cfg.clone()),
            shadow_mode,
            senders,
            feed_caps,
            None,
            start_at,
            start_unix_ns,
        )?;
        let (_, proc_cfg) = plan.into_processor_config(
            &cfg,
            signal_observer,
            batch_observer,
            None,
            Arc::new(AtomicBool::new(false)),
        );
        let processor = MonteSignalProcessor::build(proc_cfg, &mut world)?;
        let core = EngineCore::new(world, strategy);
        Ok(Self {
            core,
            processor,
            cmds_buf: Vec::with_capacity(8),
            step_scratch: Vec::with_capacity(8),
        })
    }

    /// Evaluates current feed & watched-signal readiness (identical diagnostics to `--doctor`).
    pub fn evaluate_readiness(&self) -> DoctorReport {
        let val_max_age = Duration::from_millis(self.core.world.cfg.risk.stale_valuation_ms);
        let rate_max_age = Duration::from_millis(self.core.world.cfg.taker.stale_market_rate_ms);
        self.processor
            .evaluate_readiness(&self.core.world, val_max_age, rate_max_age)
    }

    #[inline]
    fn step_core_appending(
        &mut self,
        ev: Event,
        at: Instant,
        unix_ns: u64,
        cmds: &mut Vec<Command>,
    ) {
        if self.core.fatal_error().is_some() {
            return;
        }
        self.core.step_into(ev, at, unix_ns, &mut self.step_scratch);
        cmds.append(&mut self.step_scratch);
    }

    /// Processes a single deterministic [`ReplayStepInput`] and appends emitted [`Command`]s into
    /// `cmds`. Returns immediately without stepping once `core.fatal_error()` is set.
    pub fn step(&mut self, input: ReplayStepInput, cmds: &mut Vec<Command>) {
        if self.core.fatal_error().is_some() {
            return;
        }
        match input {
            ReplayStepInput::MarketPacket {
                at,
                unix_ns,
                packet,
                stale_override,
            } => {
                self.core.world.now = at;
                self.core.world.now_unix_ns = unix_ns;
                self.core.world.signals.set_clock_unix_ns(unix_ns);
                let dirty = self.processor.ingest_and_flush_direct(
                    &mut self.core.world,
                    std::iter::once(DirectMarketPacket {
                        packet,
                        received_ns: Some(unix_ns),
                        stale_override,
                    }),
                );
                if dirty > 0 {
                    let ev = Event::SignalsUpdated {
                        generation: self.core.world.signals.generation(),
                        dirty_count: dirty,
                    };
                    self.step_core_appending(ev, at, unix_ns, cmds);
                }
            }
            ReplayStepInput::MarketBatch {
                at,
                unix_ns,
                packets,
                stale_override,
            } => {
                self.core.world.now = at;
                self.core.world.now_unix_ns = unix_ns;
                self.core.world.signals.set_clock_unix_ns(unix_ns);
                let dirty = self.processor.ingest_and_flush_direct(
                    &mut self.core.world,
                    packets.into_iter().map(|(pkt_ns, packet)| DirectMarketPacket {
                        packet,
                        received_ns: Some(pkt_ns),
                        stale_override,
                    }),
                );
                if dirty > 0 {
                    let ev = Event::SignalsUpdated {
                        generation: self.core.world.signals.generation(),
                        dirty_count: dirty,
                    };
                    self.step_core_appending(ev, at, unix_ns, cmds);
                }
            }
            ReplayStepInput::CoreEvent { at, unix_ns, event } => {
                let event = *event;
                self.core.world.now = at;
                self.core.world.now_unix_ns = unix_ns;
                self.core.world.signals.set_clock_unix_ns(unix_ns);
                if matches!(event, Event::TimerTick) && self.processor.on_tick(&mut self.core.world) {
                    let sig_ev = Event::SignalsUpdated {
                        generation: self.core.world.signals.generation(),
                        dirty_count: 1,
                    };
                    self.step_core_appending(sig_ev, at, unix_ns, cmds);
                }
                if self.core.fatal_error().is_none()
                    && let Some(ev) = self.processor.preprocess(&mut self.core.world, event)
                {
                    self.step_core_appending(ev, at, unix_ns, cmds);
                }
            }
        }
    }

    /// Streams an arbitrary iterator of [`ReplayStepInput`]s through the runner, invoking
    /// `on_step(step_index, &WorldState, &[Command])` after every step with zero unbounded history
    /// retention. Halts immediately if `EngineCore` enters a fail-closed `fatal_error`.
    pub fn run_streaming<I, F>(&mut self, inputs: I, mut on_step: F) -> ReplaySummary
    where
        I: IntoIterator<Item = ReplayStepInput>,
        F: FnMut(usize, &WorldState, &[Command]),
    {
        let mut summary = ReplaySummary::default();
        for (idx, input) in inputs.into_iter().enumerate() {
            if self.core.fatal_error().is_some() {
                break;
            }
            match &input {
                ReplayStepInput::MarketPacket { .. } => summary.market_packets_processed += 1,
                ReplayStepInput::MarketBatch { packets, .. } => {
                    summary.market_packets_processed += packets.len();
                }
                ReplayStepInput::CoreEvent { .. } => {}
            }
            let mut cmds = std::mem::take(&mut self.cmds_buf);
            cmds.clear();
            self.step(input, &mut cmds);
            summary.inputs_processed += 1;
            summary.commands_emitted += cmds.len();
            on_step(idx, &self.core.world, &cmds);
            self.cmds_buf = cmds;
            if self.core.fatal_error().is_some() {
                break;
            }
        }
        summary
    }

    /// Convenience helper collecting emitted commands per step (useful for concise unit tests).
    /// Halts immediately if `EngineCore` enters a fail-closed `fatal_error`.
    pub fn run_collect<I>(&mut self, inputs: I) -> Vec<Vec<Command>>
    where
        I: IntoIterator<Item = ReplayStepInput>,
    {
        let mut out = Vec::new();
        for input in inputs {
            if self.core.fatal_error().is_some() {
                break;
            }
            let mut cmds = Vec::new();
            self.step(input, &mut cmds);
            out.push(cmds);
            if self.core.fatal_error().is_some() {
                break;
            }
        }
        out
    }
}
