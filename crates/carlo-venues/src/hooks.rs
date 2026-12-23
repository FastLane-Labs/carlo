//! Opt-in, zero-cost-when-empty trigger and callback engine for pool state transitions.
//!
//! Hooks are indexed per [`PoolIdx`] (plus global hooks) so only pools that actually mutated on a
//! block, log, storage write, RPC poll, or rollback are evaluated.

use crate::overrides::OverridePipeline;
use crate::types::{PoolEventTag, PoolIdx, PoolKey, QuoteContext, VenuePool};
use carlo_core::proposal_tree::ProposalKey;
use std::collections::HashMap;
use std::sync::Arc;

/// Stable handle returned when registering a hook inside [`crate::VenueStore`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HookId(pub u64);

/// Crossing direction for edge-triggered [`TriggerCondition::RateCrossed`] hooks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrossDirection {
    /// Fires when rate moves from `<= threshold` to `> threshold`.
    Rising,
    /// Fires when rate moves from `>= threshold` to `< threshold`.
    Falling,
    /// Fires on either crossing direction.
    Either,
}

/// What kind of state transition caused a trigger evaluation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TriggerCause {
    Log {
        topic0: [u8; 32],
        event_tag: Option<PoolEventTag>,
    },
    StorageWrite {
        slot: [u8; 32],
    },
    RpcSnapshot,
    Rollback,
    BranchSwitch,
}

/// Snapshot of a single pool state transition passed to custom hook predicates.
pub struct PoolTransition<'a> {
    pub pool_idx: PoolIdx,
    pub pool_key: PoolKey,
    pub block_number: u64,
    pub block_timestamp: u64,
    pub proposal_key: Option<ProposalKey>,
    pub cause: TriggerCause,
    pub prev: Option<&'a dyn VenuePool>,
    pub current: &'a dyn VenuePool,
    pub overrides: &'a OverridePipeline,
}

/// Declarative or custom predicate controlling when a registered hook fires.
#[derive(Clone)]
pub enum TriggerCondition {
    /// Fires whenever a matching EVM log topic0 and/or decoded [`PoolEventTag`] is applied.
    EventEmitted {
        topic0: Option<[u8; 32]>,
        event_tag: Option<PoolEventTag>,
    },
    /// Level-triggered: fires whenever `spot_rate(token_in -> token_out) > threshold`.
    RateAbove {
        token_in: [u8; 20],
        token_out: [u8; 20],
        threshold: f64,
        context: QuoteContext,
    },
    /// Level-triggered: fires whenever `spot_rate(token_in -> token_out) < threshold`.
    RateBelow {
        token_in: [u8; 20],
        token_out: [u8; 20],
        threshold: f64,
        context: QuoteContext,
    },
    /// Edge-triggered: fires when `spot_rate` crosses `threshold` in `direction`.
    RateCrossed {
        token_in: [u8; 20],
        token_out: [u8; 20],
        threshold: f64,
        direction: CrossDirection,
        context: QuoteContext,
    },
    /// Fires when `|new_rate - prev_rate| / prev_rate * 10_000 >= min_delta_bps`.
    RateDeltaAbsBps {
        token_in: [u8; 20],
        token_out: [u8; 20],
        min_delta_bps: f64,
        context: QuoteContext,
    },
    /// Fires when `new_rate - prev_rate` exceeds `min_delta` (if positive) or drops below
    /// `min_delta` (if negative).
    RateDeltaSigned {
        token_in: [u8; 20],
        token_out: [u8; 20],
        min_delta: f64,
        context: QuoteContext,
    },
    /// Fires when fillable `max_input_raw` drops strictly below `min_input_raw`.
    CapacityBelow {
        token_in: [u8; 20],
        token_out: [u8; 20],
        min_input_raw: u128,
        context: QuoteContext,
    },
    /// Fires on every state mutation affecting the watched pool(s).
    AnyStateChange,
    /// Arbitrary user predicate receiving both previous and current pool states.
    Custom(Arc<dyn Fn(&PoolTransition<'_>) -> bool + Send + Sync>),
}

/// Event delivered to synchronous callbacks and/or buffered for `Strategy::on_event`.
#[derive(Clone, Debug)]
pub struct VenueTriggerEvent {
    pub hook_id: HookId,
    pub hook_name: String,
    pub pool_idx: PoolIdx,
    pub pool_key: PoolKey,
    pub block_number: u64,
    pub proposal_key: Option<ProposalKey>,
    pub cause: TriggerCause,
    /// Previous effective spot rate (if a rate condition was evaluated).
    pub prev_rate: Option<f64>,
    /// Current effective spot rate (if a rate condition was evaluated).
    pub current_rate: Option<f64>,
    /// Current fillable input capacity in raw atoms (if a capacity condition was evaluated).
    pub current_capacity_raw: Option<u128>,
}

/// Optional synchronous callback invoked inline when a hook fires.
pub type HookCallback = Arc<dyn Fn(&VenueTriggerEvent) + Send + Sync>;

/// Registration descriptor for a venue hook.
#[derive(Clone)]
pub struct HookConfig {
    pub name: String,
    /// `Some(key)` scopes the hook to one pool (O(1) dispatch); `None` watches all pools.
    pub pool: Option<PoolKey>,
    pub condition: TriggerCondition,
    /// If `true`, reorg rollbacks and branch switches also evaluate this hook (default: `false`).
    pub notify_on_rollback: bool,
    /// If `true`, fired events are appended to [`crate::VenueStore`]'s drainable trigger buffer
    /// (for forwarding to `Strategy::on_event` or channels). Default: `true`.
    pub buffer_event: bool,
    /// Optional inline synchronous callback executed immediately on trigger.
    pub callback: Option<HookCallback>,
}

impl HookConfig {
    pub fn new(
        name: impl Into<String>,
        pool: Option<PoolKey>,
        condition: TriggerCondition,
    ) -> Self {
        Self {
            name: name.into(),
            pool,
            condition,
            notify_on_rollback: false,
            buffer_event: true,
            callback: None,
        }
    }

    pub fn with_callback(mut self, cb: HookCallback) -> Self {
        self.callback = Some(cb);
        self
    }

    pub fn with_notify_on_rollback(mut self, notify: bool) -> Self {
        self.notify_on_rollback = notify;
        self
    }

    pub fn with_buffer_event(mut self, buffer: bool) -> Self {
        self.buffer_event = buffer;
        self
    }
}

struct RegisteredHook {
    id: HookId,
    config: HookConfig,
    /// Target pool slot if resolved (`None` for global hooks or pools not yet registered).
    target_idx: Option<PoolIdx>,
}

/// Per-pool indexed hook registry inside [`crate::VenueStore`].
#[derive(Default)]
pub(crate) struct HookRegistry {
    next_id: u64,
    hooks: HashMap<HookId, RegisteredHook>,
    by_pool: HashMap<PoolIdx, Vec<HookId>>,
    global: Vec<HookId>,
    /// Hooks registered by `PoolKey` before that pool was added to the store.
    pending_by_key: HashMap<PoolKey, Vec<HookId>>,
    pending_events: Vec<VenueTriggerEvent>,
}

impl HookRegistry {
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.hooks.is_empty()
    }

    pub(crate) fn register(
        &mut self,
        config: HookConfig,
        resolve_idx: impl FnOnce(PoolKey) -> Option<PoolIdx>,
    ) -> HookId {
        self.next_id = self.next_id.saturating_add(1).max(1);
        let id = HookId(self.next_id);
        let target_idx = match config.pool {
            Some(key) => {
                if let Some(idx) = resolve_idx(key) {
                    self.by_pool.entry(idx).or_default().push(id);
                    Some(idx)
                } else {
                    self.pending_by_key.entry(key).or_default().push(id);
                    None
                }
            }
            None => {
                self.global.push(id);
                None
            }
        };
        self.hooks.insert(
            id,
            RegisteredHook {
                id,
                config,
                target_idx,
            },
        );
        id
    }

    pub(crate) fn bind_pool(&mut self, key: PoolKey, idx: PoolIdx) {
        if let Some(ids) = self.pending_by_key.remove(&key) {
            let slot = self.by_pool.entry(idx).or_default();
            for id in ids {
                if let Some(h) = self.hooks.get_mut(&id) {
                    h.target_idx = Some(idx);
                    slot.push(id);
                }
            }
        }
    }

    pub(crate) fn unbind_pool(&mut self, key: PoolKey, idx: PoolIdx) {
        if let Some(ids) = self.by_pool.remove(&idx) {
            let pending = self.pending_by_key.entry(key).or_default();
            for id in ids {
                if let Some(h) = self.hooks.get_mut(&id) {
                    h.target_idx = None;
                    pending.push(id);
                }
            }
        }
    }

    pub(crate) fn remove(&mut self, id: HookId) -> bool {
        let Some(removed) = self.hooks.remove(&id) else {
            return false;
        };
        if let Some(idx) = removed.target_idx {
            if let Some(list) = self.by_pool.get_mut(&idx) {
                list.retain(|&x| x != id);
            }
        } else if let Some(key) = removed.config.pool {
            if let Some(list) = self.pending_by_key.get_mut(&key) {
                list.retain(|&x| x != id);
            }
        } else {
            self.global.retain(|&x| x != id);
        }
        true
    }

    #[inline]
    pub(crate) fn has_hooks_for(&self, idx: PoolIdx) -> bool {
        !self.global.is_empty()
            || self.by_pool.get(&idx).is_some_and(|v| !v.is_empty())
    }

    /// Evaluates hooks matching an individual event cause (log/storage write): only
    /// `EventEmitted` and `Custom` predicates run per-event so state/rate hooks never double-fire
    /// when multiple logs touch the same pool in a single block.
    pub(crate) fn evaluate_cause(&mut self, transition: &PoolTransition<'_>) {
        if !self.has_hooks_for(transition.pool_idx) {
            return;
        }
        let pool_ids = self
            .by_pool
            .get(&transition.pool_idx)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        for &id in pool_ids.iter().chain(self.global.iter()) {
            let Some(hook) = self.hooks.get(&id) else {
                continue;
            };
            if !matches!(
                hook.config.condition,
                TriggerCondition::EventEmitted { .. } | TriggerCondition::Custom(_)
            ) {
                continue;
            }
            if let Some(ev) = check_condition(hook, transition) {
                if let Some(cb) = &hook.config.callback {
                    cb(&ev);
                }
                if hook.config.buffer_event {
                    self.pending_events.push(ev);
                }
            }
        }
    }

    /// Evaluates state-level, crossing, delta, capacity, and `AnyStateChange` hooks ONCE per
    /// mutated pool after a block, storage write, RPC snapshot, or rollback commits.
    pub(crate) fn evaluate_state(&mut self, transition: &PoolTransition<'_>) {
        if !self.has_hooks_for(transition.pool_idx) {
            return;
        }
        let is_rollback = matches!(
            transition.cause,
            TriggerCause::Rollback | TriggerCause::BranchSwitch
        );
        let pool_ids = self
            .by_pool
            .get(&transition.pool_idx)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        for &id in pool_ids.iter().chain(self.global.iter()) {
            let Some(hook) = self.hooks.get(&id) else {
                continue;
            };
            if is_rollback && !hook.config.notify_on_rollback {
                continue;
            }
            // EventEmitted is evaluated per-log via `evaluate_cause`; Custom runs on rollback/RPC
            // transitions here too when not already evaluated per-log.
            if matches!(hook.config.condition, TriggerCondition::EventEmitted { .. }) {
                continue;
            }
            if matches!(hook.config.condition, TriggerCondition::Custom(_))
                && matches!(
                    transition.cause,
                    TriggerCause::Log { .. } | TriggerCause::StorageWrite { .. }
                )
            {
                continue;
            }
            if let Some(ev) = check_condition(hook, transition) {
                if let Some(cb) = &hook.config.callback {
                    cb(&ev);
                }
                if hook.config.buffer_event {
                    self.pending_events.push(ev);
                }
            }
        }
    }

    pub(crate) fn drain_into(&mut self, out: &mut Vec<VenueTriggerEvent>) {
        if !self.pending_events.is_empty() {
            out.append(&mut self.pending_events);
        }
    }

    pub(crate) fn pending_len(&self) -> usize {
        self.pending_events.len()
    }
}

fn resolve_hook_ctx(ctx: &QuoteContext, block_number: u64, timestamp: u64) -> QuoteContext {
    let mut out = *ctx;
    if out.block_number == 0 && block_number > 0 {
        out.block_number = block_number;
    }
    if out.timestamp == 0 && timestamp > 0 {
        out.timestamp = timestamp;
    }
    out
}

fn eval_effective_rate(
    pool: &dyn VenuePool,
    overrides: &OverridePipeline,
    token_in: [u8; 20],
    token_out: [u8; 20],
    ctx: &QuoteContext,
) -> Option<f64> {
    if !pool.is_ready() {
        return None;
    }
    let mut cap = pool.capacity(token_in, token_out, ctx).ok()?;
    overrides.apply_to_capacity(pool.metadata(), token_in, token_out, ctx, &mut cap);
    (cap.spot_rate.is_finite() && cap.spot_rate > 0.0).then_some(cap.spot_rate)
}

fn check_condition(
    hook: &RegisteredHook,
    t: &PoolTransition<'_>,
) -> Option<VenueTriggerEvent> {
    let mut prev_rate = None;
    let mut current_rate = None;
    let mut current_capacity_raw = None;

    let fired = match &hook.config.condition {
        TriggerCondition::AnyStateChange => true,
        TriggerCondition::EventEmitted { topic0, event_tag } => match t.cause {
            TriggerCause::Log {
                topic0: got_t0,
                event_tag: got_tag,
            } => {
                topic0.is_none_or(|want| want == got_t0)
                    && event_tag.is_none_or(|want| got_tag == Some(want))
            }
            _ => false,
        },
        TriggerCondition::RateAbove {
            token_in,
            token_out,
            threshold,
            context,
        } => {
            let cur_ctx = resolve_hook_ctx(context, t.block_number, t.block_timestamp);
            let cur = eval_effective_rate(t.current, t.overrides, *token_in, *token_out, &cur_ctx)?;
            current_rate = Some(cur);
            prev_rate = t.prev.and_then(|p| {
                let prev_ctx = resolve_hook_ctx(context, p.last_updated_block(), 0);
                eval_effective_rate(p, t.overrides, *token_in, *token_out, &prev_ctx)
            });
            cur > *threshold
        }
        TriggerCondition::RateBelow {
            token_in,
            token_out,
            threshold,
            context,
        } => {
            let cur_ctx = resolve_hook_ctx(context, t.block_number, t.block_timestamp);
            let cur = eval_effective_rate(t.current, t.overrides, *token_in, *token_out, &cur_ctx)?;
            current_rate = Some(cur);
            prev_rate = t.prev.and_then(|p| {
                let prev_ctx = resolve_hook_ctx(context, p.last_updated_block(), 0);
                eval_effective_rate(p, t.overrides, *token_in, *token_out, &prev_ctx)
            });
            cur < *threshold
        }
        TriggerCondition::RateCrossed {
            token_in,
            token_out,
            threshold,
            direction,
            context,
        } => {
            let cur_ctx = resolve_hook_ctx(context, t.block_number, t.block_timestamp);
            let prev = t.prev.and_then(|p| {
                let prev_ctx = resolve_hook_ctx(context, p.last_updated_block(), 0);
                eval_effective_rate(p, t.overrides, *token_in, *token_out, &prev_ctx)
            })?;
            let cur = eval_effective_rate(t.current, t.overrides, *token_in, *token_out, &cur_ctx)?;
            prev_rate = Some(prev);
            current_rate = Some(cur);
            match direction {
                CrossDirection::Rising => prev <= *threshold && cur > *threshold,
                CrossDirection::Falling => prev >= *threshold && cur < *threshold,
                CrossDirection::Either => {
                    (prev <= *threshold && cur > *threshold)
                        || (prev >= *threshold && cur < *threshold)
                }
            }
        }
        TriggerCondition::RateDeltaAbsBps {
            token_in,
            token_out,
            min_delta_bps,
            context,
        } => {
            let cur_ctx = resolve_hook_ctx(context, t.block_number, t.block_timestamp);
            let prev = t.prev.and_then(|p| {
                let prev_ctx = resolve_hook_ctx(context, p.last_updated_block(), 0);
                eval_effective_rate(p, t.overrides, *token_in, *token_out, &prev_ctx)
            })?;
            let cur = eval_effective_rate(t.current, t.overrides, *token_in, *token_out, &cur_ctx)?;
            prev_rate = Some(prev);
            current_rate = Some(cur);
            if prev <= 0.0 {
                false
            } else {
                ((cur - prev).abs() / prev) * 10_000.0 >= *min_delta_bps
            }
        }
        TriggerCondition::RateDeltaSigned {
            token_in,
            token_out,
            min_delta,
            context,
        } => {
            let cur_ctx = resolve_hook_ctx(context, t.block_number, t.block_timestamp);
            let prev = t.prev.and_then(|p| {
                let prev_ctx = resolve_hook_ctx(context, p.last_updated_block(), 0);
                eval_effective_rate(p, t.overrides, *token_in, *token_out, &prev_ctx)
            })?;
            let cur = eval_effective_rate(t.current, t.overrides, *token_in, *token_out, &cur_ctx)?;
            prev_rate = Some(prev);
            current_rate = Some(cur);
            let diff = cur - prev;
            if *min_delta >= 0.0 {
                diff >= *min_delta
            } else {
                diff <= *min_delta
            }
        }
        TriggerCondition::CapacityBelow {
            token_in,
            token_out,
            min_input_raw,
            context,
        } => {
            if !t.current.is_ready() {
                return None;
            }
            let cur_ctx = resolve_hook_ctx(context, t.block_number, t.block_timestamp);
            let mut cap = t.current.capacity(*token_in, *token_out, &cur_ctx).ok()?;
            t.overrides.apply_to_capacity(
                t.current.metadata(),
                *token_in,
                *token_out,
                &cur_ctx,
                &mut cap,
            );
            current_capacity_raw = Some(cap.max_input_raw);
            current_rate = Some(cap.spot_rate);
            cap.max_input_raw < *min_input_raw
        }
        TriggerCondition::Custom(pred) => pred(t),
    };

    fired.then(|| VenueTriggerEvent {
        hook_id: hook.id,
        hook_name: hook.config.name.clone(),
        pool_idx: t.pool_idx,
        pool_key: t.pool_key,
        block_number: t.block_number,
        proposal_key: t.proposal_key,
        cause: t.cause,
        prev_rate,
        current_rate,
        current_capacity_raw,
    })
}
