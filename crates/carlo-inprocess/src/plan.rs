//! Validated inline Monte plan, root auto-binding (`@root`), stable signal aliases, and
//! input-aware readiness diagnostics (`DoctorReport`).

use crate::monte_processor::{
    BatchFlushObserver, DirectMarketPacket, MonteProcessorConfig, SignalObserver,
    WatchedOutputSpec, WatchedRole,
};
use anyhow::{Context, Result, anyhow, bail};
use carlo_bot::signals::scoped_key;
use carlo_core::config::BotConfig;
use monte_config::{FeedConfig, OnchainBlocks, RuntimeConfig, SignalConfig, StrategyConfig};
use monte_core::{InstrumentId, SignalId};
#[cfg(feature = "nats-market-data")]
use monte_market_data::live_consume::market_data_subject_for_instrument;
use monte_signals::{BuildError, SignalGraph, SignalRegistry};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

/// Sentinel valuation key that automatically resolves to the exported root `valuation_id` /
/// `valuation_signal_id` of a Monte `ValuationSignal` JSON artifact (so editing a Python signal
/// expression never requires manually copying generated signal IDs into TOML or Rust).
pub const ROOT_VALUATION_SENTINEL: &str = "@root";

/// Health status of a single upstream Monte market-data feed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedHealthStatus {
    pub instrument: InstrumentId,
    pub valid: bool,
}

/// Readiness state distinguishing never-updated, invalid, stale, and healthy watched signals.
#[derive(Clone, Debug, PartialEq)]
pub enum SignalReadiness {
    Ready { value: f64, age_ms: u64 },
    NeverUpdated,
    Invalid,
    Stale { age_ms: u64, max_age_ms: u64 },
}

impl SignalReadiness {
    #[inline]
    pub fn is_ready(&self) -> bool {
        matches!(self, Self::Ready { .. })
    }
}

/// Per-signal diagnostic report produced by programmatic or CLI `--doctor` checks.
#[derive(Clone, Debug, PartialEq)]
pub struct SignalHealthStatus {
    pub store_key: String,
    pub signal_id: SignalId,
    pub role: WatchedRole,
    pub required: bool,
    pub status: SignalReadiness,
    pub unhealthy_feeds: Vec<InstrumentId>,
}

/// Structured readiness report across all configured feeds, valuations, rates, and auxiliary inputs.
#[derive(Clone, Debug)]
pub struct DoctorReport {
    pub feeds: Vec<FeedHealthStatus>,
    pub signals: Vec<SignalHealthStatus>,
}

impl DoctorReport {
    /// Returns `true` iff every upstream feed is valid and every `required` signal (valuations and
    /// required auxiliary signals) is currently [`SignalReadiness::Ready`]. Optional signals that are
    /// invalid/stale do not fail readiness (reported as warnings).
    pub fn is_healthy(&self) -> bool {
        self.unhealthy_feed_count() == 0 && self.unhealthy_required_signal_count() == 0
    }

    pub fn unhealthy_feed_count(&self) -> usize {
        self.feeds.iter().filter(|f| !f.valid).count()
    }

    pub fn unhealthy_required_signal_count(&self) -> usize {
        self.signals
            .iter()
            .filter(|s| s.required && !s.status.is_ready())
            .count()
    }

    pub fn warning_optional_signal_count(&self) -> usize {
        self.signals
            .iter()
            .filter(|s| !s.required && !s.status.is_ready())
            .count()
    }
}

#[derive(Clone, Debug)]
pub(crate) struct AuxBindingSpec {
    pub alias: String,
    pub signal_id: SignalId,
    pub required: bool,
    pub max_age: Option<Duration>,
}

#[derive(Clone, Debug)]
pub(crate) struct LoadedMonteConfig {
    pub strategy: StrategyConfig,
    pub source_kind: &'static str,
    pub valuation_root_id: Option<SignalId>,
    pub onchain_blocks: Option<OnchainBlocks>,
    pub max_feed_silence_seconds: BTreeMap<InstrumentId, f64>,
}

/// Builder loading, binding, and validating a Monte `SignalGraph` against a [`BotConfig`] before
/// launching [`crate::InProcessApp`] or [`crate::InProcessReplayRunner`].
pub struct MontePlan {
    cfg: BotConfig,
    loaded: LoadedMonteConfig,
    registry: SignalRegistry,
    valuation_overrides: BTreeMap<String, SignalId>,
    aux_bindings: Vec<AuxBindingSpec>,
    channel_override: Option<String>,
    max_feed_silence_override: Option<f64>,
}

impl MontePlan {
    /// Parses a Monte `RuntimeConfig`, `StrategyConfig`, or `ValuationSignal` JSON string.
    pub fn from_json(cfg: &BotConfig, raw_json: &str, registry: SignalRegistry) -> Result<Self> {
        let loaded = load_monte_config(raw_json)?;
        Ok(Self {
            cfg: cfg.clone(),
            loaded,
            registry,
            valuation_overrides: BTreeMap::new(),
            aux_bindings: Vec::new(),
            channel_override: None,
            max_feed_silence_override: None,
        })
    }

    /// Reads and parses a Monte JSON artifact from disk.
    pub fn from_file(cfg: &BotConfig, path: &Path, registry: SignalRegistry) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed reading Monte JSON {}", path.display()))?;
        Self::from_json(cfg, &raw, registry)
    }

    /// Returns the exported root `valuation_id` / `valuation_signal_id`, if loaded from a
    /// `ValuationSignal` artifact (`monte.fitting.save_signal()`).
    pub fn valuation_root_id(&self) -> Option<&SignalId> {
        self.loaded.valuation_root_id.as_ref()
    }

    /// Explicitly binds a configured token valuation `store_key` (e.g. `"mon_fair_usd"` or
    /// `"@root"`) to a specific Monte `SignalId` (or [`ROOT_VALUATION_SENTINEL`]).
    pub fn bind_valuation(
        mut self,
        store_key: impl Into<String>,
        signal_id: impl Into<SignalId>,
    ) -> Self {
        self.valuation_overrides
            .insert(store_key.into(), signal_id.into());
        self
    }

    /// Explicitly binds `store_key` to the loaded valuation artifact's root `valuation_id`.
    pub fn bind_valuation_to_root(self, store_key: impl Into<String>) -> Result<Self> {
        let root = self
            .loaded
            .valuation_root_id
            .clone()
            .ok_or_else(|| anyhow!("cannot bind to @root: Monte JSON has no `valuation_id`"))?;
        Ok(self.bind_valuation(store_key, root))
    }

    /// Registers an optional watched auxiliary signal exposed under stable `alias` (and also
    /// aliased under raw `signal_id`).
    pub fn bind_aux(mut self, alias: impl Into<String>, signal_id: impl Into<SignalId>) -> Self {
        self.aux_bindings.push(AuxBindingSpec {
            alias: alias.into(),
            signal_id: signal_id.into(),
            required: false,
            max_age: None,
        });
        self
    }

    /// Registers a **required** watched auxiliary signal exposed under stable `alias` with an
    /// optional per-input freshness threshold. Doctor/readiness checks fail if this input is
    /// missing, invalid, or stale.
    pub fn require_aux(
        mut self,
        alias: impl Into<String>,
        signal_id: impl Into<SignalId>,
        max_age: Option<Duration>,
    ) -> Self {
        self.aux_bindings.push(AuxBindingSpec {
            alias: alias.into(),
            signal_id: signal_id.into(),
            required: true,
            max_age,
        });
        self
    }

    pub fn with_channel(mut self, channel: impl Into<String>) -> Self {
        self.channel_override = Some(channel.into());
        self
    }

    pub fn with_max_feed_silence_secs(mut self, secs: f64) -> Self {
        self.max_feed_silence_override = Some(secs);
        self
    }

    /// Builds and validates the full Monte `SignalGraph`, checks that every watched valuation,
    /// market-rate, and auxiliary signal exists in the graph, and resolves exact transitive
    /// `signal -> feed` dependencies.
    pub fn validate(self) -> Result<ValidatedMontePlan> {
        let feed_instruments = extract_feed_instruments(&self.loaded.strategy);
        let temp_graph = SignalGraph::from_configs(&self.loaded.strategy.signals, &self.registry)
            .map_err(|e| anyhow!("invalid Monte SignalGraph: {e:?}"))?;
        let available_ids: HashSet<&str> = self
            .loaded
            .strategy
            .signals
            .iter()
            .filter_map(|s| s.id.as_ref().map(|id| id.as_str()))
            .collect();
        let feed_deps_map = compute_signal_feed_dependencies(
            &self.loaded.strategy.signals,
            &feed_instruments,
            &temp_graph,
            &self.registry,
        );
        drop(temp_graph);

        let watched_outputs = resolve_watched_outputs(
            &self.cfg,
            self.loaded.valuation_root_id.as_ref(),
            &self.valuation_overrides,
            &self.aux_bindings,
            &available_ids,
            &feed_deps_map,
            &feed_instruments,
        )?;

        let channel = self.channel_override.unwrap_or_else(|| {
            match self.loaded.onchain_blocks {
                Some(OnchainBlocks::Proposed) => "proposed".to_owned(),
                _ => "default".to_owned(),
            }
        });
        #[cfg(feature = "nats-market-data")]
        let nats_subjects: Vec<String> = feed_instruments
            .iter()
            .map(|inst| market_data_subject_for_instrument(inst, &channel))
            .collect();
        #[cfg(not(feature = "nats-market-data"))]
        let nats_subjects: Vec<String> = Vec::new();
        let default_silence_secs = self
            .max_feed_silence_override
            .unwrap_or(self.cfg.monte.max_feed_silence_secs);
        let config_fingerprint = PlanConfigFingerprint::from_config(&self.cfg);

        Ok(ValidatedMontePlan {
            strategy: self.loaded.strategy,
            source_kind: self.loaded.source_kind,
            valuation_root_id: self.loaded.valuation_root_id,
            registry: self.registry,
            feed_instruments,
            watched_outputs,
            max_feed_silence_seconds: self.loaded.max_feed_silence_seconds,
            default_silence_secs,
            channel,
            nats_subjects,
            config_fingerprint,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PlanConfigFingerprint {
    token_valuations: Vec<(String, String, Option<String>)>,
    taker_rate_keys: BTreeSet<String>,
}

impl PlanConfigFingerprint {
    fn from_config(cfg: &BotConfig) -> Self {
        let token_valuations = cfg
            .monte
            .tokens
            .iter()
            .filter(|t| t.fixed_price_usd.is_none())
            .map(|t| {
                let scoped = t
                    .monte_valuation_key
                    .as_deref()
                    .map(str::trim)
                    .filter(|k| !k.is_empty())
                    .map(|k| scoped_key(t.monte_strategy_id.as_deref(), k));
                (t.symbol.clone(), t.address.to_ascii_lowercase(), scoped)
            })
            .collect();
        let mut taker_rate_keys = BTreeSet::new();
        if cfg.taker.enabled {
            for pair in &cfg.taker.pairs {
                for maybe_key in [
                    pair.monte_market_rate_key.as_deref(),
                    pair.monte_onchain_price_in_key.as_deref(),
                    pair.monte_onchain_price_out_key.as_deref(),
                ] {
                    if let Some(k) = maybe_key.map(str::trim).filter(|s| !s.is_empty()) {
                        taker_rate_keys.insert(k.to_owned());
                    }
                }
            }
        }
        Self {
            token_valuations,
            taker_rate_keys,
        }
    }
}

/// Validated, self-contained Monte execution plan ready for [`crate::InProcessApp::from_plan`] or
/// [`crate::InProcessReplayRunner::new`].
pub struct ValidatedMontePlan {
    pub(crate) strategy: StrategyConfig,
    pub(crate) source_kind: &'static str,
    pub(crate) valuation_root_id: Option<SignalId>,
    pub(crate) registry: SignalRegistry,
    pub(crate) feed_instruments: Vec<InstrumentId>,
    pub(crate) watched_outputs: Vec<WatchedOutputSpec>,
    pub(crate) max_feed_silence_seconds: BTreeMap<InstrumentId, f64>,
    pub(crate) default_silence_secs: f64,
    pub(crate) channel: String,
    pub(crate) nats_subjects: Vec<String>,
    config_fingerprint: PlanConfigFingerprint,
}

impl ValidatedMontePlan {
    pub fn source_kind(&self) -> &'static str {
        self.source_kind
    }

    pub fn valuation_root_id(&self) -> Option<&SignalId> {
        self.valuation_root_id.as_ref()
    }

    pub fn feed_instruments(&self) -> &[InstrumentId] {
        &self.feed_instruments
    }

    pub fn channel(&self) -> &str {
        &self.channel
    }

    pub fn valuation_count(&self) -> usize {
        self.watched_outputs
            .iter()
            .filter(|o| o.role == WatchedRole::Valuation)
            .count()
    }

    pub fn rate_count(&self) -> usize {
        self.watched_outputs
            .iter()
            .filter(|o| o.role == WatchedRole::MarketRate)
            .count()
    }

    pub fn aux_count(&self) -> usize {
        self.watched_outputs
            .iter()
            .filter(|o| o.role == WatchedRole::Aux)
            .count()
    }

    pub fn watched_signal_ids(&self) -> Vec<(&str, &SignalId, WatchedRole, bool)> {
        self.watched_outputs
            .iter()
            .map(|o| (o.store_key.as_str(), &o.signal_id, o.role, o.required))
            .collect()
    }

    /// Verifies that a runtime [`BotConfig`]'s token valuation keys and enabled taker market-rate
    /// keys match those validated when this plan was constructed.
    pub fn validate_config_compatibility(&self, cfg: &BotConfig) -> Result<()> {
        let actual = PlanConfigFingerprint::from_config(cfg);
        if actual.token_valuations != self.config_fingerprint.token_valuations {
            bail!(
                "runtime BotConfig token valuation keys do not match ValidatedMontePlan (expected {:?}, got {:?}); rebuild MontePlan against the runtime config",
                self.config_fingerprint.token_valuations,
                actual.token_valuations
            );
        }
        if !actual
            .taker_rate_keys
            .is_subset(&self.config_fingerprint.taker_rate_keys)
        {
            let missing: Vec<&String> = actual
                .taker_rate_keys
                .difference(&self.config_fingerprint.taker_rate_keys)
                .collect();
            bail!(
                "runtime BotConfig requires taker market-rate keys {missing:?} not validated in ValidatedMontePlan; rebuild MontePlan against the runtime config"
            );
        }
        Ok(())
    }

    /// Converts this validated plan into `(nats_subjects, MonteProcessorConfig)` so custom
    /// embedders can build [`crate::MonteSignalProcessor`] directly (e.g. on a dedicated signal
    /// thread). When compiled without `nats-market-data`, `nats_subjects` is empty.
    pub fn into_processor_config(
        self,
        cfg: &BotConfig,
        signal_observer: Option<SignalObserver>,
        batch_observer: Option<BatchFlushObserver>,
        direct_rx: Option<crossbeam_channel::Receiver<DirectMarketPacket>>,
        wake_armed: Arc<AtomicBool>,
    ) -> (Vec<String>, MonteProcessorConfig) {
        let nats_subjects = self.nats_subjects;
        let proc_cfg = MonteProcessorConfig {
            strategy: self.strategy,
            registry: self.registry,
            feed_instruments: self.feed_instruments,
            watched_outputs: self.watched_outputs,
            per_instrument_silence_secs: self.max_feed_silence_seconds,
            default_silence_secs: self.default_silence_secs,
            gap_hold_ns: cfg.runtime.feed_gap_hold_ms.saturating_mul(1_000_000),
            fresh_feed_age_ns: cfg.runtime.fresh_feed_age_ms.saturating_mul(1_000_000),
            heartbeat_interval: Duration::from_millis(cfg.runtime.valuation_heartbeat_ms),
            signal_observer,
            batch_observer,
            direct_rx,
            wake_armed,
        };
        (nats_subjects, proc_cfg)
    }
}

fn resolve_signal_ref(
    raw: &str,
    valuation_root_id: Option<&SignalId>,
    role_desc: &str,
) -> Result<SignalId> {
    if raw == ROOT_VALUATION_SENTINEL {
        valuation_root_id.cloned().ok_or_else(|| {
            anyhow!(
                "{role_desc} references `{ROOT_VALUATION_SENTINEL}` but Monte JSON has no `valuation_id`"
            )
        })
    } else {
        Ok(SignalId::from(raw))
    }
}

fn resolve_watched_outputs(
    cfg: &BotConfig,
    valuation_root_id: Option<&SignalId>,
    valuation_overrides: &BTreeMap<String, SignalId>,
    aux_bindings: &[AuxBindingSpec],
    available_ids: &HashSet<&str>,
    feed_deps_map: &HashMap<SignalId, Vec<InstrumentId>>,
    all_feeds: &[InstrumentId],
) -> Result<Vec<WatchedOutputSpec>> {
    let mut outputs = Vec::new();
    let mut canonical_owners: HashMap<(WatchedRole, String), SignalId> = HashMap::new();
    let mut used_overrides: HashSet<String> = HashSet::new();
    let mut root_bound_tokens = 0usize;

    for tok in &cfg.monte.tokens {
        if tok.fixed_price_usd.is_some() {
            continue;
        }
        let Some(key) = tok
            .monte_valuation_key
            .as_deref()
            .map(str::trim)
            .filter(|k| !k.is_empty())
        else {
            continue;
        };
        let store_key = scoped_key(tok.monte_strategy_id.as_deref(), key);
        let override_sid = if let Some(ov) = valuation_overrides.get(&store_key) {
            used_overrides.insert(store_key.clone());
            Some(ov)
        } else if let Some(ov) = valuation_overrides.get(key) {
            used_overrides.insert(key.to_owned());
            Some(ov)
        } else if let Some(ov) = valuation_overrides.get(&tok.symbol) {
            used_overrides.insert(tok.symbol.clone());
            Some(ov)
        } else {
            None
        };

        let sid = if let Some(ov) = override_sid {
            resolve_signal_ref(
                ov.as_str(),
                valuation_root_id,
                &format!("token '{}'", tok.symbol),
            )?
        } else if key == ROOT_VALUATION_SENTINEL {
            root_bound_tokens += 1;
            if root_bound_tokens > 1 {
                bail!(
                    "multiple tokens reference `{ROOT_VALUATION_SENTINEL}`; configure distinct `monte_valuation_key` values per asset and bind them with MontePlan::bind_valuation"
                );
            }
            resolve_signal_ref(key, valuation_root_id, &format!("token '{}'", tok.symbol))?
        } else {
            SignalId::from(key)
        };

        if !available_ids.contains(sid.as_str()) {
            bail!(
                "configured valuation signal '{}' for token '{}' not found in Monte SignalGraph",
                sid,
                tok.symbol
            );
        }
        if let Some(prev) = canonical_owners.get(&(WatchedRole::Valuation, store_key.clone())) {
            if prev != &sid {
                bail!(
                    "conflicting valuation destination key '{}': mapped to both '{}' and '{}'; configure distinct `monte_valuation_key` values per asset",
                    store_key,
                    prev,
                    sid
                );
            }
            continue;
        }
        canonical_owners.insert((WatchedRole::Valuation, store_key.clone()), sid.clone());
        let deps = feed_deps_map
            .get(&sid)
            .cloned()
            .unwrap_or_else(|| all_feeds.to_vec());
        outputs.push(WatchedOutputSpec {
            signal_id: sid,
            store_key,
            alias_keys: Vec::new(),
            role: WatchedRole::Valuation,
            feed_deps: deps,
            required: true,
            max_age: None,
        });
    }

    let unused_overrides: Vec<&str> = valuation_overrides
        .keys()
        .filter(|k| !used_overrides.contains(k.as_str()))
        .map(String::as_str)
        .collect();
    if !unused_overrides.is_empty() {
        bail!(
            "unused valuation binding override(s): {unused_overrides:?} (matched no non-fixed configured token)"
        );
    }

    let mut seen_rates = HashSet::new();
    if cfg.taker.enabled {
        for pair in &cfg.taker.pairs {
            for maybe_key in [
                pair.monte_market_rate_key.as_deref(),
                pair.monte_onchain_price_in_key.as_deref(),
                pair.monte_onchain_price_out_key.as_deref(),
            ] {
                if let Some(k) = maybe_key.map(str::trim).filter(|s| !s.is_empty())
                    && seen_rates.insert(k.to_owned())
                {
                    let sid = SignalId::from(k);
                    if !available_ids.contains(sid.as_str()) {
                        bail!(
                            "configured market-rate signal '{}' not found in Monte SignalGraph",
                            sid
                        );
                    }
                    canonical_owners.insert((WatchedRole::MarketRate, k.to_owned()), sid.clone());
                    let deps = feed_deps_map
                        .get(&sid)
                        .cloned()
                        .unwrap_or_else(|| all_feeds.to_vec());
                    outputs.push(WatchedOutputSpec {
                        signal_id: sid,
                        store_key: k.to_owned(),
                        alias_keys: Vec::new(),
                        role: WatchedRole::MarketRate,
                        feed_deps: deps,
                        required: false,
                        max_age: None,
                    });
                }
            }
        }
    }

    // Deduplicate auxiliary bindings by alias while merging `required` / tightest `max_age`.
    let mut aux_pos_by_alias: HashMap<String, usize> = HashMap::new();
    for spec in aux_bindings {
        let sid = resolve_signal_ref(
            spec.signal_id.as_str(),
            valuation_root_id,
            &format!("aux '{}'", spec.alias),
        )?;
        if !available_ids.contains(sid.as_str()) {
            bail!(
                "configured auxiliary signal '{}' (alias '{}') not found in Monte SignalGraph",
                sid,
                spec.alias
            );
        }
        if let Some(&pos) = aux_pos_by_alias.get(&spec.alias) {
            let existing = &mut outputs[pos];
            if existing.signal_id != sid {
                bail!(
                    "conflicting auxiliary alias '{}': bound to both '{}' and '{}'",
                    spec.alias,
                    existing.signal_id,
                    sid
                );
            }
            existing.required |= spec.required;
            existing.max_age = match (existing.max_age, spec.max_age) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            continue;
        }
        canonical_owners.insert((WatchedRole::Aux, spec.alias.clone()), sid.clone());
        let deps = feed_deps_map
            .get(&sid)
            .cloned()
            .unwrap_or_else(|| all_feeds.to_vec());
        let pos = outputs.len();
        aux_pos_by_alias.insert(spec.alias.clone(), pos);
        outputs.push(WatchedOutputSpec {
            signal_id: sid,
            store_key: spec.alias.clone(),
            alias_keys: Vec::new(),
            role: WatchedRole::Aux,
            feed_deps: deps,
            required: spec.required,
            max_age: spec.max_age,
        });
    }

    // Pass 2: attach optional raw-ID convenience aliases ONLY when they do not collide with any
    // canonical destination key or earlier alias in the same role namespace.
    let mut alias_owners: HashMap<(WatchedRole, String), SignalId> = HashMap::new();
    for out in &mut outputs {
        let raw_id = out.signal_id.as_str();
        if raw_id == out.store_key {
            continue;
        }
        let key = (out.role, raw_id.to_owned());
        if canonical_owners.contains_key(&key) || alias_owners.contains_key(&key) {
            continue;
        }
        alias_owners.insert(key, out.signal_id.clone());
        out.alias_keys.push(raw_id.to_owned());
    }

    Ok(outputs)
}

pub(crate) fn load_monte_config(raw: &str) -> Result<LoadedMonteConfig> {
    let mut val: Value = serde_json::from_str(raw).context("invalid JSON in Monte config file")?;
    let obj = val
        .as_object_mut()
        .ok_or_else(|| anyhow!("Monte config JSON root must be an object"))?;

    if obj.contains_key("strategy") {
        if let Some(strat_obj) = obj.get_mut("strategy").and_then(Value::as_object_mut)
            && !strat_obj.contains_key("pnl_monitor_params")
        {
            strat_obj.insert(
                "pnl_monitor_params".to_owned(),
                Value::Object(serde_json::Map::new()),
            );
        }
        let rt: RuntimeConfig =
            serde_json::from_value(val).context("failed to parse Monte RuntimeConfig JSON")?;
        return Ok(LoadedMonteConfig {
            strategy: rt.strategy,
            source_kind: "RuntimeConfig",
            valuation_root_id: None,
            onchain_blocks: Some(rt.onchain_blocks),
            max_feed_silence_seconds: rt.max_feed_silence_seconds,
        });
    }

    if (obj.contains_key("valuation_id") || obj.contains_key("valuation_signal_id"))
        && !obj.contains_key("feeds")
    {
        let valuation_root_id = obj
            .get("valuation_id")
            .or_else(|| obj.get("valuation_signal_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(SignalId::from);
        let signals_val = obj
            .get("signals")
            .cloned()
            .ok_or_else(|| anyhow!("valuation JSON is missing `signals` array"))?;
        let signals: Vec<SignalConfig> = serde_json::from_value(signals_val)
            .context("failed to parse `signals` in valuation JSON")?;
        let feeds = synthesize_feeds_from_signals(&signals);
        let strategy: StrategyConfig = serde_json::from_value(serde_json::json!({
            "pnl_monitor_params": {},
            "feeds": feeds.iter().map(|f| Value::Object(f.params.clone())).collect::<Vec<_>>(),
            "signals": obj.get("signals").cloned().unwrap_or(Value::Array(vec![])),
        }))
        .context("failed to build StrategyConfig from valuation JSON")?;
        return Ok(LoadedMonteConfig {
            strategy,
            source_kind: "ValuationSignal",
            valuation_root_id,
            onchain_blocks: None,
            max_feed_silence_seconds: BTreeMap::new(),
        });
    }

    let valuation_root_id = obj
        .get("valuation_id")
        .or_else(|| obj.get("valuation_signal_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(SignalId::from);
    if !obj.contains_key("pnl_monitor_params") {
        obj.insert(
            "pnl_monitor_params".to_owned(),
            Value::Object(serde_json::Map::new()),
        );
    }
    let mut strategy: StrategyConfig =
        serde_json::from_value(val).context("failed to parse Monte StrategyConfig JSON")?;
    if strategy.feeds.is_empty() && !strategy.signals.is_empty() {
        strategy.feeds = synthesize_feeds_from_signals(&strategy.signals);
    }
    Ok(LoadedMonteConfig {
        strategy,
        source_kind: "StrategyConfig",
        valuation_root_id,
        onchain_blocks: None,
        max_feed_silence_seconds: BTreeMap::new(),
    })
}

fn synthesize_feeds_from_signals(signals: &[SignalConfig]) -> Vec<FeedConfig> {
    let mut seen = BTreeSet::new();
    let mut feeds = Vec::new();
    for sig in signals {
        if let Some(inst) = sig.params.get("instrument").and_then(|v| v.as_str())
            && !inst.trim().is_empty()
            && seen.insert(inst.to_owned())
        {
            let mut params = serde_json::Map::new();
            params.insert("instrument".to_owned(), Value::String(inst.to_owned()));
            feeds.push(FeedConfig { params });
        }
    }
    feeds
}

fn extract_feed_instruments(strategy_cfg: &StrategyConfig) -> Vec<InstrumentId> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for feed in &strategy_cfg.feeds {
        if let Some(inst_str) = feed.params.get("instrument").and_then(|v| v.as_str()) {
            let inst = InstrumentId::from(inst_str);
            if seen.insert(inst.clone()) {
                out.push(inst);
            }
        }
    }
    out
}

fn compute_signal_feed_dependencies(
    signals: &[SignalConfig],
    feed_instruments: &[InstrumentId],
    signal_graph: &SignalGraph,
    registry: &SignalRegistry,
) -> HashMap<SignalId, Vec<InstrumentId>> {
    let feed_set: HashSet<&str> = feed_instruments.iter().map(|i| i.as_str()).collect();
    let sig_set: HashSet<&str> = signals
        .iter()
        .filter_map(|s| s.id.as_ref().map(|id| id.as_str()))
        .collect();
    let cfg_by_id: HashMap<SignalId, &SignalConfig> = signals
        .iter()
        .filter_map(|s| s.id.clone().map(|id| (id, s)))
        .collect();

    let mut direct_feeds: HashMap<SignalId, BTreeSet<InstrumentId>> = HashMap::new();
    let mut direct_sigs: HashMap<SignalId, BTreeSet<SignalId>> = HashMap::new();
    let mut sig_types: HashMap<SignalId, String> = HashMap::new();
    let mut fallback_all_feeds: HashSet<SignalId> = HashSet::new();

    for inst in feed_instruments {
        let subs = signal_graph.feed_subscriptions(inst);
        for sig_id in subs
            .book_update_subscribers()
            .iter()
            .chain(subs.trade_update_subscribers().iter())
        {
            direct_feeds
                .entry(sig_id.clone())
                .or_default()
                .insert(inst.clone());
        }
    }

    for sig in signals {
        let Some(id) = sig.id.clone() else { continue };
        if let Some(st) = sig.signal_type.as_deref() {
            sig_types.insert(id.clone(), st.to_owned());
        }
        let mut feeds = direct_feeds.remove(&id).unwrap_or_default();
        let mut deps = Vec::new();
        collect_json_refs(
            &Value::Object(sig.params.clone()),
            &feed_set,
            &sig_set,
            &id,
            &mut feeds,
            &mut deps,
        );
        direct_feeds.insert(id.clone(), feeds);
        direct_sigs.entry(id).or_default().extend(deps);
    }

    let builtin_types: HashSet<String> = SignalRegistry::with_builtins()
        .signal_types()
        .map(str::to_owned)
        .collect();
    for sig in signals {
        let Some(id) = sig.id.clone() else { continue };
        let is_custom = sig
            .signal_type
            .as_deref()
            .is_none_or(|st| !builtin_types.contains(st));
        if !is_custom {
            continue;
        }
        let mut included: BTreeSet<SignalId> = BTreeSet::new();
        let mut seed_stack = vec![id.clone()];
        while let Some(cur) = seed_stack.pop() {
            if !included.insert(cur.clone()) {
                continue;
            }
            if let Some(ds) = direct_sigs.get(&cur) {
                for d in ds {
                    if cfg_by_id.contains_key(d) && !included.contains(d) {
                        seed_stack.push(d.clone());
                    }
                }
            }
        }
        let max_iters = signals.len().saturating_add(1);
        let mut resolved_cleanly = false;
        for _ in 0..max_iters {
            let subset: Vec<SignalConfig> = included
                .iter()
                .filter_map(|sid| cfg_by_id.get(sid).map(|c| (*c).clone()))
                .collect();
            match SignalGraph::from_configs(&subset, registry) {
                Ok(_) => {
                    resolved_cleanly = true;
                    break;
                }
                Err(BuildError::UnknownDependency { signal, dependency }) => {
                    direct_sigs
                        .entry(signal)
                        .or_default()
                        .insert(dependency.clone());
                    if !cfg_by_id.contains_key(&dependency) || !included.insert(dependency) {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        if !resolved_cleanly {
            fallback_all_feeds.insert(id);
        }
    }

    let mut resolved = HashMap::new();
    for sig in signals {
        let Some(id) = sig.id.clone() else { continue };
        let mut visited_sigs: HashSet<SignalId> = HashSet::new();
        let mut stack = vec![id.clone()];
        let mut feeds: BTreeSet<InstrumentId> = BTreeSet::new();
        let mut force_all = false;
        while let Some(cur) = stack.pop() {
            if !visited_sigs.insert(cur.clone()) {
                continue;
            }
            if fallback_all_feeds.contains(&cur) {
                force_all = true;
                break;
            }
            if let Some(f) = direct_feeds.get(&cur) {
                feeds.extend(f.iter().cloned());
            }
            if let Some(ds) = direct_sigs.get(&cur) {
                for dep in ds {
                    if !visited_sigs.contains(dep) {
                        stack.push(dep.clone());
                    }
                }
            }
        }
        let all_leaves_feedless = !visited_sigs.is_empty()
            && visited_sigs.iter().all(|s| {
                let has_sig_deps = direct_sigs.get(s).is_some_and(|d| !d.is_empty());
                if has_sig_deps {
                    sig_types
                        .get(s)
                        .is_some_and(|t| builtin_types.contains(t.as_str()))
                } else {
                    sig_types.get(s).is_some_and(|t| {
                        t.eq_ignore_ascii_case("Constant") || t.eq_ignore_ascii_case("Invalid")
                    })
                }
            });
        let final_feeds = if force_all || (feeds.is_empty() && !all_leaves_feedless) {
            feed_instruments.to_vec()
        } else {
            feeds.into_iter().collect()
        };
        resolved.insert(id, final_feeds);
    }
    resolved
}

fn collect_json_refs(
    val: &Value,
    feed_set: &HashSet<&str>,
    sig_set: &HashSet<&str>,
    self_id: &SignalId,
    out_feeds: &mut BTreeSet<InstrumentId>,
    out_sigs: &mut Vec<SignalId>,
) {
    match val {
        Value::String(s) => {
            if feed_set.contains(s.as_str()) {
                out_feeds.insert(InstrumentId::from(s.as_str()));
            }
            if sig_set.contains(s.as_str()) && s.as_str() != self_id.as_str() {
                out_sigs.push(SignalId::from(s.as_str()));
            }
            for token in
                s.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-'))
            {
                if token.is_empty() || token == s {
                    continue;
                }
                if feed_set.contains(token) {
                    out_feeds.insert(InstrumentId::from(token));
                }
                if sig_set.contains(token) && token != self_id.as_str() {
                    out_sigs.push(SignalId::from(token));
                }
            }
        }
        Value::Array(arr) => {
            for item in arr {
                collect_json_refs(item, feed_set, sig_set, self_id, out_feeds, out_sigs);
            }
        }
        Value::Object(map) => {
            for (k, v) in map {
                if feed_set.contains(k.as_str()) {
                    out_feeds.insert(InstrumentId::from(k.as_str()));
                }
                if sig_set.contains(k.as_str()) && k.as_str() != self_id.as_str() {
                    out_sigs.push(SignalId::from(k.as_str()));
                }
                collect_json_refs(v, feed_set, sig_set, self_id, out_feeds, out_sigs);
            }
        }
        _ => {}
    }
}
