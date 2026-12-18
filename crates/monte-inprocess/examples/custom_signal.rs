//! Zero-fork example: run the in-process Maker + Moose Taker with your own Monte signal type.
//!
//! `monte-prop-amm-inprocess` builds its `SignalGraph` from Monte's built-in signals. A downstream
//! crate that has written its own Rust signals registers them on top of the built-ins and hands
//! the registry to [`monte_prop_amm_inprocess::run_cli_with_extension`]. Everything else (CLI
//! flags, feed-validity rules, `--doctor`, shadow modes) is unchanged.
//!
//! Same flags as the stock binary, zero keys / zero onchain transactions:
//! ```bash
//! cargo run -p monte-prop-amm-inprocess --example custom_signal -- \
//!   --config config/quickstart.toml --shadow-mode local
//! ```
//!
//! With this binary a Monte JSON file may use the extra signal type, for example:
//! ```json
//! { "id": "usd_per_mon_inverse", "type": "Reciprocal", "input_signal": "mon_fair_usd" }
//! ```

use anyhow::Result;
use monte_config::SignalConfig;
use monte_core::SignalId;
use monte_signals::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalRegistry, SignalUpdate,
    SignalValue, required_id, required_signal_id_param,
};
use prop_amm_bot::BotModules;

/// `Reciprocal`: `1 / input_signal`, invalid while the input is invalid or not positive.
struct Reciprocal {
    id: SignalId,
    input: Dependency,
    dependencies: Vec<SignalId>,
    value: SignalValue,
    is_valid: bool,
}

impl Reciprocal {
    fn recompute(&mut self, ctx: &SignalContext) -> SignalUpdate {
        let next = ctx.valid_finite_number(&self.input).filter(|v| *v > 0.0).map(|v| 1.0 / v);
        self.set_number_and_validity(next)
    }
}

impl MutableSignalState for Reciprocal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

impl Signal for Reciprocal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        self.input.resolve(ctx);
    }

    fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.recompute(ctx)
    }

    fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.recompute(ctx)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

fn build_reciprocal(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
    let id = required_id(config)?;
    let input = required_signal_id_param(config, "input_signal")?;
    Ok(Box::new(Reciprocal {
        id,
        dependencies: vec![input.clone()],
        input: Dependency::new(input),
        value: SignalValue::Number(0.0),
        is_valid: false,
    }))
}

/// Monte's built-in signals plus this crate's own.
fn signal_registry() -> SignalRegistry {
    let mut registry = SignalRegistry::with_builtins();
    registry.register("Reciprocal", build_reciprocal);
    registry
}

fn main() -> Result<()> {
    monte_prop_amm_inprocess::run_cli_with_extension(
        std::env::args_os(),
        signal_registry(),
        // Every upstream default. To override modules, pass a closure instead:
        // `|cfg, shadow_mode| Ok(BotModules::defaults(cfg, shadow_mode)?.with_timing_module(..))`
        // (see `crates/prop-amm-bot/examples/custom_modules.rs`).
        BotModules::defaults,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_signals::SignalGraph;

    fn configs() -> Vec<SignalConfig> {
        serde_json::from_value(serde_json::json!([
            { "id": "mid", "type": "Midpoint", "instrument": "COINBASE.MONUSD" },
            { "id": "inverse", "type": "Reciprocal", "input_signal": "mid" }
        ]))
        .expect("signal configs parse")
    }

    #[test]
    fn extension_registry_builds_a_graph_the_builtins_reject() {
        assert!(SignalGraph::from_configs(&configs(), &SignalRegistry::with_builtins()).is_err());
        let graph = SignalGraph::from_configs(&configs(), &signal_registry()).expect("graph builds");
        assert!(!graph.is_valid(&SignalId::from("inverse")));
    }
}
