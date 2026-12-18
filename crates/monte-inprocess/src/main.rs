//! `monte-prop-amm-inprocess`: Monte's built-in signals and the default `BotModules`.
//!
//! To run with your own signals or modules, call
//! [`monte_prop_amm_inprocess::run_cli_with_extension`] from your own binary instead.

fn main() -> anyhow::Result<()> {
    monte_prop_amm_inprocess::run_cli()
}
