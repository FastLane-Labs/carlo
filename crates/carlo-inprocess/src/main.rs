//! `carlo-inprocess`: Monte's built-in signals and the default `BotModules`.
//!
//! To run with your own signals or modules, call
//! [`carlo_inprocess::run_cli_with_extension`] from your own binary instead.

fn main() -> anyhow::Result<()> {
    carlo_inprocess::run_cli()
}
