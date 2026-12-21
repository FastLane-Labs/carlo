//! `carlo-inprocess`: runs Monte's built-in signals inline on Carlo Core's pinned OS thread.
//!
//! Downstream crates with custom Rust Monte `Signal` types, custom strategies, or direct CEX feeds
//! should call [`carlo_inprocess::InProcessApp`] from their own binary instead of forking this one.

fn main() -> anyhow::Result<()> {
    carlo_inprocess::run_cli()
}
