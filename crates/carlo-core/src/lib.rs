//! Core low-level primitives for Carlo (`carlo-core`).
//!
//! Includes the Wire v9 / Page 0 encoder and decoder (`wire`, `snapshot`), fork-safe
//! `ProposalTree` DAG (`proposal_tree`), EIP-1559 signer (`signer`), rotating updater `SenderPool`
//! (`sender_pool`), automatic gas scaling (`gas_scaler`), Maker cadence & execution math
//! (`cadence`, `execution`, `taker`), lending/refill planners (`lending`, `refill`), and TOML
//! configuration validation (`config`).

pub mod cadence;
pub mod chain_feed;
pub mod compute;
pub mod config;
pub mod execution;
pub mod gas_scaler;
pub mod lending;
pub mod proposal_tree;
pub mod refill;
pub mod sender_pool;
pub mod signer;
pub mod snapshot;
pub mod taker;
pub mod wire;
pub mod xstock;
