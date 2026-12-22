//! Async RPC polling adapter and re-exports for [`carlo_venues`].
//!
//! Bridges Carlo's gated [`crate::rpc::RpcClient`] to [`carlo_venues::VenueStore`], enabling any
//! pool registered with [`carlo_venues::UpdateMode::RpcPoll`] or [`carlo_venues::UpdateMode::Hybrid`]
//! (or any pool requesting recovery via `VenueDeltaOutcome::NeedsRpcRefresh`) to execute its
//! declarative [`carlo_venues::RpcCallSpec`]s cleanly at a pinned block tag.

pub use carlo_venues::*;

use crate::rpc::RpcClient;
use std::sync::Arc;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tracing::warn;

/// Result of polling one pool's declared `eth_call` specifications.
#[derive(Clone, Debug)]
pub struct VenuePollOutput {
    pub pool_key: PoolKey,
    pub responses: Vec<(u32, Vec<u8>)>,
}

/// Bounded concurrent `eth_call` poller for [`PoolPollRequest`] batches.
pub struct VenueRpcPoller {
    max_concurrency: usize,
}

impl Default for VenueRpcPoller {
    fn default() -> Self {
        Self::new(8)
    }
}

impl VenueRpcPoller {
    pub fn new(max_concurrency: usize) -> Self {
        Self {
            max_concurrency: max_concurrency.max(1),
        }
    }

    /// Executes all `requests` concurrently (bounded by `max_concurrency` and Carlo's `RpcClient`
    /// read/quiet-window gates) pinned to `block_tag`, returning every pool whose calls succeeded.
    pub async fn poll_batch(
        &self,
        rpc: &RpcClient,
        block_tag: &str,
        requests: Vec<PoolPollRequest>,
    ) -> Vec<VenuePollOutput> {
        self.poll_batch_at_hash(rpc, [0u8; 32], block_tag, requests)
            .await
    }

    /// Executes all `requests` concurrently pinned to EIP-1898 `block_hash` when non-zero (falling
    /// back to `fallback_block_tag` only if the endpoint does not support EIP-1898), preventing
    /// fork ambiguity when a numeric height maps to a different block on the RPC node.
    pub async fn poll_batch_at_hash(
        &self,
        rpc: &RpcClient,
        block_hash: [u8; 32],
        fallback_block_tag: &str,
        requests: Vec<PoolPollRequest>,
    ) -> Vec<VenuePollOutput> {
        if requests.is_empty() {
            return Vec::new();
        }
        let sem = Arc::new(Semaphore::new(self.max_concurrency));
        let mut join_set = JoinSet::new();
        for req in requests {
            let rpc_c = rpc.clone();
            let tag_str = fallback_block_tag.to_owned();
            let sem_c = Arc::clone(&sem);
            join_set.spawn(async move {
                let _permit = sem_c.acquire_owned().await.ok()?;
                let mut responses = Vec::with_capacity(req.calls.len());
                for call in req.calls {
                    match rpc_c
                        .eth_call_at_block_hash(call.to, &call.calldata, block_hash, &tag_str)
                        .await
                    {
                        Ok(bytes) => responses.push((call.tag, bytes)),
                        Err(err) => {
                            warn!(
                                pool = ?req.pool_key,
                                call_tag = call.tag,
                                error = %err,
                                "venue eth_call poll failed"
                            );
                            return None;
                        }
                    }
                }
                Some(VenuePollOutput {
                    pool_key: req.pool_key,
                    responses,
                })
            });
        }

        let mut out = Vec::new();
        while let Some(joined) = join_set.join_next().await {
            if let Ok(Some(item)) = joined {
                out.push(item);
            }
        }
        out
    }
}
