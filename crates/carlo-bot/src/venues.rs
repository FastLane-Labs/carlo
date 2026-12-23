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
    batch_size: usize,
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
            batch_size: 1,
        }
    }

    /// Configures the maximum number of `eth_call`s packed into a single JSON-RPC 2.0 HTTP batch
    /// per polled pool (`1` = direct individual calls; values `< 1` clamp to `1`).
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }

    #[inline]
    pub fn batch_size(&self) -> usize {
        self.batch_size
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

    /// Executes all `requests` concurrently pinned strictly to EIP-1898 `block_hash` when non-zero
    /// (falling back to `fallback_block_tag` only when `block_hash == [0; 32]`), preventing fork
    /// ambiguity when a numeric height maps to a different block on the RPC node.
    ///
    /// Within each pool, calls are split into ordered chunks of at most `batch_size`: single-call
    /// chunks (including `batch_size == 1` and single-call tails) use direct `eth_call`s, while
    /// multi-call chunks use JSON-RPC 2.0 batching via [`RpcClient::eth_call_batch_at_block_hash`].
    /// Any transport, decoding, missing-ID, or RPC failure discards that pool's partial batch while
    /// other pools proceed independently.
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
        let batch_size = self.batch_size.max(1);
        let mut join_set = JoinSet::new();
        for req in requests {
            let rpc_c = rpc.clone();
            let tag_str = fallback_block_tag.to_owned();
            let sem_c = Arc::clone(&sem);
            join_set.spawn(async move {
                let _permit = sem_c.acquire_owned().await.ok()?;
                let mut responses = Vec::with_capacity(req.calls.len());
                for chunk in req.calls.chunks(batch_size) {
                    if chunk.len() == 1 {
                        let call = &chunk[0];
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
                    } else {
                        let call_refs: Vec<([u8; 20], &[u8])> = chunk
                            .iter()
                            .map(|c| (c.to, c.calldata.as_slice()))
                            .collect();
                        let batch_res = match rpc_c
                            .eth_call_batch_at_block_hash(&call_refs, block_hash, &tag_str)
                            .await
                        {
                            Ok(items) => items,
                            Err(err) => {
                                warn!(
                                    pool = ?req.pool_key,
                                    batch_len = chunk.len(),
                                    error = %err,
                                    "venue eth_call batch poll failed"
                                );
                                return None;
                            }
                        };
                        if batch_res.len() != chunk.len() {
                            warn!(
                                pool = ?req.pool_key,
                                expected = chunk.len(),
                                actual = batch_res.len(),
                                "venue eth_call batch returned mismatched response count"
                            );
                            return None;
                        }
                        for (call, item_res) in chunk.iter().zip(batch_res) {
                            match item_res {
                                Ok(bytes) => responses.push((call.tag, bytes)),
                                Err(err) => {
                                    warn!(
                                        pool = ?req.pool_key,
                                        call_tag = call.tag,
                                        error = %err,
                                        "venue eth_call batch item failed"
                                    );
                                    return None;
                                }
                            }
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
