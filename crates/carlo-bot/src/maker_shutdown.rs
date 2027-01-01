//! Confirmed on-chain Maker shutdown lifecycle for `PropAMM`.
//!
//! Prevents stale quotes from remaining tradable on `PropAMM` while a publisher shuts down or
//! restarts after an unclean exit:
//! 1. Halts new price/trading publications in `EngineCore` (`Event::BeginMakerShutdown`) and
//!    records the highest Lane-1 `price_sequence` ever issued by this process.
//! 2. Submits direct EIP-1559 `pushPrices(bytes)` transactions with `enabled = false`, `sides = 0`,
//!    and a sequence advancing past every previously issued sequence (invalidating any older
//!    in-flight/mempool `pushPrices` or `executeTakerWithPrices` via `sequenceAdvances`), without
//!    touching admin `paused` state and without depending on live offchain valuation feeds.
//! 3. Verifies on-chain confirmation via block-hash-pinned `SLOT_CONTROL` reads at **both**
//!    `latest` and `finalized` (requiring `finalized >= confirm_from`, `finalized <= latest`, and
//!    matching hashes at equal height) before allowing the runtime to exit.

use crate::protocol::{SignedTxEnvelope, TxSubmitOutcome};
use crate::rpc::RpcClient;
use crate::runtime::TxTransport;
use anyhow::{Context, Result, bail};
use carlo_core::config::{BotConfig, GasConfig};
use carlo_core::execution::{TxKind, compute_fee_cap, compute_priority_fee};
use carlo_core::gas_scaler::GasScaler;
use carlo_core::signer::{AccessListEntry, Eip1559Tx, LocalSigner};
use carlo_core::wire::{
    MakerControlState, SLOT_METADATA, SLOT_PRICE, encode_single_bytes_call,
    is_maker_disabled_through, next_disable_price_sequence, pack_disable_prices_payload,
    price_push_access_list_keys,
};
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, watch};
use tracing::{info, warn};

/// Default polling interval while waiting for onchain disable inclusion and finalization.
pub const DEFAULT_SHUTDOWN_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Paired, block-hash-verified `finalized` and `latest` `PropAMM` Maker control readings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MakerShutdownStatus {
    pub latest_block: u64,
    pub latest_hash: [u8; 32],
    pub latest: MakerControlState,
    pub finalized_block: u64,
    pub finalized_hash: [u8; 32],
    pub finalized: MakerControlState,
}

impl MakerShutdownStatus {
    /// Returns `true` when BOTH `finalized` and `latest` confirm `enabled == false` (and, if
    /// `accept_admin_paused` is `true`, also accepts both showing `paused == true`).
    #[inline]
    pub fn is_confirmed_off(&self, accept_admin_paused: bool) -> bool {
        let disabled_both = !self.latest.enabled && !self.finalized.enabled;
        let paused_both = accept_admin_paused && self.latest.paused && self.finalized.paused;
        disabled_both || paused_both
    }
}

/// Summary returned once onchain Maker disable is confirmed in both `latest` and `finalized`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConfirmedMakerDisable {
    pub finalized_block: u64,
    pub latest_block: u64,
    pub sequence: u16,
    pub paused: bool,
    pub submitted_txs: u64,
}

/// Configuration driving [`MakerShutdownController`].
#[derive(Clone, Debug)]
pub struct MakerShutdownConfig {
    pub chain_id: u64,
    pub prop_amm: [u8; 20],
    pub gas: GasConfig,
    pub replacement_bump_pct: u64,
    pub validity_blocks: u32,
    pub fastlane_gas_overhead: u64,
    /// Optional confirmation deadline (`None` = wait until finalized confirmation across transient
    /// RPC gaps and reorgs).
    pub timeout: Option<Duration>,
    pub poll_interval: Duration,
}

impl MakerShutdownConfig {
    pub fn from_bot_config(cfg: &BotConfig, prop_amm: [u8; 20]) -> Self {
        let timeout = (cfg.runtime.shutdown_disable_timeout_secs > 0)
            .then(|| Duration::from_secs(cfg.runtime.shutdown_disable_timeout_secs));
        Self {
            chain_id: cfg.chain.chain_id,
            prop_amm,
            gas: cfg.gas.clone(),
            replacement_bump_pct: cfg.senders.replacement_bump_pct,
            validity_blocks: cfg.cadence.max_price_tx_age_blocks,
            fastlane_gas_overhead: cfg.cadence.fastlane.gas_overhead,
            timeout,
            poll_interval: DEFAULT_SHUTDOWN_POLL_INTERVAL,
        }
    }
}

/// Reads and cross-checks verified `PropAMM` `CONTROL` state at both `latest` and `finalized`.
pub async fn inspect_maker_control_pair(
    rpc: &RpcClient,
    prop_amm: [u8; 20],
) -> Result<MakerShutdownStatus> {
    let ((latest_head, latest), (final_head, finalized)) = tokio::try_join!(
        async {
            rpc.read_verified_maker_control_at(prop_amm, "latest")
                .await
                .context("failed reading verified latest PropAMM CONTROL word")
        },
        async {
            rpc.read_verified_maker_control_at(prop_amm, "finalized")
                .await
                .context("failed reading verified finalized PropAMM CONTROL word")
        },
    )?;
    if final_head.block_number > latest_head.block_number {
        bail!(
            "inconsistent RPC view: finalized block {} > latest block {}",
            final_head.block_number,
            latest_head.block_number
        );
    }
    if final_head.block_number == latest_head.block_number
        && final_head.block_hash != latest_head.block_hash
    {
        bail!(
            "fork mismatch at block {}: finalized hash != latest hash",
            final_head.block_number
        );
    }
    Ok(MakerShutdownStatus {
        latest_block: latest_head.block_number,
        latest_hash: latest_head.block_hash,
        latest,
        finalized_block: final_head.block_number,
        finalized_hash: final_head.block_hash,
        finalized,
    })
}

/// Coordinates confirmed on-chain Maker disable (`pushPrices(enabled=false, sides=0)`) during
/// startup recovery, operator two-phase prepare-shutdown (`SIGUSR1`), and graceful runtime exit.
#[derive(Clone)]
pub struct MakerShutdownController {
    rpc: RpcClient,
    transport: Arc<dyn TxTransport>,
    signers: Arc<Vec<LocalSigner>>,
    cfg: MakerShutdownConfig,
    serialize: Arc<Mutex<()>>,
}

#[derive(Default)]
struct DisableProgress {
    attempted_head: Option<[u8; 32]>,
    confirm_from: u64,
    next_signer_idx: usize,
    last_fee_by_signer_nonce: HashMap<([u8; 20], u64), (u128, u128)>,
    submitted_txs: u64,
}

impl MakerShutdownController {
    pub fn new(
        rpc: RpcClient,
        transport: Arc<dyn TxTransport>,
        signers: Vec<LocalSigner>,
        cfg: MakerShutdownConfig,
    ) -> Self {
        Self {
            rpc,
            transport,
            signers: Arc::new(signers),
            cfg,
            serialize: Arc::new(Mutex::new(())),
        }
    }

    /// Disables Maker quoting past `issued_through` and waits until **both** `latest` and
    /// `finalized` RPC reads confirm `enabled == false` (and `sequence` at or beyond
    /// `issued_through` at height `>= confirm_from`).
    ///
    /// Serializes concurrent `prepare` and `shutdown` invocations so only one disable loop runs at
    /// a time, never clears an existing admin `paused` bit, and never substitutes a send receipt
    /// or timer for finalized on-chain confirmation.
    pub async fn confirm_disabled(
        &self,
        phase: &str,
        issued_through: u16,
    ) -> Result<ConfirmedMakerDisable> {
        let wait = self.confirm_loop(phase, issued_through);
        if let Some(duration) = self.cfg.timeout {
            tokio::time::timeout(duration, wait).await.map_err(|_| {
                anyhow::anyhow!(
                    "timed out after {duration:?} waiting for finalized PropAMM maker disable (phase={phase}, issued_through={issued_through})"
                )
            })?
        } else {
            wait.await
        }
    }

    /// A second explicit stop cancels the wait, never certifies the pool as disabled.
    /// Dropping the sender alone is not a request to abandon verification.
    pub async fn confirm_disabled_until_cancelled(
        &self,
        phase: &str,
        issued_through: u16,
        mut cancel: watch::Receiver<bool>,
    ) -> Result<ConfirmedMakerDisable> {
        tokio::select! {
            result = self.confirm_disabled(phase, issued_through) => result,
            _ = async {
                if cancel.wait_for(|force| *force).await.is_err() {
                    std::future::pending::<()>().await;
                }
            } => bail!("maker disable cancelled before finalized confirmation (phase={phase}, issued_through={issued_through})"),
        }
    }
    async fn confirm_loop(
        &self,
        phase: &str,
        issued_through: u16,
    ) -> Result<ConfirmedMakerDisable> {
        let _guard = self.serialize.lock().await;
        let mut progress = DisableProgress::default();
        let mut rejected_updaters = 0;
        let mut next_report = Instant::now() + Duration::from_secs(5);
        let poll_interval = self.cfg.poll_interval.max(Duration::from_millis(10));

        info!(
            phase,
            issued_through,
            prop_amm = %carlo_core::wire::format_address(&self.cfg.prop_amm),
            "confirming PropAMM maker disable on chain"
        );

        loop {
            let before = progress.next_signer_idx;
            match self
                .check_or_submit_once(phase, &mut progress, issued_through)
                .await
            {
                // Only a rejection after selecting an updater consumes its turn.
                // Rotate immediately, even at the same head.
                Err(err) if progress.next_signer_idx != before && updater_rejected(&err) => {
                    rejected_updaters += 1;
                    if rejected_updaters == self.signers.len() {
                        return Err(err.context(format!(
                            "maker disable unconfirmed during {phase}, all updaters rejected"
                        )));
                    }
                    continue;
                }
                Ok(Some(confirmed)) => {
                    info!(
                        phase,
                        finalized_block = confirmed.finalized_block,
                        latest_block = confirmed.latest_block,
                        sequence = confirmed.sequence,
                        paused = confirmed.paused,
                        issued_through,
                        submitted_txs = confirmed.submitted_txs,
                        "PropAMM maker confirmed disabled on chain"
                    );
                    return Ok(confirmed);
                }
                Ok(None) => {
                    if Instant::now() >= next_report {
                        warn!(
                            phase,
                            issued_through,
                            confirm_from = progress.confirm_from,
                            submitted_txs = progress.submitted_txs,
                            "waiting for finalized PropAMM maker disable"
                        );
                        next_report = Instant::now() + Duration::from_secs(5);
                    }
                }
                Err(err) => {
                    if terminal_disable_error(&err) {
                        return Err(
                            err.context(format!("maker disable unconfirmed during {phase}"))
                        );
                    }
                    if Instant::now() >= next_report {
                        warn!(
                            phase,
                            issued_through,
                            confirm_from = progress.confirm_from,
                            submitted_txs = progress.submitted_txs,
                            error = %err,
                            "retrying finalized PropAMM maker disable check"
                        );
                        next_report = Instant::now() + Duration::from_secs(5);
                    }
                }
            }
            rejected_updaters = 0;
            tokio::time::sleep(poll_interval).await;
        }
    }

    async fn check_or_submit_once(
        &self,
        phase: &str,
        progress: &mut DisableProgress,
        issued_through: u16,
    ) -> Result<Option<ConfirmedMakerDisable>> {
        let (head, live) = self
            .rpc
            .read_verified_maker_control_at(self.cfg.prop_amm, "latest")
            .await?;
        let height = head.block_number;

        if progress.confirm_from == 0 && issued_through != 0 {
            // Never accept an earlier finalized disabled epoch while an active publication from
            // this process could still land or reorganize.
            progress.confirm_from = height;
        }

        // An unpopulated pool (0 tokens) cannot quote or accept pushPrices; confirm finalized too.
        let latest_off = if live.token_count == 0 {
            !live.enabled
        } else {
            is_maker_disabled_through(&live, issued_through)
        };

        if !latest_off {
            progress.confirm_from = progress.confirm_from.max(height.saturating_add(1));
            if progress.attempted_head == Some(head.block_hash) {
                return Ok(None);
            }
            if self.signers.is_empty() {
                return Err(anyhow::Error::new(PermanentDisableError(
                    "no updater signers configured",
                )));
            }

            let signer = &self.signers[progress.next_signer_idx % self.signers.len()];
            let sender = signer.address();
            let ((reg_gen, fallback_prices), nonce) = tokio::try_join!(
                self.read_metadata_and_prices_at_hash(head.block_hash, live.token_count),
                self.rpc.get_nonce(sender, "latest"),
            )?;
            let disable_seq = next_disable_price_sequence(live.price_sequence, issued_through);
            let valid_until_block = height
                .saturating_add(u64::from(self.cfg.validity_blocks))
                .min(u64::from(u32::MAX)) as u32;
            let packed = pack_disable_prices_payload(
                disable_seq,
                reg_gen,
                valid_until_block,
                live.token_count,
                &fallback_prices,
            )
            .context(PermanentDisableError("cannot encode maker disable"))?;
            let calldata = encode_single_bytes_call("pushPrices(bytes)", &packed);
            progress.next_signer_idx = progress.next_signer_idx.wrapping_add(1);

            let mut tip_wei = compute_priority_fee(
                head.base_fee_wei,
                self.cfg.gas.priority_fee_pct_of_base_fee,
                self.cfg.gas.min_priority_fee_gwei,
            );
            let mut max_fee_wei = compute_fee_cap(
                head.base_fee_wei,
                self.cfg.gas.base_fee_headroom_blocks,
                tip_wei,
            );
            let bump_pct = self.cfg.replacement_bump_pct;
            if let Some(&(prev_max, prev_tip)) =
                progress.last_fee_by_signer_nonce.get(&(sender, nonce))
            {
                let bumped_tip = bump_wei(prev_tip, bump_pct);
                let bumped_max = bump_wei(prev_max, bump_pct);
                tip_wei = tip_wei.max(bumped_tip);
                max_fee_wei = max_fee_wei.max(bumped_max).max(tip_wei);
            }

            let scaled = GasScaler::new(
                self.cfg.gas.auto_gas_headroom_pct,
                self.cfg.fastlane_gas_overhead,
            )
            .compute(reg_gen, live.token_count, live.category_count.max(1));
            let access_list = if self.cfg.gas.use_access_list {
                vec![AccessListEntry {
                    address: self.cfg.prop_amm,
                    storage_keys: price_push_access_list_keys(live.token_count),
                }]
            } else {
                Vec::new()
            };
            let tx = Eip1559Tx {
                chain_id: self.cfg.chain_id,
                nonce,
                max_priority_fee_per_gas: tip_wei,
                max_fee_per_gas: max_fee_wei,
                gas_limit: if self.cfg.gas.use_access_list {
                    scaled.price_push_access_list
                } else {
                    scaled.price_push_direct
                },
                to: self.cfg.prop_amm,
                value: 0,
                data: calldata,
                access_list,
            };
            let signed = signer
                .sign_eip1559(&tx)
                .context(PermanentDisableError("cannot sign maker disable"))?;
            let env = SignedTxEnvelope {
                dispatch_id: 0,
                client_tag: 0,
                kind: TxKind::MakerPrices,
                label: Cow::Borrowed("maker-shutdown-disable"),
                sender,
                nonce,
                tx_hash: signed.tx_hash,
                raw_tx: signed.raw_tx,
                target_block: height.saturating_add(1),
                effective_fee_cap: max_fee_wei,
                effective_tip_cap: tip_wei,
                is_fastlane: false,
            };
            let outcome =
                crate::runtime::broadcaster::send_signed_envelope(self.transport.as_ref(), &env)
                    .await;
            match outcome {
                TxSubmitOutcome::Accepted | TxSubmitOutcome::AlreadyKnown { .. } => {}
                TxSubmitOutcome::DeliveryUnknown { reason } => {
                    warn!(
                        phase,
                        tx_hash = %format!("0x{}", hex::encode(signed.tx_hash)),
                        sender = %carlo_core::wire::format_address(&sender),
                        nonce,
                        reason = %reason,
                        "PropAMM maker disable delivery uncertain; recording fee floor and waiting for finalized confirmation"
                    );
                }
                TxSubmitOutcome::NotSent { reason } | TxSubmitOutcome::Rejected { reason } => {
                    bail!("{reason}");
                }
            }
            progress.attempted_head = Some(head.block_hash);
            progress
                .last_fee_by_signer_nonce
                .insert((sender, nonce), (max_fee_wei, tip_wei));
            progress.submitted_txs = progress.submitted_txs.saturating_add(1);
            info!(
                phase,
                tx_hash = %format!("0x{}", hex::encode(signed.tx_hash)),
                sender = %carlo_core::wire::format_address(&sender),
                nonce,
                sequence = disable_seq,
                current_sequence = live.price_sequence,
                issued_through,
                head_block = height,
                "submitted PropAMM maker disable pushPrices(enabled=false, sides=0)"
            );
            return Ok(None);
        }

        let (final_head, final_ctrl) = self
            .rpc
            .read_verified_maker_control_at(self.cfg.prop_amm, "finalized")
            .await?;
        let final_off = if final_ctrl.token_count == 0 {
            !final_ctrl.enabled
        } else {
            is_maker_disabled_through(&final_ctrl, issued_through)
        };
        if final_head.block_number < progress.confirm_from
            || final_head.block_number > height
            || !final_off
        {
            return Ok(None);
        }
        if final_head.block_number == height && final_head.block_hash != head.block_hash {
            bail!("PropAMM control fork mismatch at equal height {height}");
        }
        Ok(Some(ConfirmedMakerDisable {
            finalized_block: final_head.block_number,
            latest_block: height,
            sequence: final_ctrl.price_sequence,
            paused: final_ctrl.paused,
            submitted_txs: progress.submitted_txs,
        }))
    }

    async fn read_metadata_and_prices_at_hash(
        &self,
        block_hash: [u8; 32],
        token_count: usize,
    ) -> Result<(u32, Vec<u64>)> {
        let price_words = token_count.div_ceil(4);
        let mut slots = Vec::with_capacity(1 + price_words);
        slots.push(SLOT_METADATA);
        for w in 0..price_words {
            slots.push(SLOT_PRICE + (w as u16));
        }
        let words = self
            .rpc
            .get_storage_words_at_block_hash(self.cfg.prop_amm, &slots, block_hash)
            .await?;
        if words.len() != slots.len() {
            bail!(
                "incomplete storage batch reading PropAMM metadata/prices: got {}/{}",
                words.len(),
                slots.len()
            );
        }
        let reg_gen = words[0].get_u64(24, 32) as u32;
        let mut prices = Vec::with_capacity(token_count);
        for i in 0..token_count {
            let word = words[1 + i / 4];
            prices.push(word.get_u64((i % 4) * 64, 64));
        }
        Ok((reg_gen, prices))
    }
}

#[derive(Debug)]
struct PermanentDisableError(&'static str);
impl std::fmt::Display for PermanentDisableError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for PermanentDisableError {}

fn updater_rejected(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        let reason = cause.to_string().to_ascii_lowercase();
        [
            "insufficient funds",
            "invalid sender",
            "invalid signature",
            "cannot sign maker disable",
            "not updater",
        ]
        .iter()
        .any(|s| reason.contains(s))
    })
}

fn terminal_disable_error(error: &anyhow::Error) -> bool {
    if error.is::<PermanentDisableError>() || updater_rejected(error) {
        return true;
    }
    // RPC and transport adapters may wrap provider rejections. Connectivity, fork
    // changes, nonce races and unfinalized heads remain retryable.
    error.chain().any(|cause| {
        let reason = cause.to_string().to_ascii_lowercase();
        [
            "unexpected propamm layout version",
            "invalid chain id",
            "chain id mismatch",
            "method not found",
            "invalid params",
            "unauthorized",
            "forbidden",
            "http 401",
            "http 403",
            "invalid api key",
            "unsupported transaction type",
            "intrinsic gas too low",
            "invalid argument",
            "rpc request rejected permanently",
        ]
        .iter()
        .any(|s| reason.contains(s))
    })
}
#[inline]
fn bump_wei(prev: u128, pct: u64) -> u128 {
    let scaled = prev
        .saturating_mul(100u128 + u128::from(pct))
        .div_ceil(100);
    scaled.max(prev.saturating_add(1))
}

fn request_stop(stop: &watch::Sender<bool>, force: &watch::Sender<bool>) {
    if stop.send_replace(true) {
        force.send_replace(true);
        warn!("repeated shutdown signal cancels the confirmation wait with an error");
    } else {
        info!("received shutdown signal, beginning confirmed maker shutdown");
    }
}

/// Installs OS process signal handlers returning `(shutdown, prepare, force_cancel)`.
/// - `SIGINT` and (on Unix) `SIGTERM` / `SIGHUP` trigger graceful shutdown (`shutdown_rx = true`).
///   A repeated stop explicitly cancels pending confirmation and exits with an error.
/// - On Unix, `SIGUSR1` triggers two-phase prepare-shutdown (`prepare_shutdown_rx = true`) on a
///   separate channel so a pending `SIGUSR1` can never displace `SIGTERM`.
pub fn spawn_process_shutdown_signals() -> (
    watch::Receiver<bool>,
    watch::Receiver<bool>,
    watch::Receiver<bool>,
) {
    let (force_tx, force_rx) = watch::channel(false);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (prepare_tx, prepare_rx) = watch::channel(false);

    #[cfg(unix)]
    {
        tokio::spawn(async move {
            let mut sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
            let mut sigint =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()).ok();
            let mut sighup =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).ok();
            loop {
                tokio::select! {
                    _ = async {
                        if let Some(s) = sigterm.as_mut() {
                            let _ = s.recv().await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    } => {}
                    _ = async {
                        if let Some(s) = sigint.as_mut() {
                            let _ = s.recv().await;
                        } else {
                            let _ = tokio::signal::ctrl_c().await;
                        }
                    } => {}
                    _ = async {
                        if let Some(s) = sighup.as_mut() {
                            let _ = s.recv().await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    } => {}
                }
                request_stop(&shutdown_tx, &force_tx);
            }
        });

        tokio::spawn(async move {
            if let Ok(mut sigusr1) =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined1())
            {
                while sigusr1.recv().await.is_some() {
                    info!("received SIGUSR1; preparing confirmed maker shutdown without exiting");
                    let _ = prepare_tx.send(true);
                }
            }
        });
    }

    #[cfg(not(unix))]
    {
        let _ = prepare_tx;
        tokio::spawn(async move {
            while tokio::signal::ctrl_c().await.is_ok() {
                request_stop(&shutdown_tx, &force_tx);
            }
        });
    }

    (shutdown_rx, prepare_rx, force_rx)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::BoxFuture;
    use carlo_core::wire::{LAYOUT_VERSION, Word, encode_price_usd, function_selector};
    use serde_json::{Value, json};
    use std::sync::Mutex as StdMutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[derive(Clone)]
    struct MockBlock {
        number: u64,
        hash: [u8; 32],
        base_fee_wei: u128,
        control: Word,
        metadata: Word,
        price_words: Vec<Word>,
    }

    type SendAdvanceHook = Box<dyn FnMut(&mut MockChainState, &SignedTxEnvelope) + Send>;

    struct MockChainState {
        latest: MockBlock,
        finalized: MockBlock,
        by_hash: HashMap<[u8; 32], MockBlock>,
        by_number: HashMap<u64, MockBlock>,
        nonce: u64,
        on_send_advance: Option<SendAdvanceHook>,
    }

    impl MockChainState {
        fn record_block(&mut self, blk: MockBlock) {
            self.by_hash.insert(blk.hash, blk.clone());
            self.by_number.insert(blk.number, blk);
        }
    }

    fn build_control_word(
        token_count: u64,
        cat_count: u64,
        seq: u16,
        posted_block: u32,
        sides_mask: u64,
        paused: bool,
        enabled: bool,
    ) -> Word {
        let mut w = Word::zero();
        w.set_bits(0, 8, u64::from(LAYOUT_VERSION));
        w.set_bits(8, 6, token_count);
        w.set_bits(14, 6, cat_count);
        w.set_bits(20, 16, u64::from(seq));
        w.set_bits(36, 32, u64::from(posted_block));
        w.set_bits(68, 64, sides_mask);
        if paused {
            w.set_bits(132, 1, 1);
        }
        if enabled {
            w.set_bits(133, 1, 1);
        }
        w
    }

    fn build_metadata_word(reg_gen: u32) -> Word {
        let mut w = Word::zero();
        w.set_bits(24, 32, u64::from(reg_gen));
        w
    }

    fn build_price_word(p0: u64, p1: u64) -> Word {
        let mut w = Word::zero();
        w.set_bits(0, 64, p0);
        w.set_bits(64, 64, p1);
        w
    }

    fn encode_physical_word(logical: Word) -> String {
        if logical.is_zero() {
            let mut z = [0u8; 32];
            z[0] = 0x80;
            format!("0x{}", hex::encode(z))
        } else {
            format!("0x{}", hex::encode(logical.0))
        }
    }

    fn decode_push_prices_from_raw_tx(raw_tx: &[u8]) -> (u16, bool, u64, u32, u32) {
        // Locate 4-byte `pushPrices(bytes)` selector inside EIP-1559 RLP payload.
        let sel = function_selector("pushPrices(bytes)");
        let pos = raw_tx
            .windows(4)
            .position(|w| w == sel)
            .expect("raw_tx must contain pushPrices(bytes) selector");
        let calldata = &raw_tx[pos..];
        // ABI-encoded single `bytes`: [4B selector][32B offset=0x20][32B len][packed...]
        let len = u64::from_be_bytes(calldata[4 + 32 + 24..4 + 64].try_into().unwrap()) as usize;
        let packed = &calldata[4 + 64..4 + 64 + len];
        let mut hdr = [0u8; 32];
        hdr.copy_from_slice(&packed[..32]);
        let w = Word(hdr);
        (
            w.get_u64(0, 16) as u16,
            w.get_u64(16, 1) != 0,
            w.get_u64(17, 64),
            w.get_u64(97, 32) as u32,
            w.get_u64(129, 32) as u32,
        )
    }

    struct MockTransport {
        state: Arc<StdMutex<MockChainState>>,
        sent: Arc<StdMutex<Vec<SignedTxEnvelope>>>,
    }

    impl TxTransport for MockTransport {
        fn name(&self) -> &'static str {
            "mock-shutdown-transport"
        }

        fn send_raw_tx<'a>(&'a self, env: &'a SignedTxEnvelope) -> BoxFuture<'a, TxSubmitOutcome> {
            let env_c = env.clone();
            let state = Arc::clone(&self.state);
            let sent = Arc::clone(&self.sent);
            Box::pin(async move {
                sent.lock().unwrap().push(env_c.clone());
                let mut st = state.lock().unwrap();
                let mut cb = st.on_send_advance.take();
                if let Some(f) = cb.as_mut() {
                    f(&mut st, &env_c);
                }
                st.on_send_advance = cb;
                TxSubmitOutcome::Accepted
            })
        }
    }

    async fn spawn_mock_rpc(state: Arc<StdMutex<MockChainState>>) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let state_c = Arc::clone(&state);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16 * 1024];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let body_str = req_str.split("\r\n\r\n").nth(1).unwrap_or("");
                    let parsed: Value = serde_json::from_str(body_str).unwrap_or(Value::Null);

                    let handle_one = |req: &Value| -> Value {
                        let id = req.get("id").cloned().unwrap_or(json!(1));
                        let method = req.get("method").and_then(|v| v.as_str()).unwrap_or("");
                        let params = req.get("params").and_then(|v| v.as_array());
                        let st = state_c.lock().unwrap();
                        let result = match method {
                            "eth_getBlockByNumber" => {
                                let tag = params
                                    .and_then(|p| p.first())
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("latest");
                                let blk = match tag {
                                    "latest" => Some(&st.latest),
                                    "finalized" => Some(&st.finalized),
                                    hex_num => {
                                        let num = u64::from_str_radix(
                                            hex_num.trim_start_matches("0x"),
                                            16,
                                        )
                                        .unwrap_or(0);
                                        st.by_number.get(&num)
                                    }
                                };
                                match blk {
                                    Some(b) => json!({
                                        "number": format!("0x{:x}", b.number),
                                        "hash": format!("0x{}", hex::encode(b.hash)),
                                        "baseFeePerGas": format!("0x{:x}", b.base_fee_wei),
                                        "timestamp": "0x67000000"
                                    }),
                                    None => Value::Null,
                                }
                            }
                            "eth_getStorageAt" => {
                                let slot_hex = params
                                    .and_then(|p| p.get(1))
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("0x0");
                                let slot = u16::from_str_radix(
                                    slot_hex.trim_start_matches("0x"),
                                    16,
                                )
                                .unwrap_or(0);
                                let hash_hex = params
                                    .and_then(|p| p.get(2))
                                    .and_then(|v| v.get("blockHash"))
                                    .and_then(|v| v.as_str())
                                    .expect("shutdown reads must pin EIP-1898 blockHash");
                                let mut bh = [0u8; 32];
                                hex::decode_to_slice(hash_hex.trim_start_matches("0x"), &mut bh)
                                    .unwrap();
                                let blk = st.by_hash.get(&bh).expect("pinned block hash must exist");
                                let word = if slot == carlo_core::wire::SLOT_CONTROL {
                                    blk.control
                                } else if slot == SLOT_METADATA {
                                    blk.metadata
                                } else if slot >= SLOT_PRICE {
                                    blk.price_words
                                        .get(usize::from(slot - SLOT_PRICE))
                                        .copied()
                                        .unwrap_or(Word::zero())
                                } else {
                                    Word::zero()
                                };
                                json!(encode_physical_word(word))
                            }
                            "eth_getTransactionCount" => json!(format!("0x{:x}", st.nonce)),
                            "eth_getBalance" => json!("0xde0b6b3a7640000"),
                            "eth_call" => json!("0x"),
                            _ => Value::Null,
                        };
                        json!({"jsonrpc": "2.0", "id": id, "result": result})
                    };

                    let resp_val = if let Some(arr) = parsed.as_array() {
                        Value::Array(arr.iter().map(handle_one).collect())
                    } else {
                        handle_one(&parsed)
                    };
                    let body = serde_json::to_string(&resp_val).unwrap();
                    let http = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(http.as_bytes()).await;
                });
            }
        });
        (format!("http://{addr}"), handle)
    }

    fn test_signer() -> LocalSigner {
        LocalSigner::from_hex("0x1111111111111111111111111111111111111111111111111111111111111111")
            .unwrap()
    }

    #[test]
    fn shutdown_controller_submits_disable_advances_past_issued_and_waits_for_finalized() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let p0 = encode_price_usd(1.0).unwrap();
            let p1 = encode_price_usd(0.05).unwrap();
            let blk99 = MockBlock {
                number: 99,
                hash: [0x99; 32],
                base_fee_wei: 50_000_000_000,
                control: build_control_word(2, 2, 5, 99, 0x0f, false, true),
                metadata: build_metadata_word(3),
                price_words: vec![build_price_word(p0, p1)],
            };
            let blk100 = MockBlock {
                number: 100,
                hash: [0xa0; 32],
                base_fee_wei: 50_000_000_000,
                control: build_control_word(2, 2, 5, 100, 0x0f, false, true),
                metadata: build_metadata_word(3),
                price_words: vec![build_price_word(p0, p1)],
            };
            let mut st = MockChainState {
                latest: blk100.clone(),
                finalized: blk99.clone(),
                by_hash: HashMap::new(),
                by_number: HashMap::new(),
                nonce: 7,
                on_send_advance: Some(Box::new(|st, env| {
                    let (seq, enabled, sides, reg_gen, valid_until) =
                        decode_push_prices_from_raw_tx(&env.raw_tx);
                    assert!(!enabled, "shutdown tx must clear ENABLED bit");
                    assert_eq!(sides, 0, "shutdown tx must clear all sides");
                    assert_eq!(reg_gen, 3);
                    assert_eq!(seq, 9, "must jump directly past issued_through=8 to seq=9");
                    assert!(valid_until >= 101);
                    let blk101 = MockBlock {
                        number: 101,
                        hash: [0xa1; 32],
                        base_fee_wei: 50_000_000_000,
                        control: build_control_word(2, 2, seq, 101, sides, false, enabled),
                        metadata: build_metadata_word(3),
                        price_words: st.latest.price_words.clone(),
                    };
                    st.record_block(blk101.clone());
                    st.latest = blk101;
                    st.nonce += 1;
                })),
            };
            st.record_block(blk99);
            st.record_block(blk100);
            let state = Arc::new(StdMutex::new(st));
            let sent = Arc::new(StdMutex::new(Vec::new()));
            let (url, srv) = spawn_mock_rpc(Arc::clone(&state)).await;

            let rpc = RpcClient::new(vec![url]).unwrap();
            let transport = Arc::new(MockTransport {
                state: Arc::clone(&state),
                sent: Arc::clone(&sent),
            });
            let ctrl = MakerShutdownController::new(
                rpc,
                transport,
                vec![test_signer()],
                MakerShutdownConfig {
                    chain_id: 143,
                    prop_amm: [0x42; 20],
                    gas: GasConfig::default(),
                    replacement_bump_pct: 15,
                    validity_blocks: 16,
                    fastlane_gas_overhead: 285_000,
                    timeout: Some(Duration::from_secs(3)),
                    poll_interval: Duration::from_millis(20),
                },
            );

            // Delay finalization by 120ms so controller MUST wait even after latest shows disabled!
            let state_fin = Arc::clone(&state);
            let fin_task = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(120)).await;
                let mut st = state_fin.lock().unwrap();
                st.finalized = st.latest.clone();
            });

            let t0 = Instant::now();
            let confirmed = ctrl.confirm_disabled("shutdown", 8).await.unwrap();
            let elapsed = t0.elapsed();
            let _ = fin_task.await;
            srv.abort();

            assert!(
                elapsed >= Duration::from_millis(100),
                "controller returned before finalized caught up ({elapsed:?})"
            );
            assert_eq!(confirmed.finalized_block, 101);
            assert_eq!(confirmed.latest_block, 101);
            assert_eq!(confirmed.sequence, 9);
            assert!(!confirmed.paused);
            assert_eq!(confirmed.submitted_txs, 1);
            assert_eq!(sent.lock().unwrap().len(), 1);
        });
    }

    #[test]
    fn shutdown_controller_steps_across_more_than_15_missed_sequences_and_preserves_admin_pause() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let p0 = encode_price_usd(1.0).unwrap();
            let blk100 = MockBlock {
                number: 100,
                hash: [0x10; 32],
                base_fee_wei: 50_000_000_000,
                // Pool is ALREADY admin-paused AND disabled at old seq=10, while issued_through=40!
                control: build_control_word(1, 1, 10, 100, 0, true, false),
                metadata: build_metadata_word(2),
                price_words: vec![build_price_word(p0, 0)],
            };
            let seqs_seen = Arc::new(StdMutex::new(Vec::<u16>::new()));
            let seqs_cb = Arc::clone(&seqs_seen);
            let mut st = MockChainState {
                latest: blk100.clone(),
                finalized: blk100.clone(),
                by_hash: HashMap::new(),
                by_number: HashMap::new(),
                nonce: 1,
                on_send_advance: Some(Box::new(move |st, env| {
                    let (seq, enabled, sides, _, _) = decode_push_prices_from_raw_tx(&env.raw_tx);
                    assert!(!enabled);
                    assert_eq!(sides, 0);
                    let cur = st.latest.control.get_u64(20, 16) as u16;
                    assert!(
                        carlo_core::wire::sequence_advances(cur, seq),
                        "step {cur} -> {seq} must be admissible by PropAMM sequenceAdvances"
                    );
                    seqs_cb.lock().unwrap().push(seq);
                    let next_num = st.latest.number + 1;
                    let mut next_hash = [0u8; 32];
                    next_hash[31] = next_num as u8;
                    let next_blk = MockBlock {
                        number: next_num,
                        hash: next_hash,
                        base_fee_wei: 50_000_000_000,
                        // Admin pause bit stays true!
                        control: build_control_word(1, 1, seq, next_num as u32, sides, true, enabled),
                        metadata: build_metadata_word(2),
                        price_words: st.latest.price_words.clone(),
                    };
                    st.record_block(next_blk.clone());
                    st.latest = next_blk.clone();
                    st.finalized = next_blk;
                    st.nonce += 1;
                })),
            };
            st.record_block(blk100);
            let state = Arc::new(StdMutex::new(st));
            let sent = Arc::new(StdMutex::new(Vec::new()));
            let (url, srv) = spawn_mock_rpc(Arc::clone(&state)).await;

            let rpc = RpcClient::new(vec![url]).unwrap();
            let transport = Arc::new(MockTransport {
                state: Arc::clone(&state),
                sent: Arc::clone(&sent),
            });
            let ctrl = MakerShutdownController::new(
                rpc,
                transport,
                vec![test_signer()],
                MakerShutdownConfig {
                    chain_id: 143,
                    prop_amm: [0x42; 20],
                    gas: GasConfig::default(),
                    replacement_bump_pct: 15,
                    validity_blocks: 16,
                    fastlane_gas_overhead: 285_000,
                    timeout: Some(Duration::from_secs(3)),
                    poll_interval: Duration::from_millis(15),
                },
            );

            let confirmed = ctrl.confirm_disabled("shutdown", 40).await.unwrap();
            srv.abort();

            assert_eq!(*seqs_seen.lock().unwrap(), vec![25, 40]);
            assert_eq!(confirmed.sequence, 40);
            assert!(confirmed.paused, "admin pause bit must never be cleared");
            assert_eq!(confirmed.submitted_txs, 2);
        });
    }

    #[tokio::test]
    async fn shutdown_rotates_after_an_unfunded_updater_and_reports_exhaustion() {
        struct TestTransport {
            inner: MockTransport,
            attempts: std::sync::atomic::AtomicUsize,
            stale_attempts: usize,
        }
        impl TxTransport for TestTransport {
            fn name(&self) -> &'static str {
                "mock-two-updaters"
            }
            fn send_raw_tx<'a>(
                &'a self,
                env: &'a SignedTxEnvelope,
            ) -> BoxFuture<'a, TxSubmitOutcome> {
                if self
                    .attempts
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                    < self.stale_attempts
                {
                    return Box::pin(async {
                        TxSubmitOutcome::rejected("execution reverted: stale sequence")
                    });
                }
                if env.sender == test_signer().address() {
                    Box::pin(async {
                        TxSubmitOutcome::rejected("insufficient funds for gas * price + value")
                    })
                } else {
                    self.inner.send_raw_tx(env)
                }
            }
        }
        for (first_unfunded, has_funded, stale) in [
            (false, true, 0),
            (true, true, 0),
            (true, false, 0),
            (true, true, 2),
        ] {
            let head = MockBlock {
                number: 100,
                hash: [0xa0; 32],
                base_fee_wei: 50_000_000_000,
                control: build_control_word(2, 2, 5, 100, 0x0f, false, true),
                metadata: build_metadata_word(3),
                price_words: vec![build_price_word(
                    encode_price_usd(1.).unwrap(),
                    encode_price_usd(0.05).unwrap(),
                )],
            };
            let mut st = MockChainState {
                latest: head.clone(),
                finalized: head.clone(),
                by_hash: HashMap::new(),
                by_number: HashMap::new(),
                nonce: 7,
                on_send_advance: Some(Box::new(|st, env| {
                    let (seq, enabled, sides, _, _) = decode_push_prices_from_raw_tx(&env.raw_tx);
                    assert!(!enabled);
                    let next = MockBlock {
                        number: 101,
                        hash: [0xa1; 32],
                        control: build_control_word(2, 2, seq, 101, sides, false, enabled),
                        ..st.latest.clone()
                    };
                    st.record_block(next.clone());
                    st.latest = next.clone();
                    st.finalized = next;
                })),
            };
            st.record_block(head);
            let state = Arc::new(StdMutex::new(st));
            let (url, server) = spawn_mock_rpc(Arc::clone(&state)).await;
            let transport = Arc::new(TestTransport {
                inner: MockTransport {
                    state,
                    sent: Arc::new(StdMutex::new(Vec::new())),
                },
                attempts: 0.into(),
                stale_attempts: stale,
            });
            let other = LocalSigner::from_hex(&format!("0x{:064x}", 2)).unwrap();
            let ctrl = MakerShutdownController::new(
                RpcClient::new(vec![url]).unwrap(),
                transport,
                if !has_funded {
                    vec![test_signer()]
                } else if first_unfunded {
                    vec![test_signer(), other]
                } else {
                    vec![other]
                },
                MakerShutdownConfig {
                    chain_id: 143,
                    prop_amm: [0x42; 20],
                    gas: GasConfig::default(),
                    replacement_bump_pct: 15,
                    validity_blocks: 16,
                    fastlane_gas_overhead: 285_000,
                    timeout: None,
                    poll_interval: Duration::from_millis(20),
                },
            );
            let result =
                tokio::time::timeout(Duration::from_secs(2), ctrl.confirm_disabled("shutdown", 8))
                    .await
                    .expect("shutdown must finish after exhausting updaters");
            server.abort();
            if !has_funded {
                let err = result.unwrap_err();
                assert!(err.to_string().contains("all updaters rejected"));
                assert!(err.root_cause().to_string().contains("insufficient funds"));
                continue;
            }
            assert_eq!(
                result
                    .expect("an available updater should confirm shutdown")
                    .sequence,
                9
            );
        }
    }

    #[test]
    fn terminal_disable_failures_are_distinct_from_reorgs_and_transient_rpc_errors() {
        for reason in [
            "unexpected PropAMM layout version",
            "method not found",
            "invalid chain id",
        ] {
            assert!(terminal_disable_error(&anyhow::anyhow!(reason)));
        }
        for reason in [
            "RPC timeout",
            "PropAMM control fork mismatch at equal height",
            "nonce too low",
            "execution reverted: stale sequence",
            "unknown block",
        ] {
            assert!(!terminal_disable_error(&anyhow::anyhow!(reason)));
        }
    }

    #[test]
    fn shutdown_controller_fails_closed_on_timeout_when_pool_remains_enabled() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let p0 = encode_price_usd(1.0).unwrap();
            let blk100 = MockBlock {
                number: 100,
                hash: [0x22; 32],
                base_fee_wei: 50_000_000_000,
                control: build_control_word(1, 1, 5, 100, 0x03, false, true),
                metadata: build_metadata_word(1),
                price_words: vec![build_price_word(p0, 0)],
            };
            let mut st = MockChainState {
                latest: blk100.clone(),
                finalized: blk100.clone(),
                by_hash: HashMap::new(),
                by_number: HashMap::new(),
                nonce: 0,
                on_send_advance: None, // Never mines the disable tx!
            };
            st.record_block(blk100);
            let state = Arc::new(StdMutex::new(st));
            let sent = Arc::new(StdMutex::new(Vec::new()));
            let (url, srv) = spawn_mock_rpc(Arc::clone(&state)).await;

            let rpc = RpcClient::new(vec![url]).unwrap();
            let transport = Arc::new(MockTransport {
                state: Arc::clone(&state),
                sent: Arc::clone(&sent),
            });
            let ctrl = MakerShutdownController::new(
                rpc,
                transport,
                vec![test_signer()],
                MakerShutdownConfig {
                    chain_id: 143,
                    prop_amm: [0x42; 20],
                    gas: GasConfig::default(),
                    replacement_bump_pct: 15,
                    validity_blocks: 16,
                    fastlane_gas_overhead: 285_000,
                    timeout: Some(Duration::from_millis(120)),
                    poll_interval: Duration::from_millis(20),
                },
            );

            let err = ctrl
                .confirm_disabled("shutdown", 5)
                .await
                .expect_err("must fail closed if maker disable never confirms on chain");
            let mut ctrl = ctrl;
            ctrl.cfg.timeout = None;
            let _guard = ctrl.serialize.lock().await;
            for stop_first in [true, false] {
                let (stop, _) = watch::channel(false);
                let (cancel, rx) = watch::channel(false);
                if stop_first {
                    request_stop(&stop, &cancel);
                }
                let confirmation = ctrl.confirm_disabled_until_cancelled("core-exit", 5, rx);
                tokio::pin!(confirmation);
                if !stop_first {
                    request_stop(&stop, &cancel);
                }
                assert!(
                    tokio::time::timeout(Duration::from_millis(20), &mut confirmation)
                        .await
                        .is_err()
                );
                request_stop(&stop, &cancel);
                assert!(
                    confirmation
                        .await
                        .unwrap_err()
                        .to_string()
                        .contains("cancelled")
                );
            }
            let (stop, _) = watch::channel(false);
            let (cancel, rx) = watch::channel(false);
            request_stop(&stop, &cancel);
            request_stop(&stop, &cancel);
            assert!(
                ctrl.confirm_disabled_until_cancelled("shutdown", 5, rx)
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("cancelled")
            );
            srv.abort();
            assert!(err.to_string().contains("timed out"));
            // At most one submission on the same head hash!
            assert_eq!(sent.lock().unwrap().len(), 1);
        });
    }

    #[test]
    fn shutdown_controller_rejects_stale_pre_issued_finalized_disabled_epoch() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let p0 = encode_price_usd(1.0).unwrap();
            let blk99 = MockBlock {
                number: 99,
                hash: [0x91; 32],
                base_fee_wei: 50_000_000_000,
                // Already disabled at old seq=6 before our in-flight seq=8!
                control: build_control_word(1, 1, 6, 99, 0, false, false),
                metadata: build_metadata_word(4),
                price_words: vec![build_price_word(p0, 0)],
            };
            let blk100 = MockBlock {
                number: 100,
                hash: [0x92; 32],
                base_fee_wei: 50_000_000_000,
                control: build_control_word(1, 1, 6, 99, 0, false, false),
                metadata: build_metadata_word(4),
                price_words: vec![build_price_word(p0, 0)],
            };
            let mut st = MockChainState {
                latest: blk100.clone(),
                finalized: blk99.clone(),
                by_hash: HashMap::new(),
                by_number: HashMap::new(),
                nonce: 3,
                on_send_advance: Some(Box::new(|st, env| {
                    let (seq, enabled, sides, _, _) = decode_push_prices_from_raw_tx(&env.raw_tx);
                    assert!(!enabled);
                    assert_eq!(sides, 0);
                    assert_eq!(seq, 9);
                    let blk101 = MockBlock {
                        number: 101,
                        hash: [0x93; 32],
                        base_fee_wei: 50_000_000_000,
                        control: build_control_word(1, 1, seq, 101, 0, false, false),
                        metadata: build_metadata_word(4),
                        price_words: st.latest.price_words.clone(),
                    };
                    st.record_block(blk101.clone());
                    st.latest = blk101.clone();
                    st.finalized = blk101;
                    st.nonce += 1;
                })),
            };
            st.record_block(blk99);
            st.record_block(blk100);
            let state = Arc::new(StdMutex::new(st));
            let sent = Arc::new(StdMutex::new(Vec::new()));
            let (url, srv) = spawn_mock_rpc(Arc::clone(&state)).await;

            let rpc = RpcClient::new(vec![url]).unwrap();
            let transport = Arc::new(MockTransport {
                state: Arc::clone(&state),
                sent: Arc::clone(&sent),
            });
            let ctrl = MakerShutdownController::new(
                rpc,
                transport,
                vec![test_signer()],
                MakerShutdownConfig {
                    chain_id: 143,
                    prop_amm: [0x42; 20],
                    gas: GasConfig::default(),
                    replacement_bump_pct: 15,
                    validity_blocks: 16,
                    fastlane_gas_overhead: 285_000,
                    timeout: Some(Duration::from_secs(3)),
                    poll_interval: Duration::from_millis(15),
                },
            );

            let confirmed = ctrl.confirm_disabled("shutdown", 8).await.unwrap();
            srv.abort();

            assert_eq!(confirmed.finalized_block, 101);
            assert_eq!(confirmed.sequence, 9);
            assert_eq!(confirmed.submitted_txs, 1);
            assert_eq!(sent.lock().unwrap().len(), 1);
        });
    }

    #[test]
    fn inspect_maker_control_pair_detects_fork_mismatch_and_evaluates_confirmed_off() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let p0 = encode_price_usd(1.0).unwrap();
            // Case 1: Equal height with mismatched hashes must fail closed!
            let blk100_a = MockBlock {
                number: 100,
                hash: [0xaa; 32],
                base_fee_wei: 50_000_000_000,
                control: build_control_word(1, 1, 5, 100, 0, false, false),
                metadata: build_metadata_word(1),
                price_words: vec![build_price_word(p0, 0)],
            };
            let blk100_b = MockBlock {
                number: 100,
                hash: [0xbb; 32],
                base_fee_wei: 50_000_000_000,
                control: build_control_word(1, 1, 5, 100, 0, false, false),
                metadata: build_metadata_word(1),
                price_words: vec![build_price_word(p0, 0)],
            };
            let mut st = MockChainState {
                latest: blk100_a.clone(),
                finalized: blk100_b.clone(),
                by_hash: HashMap::new(),
                by_number: HashMap::new(),
                nonce: 0,
                on_send_advance: None,
            };
            st.by_hash.insert(blk100_a.hash, blk100_a.clone());
            st.by_hash.insert(blk100_b.hash, blk100_b.clone());
            st.by_number.insert(100, blk100_a);
            let state = Arc::new(StdMutex::new(st));
            let (url, srv) = spawn_mock_rpc(Arc::clone(&state)).await;
            let rpc = RpcClient::new(vec![url]).unwrap();
            assert!(
                inspect_maker_control_pair(&rpc, [0x42; 20]).await.is_err(),
                "fork mismatch between latest and finalized must fail closed"
            );

            // Case 2: Both admin-paused while enabled=true -> off only with accept_admin_paused=true.
            {
                let mut g = state.lock().unwrap();
                let paused_blk = MockBlock {
                    number: 101,
                    hash: [0xcc; 32],
                    base_fee_wei: 50_000_000_000,
                    control: build_control_word(1, 1, 5, 101, 0x03, true, true),
                    metadata: build_metadata_word(1),
                    price_words: vec![build_price_word(p0, 0)],
                };
                g.record_block(paused_blk.clone());
                g.latest = paused_blk.clone();
                g.finalized = paused_blk;
            }
            let status = inspect_maker_control_pair(&rpc, [0x42; 20]).await.unwrap();
            assert!(!status.is_confirmed_off(false));
            assert!(status.is_confirmed_off(true));
            srv.abort();
        });
    }

    #[test]
    fn runtime_builder_confirms_maker_disable_on_startup_prepare_and_shutdown() {
        use crate::chain_feed::ChannelChainFeed;
        use crate::protocol::{ActionBuf, Event};
        use crate::runtime::RuntimeBuilder;
        use crate::strategy::Strategy;
        use crate::world::WorldState;
        use carlo_core::chain_feed::ChainFeedCapabilities;
        use carlo_core::config::{
            BotConfig, ChainConfig, ContractConfig, MonteConfig, ShadowMode, TokenConfig,
        };
        use carlo_core::snapshot::DecodedPoolSnapshot;
        use std::sync::atomic::{AtomicBool, Ordering};

        struct NoopLiveStrategy;
        impl Strategy for NoopLiveStrategy {
            fn name(&self) -> &'static str {
                "noop-live-shutdown-test"
            }
            fn on_event(&mut self, _world: &WorldState, _event: &Event, _out: &mut ActionBuf) {}
        }

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let p0 = encode_price_usd(1.0).unwrap();
            // Simulate an unclean prior exit that left PropAMM enabled=true at block 100!
            let blk100 = MockBlock {
                number: 100,
                hash: [0x10; 32],
                base_fee_wei: 50_000_000_000,
                control: build_control_word(1, 1, 5, 100, 0x03, false, true),
                metadata: build_metadata_word(1),
                price_words: vec![build_price_word(p0, 0)],
            };
            let mut st = MockChainState {
                latest: blk100.clone(),
                finalized: blk100.clone(),
                by_hash: HashMap::new(),
                by_number: HashMap::new(),
                nonce: 0,
                on_send_advance: Some(Box::new(|st, env| {
                    let (seq, enabled, sides, _, _) = decode_push_prices_from_raw_tx(&env.raw_tx);
                    assert!(!enabled);
                    assert_eq!(sides, 0);
                    let next_num = st.latest.number + 1;
                    let mut next_hash = [0u8; 32];
                    next_hash[31] = next_num as u8;
                    let next_blk = MockBlock {
                        number: next_num,
                        hash: next_hash,
                        base_fee_wei: 50_000_000_000,
                        control: build_control_word(1, 1, seq, next_num as u32, sides, false, enabled),
                        metadata: build_metadata_word(1),
                        price_words: st.latest.price_words.clone(),
                    };
                    st.record_block(next_blk.clone());
                    st.latest = next_blk.clone();
                    st.finalized = next_blk;
                    st.nonce += 1;
                })),
            };
            st.record_block(blk100);
            let state = Arc::new(StdMutex::new(st));
            let sent = Arc::new(StdMutex::new(Vec::new()));
            let (url, srv) = spawn_mock_rpc(Arc::clone(&state)).await;

            let mut cfg = BotConfig {
                chain: ChainConfig {
                    chain_id: 143,
                    rpc_urls: vec![url],
                    submit_rpc_urls: Vec::new(),
                    rpc_tcp_nodelay: true,
                    max_concurrent_rpc_calls: 16,
                    max_concurrent_high_gas_calls: 2,
                    high_gas_eth_call_threshold: 8_100_000,
                    venue_rpc_batch_size: 1,
                    block_time_ms: 300,
                    head_poll_ms: 200,
                    exec_events: Default::default(),
                },
                contract: ContractConfig {
                    prop_amm_address: "0x4242424242424242424242424242424242424242".to_owned(),
                    factory_address: None,
                    wmon_address: "0x3bd359C1119dA7Da1D913D1C4D2B7c461115433A".to_owned(),
                    fastlane_auction_address: "0xD32EdF6642D917DbBE7B8BF8e5d6F5df6a9FFF58"
                        .to_owned(),
                },
                monte: MonteConfig {
                    nats_addr: "127.0.0.1:4222".to_owned(),
                    strategy_status_subjects: Vec::new(),
                    valuation_subjects: Vec::new(),
                    offchain_short_subjects: Vec::new(),
                    side_control_subjects: Vec::new(),
                    allowed_strategy_ids: Vec::new(),
                    monte_strategy_json: None,
                    max_feed_silence_secs: 10.0,
                    tokens: vec![TokenConfig {
                        symbol: "USDC".to_owned(),
                        address: "0x754704bc059f8c67012fed69bc8a327a5aafb603".to_owned(),
                        decimals: 6,
                        category: 0,
                        is_rebasing: false,
                        fixed_price_usd: Some(1.0),
                        monte_valuation_key: None,
                        monte_position_instrument: None,
                        monte_position_unit_scale: 1.0,
                        monte_strategy_id: None,
                        bid_spread_bps: 5.0,
                        ask_spread_bps: 5.0,
                        volume_rate_bps_per_1000_usd: 0.0,
                        wrapper_kind: 0,
                        wrapper_coeff: 0.0,
                        wrapper_refund_permille: 0,
                    }],
                    categories: Vec::new(),
                    pair_spreads_bps: Default::default(),
                },
                risk: Default::default(),
                cadence: Default::default(),
                gas: Default::default(),
                senders: Default::default(),
                lending: Default::default(),
                taker: Default::default(),
                shadow: Default::default(),
                metrics: Default::default(),
                runtime: Default::default(),
            };
            cfg.metrics.enabled = false;
            cfg.cadence.fastlane.enabled = false;
            cfg.taker.enabled = false;
            cfg.senders.refill.enabled = false;
            cfg.runtime.confirm_maker_disable_on_startup = true;
            cfg.runtime.confirm_maker_disable_on_shutdown = true;
            cfg.runtime.shutdown_disable_timeout_secs = 5;

            let (_feed_tx, feed) =
                ChannelChainFeed::new("test-feed", ChainFeedCapabilities::full_exec_events(), 16);
            let transport = Arc::new(MockTransport {
                state: Arc::clone(&state),
                sent: Arc::clone(&sent),
            });
            let started = Arc::new(AtomicBool::new(false));
            let started_c = Arc::clone(&started);
            let (shutdown_tx, shutdown_rx) = watch::channel(false);
            let (prepare_tx, prepare_rx) = watch::channel(false);

            let state_dec = Arc::clone(&state);
            let builder = RuntimeBuilder::with_strategy_factory(cfg, ShadowMode::Off, |_, _| {
                Ok(NoopLiveStrategy)
            })
            .with_chain_feed(Box::new(feed))
            .with_transport(transport)
            .with_updater_signers(vec![test_signer()])
            .with_disable_nats_listener(true)
            .with_prepare_shutdown(prepare_rx)
            .with_pool_state_decoder(Arc::new(move |_raw: &[u8]| {
                let st = state_dec.lock().unwrap();
                let ctrl = carlo_core::wire::decode_control_word(st.latest.control)?;
                let mut snap = DecodedPoolSnapshot::empty_placeholder(st.latest.number);
                snap.paused = ctrl.paused;
                snap.enabled = ctrl.enabled;
                snap.price_sequence = ctrl.price_sequence;
                snap.token_count = ctrl.token_count;
                snap.category_count = ctrl.category_count;
                snap.registry_generation = 1;
                snap.shadow_mode = false;
                Ok(snap)
            }))
            .with_on_started(move |_| {
                started_c.store(true, Ordering::Release);
                Ok(())
            });

            let run_handle = tokio::spawn(builder.run(shutdown_rx));

            // 1. Wait until runtime has disabled the crashed predecessor on startup and entered live loop.
            let dl = Instant::now() + Duration::from_secs(3);
            while !started.load(Ordering::Acquire) && Instant::now() < dl {
                if run_handle.is_finished() {
                    let early = run_handle.await.unwrap();
                    panic!("runtime exited early before starting: {early:?}");
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(started.load(Ordering::Acquire), "runtime must start after startup disable");
            assert_eq!(
                sent.lock().unwrap().len(),
                1,
                "startup recovery must have disabled stale enabled=true pool"
            );

            // 2. Simulate pool re-enabled during live run, then send two-phase prepare (SIGUSR1).
            {
                let mut st = state.lock().unwrap();
                let blk102 = MockBlock {
                    number: 102,
                    hash: [0x12; 32],
                    base_fee_wei: 50_000_000_000,
                    control: build_control_word(1, 1, 7, 102, 0x03, false, true),
                    metadata: build_metadata_word(1),
                    price_words: st.latest.price_words.clone(),
                };
                st.record_block(blk102.clone());
                st.latest = blk102.clone();
                st.finalized = blk102;
            }
            let _ = prepare_tx.send(true);
            let dl2 = Instant::now() + Duration::from_secs(3);
            while sent.lock().unwrap().len() < 2 && Instant::now() < dl2 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert_eq!(sent.lock().unwrap().len(), 2, "prepare must submit disable tx");
            // Give prepare a brief moment and confirm runtime stayed alive (not finished!).
            tokio::time::sleep(Duration::from_millis(80)).await;
            assert!(
                !run_handle.is_finished(),
                "prepare-shutdown must leave the runtime alive until shutdown signal"
            );

            // 3. Send full shutdown (SIGTERM): confirms already disabled (0 extra txs) and exits Ok!
            let _ = shutdown_tx.send(true);
            let res = tokio::time::timeout(Duration::from_secs(3), run_handle)
                .await
                .expect("runtime must exit cleanly after confirmed shutdown")
                .unwrap();
            srv.abort();
            res.expect("runtime must return Ok(()) after confirmed shutdown");
            assert_eq!(sent.lock().unwrap().len(), 2);
        });
    }

    #[test]
    fn shutdown_controller_honors_split_send_transport_and_retries_capacity_exhaustion() {
        use crate::runtime::broadcaster::{TxSubmitPermit, TxWriteStage};
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct SplitOnlyBoundedTransport {
            state: Arc<StdMutex<MockChainState>>,
            sent: Arc<StdMutex<Vec<SignedTxEnvelope>>>,
            reject_first: AtomicUsize,
            in_flight: Arc<AtomicUsize>,
            max_in_flight: usize,
            reserves: AtomicUsize,
            split_writes: AtomicUsize,
        }

        impl TxTransport for SplitOnlyBoundedTransport {
            fn name(&self) -> &'static str {
                "split-only-shutdown-transport"
            }

            fn try_reserve_submit(
                &self,
                _env: &SignedTxEnvelope,
            ) -> std::result::Result<TxSubmitPermit, Cow<'static, str>> {
                self.reserves.fetch_add(1, Ordering::AcqRel);
                let rem = self.reject_first.load(Ordering::Acquire);
                if rem > 0
                    && self
                        .reject_first
                        .compare_exchange(rem, rem - 1, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                {
                    return Err(Cow::Borrowed("shutdown test transport saturated"));
                }
                let prev = self.in_flight.fetch_add(1, Ordering::AcqRel);
                if prev >= self.max_in_flight {
                    self.in_flight.fetch_sub(1, Ordering::AcqRel);
                    return Err(Cow::Borrowed("in-flight limit reached"));
                }
                Ok(TxSubmitPermit::from_atomic_slot(Arc::clone(&self.in_flight)))
            }

            fn supports_split_send(&self, _env: &SignedTxEnvelope) -> bool {
                true
            }

            fn begin_send_raw_tx(
                &self,
                env: &SignedTxEnvelope,
                permit: TxSubmitPermit,
            ) -> TxWriteStage {
                self.split_writes.fetch_add(1, Ordering::AcqRel);
                let env_c = env.clone();
                let state = Arc::clone(&self.state);
                let sent = Arc::clone(&self.sent);
                let written_at = Instant::now();
                TxWriteStage::PendingAck {
                    written_at: Some(written_at),
                    ack: Box::pin(async move {
                        let _permit = permit;
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        sent.lock().unwrap().push(env_c.clone());
                        let mut st = state.lock().unwrap();
                        let mut cb = st.on_send_advance.take();
                        if let Some(f) = cb.as_mut() {
                            f(&mut st, &env_c);
                        }
                        st.on_send_advance = cb;
                        TxSubmitOutcome::Accepted
                    }),
                }
            }

            fn send_raw_tx<'a>(
                &'a self,
                _env: &'a SignedTxEnvelope,
            ) -> BoxFuture<'a, TxSubmitOutcome> {
                panic!("split-only transport must not fall back to send_raw_tx")
            }
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let p0 = encode_price_usd(1.0).unwrap();
            let blk100 = MockBlock {
                number: 100,
                hash: [0x20; 32],
                base_fee_wei: 50_000_000_000,
                control: build_control_word(1, 1, 5, 100, 0x03, false, true),
                metadata: build_metadata_word(2),
                price_words: vec![build_price_word(p0, 0)],
            };
            let mut st = MockChainState {
                latest: blk100.clone(),
                finalized: blk100.clone(),
                by_hash: HashMap::new(),
                by_number: HashMap::new(),
                nonce: 3,
                on_send_advance: Some(Box::new(|st, env| {
                    let (seq, enabled, sides, _, _) = decode_push_prices_from_raw_tx(&env.raw_tx);
                    let next_num = st.latest.number + 1;
                    let mut h = [0u8; 32];
                    h[0] = next_num as u8;
                    let blk = MockBlock {
                        number: next_num,
                        hash: h,
                        base_fee_wei: 50_000_000_000,
                        control: build_control_word(1, 1, seq, next_num as u32, sides, false, enabled),
                        metadata: build_metadata_word(2),
                        price_words: st.latest.price_words.clone(),
                    };
                    st.record_block(blk.clone());
                    st.latest = blk.clone();
                    st.finalized = blk;
                    st.nonce += 1;
                })),
            };
            st.record_block(blk100);
            let state = Arc::new(StdMutex::new(st));
            let sent = Arc::new(StdMutex::new(Vec::new()));
            let (url, srv) = spawn_mock_rpc(Arc::clone(&state)).await;

            let rpc = RpcClient::new(vec![url]).unwrap();
            let in_flight = Arc::new(AtomicUsize::new(0));
            let transport = Arc::new(SplitOnlyBoundedTransport {
                state: Arc::clone(&state),
                sent: Arc::clone(&sent),
                reject_first: AtomicUsize::new(1),
                in_flight: Arc::clone(&in_flight),
                max_in_flight: 1,
                reserves: AtomicUsize::new(0),
                split_writes: AtomicUsize::new(0),
            });
            let ctrl = MakerShutdownController::new(
                rpc,
                Arc::clone(&transport) as Arc<dyn TxTransport>,
                vec![test_signer()],
                MakerShutdownConfig {
                    prop_amm: [0x42; 20],
                    chain_id: 143,
                    gas: carlo_core::config::GasConfig::default(),
                    replacement_bump_pct: 15,
                    validity_blocks: 16,
                    fastlane_gas_overhead: 150_000,
                    timeout: Some(Duration::from_secs(2)),
                    poll_interval: Duration::from_millis(10),
                },
            );

            // Startup disable: first attempt hits capacity rejection, second succeeds via split-send!
            let confirmed = ctrl
                .confirm_disabled("startup", 6)
                .await
                .expect("startup disable must recover from capacity saturation via split-send");
            assert_eq!(confirmed.sequence, 7);
            assert!(
                transport.reserves.load(Ordering::Acquire) >= 2,
                "must call try_reserve_submit and retry after capacity rejection"
            );
            assert_eq!(transport.split_writes.load(Ordering::Acquire), 1);
            assert_eq!(
                in_flight.load(Ordering::Acquire),
                0,
                "capacity permit must be released once PendingAck finishes"
            );
            assert_eq!(sent.lock().unwrap().len(), 1);

            // Re-enable pool and verify shutdown phase also uses split-send cleanly!
            {
                let mut st = state.lock().unwrap();
                let blk102 = MockBlock {
                    number: 102,
                    hash: [0x22; 32],
                    base_fee_wei: 50_000_000_000,
                    control: build_control_word(1, 1, 8, 102, 0x03, false, true),
                    metadata: build_metadata_word(2),
                    price_words: st.latest.price_words.clone(),
                };
                st.record_block(blk102.clone());
                st.latest = blk102.clone();
                st.finalized = blk102;
            }
            let confirmed_shutdown = ctrl
                .confirm_disabled("shutdown", 8)
                .await
                .expect("shutdown disable must succeed via split-send");
            assert_eq!(confirmed_shutdown.sequence, 9);
            assert_eq!(transport.split_writes.load(Ordering::Acquire), 2);
            assert_eq!(in_flight.load(Ordering::Acquire), 0);

            srv.abort();
        });
    }

    #[tokio::test]
    async fn inspect_maker_control_pair_reads_latest_and_finalized_concurrently() {
        use tokio::sync::Barrier;

        let barrier = Arc::new(Barrier::new(2));
        let bar_srv = Arc::clone(&barrier);
        let blk100 = MockBlock {
            number: 100,
            hash: [0xaa; 32],
            base_fee_wei: 50_000_000_000,
            control: build_control_word(1, 1, 5, 100, 0x0, false, false),
            metadata: build_metadata_word(2),
            price_words: vec![Word::zero()],
        };
        let blk100_c = blk100.clone();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let bar = Arc::clone(&bar_srv);
                let blk = blk100_c.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let body = req_str.split("\r\n\r\n").nth(1).unwrap_or("");
                    let req: Value = serde_json::from_str(body).unwrap_or(Value::Null);
                    let id = req.get("id").cloned().unwrap_or(json!(1));
                    let method = req.get("method").and_then(|v| v.as_str()).unwrap_or("");
                    let tag = req["params"][0].as_str().unwrap_or("");
                    if method == "eth_getBlockByNumber" && (tag == "latest" || tag == "finalized") {
                        // Barrier passes ONLY if both `latest` and `finalized` are in-flight concurrently!
                        bar.wait().await;
                    }
                    let result = match method {
                        "eth_getBlockByNumber" => json!({
                            "number": format!("0x{:x}", blk.number),
                            "hash": format!("0x{}", hex::encode(blk.hash)),
                            "baseFeePerGas": format!("0x{:x}", blk.base_fee_wei),
                            "timestamp": "0x67000000"
                        }),
                        "eth_getStorageAt" => json!(encode_physical_word(blk.control)),
                        _ => Value::Null,
                    };
                    let resp_body = json!({"jsonrpc": "2.0", "id": id, "result": result}).to_string();
                    let http = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    let _ = sock.write_all(http.as_bytes()).await;
                });
            }
        });

        let rpc = RpcClient::new(vec![format!("http://{addr}")]).unwrap();
        let status = tokio::time::timeout(
            Duration::from_secs(2),
            inspect_maker_control_pair(&rpc, [0x42; 20]),
        )
        .await
        .expect("latest and finalized control reads must run concurrently")
        .unwrap();
        assert!(status.is_confirmed_off(false));
        assert_eq!(status.latest_block, 100);
        assert_eq!(status.finalized_block, 100);
        srv.abort();
    }
}
