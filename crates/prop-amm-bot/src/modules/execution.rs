//! Transaction Execution / Routing Module (`TxExecutionModule`).
//!
//! Default implementation: [`DefaultTxExecutionModule`] — wraps the transaction into either a
//! FastLane `flashExecutionBid` or a direct all-pay Priority Gas Auction (PGA) transaction,
//! acquires a rotating updater EOA from `SenderPool` (with >=15% replacement fee-bump enforcement),
//! signs EIP-1559, broadcasts via `RpcClient::send_raw_transaction`, and handles `AlreadyKnown` /
//! nonce-desync recovery.
//!
//! Monad does not currently have private orderflow relays, but when private relays, builder
//! bundles, or multi-RPC fanout become available, users can replace ONLY this module without
//! touching Maker, Taker, Pricing, or Timing logic.

use super::BoxFuture;
use crate::rpc::RpcClient;
use anyhow::{Result, anyhow};
use prop_amm_core::modules::{TxExecutionRequest, TxRouteIntent, TxSubmissionReceipt};
use prop_amm_core::sender_pool::{RpcErrorAction, SenderPool};
use prop_amm_core::signer::Eip1559Tx;
use prop_amm_core::wire::{encode_fastlane_flash_bid, format_address};
use std::sync::{Arc, Mutex};
use tracing::{error, info};

/// Runtime handles available to a `TxExecutionModule` during transaction construction & broadcast.
#[derive(Clone)]
pub struct TxExecutionContext {
    pub chain_id: u64,
    pub rpc: RpcClient,
    pub sender_pool: Arc<Mutex<SenderPool>>,
}

/// Pluggable transaction creation, relay/auction routing, signing, and broadcast module.
pub trait TxExecutionModule: Send + Sync + 'static {
    fn name(&self) -> &'static str;

    fn execute<'a>(
        &'a self,
        ctx: &'a TxExecutionContext,
        req: TxExecutionRequest,
    ) -> BoxFuture<'a, Result<TxSubmissionReceipt>>;
}

/// Default transaction execution module choosing between FastLane `flashExecutionBid` and direct
/// all-pay Priority Gas Auction (PGA) over HTTP JSON-RPC.
#[derive(Clone, Debug, Default)]
pub struct DefaultTxExecutionModule;

impl TxExecutionModule for DefaultTxExecutionModule {
    fn name(&self) -> &'static str {
        "default-fastlane-or-pga-rpc"
    }

    fn execute<'a>(
        &'a self,
        ctx: &'a TxExecutionContext,
        req: TxExecutionRequest,
    ) -> BoxFuture<'a, Result<TxSubmissionReceipt>> {
        Box::pin(async move {
            let (to, data, value_wei, used_fastlane) = match req.route {
                TxRouteIntent::FastLaneBid {
                    auction_address,
                    bid_wei,
                    expiry_block,
                } => {
                    let fl_data = encode_fastlane_flash_bid(
                        bid_wei,
                        expiry_block,
                        req.target_contract,
                        &req.calldata,
                    );
                    (auction_address, fl_data, bid_wei.saturating_add(req.value_wei), true)
                }
                TxRouteIntent::DirectPga => (req.target_contract, req.calldata, req.value_wei, false),
            };

            let desired_fee_cap = req.max_fee_per_gas_wei.max(req.priority_fee_wei);
            let assignment = {
                let mut pool = ctx.sender_pool.lock().expect("sender pool lock");
                pool.acquire_for_tx_capped(
                    req.gas_limit,
                    desired_fee_cap,
                    req.priority_fee_wei,
                    value_wei,
                    req.max_effective_tip_cap,
                )?
            };

            let final_tip = assignment.effective_tip_cap;
            let final_fee_cap = assignment.effective_fee_cap;

            let signed = match assignment.signer.sign_eip1559(&Eip1559Tx {
                chain_id: ctx.chain_id,
                nonce: assignment.nonce,
                max_priority_fee_per_gas: final_tip,
                max_fee_per_gas: final_fee_cap,
                gas_limit: req.gas_limit,
                to,
                value: value_wei,
                data,
                access_list: req.access_list,
            }) {
                Ok(s) => s,
                Err(err) => {
                    let mut pool = ctx.sender_pool.lock().expect("sender pool lock");
                    pool.cancel_assignment(&assignment);
                    return Err(err);
                }
            };

            let tx_hash = match ctx.rpc.send_raw_transaction(&signed.raw_tx).await {
                Ok(h) => h,
                Err(err) => {
                    let err_str = err.to_string();
                    let action = {
                        let mut pool = ctx.sender_pool.lock().expect("sender pool lock");
                        pool.on_rpc_send_error(&assignment, &err_str, final_fee_cap, final_tip)
                    };
                    if action == RpcErrorAction::AlreadyKnown {
                        info!(
                            sender = %format_address(&assignment.address),
                            nonce = assignment.nonce,
                            tx = %format!("0x{}", hex::encode(signed.tx_hash)),
                            "sendRawTransaction reported already known; tracking live in-flight tx"
                        );
                        signed.tx_hash
                    } else {
                        if action == RpcErrorAction::NeedsNonceResync
                            || action == RpcErrorAction::InsufficientFunds
                        {
                            error!(
                                sender = %format_address(&assignment.address),
                                nonce = assignment.nonce,
                                action = ?action,
                                error = %err_str,
                                "updater EOA nonce/balance desync detected; triggering immediate RPC resync"
                            );
                            if let Ok(snap) = ctx
                                .rpc
                                .get_account_snapshot(assignment.address, req.head_block)
                                .await
                            {
                                let mut pool = ctx.sender_pool.lock().expect("sender pool lock");
                                pool.reconcile_rpc_snapshot(snap);
                            }
                        }
                        return Err(anyhow!("sendRawTransaction failed ({action:?}): {err_str}"));
                    }
                }
            };

            {
                let mut pool = ctx.sender_pool.lock().expect("sender pool lock");
                pool.mark_submitted(
                    &assignment,
                    tx_hash,
                    req.target_block,
                    final_fee_cap,
                    final_tip,
                );
            }

            Ok(TxSubmissionReceipt {
                tx_hash,
                sender: assignment.address,
                nonce: assignment.nonce,
                effective_priority_fee_wei: final_tip,
                effective_max_fee_wei: final_fee_cap,
                used_fastlane,
            })
        })
    }
}
