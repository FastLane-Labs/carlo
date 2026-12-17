//! Multi-EOA rotation, nonce tracking, and RPC-polling desync recovery.
//!
//! Designed specifically for operators who poll a remote/public Monad RPC (no
//! local node execution-events stream required). Handles:
//! - Round-robin rotation across approved updater EOAs
//! - Strict in-flight nonce/fee tracking
//! - Automatic detection and canonical RPC recovery of desynced nonces
//! - Monad-compatible fee bumps (>= 115%) when replacing an unmined nonce

use crate::signer::LocalSigner;
use anyhow::{Result, bail};
use std::collections::HashMap;

#[derive(Clone, Debug)]
pub struct SenderAccountSnapshot {
    pub address: [u8; 20],
    pub latest_nonce: u64,
    pub pending_nonce: u64,
    pub balance_wei: u128,
    pub block_number: u64,
}

#[derive(Clone, Debug)]
pub struct SenderAssignment {
    pub assignment_id: u64,
    pub address: [u8; 20],
    pub signer: LocalSigner,
    pub nonce: u64,
    pub balance_wei: u128,
    /// If replacing an unmined tx at the same nonce, caller MUST ensure fee_cap and tip_cap
    /// are bumped at least to these minimums so Monad's mempool accepts the replacement.
    pub min_replacement_fee_cap: u128,
    pub min_replacement_tip_cap: u128,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RpcErrorAction {
    /// Nonce desync detected; sender has been marked `needs_resync = true` and released.
    NeedsNonceResync,
    /// Replacement fee too low; sender bumped minimum replacement fee and released.
    NeedsHigherFee,
    /// Sender lacks MON balance; marked underfunded for refill coordinator.
    InsufficientFunds,
    /// Transient transport/RPC error; sender released without advancing nonce.
    TransientRelease,
}

#[derive(Clone, Debug)]
pub struct SenderStatus {
    pub address: [u8; 20],
    pub nonce: u64,
    pub pending_nonce: u64,
    pub balance_wei: u128,
    pub in_use: bool,
    pub needs_resync: bool,
    pub last_target_block: u64,
    pub last_tx_hash: Option<[u8; 32]>,
    pub desync_recoveries: u64,
}

struct SenderSlot {
    signer: LocalSigner,
    address: [u8; 20],
    nonce: u64,
    pending_nonce: u64,
    balance_wei: u128,
    in_use: bool,
    needs_resync: bool,
    initialized: bool,
    assignment_id: u64,
    last_tx_hash: Option<[u8; 32]>,
    last_target_block: u64,
    last_fee_cap: u128,
    last_tip_cap: u128,
    was_last_mined: bool,
    last_synced_block: u64,
    desync_recoveries: u64,
}

pub struct SenderPool {
    slots: Vec<SenderSlot>,
    by_address: HashMap<[u8; 20], usize>,
    next_cursor: usize,
    next_assignment_id: u64,
    reuse_after_blocks: u64,
}

impl SenderPool {
    pub fn new(signers: Vec<LocalSigner>, reuse_after_blocks: u64) -> Result<Self> {
        if signers.is_empty() {
            bail!("sender pool requires at least one updater signer");
        }
        let mut by_address = HashMap::with_capacity(signers.len());
        let mut slots = Vec::with_capacity(signers.len());
        for signer in signers {
            let addr = signer.address();
            if by_address.contains_key(&addr) {
                bail!("duplicate updater private key for 0x{}", hex::encode(addr));
            }
            by_address.insert(addr, slots.len());
            slots.push(SenderSlot {
                signer,
                address: addr,
                nonce: 0,
                pending_nonce: 0,
                balance_wei: 0,
                in_use: false,
                needs_resync: true,
                initialized: false,
                assignment_id: 0,
                last_tx_hash: None,
                last_target_block: 0,
                last_fee_cap: 0,
                last_tip_cap: 0,
                was_last_mined: true,
                last_synced_block: 0,
                desync_recoveries: 0,
            });
        }
        Ok(Self {
            slots,
            by_address,
            next_cursor: 0,
            next_assignment_id: 1,
            reuse_after_blocks: reuse_after_blocks.max(1),
        })
    }

    pub fn addresses(&self) -> Vec<[u8; 20]> {
        self.slots.iter().map(|s| s.address).collect()
    }

    pub fn statuses(&self) -> Vec<SenderStatus> {
        self.slots
            .iter()
            .map(|s| SenderStatus {
                address: s.address,
                nonce: s.nonce,
                pending_nonce: s.pending_nonce,
                balance_wei: s.balance_wei,
                in_use: s.in_use,
                needs_resync: s.needs_resync,
                last_target_block: s.last_target_block,
                last_tx_hash: s.last_tx_hash,
                desync_recoveries: s.desync_recoveries,
            })
            .collect()
    }

    /// Returns addresses that currently need an RPC nonce/balance poll:
    /// - uninitialized or explicitly flagged `needs_resync`
    /// - in-flight transactions whose target block is at least `reuse_after_blocks` behind `head_block`
    /// - all addresses on periodic sweep when `include_all == true`
    pub fn addresses_needing_poll(&self, head_block: u64, include_all: bool) -> Vec<[u8; 20]> {
        self.slots
            .iter()
            .filter(|s| {
                include_all
                    || !s.initialized
                    || s.needs_resync
                    || (s.in_use && head_block >= s.last_target_block.saturating_add(self.reuse_after_blocks))
            })
            .map(|s| s.address)
            .collect()
    }

    /// Reconcile a canonical RPC account snapshot (`latest` nonce, `pending` nonce, balance).
    /// Handles startup seeding, mined confirmations, external/displaced nonce jumps, and
    /// stale unmined transaction reuse!
    pub fn reconcile_rpc_snapshot(&mut self, snap: SenderAccountSnapshot) {
        let Some(&idx) = self.by_address.get(&snap.address) else {
            return;
        };
        let slot = &mut self.slots[idx];
        if snap.block_number < slot.last_synced_block && slot.initialized && !slot.needs_resync {
            return;
        }
        slot.last_synced_block = snap.block_number;
        slot.balance_wei = snap.balance_wei;
        slot.pending_nonce = snap.pending_nonce.max(snap.latest_nonce);

        if !slot.initialized {
            slot.initialized = true;
            slot.needs_resync = false;
            // On startup, use canonical latest nonce; if pending > latest there is an unknown
            // in-flight tx, so mark `was_last_mined = false` so replacement rules apply if reused.
            slot.nonce = snap.latest_nonce;
            slot.was_last_mined = snap.pending_nonce <= snap.latest_nonce;
            slot.in_use = false;
            return;
        }

        // Case 1: Canonical nonce moved forward -> previous tx(s) landed or were displaced!
        if snap.latest_nonce > slot.nonce {
            if slot.needs_resync {
                slot.desync_recoveries += 1;
            }
            slot.nonce = snap.latest_nonce;
            slot.in_use = false;
            slot.needs_resync = false;
            slot.was_last_mined = true;
            slot.last_tx_hash = None;
            slot.last_fee_cap = 0;
            slot.last_tip_cap = 0;
            return;
        }

        // Case 2: Canonical nonce is strictly behind our local nonce (local nonce drifted ahead!).
        if snap.latest_nonce < slot.nonce {
            slot.nonce = snap.latest_nonce;
            slot.in_use = false;
            slot.needs_resync = false;
            slot.was_last_mined = snap.pending_nonce <= snap.latest_nonce;
            slot.desync_recoveries += 1;
            return;
        }

        // Case 3: Canonical nonce == local nonce.
        if slot.needs_resync {
            slot.needs_resync = false;
            slot.in_use = false;
            slot.was_last_mined = snap.pending_nonce <= snap.latest_nonce;
            slot.desync_recoveries += 1;
            return;
        }

        // If an in-flight tx has NOT landed after `reuse_after_blocks`, release the EOA
        // to reuse/replace this nonce with bumped gas fees!
        if slot.in_use && snap.block_number >= slot.last_target_block.saturating_add(self.reuse_after_blocks) {
            slot.in_use = false;
            slot.was_last_mined = false;
        }
    }

    /// Acquire the next idle, synced, sufficiently funded EOA via round-robin rotation.
    pub fn acquire(&mut self, required_balance_wei: u128) -> Result<SenderAssignment> {
        let len = self.slots.len();
        let mut saw_synced = false;
        let mut saw_idle = false;
        for offset in 0..len {
            let idx = (self.next_cursor + offset) % len;
            let slot = &mut self.slots[idx];
            if !slot.initialized || slot.needs_resync {
                continue;
            }
            saw_synced = true;
            if slot.in_use {
                continue;
            }
            saw_idle = true;
            if slot.balance_wei < required_balance_wei {
                continue;
            }

            let assignment_id = self.next_assignment_id;
            self.next_assignment_id += 1;
            slot.in_use = true;
            slot.assignment_id = assignment_id;
            self.next_cursor = (idx + 1) % len;

            // If reusing an unmined nonce, enforce Monad's >= 15% replacement fee bump.
            let (min_fee, min_tip) = if !slot.was_last_mined && slot.last_fee_cap > 0 {
                (
                    bump_15_pct(slot.last_fee_cap),
                    bump_15_pct(slot.last_tip_cap).max(1),
                )
            } else {
                (0, 0)
            };

            return Ok(SenderAssignment {
                assignment_id,
                address: slot.address,
                signer: slot.signer.clone(),
                nonce: slot.nonce,
                balance_wei: slot.balance_wei,
                min_replacement_fee_cap: min_fee,
                min_replacement_tip_cap: min_tip,
            });
        }

        if !saw_synced {
            bail!("no synced updater EOAs available (waiting for RPC account sync)");
        }
        if !saw_idle {
            bail!("all updater EOAs currently in use");
        }
        bail!("no idle updater EOA has at least {required_balance_wei} wei MON");
    }

    /// Record successful broadcast of a signed tx for `assignment`.
    pub fn mark_submitted(
        &mut self,
        assignment: &SenderAssignment,
        tx_hash: [u8; 32],
        target_block: u64,
        fee_cap: u128,
        tip_cap: u128,
    ) {
        if let Some(&idx) = self.by_address.get(&assignment.address) {
            let slot = &mut self.slots[idx];
            if slot.assignment_id == assignment.assignment_id {
                slot.last_tx_hash = Some(tx_hash);
                slot.last_target_block = target_block;
                slot.last_fee_cap = fee_cap;
                slot.last_tip_cap = tip_cap;
                slot.was_last_mined = false;
            }
        }
    }

    /// Mark an EOA tx confirmed mined (e.g. from receipt poll), advancing nonce immediately.
    pub fn mark_mined(&mut self, address: [u8; 20], mined_nonce: u64, gas_spent_wei: u128, block_number: u64) {
        if let Some(&idx) = self.by_address.get(&address) {
            let slot = &mut self.slots[idx];
            if mined_nonce >= slot.nonce {
                slot.nonce = mined_nonce + 1;
                slot.pending_nonce = slot.pending_nonce.max(slot.nonce);
                slot.balance_wei = slot.balance_wei.saturating_sub(gas_spent_wei);
                slot.in_use = false;
                slot.needs_resync = false;
                slot.was_last_mined = true;
                slot.last_tx_hash = None;
                slot.last_fee_cap = 0;
                slot.last_tip_cap = 0;
                slot.last_synced_block = slot.last_synced_block.max(block_number);
            }
        }
    }

    /// Release an assignment if building/signing failed before broadcast.
    pub fn cancel_assignment(&mut self, assignment: &SenderAssignment) {
        if let Some(&idx) = self.by_address.get(&assignment.address) {
            let slot = &mut self.slots[idx];
            if slot.assignment_id == assignment.assignment_id {
                slot.in_use = false;
            }
        }
    }

    /// Classify an RPC submission error and trigger targeted desync recovery when needed.
    pub fn on_rpc_send_error(
        &mut self,
        assignment: &SenderAssignment,
        err_msg: &str,
        attempted_fee_cap: u128,
        attempted_tip_cap: u128,
    ) -> RpcErrorAction {
        let lower = err_msg.to_ascii_lowercase();
        let Some(&idx) = self.by_address.get(&assignment.address) else {
            return RpcErrorAction::TransientRelease;
        };
        let slot = &mut self.slots[idx];
        if slot.assignment_id != assignment.assignment_id {
            return RpcErrorAction::TransientRelease;
        }

        if lower.contains("nonce too low")
            || lower.contains("nonce too high")
            || lower.contains("invalid nonce")
            || lower.contains("already known")
            || lower.contains("known transaction")
        {
            slot.in_use = false;
            slot.needs_resync = true;
            return RpcErrorAction::NeedsNonceResync;
        }
        if lower.contains("replacement transaction underpriced") || lower.contains("underpriced") {
            slot.in_use = false;
            slot.was_last_mined = false;
            slot.last_fee_cap = slot.last_fee_cap.max(attempted_fee_cap);
            slot.last_tip_cap = slot.last_tip_cap.max(attempted_tip_cap);
            return RpcErrorAction::NeedsHigherFee;
        }
        if lower.contains("insufficient funds") {
            slot.in_use = false;
            slot.needs_resync = true;
            return RpcErrorAction::InsufficientFunds;
        }

        slot.in_use = false;
        RpcErrorAction::TransientRelease
    }
}

fn bump_15_pct(v: u128) -> u128 {
    v.saturating_mul(115).div_ceil(100).max(v.saturating_add(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_signers() -> Vec<LocalSigner> {
        vec![
            LocalSigner::from_hex("0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80").unwrap(),
            LocalSigner::from_hex("0x59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d").unwrap(),
        ]
    }

    #[test]
    fn rotates_eoas_and_recovers_from_nonce_desync() {
        let signers = test_signers();
        let addr0 = signers[0].address();
        let addr1 = signers[1].address();
        let mut pool = SenderPool::new(signers, 5).unwrap();

        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr0,
            latest_nonce: 10,
            pending_nonce: 10,
            balance_wei: 50_000_000_000_000_000_000,
            block_number: 100,
        });
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr1,
            latest_nonce: 20,
            pending_nonce: 20,
            balance_wei: 50_000_000_000_000_000_000,
            block_number: 100,
        });

        // Round-robin acquires addr0 then addr1
        let a0 = pool.acquire(1_000_000).unwrap();
        assert_eq!(a0.address, addr0);
        assert_eq!(a0.nonce, 10);
        pool.mark_submitted(&a0, [1u8; 32], 101, 100, 10);

        let a1 = pool.acquire(1_000_000).unwrap();
        assert_eq!(a1.address, addr1);
        assert_eq!(a1.nonce, 20);

        // Simulate RPC "nonce too low" desync on addr1 -> flagged for resync
        let action = pool.on_rpc_send_error(&a1, "nonce too low: next nonce 22, tx nonce 20", 100, 10);
        assert_eq!(action, RpcErrorAction::NeedsNonceResync);
        assert!(pool.addresses_needing_poll(101, false).contains(&addr1));

        // Canonical RPC resync advances addr1 to nonce 22 and makes it immediately usable
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr1,
            latest_nonce: 22,
            pending_nonce: 22,
            balance_wei: 49_000_000_000_000_000_000,
            block_number: 102,
        });
        let a1_next = pool.acquire(1_000_000).unwrap();
        assert_eq!(a1_next.address, addr1);
        assert_eq!(a1_next.nonce, 22);

        // Unmined tx on addr0 times out after reuse_after_blocks=5 -> released with >=15% fee bump
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr0,
            latest_nonce: 10,
            pending_nonce: 11,
            balance_wei: 50_000_000_000_000_000_000,
            block_number: 106,
        });
        let a0_retry = pool.acquire(1_000_000).unwrap();
        assert_eq!(a0_retry.address, addr0);
        assert_eq!(a0_retry.nonce, 10);
        assert!(a0_retry.min_replacement_fee_cap >= 115);
        assert!(a0_retry.min_replacement_tip_cap >= 12);
    }
}
