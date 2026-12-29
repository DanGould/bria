//! BIP 77 Payjoin receiving with cut-through to queued payouts.
//!
//! A session is bound to one wallet and one payout queue. When the sender's Original arrives,
//! the receiver output is replaced by the queue's oldest payouts that fit plus a change output,
//! and the wallet contributes inputs to cover the difference and the fee for what it adds. The
//! deposit pays the payouts directly, in the sender's transaction.
//!
//! A payout or UTXO that a proposal uses is reserved before the signed proposal leaves Bria, and
//! the batcher skips reserved rows. A signed proposal stays valid after the session expires, so
//! a reservation is released only once a transaction conflicting with the Payjoin is confirmed.

mod convert;
pub mod error;
mod persister;

use payjoin::{
    bitcoin as pj,
    persist::OptionalTransitionOutcome,
    receive::{
        v2::{replay_event_log_async, ReceiveSession, ReceiverBuilder},
        InputPair,
    },
    OhttpKeys,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tracing::instrument;

use std::collections::{HashMap, HashSet};

use crate::{
    address::{Addresses, NewAddress},
    payout::{PayoutSelectionMode, Payouts, MAX_PAYOUTS_PER_PAYJOIN},
    payout_queue::PayoutQueues,
    primitives::{bitcoin as bb, *},
    utxo::{PayjoinCandidateUtxo, Utxos},
    wallet::{KeychainWallet, Wallet, Wallets},
    xpub::{SignerEncryptionConfig, XPubs},
};
pub use error::PayjoinError;
use persister::PgSessionPersister;

/// A change output must keep at least this much after fees.
const MIN_CHANGE_SATS: u64 = 1_000;
/// Fixed part of a transaction input: outpoint, script length, sequence.
const TXIN_BASE_WEIGHT: usize = 41 * 4;

#[derive(Clone)]
pub struct PayjoinConfig {
    pub directory: url::Url,
    pub ohttp_relay: url::Url,
    pub ohttp_keys: OhttpKeys,
    pub electrum_url: String,
    /// Most payouts one Payjoin takes from the queue.
    pub max_payouts: usize,
    /// Confirmations a transaction resolving a session needs before payouts are released or
    /// recorded as paid.
    pub resolution_depth: u32,
    /// Highest fee rate the wallet pays for the weight it adds, when the sender asks for more
    /// than the queue's rate.
    pub max_fee_rate: bdk::FeeRate,
    pub expiration: std::time::Duration,
}

/// Where a session stands after [`PayjoinCutThrough::process_session`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PayjoinSessionStatus {
    /// No Original from the sender yet.
    AwaitingOriginal,
    /// The proposal is posted and its payouts are reserved; no transaction resolving the
    /// session is confirmed deeply enough yet.
    ProposalSent {
        payjoin_tx_id: bb::Txid,
    },
    /// The Payjoin transaction confirmed; its payouts are paid.
    PaidByPayjoin {
        tx_id: bb::Txid,
    },
    /// A transaction conflicting with the Payjoin confirmed, so the Payjoin can no longer
    /// confirm. Its payouts are back in the queue.
    Released {
        tx_id: bb::Txid,
    },
    /// The wallet answered without a proposal; the sender's Original is the transaction.
    Declined,
    /// The session expired before an Original arrived.
    Expired,
    Closed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PlannedPayout {
    id: PayoutId,
    script_pubkey: bb::ScriptBuf,
    sats: u64,
}

/// The payouts and inputs chosen for a session's proposal, kept on the session row so a
/// session resumed from its event log uses the same choice.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct CutThroughPlan {
    payouts: Vec<PlannedPayout>,
    inputs: Vec<bb::OutPoint>,
    /// The sender's Original, hex encoded. Resolution reads it from here because the protocol
    /// session no longer replays once it expires.
    #[serde(default)]
    original_tx: String,
}

struct SessionRow {
    account_id: AccountId,
    wallet_id: WalletId,
    keychain_id: KeychainId,
    payout_queue_id: PayoutQueueId,
    address: bb::ScriptBuf,
    plan: Option<CutThroughPlan>,
    payjoin_tx_id: Option<bb::Txid>,
    resolution: Option<String>,
    closed: bool,
    created_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Clone)]
pub struct PayjoinCutThrough {
    pool: PgPool,
    wallets: Wallets,
    xpubs: XPubs,
    payouts: Payouts,
    payout_queues: PayoutQueues,
    utxos: Utxos,
    addresses: Addresses,
    signer_encryption: SignerEncryptionConfig,
    config: PayjoinConfig,
    http: reqwest::Client,
}

impl PayjoinCutThrough {
    pub fn new(
        pool: &PgPool,
        signer_encryption: SignerEncryptionConfig,
        config: PayjoinConfig,
        http: reqwest::Client,
    ) -> Self {
        Self {
            pool: pool.clone(),
            wallets: Wallets::new(pool),
            xpubs: XPubs::new(pool),
            payouts: Payouts::new(pool),
            payout_queues: PayoutQueues::new(pool),
            utxos: Utxos::new(pool),
            addresses: Addresses::new(pool),
            signer_encryption,
            config: PayjoinConfig {
                max_payouts: config.max_payouts.min(MAX_PAYOUTS_PER_PAYJOIN),
                ..config
            },
            http,
        }
    }

    /// Starts a receiver session that pays deposits to a fresh address of the wallet and may
    /// pay the queue's payouts from them. Returns the session id and the `bitcoin:` URI to give
    /// the sender.
    #[instrument(name = "payjoin.create_session", skip(self), err)]
    pub async fn create_session(
        &self,
        account_id: AccountId,
        wallet_name: String,
        payout_queue_name: String,
        amount: Option<Satoshis>,
    ) -> Result<(PayjoinSessionId, String), PayjoinError> {
        let wallet = self.wallets.find_by_name(account_id, wallet_name).await?;
        let queue = self
            .payout_queues
            .find_by_name(account_id, payout_queue_name)
            .await?;
        let keychain_wallet = wallet.current_keychain_wallet(&self.pool);
        let addr = keychain_wallet.new_external_address().await?;
        let id = PayjoinSessionId::new();

        let new_address = NewAddress::builder()
            .account_id(account_id)
            .wallet_id(wallet.id)
            .keychain_id(keychain_wallet.keychain_id)
            .address(Address::from(addr.address.clone()))
            .kind(bb::KeychainKind::External)
            .address_idx(addr.index)
            .metadata(Some(serde_json::json!({ "payjoin_session_id": id })))
            .build()
            .expect("Couldn't build NewAddress");
        self.addresses.persist_new_address(new_address).await?;

        sqlx::query!(
            r#"INSERT INTO bria_payjoin_sessions
               (id, account_id, wallet_id, keychain_id, payout_queue_id, address)
               VALUES ($1, $2, $3, $4, $5, $6)"#,
            id as PayjoinSessionId,
            account_id as AccountId,
            wallet.id as WalletId,
            keychain_wallet.keychain_id as KeychainId,
            queue.id as PayoutQueueId,
            addr.address.to_string(),
        )
        .execute(&self.pool)
        .await?;

        let pj_address: pj::Address = addr
            .address
            .to_string()
            .parse::<pj::Address<pj::address::NetworkUnchecked>>()
            .map_err(PayjoinError::protocol)?
            .require_network(convert::network_to_pj(wallet.network))
            .map_err(PayjoinError::protocol)?;
        let mut builder = ReceiverBuilder::new(
            pj_address,
            self.config.directory.as_str(),
            self.config.ohttp_keys.clone(),
        )
        .map_err(PayjoinError::protocol)?
        .with_expiration(self.config.expiration);
        if let Some(amount) = amount {
            builder = builder.with_amount(pj::Amount::from_sat(u64::from(amount)));
        }
        let persister = PgSessionPersister::new(self.pool.clone(), id);
        let receiver = builder
            .build()
            .save_async(&persister)
            .await
            .map_err(PayjoinError::protocol)?;
        Ok((id, receiver.pj_uri().to_string()))
    }

    /// Advances a session as far as it can go now: polls for the Original, builds, reserves,
    /// signs and posts the proposal, or checks the chain for the transaction that resolves it.
    ///
    /// `fee_rate` is the rate the session's payout queue would pay for a batch now. Fails with
    /// [`PayjoinError::SessionBusy`] while another call is advancing the same session.
    #[instrument(name = "payjoin.process_session", skip(self), err)]
    pub async fn process_session(
        &self,
        id: PayjoinSessionId,
        fee_rate: bdk::FeeRate,
    ) -> Result<PayjoinSessionStatus, PayjoinError> {
        // Steps post to the directory, sign and reserve. Two callers replaying the same state
        // would repeat those side effects, so a session is advanced by one caller at a time.
        let mut lock = self.pool.begin().await?;
        let locked: bool =
            sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))")
                .bind(id.to_string())
                .fetch_one(&mut *lock)
                .await?;
        if !locked {
            return Err(PayjoinError::SessionBusy);
        }
        let status = self.advance(id, fee_rate).await;
        lock.rollback().await?;
        status
    }

    async fn advance(
        &self,
        id: PayjoinSessionId,
        fee_rate: bdk::FeeRate,
    ) -> Result<PayjoinSessionStatus, PayjoinError> {
        let row = self.find_session(id).await?;
        if row.resolution.is_some() {
            return Ok(closed_status(&row));
        }
        // Once a signed proposal may have left Bria, only a confirmed transaction can release
        // what it reserved, whatever state the protocol session is in or whether it expired.
        if let Some(payjoin_tx_id) = row.payjoin_tx_id {
            if let Some(status) = self.resolve(id, &row).await? {
                return Ok(status);
            }
            if row.closed {
                return Ok(PayjoinSessionStatus::ProposalSent { payjoin_tx_id });
            }
        } else if row.closed {
            return Ok(closed_status(&row));
        }
        let persister = PgSessionPersister::new(self.pool.clone(), id);
        let mut session = match replay_event_log_async(&persister).await {
            Ok((session, _)) => session,
            // The library does not replay a session past its expiration.
            Err(e) => {
                if let Some(payjoin_tx_id) = row.payjoin_tx_id {
                    return Ok(PayjoinSessionStatus::ProposalSent { payjoin_tx_id });
                }
                if self.expired(&row) {
                    self.mark_closed(id).await?;
                    return Ok(PayjoinSessionStatus::Expired);
                }
                return Err(PayjoinError::protocol(e));
            }
        };
        let relay = self.config.ohttp_relay.as_str();

        // On a failed step, carry on from the state the session log now holds if the step
        // moved it to an error or fallback state, and give up otherwise.
        macro_rules! step {
            ($transition:expr) => {
                match $transition.save_async(&persister).await {
                    Ok(next) => next,
                    Err(e) => {
                        tracing::warn!(error = %e, "payjoin session step failed");
                        let (replayed, _) = replay_event_log_async(&persister)
                            .await
                            .map_err(PayjoinError::protocol)?;
                        match replayed {
                            s @ (ReceiveSession::HasReplyableError(_)
                            | ReceiveSession::PendingFallback(_)
                            | ReceiveSession::Closed(_)) => {
                                session = s;
                                continue;
                            }
                            _ => return Err(PayjoinError::protocol(e)),
                        }
                    }
                }
            };
        }
        // Answer without a proposal: the sender's Original becomes the transaction.
        macro_rules! decline {
            ($receiver:expr, $why:expr) => {{
                tracing::info!(reason = %$why, "declining payjoin");
                let pending = $receiver
                    .cancel()
                    .save_async(&persister)
                    .await
                    .map_err(PayjoinError::protocol)?;
                session = ReceiveSession::PendingFallback(pending);
                continue;
            }};
        }

        loop {
            session = match session {
                ReceiveSession::Initialized(r) => {
                    let (req, ctx) = r
                        .create_poll_request(relay)
                        .map_err(PayjoinError::protocol)?;
                    let body = self.post(req).await?;
                    match step!(r.process_response(&body, ctx)) {
                        OptionalTransitionOutcome::Progress(r) => {
                            ReceiveSession::UncheckedOriginalPayload(r)
                        }
                        OptionalTransitionOutcome::Stasis(_) => {
                            return Ok(PayjoinSessionStatus::AwaitingOriginal)
                        }
                    }
                }
                ReceiveSession::UncheckedOriginalPayload(r) => {
                    // Electrum cannot test mempool acceptance, so this checks what it can: every
                    // input of the Original exists and is unspent. An Original that can never
                    // confirm would leave a reservation that nothing on chain resolves.
                    let original = r.extract_tx_to_check_broadcast_suitability();
                    let spendable = self.inputs_unspent(&original).await?;
                    ReceiveSession::MaybeInputsOwned(step!(
                        r.apply_broadcast_suitability(Some(pj::FeeRate::BROADCAST_MIN), spendable)
                    ))
                }
                ReceiveSession::MaybeInputsOwned(r) => {
                    let items: Vec<_> = r.inputs_owned_checklist().collect();
                    let owned = self
                        .owned_outpoints(
                            row.account_id,
                            items.iter().map(|i| convert::outpoint_from_pj(*i.value())),
                        )
                        .await?;
                    let marked = items.into_iter().map(|item| {
                        let is_owned = owned.contains(&convert::outpoint_from_pj(*item.value()));
                        item.mark(is_owned)
                    });
                    ReceiveSession::MaybeInputsSeen(step!(r.apply_inputs_owned_checklist(marked)))
                }
                ReceiveSession::MaybeInputsSeen(r) => {
                    let items: Vec<_> = r.inputs_seen_checklist().collect();
                    let seen = self
                        .record_seen_inputs(
                            row.account_id,
                            id,
                            items.iter().map(|i| convert::outpoint_from_pj(*i.value())),
                        )
                        .await?;
                    let marked = items.into_iter().map(|item| {
                        let was_seen = seen.contains(&convert::outpoint_from_pj(*item.value()));
                        item.mark(was_seen)
                    });
                    ReceiveSession::OutputsUnknown(step!(r.apply_inputs_seen_checklist(marked)))
                }
                ReceiveSession::OutputsUnknown(r) => {
                    let deposit_script = convert::script_to_pj(&row.address);
                    let marked: Vec<_> = r
                        .outputs_owned_checklist()
                        .map(|item| {
                            let is_owned = *item.value() == deposit_script;
                            item.mark(is_owned)
                        })
                        .collect();
                    ReceiveSession::WantsOutputs(step!(r.apply_outputs_owned_checklist(marked)))
                }
                ReceiveSession::WantsOutputs(r) => {
                    // The history read at the start predates an Original received in this call.
                    let (_, history) = replay_event_log_async(&persister)
                        .await
                        .map_err(PayjoinError::protocol)?;
                    let original = history
                        .fallback_tx()
                        .ok_or_else(|| PayjoinError::protocol("session has no Original"))?;
                    let deposit_script = convert::script_to_pj(&row.address);
                    let deposit: u64 = original
                        .output
                        .iter()
                        .filter(|o| o.script_pubkey == deposit_script)
                        .map(|o| o.value.to_sat())
                        .sum();
                    let substitution =
                        r.output_substitution() == payjoin::OutputSubstitution::Enabled;
                    let wallet = self.wallets.find_by_id(row.wallet_id).await?;
                    let keychain_wallet = self.session_keychain(&wallet, row.keychain_id)?;
                    let mut plan = match self
                        .plan_cut_through(&row, &keychain_wallet, deposit, substitution, fee_rate)
                        .await?
                    {
                        Some(plan) => plan,
                        None => decline!(r, "no settled UTXO to contribute"),
                    };
                    plan.original_tx = pj::consensus::encode::serialize_hex(&original);
                    sqlx::query!(
                        r#"UPDATE bria_payjoin_sessions SET plan = $2, modified_at = NOW()
                           WHERE id = $1"#,
                        id as PayjoinSessionId,
                        serde_json::to_value(&plan)?,
                    )
                    .execute(&self.pool)
                    .await?;

                    let mut outputs: Vec<pj::TxOut> = plan
                        .payouts
                        .iter()
                        .map(|p| pj::TxOut {
                            value: pj::Amount::from_sat(p.sats),
                            script_pubkey: convert::script_to_pj(&p.script_pubkey),
                        })
                        .collect();
                    let payouts_total: u64 = plan.payouts.iter().map(|p| p.sats).sum();
                    let drain = if substitution {
                        // The deposit funds the payouts; whatever is left starts the change
                        // output, which the wallet's inputs then top up.
                        let change = keychain_wallet.new_internal_address().await?;
                        let change_script = convert::script_to_pj(&change.address.script_pubkey());
                        outputs.push(pj::TxOut {
                            value: pj::Amount::from_sat(deposit.saturating_sub(payouts_total)),
                            script_pubkey: change_script.clone(),
                        });
                        change_script
                    } else {
                        // The deposit output must stay at least as large, so it takes the
                        // change and the wallet's inputs fund the payouts.
                        outputs.push(pj::TxOut {
                            value: pj::Amount::from_sat(deposit),
                            script_pubkey: deposit_script.clone(),
                        });
                        deposit_script
                    };
                    let replaced = match r.clone().replace_receiver_outputs(outputs, &drain) {
                        Ok(replaced) => replaced,
                        Err(e) => decline!(r, e),
                    };
                    ReceiveSession::WantsInputs(step!(replaced.commit_outputs()))
                }
                ReceiveSession::WantsInputs(r) => {
                    let plan = row_plan(&self.find_session(id).await?)?;
                    let wallet = self.wallets.find_by_id(row.wallet_id).await?;
                    let keychain_wallet = self.session_keychain(&wallet, row.keychain_id)?;
                    let mut inputs = Vec::new();
                    for outpoint in plan.inputs.iter() {
                        inputs.push(self.input_pair(&keychain_wallet, *outpoint).await?);
                    }
                    let contributed = match r.clone().contribute_inputs(inputs) {
                        Ok(contributed) => contributed,
                        Err(e) => decline!(r, e),
                    };
                    ReceiveSession::WantsFeeRange(step!(contributed.commit_inputs()))
                }
                ReceiveSession::WantsFeeRange(r) => {
                    let queue_rate = convert::fee_rate_to_pj(fee_rate);
                    let max_rate =
                        queue_rate.max(convert::fee_rate_to_pj(self.config.max_fee_rate));
                    match r
                        .clone()
                        .apply_fee_range(Some(queue_rate), Some(max_rate))
                        .save_async(&persister)
                        .await
                    {
                        Ok(next) => ReceiveSession::ProvisionalProposal(next),
                        Err(e) => decline!(r, e),
                    }
                }
                ReceiveSession::ProvisionalProposal(r) => {
                    let row = self.find_session(id).await?;
                    let plan = row_plan(&row)?;
                    let wallet = self.wallets.find_by_id(row.wallet_id).await?;
                    let signed = self
                        .sign(row.account_id, &wallet, row.keychain_id, r.psbt_to_sign())
                        .await?;
                    if row.payjoin_tx_id.is_none() {
                        if let Err(e) = self.reserve(id, &row, &plan, &signed).await {
                            decline!(r, e)
                        }
                    }
                    ReceiveSession::PayjoinProposal(step!(r.finalize_signed_proposal(&signed)))
                }
                ReceiveSession::PayjoinProposal(r) => {
                    let (req, ctx) = r
                        .create_post_request(relay)
                        .map_err(PayjoinError::protocol)?;
                    let body = self.post(req).await?;
                    ReceiveSession::Monitor(step!(r.process_response(&body, ctx)))
                }
                ReceiveSession::Monitor(_) => return self.unresolved_status(id).await,
                ReceiveSession::HasReplyableError(r) => {
                    if let Ok((req, ctx)) = r.create_error_request(relay) {
                        if let Ok(body) = self.post(req).await {
                            match r
                                .process_error_response(&body, ctx)
                                .save_async(&persister)
                                .await
                                .map_err(PayjoinError::protocol)?
                            {
                                Some(pending) => {
                                    session = ReceiveSession::PendingFallback(pending);
                                    continue;
                                }
                                None => return self.unresolved_status(id).await,
                            }
                        }
                    }
                    match r
                        .cancel()
                        .save_async(&persister)
                        .await
                        .map_err(PayjoinError::protocol)?
                    {
                        Some(pending) => ReceiveSession::PendingFallback(pending),
                        None => return self.unresolved_status(id).await,
                    }
                }
                ReceiveSession::PendingFallback(r) => {
                    // The sender broadcasts the Original too; whichever copy arrives first wins.
                    self.broadcast(r.fallback_tx()).await;
                    r.close()
                        .save_async(&persister)
                        .await
                        .map_err(PayjoinError::protocol)?;
                    return self.unresolved_status(id).await;
                }
                ReceiveSession::Closed(_) => {
                    let row = self.find_session(id).await?;
                    return Ok(match (row.resolution.is_some(), row.payjoin_tx_id) {
                        (false, Some(payjoin_tx_id)) => {
                            PayjoinSessionStatus::ProposalSent { payjoin_tx_id }
                        }
                        _ => closed_status(&row),
                    });
                }
            };
        }
    }

    /// Status of a session whose protocol side has ended: still waiting on the chain if it
    /// reserved anything, otherwise declined.
    async fn unresolved_status(
        &self,
        id: PayjoinSessionId,
    ) -> Result<PayjoinSessionStatus, PayjoinError> {
        let row = self.find_session(id).await?;
        Ok(match (row.resolution.is_some(), row.payjoin_tx_id) {
            (true, _) => closed_status(&row),
            (false, Some(payjoin_tx_id)) => PayjoinSessionStatus::ProposalSent { payjoin_tx_id },
            (false, None) => PayjoinSessionStatus::Declined,
        })
    }

    /// The keychain a session receives to and spends from. It stays the session's keychain
    /// when the wallet rotates to a new one, so a plan's inputs remain signable.
    fn session_keychain(
        &self,
        wallet: &Wallet,
        keychain_id: KeychainId,
    ) -> Result<KeychainWallet, PayjoinError> {
        wallet
            .keychain_wallets(self.pool.clone())
            .find(|k| k.keychain_id == keychain_id)
            .ok_or_else(|| PayjoinError::protocol("session keychain is not in the wallet"))
    }

    fn expired(&self, row: &SessionRow) -> bool {
        let expiration =
            chrono::Duration::from_std(self.config.expiration).unwrap_or(chrono::Duration::MAX);
        row.created_at + expiration < chrono::Utc::now()
    }

    async fn mark_closed(&self, id: PayjoinSessionId) -> Result<(), PayjoinError> {
        sqlx::query!(
            r#"UPDATE bria_payjoin_sessions SET closed = TRUE, modified_at = NOW() WHERE id = $1"#,
            id as PayjoinSessionId,
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Whether every input of `tx` spends an existing, unspent output.
    async fn inputs_unspent(&self, tx: &pj::Transaction) -> Result<bool, PayjoinError> {
        use electrum_client::ElectrumApi;
        let prevouts: Vec<pj::OutPoint> = tx.input.iter().map(|i| i.previous_output).collect();
        let electrum_url = self.config.electrum_url.clone();
        let unspent = tokio::task::spawn_blocking(move || {
            let client = electrum_client::Client::new(&electrum_url)?;
            for prevout in prevouts {
                let txid = convert::txid_from_pj(prevout.txid);
                let Ok(raw) = client.transaction_get_raw(&txid) else {
                    return Ok(false);
                };
                let prev: pj::Transaction = pj::consensus::deserialize(&raw)
                    .map_err(|e| electrum_client::Error::Message(e.to_string()))?;
                let Some(spent) = prev.output.get(prevout.vout as usize) else {
                    return Ok(false);
                };
                let script = convert::script_from_pj(&spent.script_pubkey);
                let found = client
                    .script_list_unspent(&script)?
                    .iter()
                    .any(|u| u.tx_hash == txid && u.tx_pos == prevout.vout as usize);
                if !found {
                    return Ok(false);
                }
            }
            Ok::<_, electrum_client::Error>(true)
        })
        .await??;
        Ok(unspent)
    }

    /// Chooses payouts and inputs for a proposal: the queue's unbatched payouts of this wallet,
    /// oldest first, each taken if the wallet's settled UTXOs can cover it with the fee for the
    /// weight the wallet adds. Returns `None` if the wallet has no settled UTXO to contribute.
    async fn plan_cut_through(
        &self,
        row: &SessionRow,
        keychain_wallet: &KeychainWallet,
        deposit: u64,
        substitution: bool,
        fee_rate: bdk::FeeRate,
    ) -> Result<Option<CutThroughPlan>, PayjoinError> {
        let mut tx = self.pool.begin().await?;
        let unbatched = self
            .payouts
            .list_unbatched(
                &mut tx,
                row.account_id,
                row.payout_queue_id,
                PayoutSelectionMode::Payout,
            )
            .await?;
        let candidates = self
            .utxos
            .find_payjoin_candidates(&mut tx, row.keychain_id)
            .await?;
        tx.rollback().await?;
        if candidates.is_empty() {
            return Ok(None);
        }
        let payouts: Vec<PlannedPayout> = unbatched
            .into_tx_payouts()
            .remove(&row.wallet_id)
            .unwrap_or_default()
            .into_iter()
            .map(|(id, address, sats)| PlannedPayout {
                id: PayoutId::from(id),
                script_pubkey: address.script_pubkey(),
                sats: u64::from(sats),
            })
            .collect();
        let input_vbytes =
            ((TXIN_BASE_WEIGHT + keychain_wallet.max_satisfaction_weight()) as u64).div_ceil(4);
        // The fee range charges the wallet's added weight at the larger of the queue's rate and
        // the sender's minimum, up to `max_fee_rate`. The sender's minimum is not known here, so
        // the plan budgets for the cap and its change stays above the minimum at any rate.
        let budget_rate = fee_rate
            .as_sat_per_vb()
            .max(self.config.max_fee_rate.as_sat_per_vb());
        // The change output pays to the same descriptor as the session's address.
        let change_vbytes = 8 + 1 + row.address.len() as u64;
        Ok(Some(select(
            &payouts,
            &candidates,
            SelectionParams {
                usable_deposit: if substitution { deposit } else { 0 },
                input_vbytes,
                change_vbytes: if substitution { change_vbytes } else { 0 },
                sats_per_vbyte: budget_rate as f64,
                max_payouts: self.config.max_payouts,
            },
        )))
    }

    async fn input_pair(
        &self,
        keychain_wallet: &KeychainWallet,
        outpoint: bb::OutPoint,
    ) -> Result<InputPair, PayjoinError> {
        let psbt_input = keychain_wallet.psbt_input(outpoint).await?.ok_or_else(|| {
            PayjoinError::protocol(format!("wallet does not know UTXO {outpoint}"))
        })?;
        let psbtin = convert::psbt_input_to_pj(outpoint, psbt_input);
        let txin = pj::TxIn {
            previous_output: convert::outpoint_to_pj(outpoint),
            ..Default::default()
        };
        // P2WPKH and P2TR weights are known from the script; other scripts need the
        // descriptor's worst case.
        InputPair::new(txin.clone(), psbtin.clone(), None).or_else(|_| {
            let weight = TXIN_BASE_WEIGHT + keychain_wallet.max_satisfaction_weight();
            InputPair::new(txin, psbtin, Some(pj::Weight::from_wu(weight as u64)))
                .map_err(PayjoinError::protocol)
        })
    }

    /// Signs the wallet's inputs with every signer of the keychain and finalizes them.
    async fn sign(
        &self,
        account_id: AccountId,
        wallet: &Wallet,
        keychain_id: KeychainId,
        psbt: pj::Psbt,
    ) -> Result<pj::Psbt, PayjoinError> {
        let mut psbt = convert::psbt_from_pj(&psbt);
        for xpubs in wallet.xpubs_for_keychains(&[keychain_id]).into_values() {
            for xpub in xpubs {
                let account_xpub = self.xpubs.find_from_ref(account_id, xpub.id()).await?;
                let mut client = account_xpub
                    .remote_signing_client(self.signer_encryption.key)
                    .await?
                    .ok_or_else(|| {
                        PayjoinError::Signer(format!(
                            "no signer configured for xpub {}",
                            xpub.fingerprint()
                        ))
                    })?;
                psbt = client.sign_psbt(&psbt).await?;
            }
        }
        let keychain_wallet = self.session_keychain(wallet, keychain_id)?;
        let psbt = keychain_wallet.finalize_own_inputs(psbt).await?;
        Ok(convert::psbt_to_pj(&psbt))
    }

    /// Reserves the proposal's payouts and inputs in one database transaction, so that either
    /// the batcher or this proposal can take each of them, never both.
    async fn reserve(
        &self,
        id: PayjoinSessionId,
        row: &SessionRow,
        plan: &CutThroughPlan,
        signed: &pj::Psbt,
    ) -> Result<(), PayjoinError> {
        let unsigned_tx = &signed.unsigned_tx;
        let tx_id = convert::txid_from_pj(unsigned_tx.compute_txid());
        let mut used = HashSet::new();
        let mut payout_outpoints = HashMap::new();
        for payout in plan.payouts.iter() {
            let script = convert::script_to_pj(&payout.script_pubkey);
            let vout = unsigned_tx
                .output
                .iter()
                .enumerate()
                .position(|(vout, o)| {
                    !used.contains(&vout)
                        && o.script_pubkey == script
                        && o.value.to_sat() == payout.sats
                })
                .ok_or_else(|| PayjoinError::protocol("payout missing from proposal"))?;
            used.insert(vout);
            payout_outpoints.insert(
                payout.id,
                bb::OutPoint {
                    txid: tx_id,
                    vout: vout as u32,
                },
            );
        }
        let inputs: Vec<_> = plan.inputs.iter().map(|o| (row.keychain_id, *o)).collect();

        let mut tx = self.pool.begin().await?;
        self.payouts
            .reserve_for_payjoin(&mut tx, row.account_id, id, &payout_outpoints)
            .await?;
        self.utxos
            .reserve_for_payjoin(&mut tx, row.account_id, id, &inputs)
            .await?;
        sqlx::query!(
            r#"UPDATE bria_payjoin_sessions SET payjoin_tx_id = $2, modified_at = NOW()
               WHERE id = $1"#,
            id as PayjoinSessionId,
            tx_id.to_string(),
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Looks on chain for a transaction spending an input of the Original or an input the wallet
    /// contributed. Once one has `resolution_depth` confirmations, records the payouts as paid
    /// if it is the Payjoin, or releases the payouts and inputs otherwise, since the Payjoin can
    /// then never confirm. Returns `None` while nothing is confirmed deeply enough.
    ///
    /// If nothing spends those inputs after the session expired, the sender may never
    /// broadcast. The Original is still valid, so the wallet broadcasts it; once it confirms,
    /// the payouts are released.
    async fn resolve(
        &self,
        id: PayjoinSessionId,
        row: &SessionRow,
    ) -> Result<Option<PayjoinSessionStatus>, PayjoinError> {
        let plan = row_plan(row)?;
        let original: pj::Transaction = pj::consensus::encode::deserialize_hex(&plan.original_tx)
            .map_err(PayjoinError::protocol)?;
        let payjoin_tx_id = row
            .payjoin_tx_id
            .ok_or_else(|| PayjoinError::protocol("session reserved nothing"))?;
        let watched: Vec<pj::OutPoint> = original
            .input
            .iter()
            .map(|i| i.previous_output)
            .chain(plan.inputs.iter().map(|o| convert::outpoint_to_pj(*o)))
            .collect();
        let Some((spend, confirmations)) = self.find_spend(watched).await? else {
            if self.expired(row) {
                self.broadcast(&original).await;
            }
            return Ok(None);
        };
        // A transaction in the mempool can still be replaced by the other one.
        if confirmations < self.config.resolution_depth.max(1) {
            return Ok(None);
        }
        // Signatures change a legacy input's script_sig and so the txid; the proposal is
        // identified by its txid without them.
        let is_payjoin = convert::txid_from_pj(txid_without_script_sigs(&spend)) == payjoin_tx_id;
        let label = if is_payjoin {
            "payjoin"
        } else if txid_without_script_sigs(&spend) == txid_without_script_sigs(&original) {
            "fallback"
        } else {
            "conflict"
        };
        let tx_id = convert::txid_from_pj(spend.compute_txid());

        let mut tx = self.pool.begin().await?;
        // Resolve once: a session resolved by an earlier call, possibly one that failed before
        // returning, keeps that resolution.
        let resolved = sqlx::query!(
            r#"SELECT resolution FROM bria_payjoin_sessions WHERE id = $1 FOR UPDATE"#,
            id as PayjoinSessionId,
        )
        .fetch_one(&mut *tx)
        .await?
        .resolution;
        if resolved.is_some() {
            tx.rollback().await?;
            return Ok(Some(closed_status(&self.find_session(id).await?)));
        }
        let status = if is_payjoin {
            self.payouts
                .paid_by_payjoin(&mut tx, row.account_id, id, tx_id)
                .await?;
            PayjoinSessionStatus::PaidByPayjoin { tx_id }
        } else {
            self.payouts
                .release_payjoin_reservation(&mut tx, row.account_id, id)
                .await?;
            self.utxos.release_payjoin_reservation(&mut tx, id).await?;
            PayjoinSessionStatus::Released { tx_id }
        };
        sqlx::query!(
            r#"UPDATE bria_payjoin_sessions SET resolution = $2, closed = TRUE, modified_at = NOW()
               WHERE id = $1"#,
            id as PayjoinSessionId,
            format!("{label}:{tx_id}"),
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;

        // Close the protocol session as well where its log still replays. An expired session
        // does not replay, and one resolved by a spend of the wallet's inputs alone does not
        // classify; the session row is closed either way.
        let persister = PgSessionPersister::new(self.pool.clone(), id);
        if let Ok((session, _)) = replay_event_log_async(&persister).await {
            if let Some(resolution) = session.classify_tx(&spend) {
                let _ = session.close(resolution).save_async(&persister).await;
            }
        }
        Ok(Some(status))
    }

    /// The most-confirmed transaction spending any of `prevouts`, with its confirmations.
    async fn find_spend(
        &self,
        prevouts: Vec<pj::OutPoint>,
    ) -> Result<Option<(pj::Transaction, u32)>, PayjoinError> {
        use electrum_client::ElectrumApi;
        let electrum_url = self.config.electrum_url.clone();
        let found = tokio::task::spawn_blocking(move || {
            let client = electrum_client::Client::new(&electrum_url)?;
            let tip = client.block_headers_subscribe()?.height as i64;
            let mut best: Option<(pj::Transaction, u32)> = None;
            for prevout in prevouts {
                let Ok(raw) = client.transaction_get_raw(&convert::txid_from_pj(prevout.txid))
                else {
                    continue;
                };
                let prev: pj::Transaction = pj::consensus::deserialize(&raw)
                    .map_err(|e| electrum_client::Error::Message(e.to_string()))?;
                let Some(spent) = prev.output.get(prevout.vout as usize) else {
                    continue;
                };
                let script = convert::script_from_pj(&spent.script_pubkey);
                for entry in client.script_get_history(&script)? {
                    let tx: pj::Transaction =
                        pj::consensus::deserialize(&client.transaction_get_raw(&entry.tx_hash)?)
                            .map_err(|e| electrum_client::Error::Message(e.to_string()))?;
                    if !tx.input.iter().any(|i| i.previous_output == prevout) {
                        continue;
                    }
                    let height = entry.height as i64;
                    let confirmations = if height > 0 {
                        (tip - height + 1).max(0) as u32
                    } else {
                        0
                    };
                    if best.as_ref().is_none_or(|(_, c)| confirmations > *c) {
                        best = Some((tx, confirmations));
                    }
                }
            }
            Ok::<_, electrum_client::Error>(best)
        })
        .await??;
        Ok(found)
    }

    /// Broadcasts `tx`, ignoring failure: it may be in the mempool or confirmed already.
    async fn broadcast(&self, tx: &pj::Transaction) {
        let raw = pj::consensus::serialize(tx);
        let electrum_url = self.config.electrum_url.clone();
        let _ = tokio::task::spawn_blocking(move || {
            use electrum_client::ElectrumApi;
            electrum_client::Client::new(&electrum_url)
                .and_then(|c| c.transaction_broadcast_raw(&raw))
        })
        .await;
    }

    async fn post(&self, req: payjoin::Request) -> Result<Vec<u8>, PayjoinError> {
        let res = self
            .http
            .post(req.url)
            .header("Content-Type", req.content_type)
            .body(req.body)
            .send()
            .await?;
        Ok(res.bytes().await?.to_vec())
    }

    async fn owned_outpoints(
        &self,
        account_id: AccountId,
        outpoints: impl Iterator<Item = bb::OutPoint>,
    ) -> Result<HashSet<bb::OutPoint>, PayjoinError> {
        let (tx_ids, vouts): (Vec<String>, Vec<i32>) = outpoints
            .map(|o| (o.txid.to_string(), o.vout as i32))
            .unzip();
        let rows = sqlx::query!(
            r#"SELECT u.tx_id, u.vout FROM bria_utxos u
               JOIN UNNEST($2::VARCHAR[], $3::INTEGER[]) AS o(tx_id, vout)
               ON u.tx_id = o.tx_id AND u.vout = o.vout
               WHERE u.account_id = $1"#,
            account_id as AccountId,
            &tx_ids[..],
            &vouts[..],
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| bb::OutPoint {
                txid: r.tx_id.parse().expect("invalid txid in bria_utxos"),
                vout: r.vout as u32,
            })
            .collect())
    }

    /// Records the Original's inputs against this session and returns those another session
    /// recorded first.
    async fn record_seen_inputs(
        &self,
        account_id: AccountId,
        id: PayjoinSessionId,
        outpoints: impl Iterator<Item = bb::OutPoint>,
    ) -> Result<HashSet<bb::OutPoint>, PayjoinError> {
        let mut seen = HashSet::new();
        let mut tx = self.pool.begin().await?;
        for outpoint in outpoints {
            sqlx::query!(
                r#"INSERT INTO bria_payjoin_seen_inputs (account_id, tx_id, vout, payjoin_session_id)
                   VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING"#,
                account_id as AccountId,
                outpoint.txid.to_string(),
                outpoint.vout as i32,
                id as PayjoinSessionId,
            )
            .execute(&mut *tx)
            .await?;
            let first = sqlx::query!(
                r#"SELECT payjoin_session_id FROM bria_payjoin_seen_inputs
                   WHERE account_id = $1 AND tx_id = $2 AND vout = $3"#,
                account_id as AccountId,
                outpoint.txid.to_string(),
                outpoint.vout as i32,
            )
            .fetch_one(&mut *tx)
            .await?;
            if first.payjoin_session_id != uuid::Uuid::from(id) {
                seen.insert(outpoint);
            }
        }
        tx.commit().await?;
        Ok(seen)
    }

    async fn find_session(&self, id: PayjoinSessionId) -> Result<SessionRow, PayjoinError> {
        let row = sqlx::query!(
            r#"SELECT account_id, wallet_id, keychain_id, payout_queue_id, address, plan,
                      payjoin_tx_id, resolution, closed, created_at
               FROM bria_payjoin_sessions WHERE id = $1"#,
            id as PayjoinSessionId,
        )
        .fetch_optional(&self.pool)
        .await?
        .ok_or(PayjoinError::SessionNotFound)?;
        let address: bb::BdkAddress<bb::NetworkUnchecked> =
            row.address.parse().map_err(PayjoinError::protocol)?;
        Ok(SessionRow {
            account_id: AccountId::from(row.account_id),
            wallet_id: WalletId::from(row.wallet_id),
            keychain_id: KeychainId::from(row.keychain_id),
            payout_queue_id: PayoutQueueId::from(row.payout_queue_id),
            address: address.payload.script_pubkey(),
            plan: row.plan.map(serde_json::from_value).transpose()?,
            payjoin_tx_id: row
                .payjoin_tx_id
                .map(|t| t.parse())
                .transpose()
                .map_err(PayjoinError::protocol)?,
            resolution: row.resolution,
            closed: row.closed,
            created_at: row.created_at,
        })
    }
}

/// The txid of `tx` with every script_sig emptied, as in the unsigned proposal.
fn txid_without_script_sigs(tx: &pj::Transaction) -> pj::Txid {
    let mut tx = tx.clone();
    for input in tx.input.iter_mut() {
        input.script_sig = pj::ScriptBuf::new();
    }
    tx.compute_txid()
}

fn row_plan(row: &SessionRow) -> Result<CutThroughPlan, PayjoinError> {
    row.plan
        .clone()
        .ok_or_else(|| PayjoinError::protocol("session has no cut-through plan"))
}

fn closed_status(row: &SessionRow) -> PayjoinSessionStatus {
    let resolved = row
        .resolution
        .as_deref()
        .and_then(|r| r.split_once(':'))
        .and_then(|(label, tx_id)| Some((label, tx_id.parse().ok()?)));
    match resolved {
        Some(("payjoin", tx_id)) => PayjoinSessionStatus::PaidByPayjoin { tx_id },
        Some((_, tx_id)) => PayjoinSessionStatus::Released { tx_id },
        None => PayjoinSessionStatus::Closed,
    }
}

struct SelectionParams {
    /// Deposit value available to fund payouts: all of it when the receiver output may be
    /// replaced, none when it must be kept.
    usable_deposit: u64,
    input_vbytes: u64,
    change_vbytes: u64,
    sats_per_vbyte: f64,
    max_payouts: usize,
}

/// Greedy selection over payouts in queue order and candidates largest first. A payout is taken
/// if some prefix of the candidates covers the payouts taken so far, the fee for every input and
/// output the wallet adds, and a minimum change, net of the usable deposit.
fn select(
    payouts: &[PlannedPayout],
    candidates: &[PayjoinCandidateUtxo],
    params: SelectionParams,
) -> CutThroughPlan {
    let output_vbytes = |p: &PlannedPayout| 8 + 1 + p.script_pubkey.len() as u64;
    // Smallest number of candidates covering `payouts_total` plus the fees, or `None`.
    let inputs_needed = |payouts_total: u64, payouts_vbytes: u64| -> Option<usize> {
        let mut sum = 0u64;
        for (n, utxo) in candidates.iter().enumerate() {
            sum += u64::from(utxo.value);
            let vbytes =
                params.input_vbytes * (n as u64 + 1) + payouts_vbytes + params.change_vbytes;
            let fee = (vbytes as f64 * params.sats_per_vbyte).ceil() as u64;
            if sum + params.usable_deposit >= payouts_total + fee + MIN_CHANGE_SATS {
                return Some(n + 1);
            }
        }
        None
    };

    let mut taken: Vec<PlannedPayout> = Vec::new();
    let (mut total, mut vbytes) = (0u64, 0u64);
    for payout in payouts {
        if taken.len() >= params.max_payouts {
            break;
        }
        if inputs_needed(total + payout.sats, vbytes + output_vbytes(payout)).is_some() {
            total += payout.sats;
            vbytes += output_vbytes(payout);
            taken.push(payout.clone());
        }
    }
    // With no payout taken this is a plain Payjoin, which still needs one input.
    let n_inputs = inputs_needed(total, vbytes).unwrap_or(1).max(1);
    CutThroughPlan {
        original_tx: String::new(),
        payouts: taken,
        inputs: candidates
            .iter()
            .take(n_inputs)
            .map(|u| u.outpoint)
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn payout(sats: u64) -> PlannedPayout {
        PlannedPayout {
            id: PayoutId::new(),
            script_pubkey: bb::ScriptBuf::from(vec![0u8; 22]),
            sats,
        }
    }

    fn utxo(vout: u32, sats: u64) -> PayjoinCandidateUtxo {
        PayjoinCandidateUtxo {
            keychain_id: KeychainId::new(),
            outpoint: bb::OutPoint {
                txid: "4010e27ff7dc6d9c66a5657e6b3d94b4c4e394d968398d16fefe4637463d194d"
                    .parse()
                    .unwrap(),
                vout,
            },
            value: Satoshis::from(sats),
            script_pubkey: bb::ScriptBuf::from(vec![0u8; 22]),
        }
    }

    fn params(usable_deposit: u64) -> SelectionParams {
        SelectionParams {
            usable_deposit,
            input_vbytes: 68,
            change_vbytes: 31,
            sats_per_vbyte: 2.0,
            max_payouts: 10,
        }
    }

    #[test]
    fn deposit_funds_payouts() {
        let plan = select(
            &[payout(40_000), payout(30_000)],
            &[utxo(0, 10_000)],
            params(100_000),
        );
        assert_eq!(plan.payouts.len(), 2);
        assert_eq!(plan.inputs.len(), 1);
    }

    #[test]
    fn skips_payout_the_wallet_cannot_cover_and_takes_later_ones() {
        let plan = select(
            &[payout(500_000), payout(30_000)],
            &[utxo(0, 50_000)],
            params(10_000),
        );
        assert_eq!(plan.payouts.len(), 1);
        assert_eq!(plan.payouts[0].sats, 30_000);
    }

    #[test]
    fn adds_inputs_until_payouts_are_covered() {
        let plan = select(
            &[payout(150_000)],
            &[utxo(0, 100_000), utxo(1, 60_000), utxo(2, 50_000)],
            params(0),
        );
        assert_eq!(plan.payouts.len(), 1);
        assert_eq!(plan.inputs.len(), 2);
    }

    #[test]
    fn plain_payjoin_when_no_payout_fits() {
        let plan = select(&[payout(1_000_000)], &[utxo(0, 5_000)], params(1_000));
        assert!(plan.payouts.is_empty());
        assert_eq!(plan.inputs.len(), 1);
    }

    #[test]
    fn respects_max_payouts() {
        let payouts: Vec<_> = (0..5).map(|_| payout(1_000)).collect();
        let plan = select(
            &payouts,
            &[utxo(0, 1_000_000)],
            SelectionParams {
                max_payouts: 3,
                ..params(0)
            },
        );
        assert_eq!(plan.payouts.len(), 3);
    }
}
