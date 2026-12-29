use thiserror::Error;

use crate::{
    address::error::AddressError, bdk::error::BdkError, payout::error::PayoutError,
    payout_queue::error::PayoutQueueError, utxo::error::UtxoError, wallet::error::WalletError,
    xpub::error::XPubError, xpub::SigningClientError,
};

#[derive(Error, Debug)]
pub enum PayjoinError {
    #[error("PayjoinError - Sqlx: {0}")]
    Sqlx(#[from] sqlx::Error),
    #[error("PayjoinError - Session not found")]
    SessionNotFound,
    #[error("PayjoinError - Session busy: another call is advancing it")]
    SessionBusy,
    #[error("PayjoinError - Payjoin protocol: {0}")]
    Protocol(String),
    #[error("PayjoinError - Directory request: {0}")]
    Http(#[from] reqwest::Error),
    #[error("PayjoinError - Electrum: {0}")]
    Electrum(#[from] electrum_client::Error),
    #[error("PayjoinError - Signer: {0}")]
    Signer(String),
    #[error("PayjoinError - Address: {0}")]
    Address(#[from] AddressError),
    #[error("PayjoinError - Bdk: {0}")]
    Bdk(#[from] BdkError),
    #[error("PayjoinError - Payout: {0}")]
    Payout(#[from] PayoutError),
    #[error("PayjoinError - PayoutQueue: {0}")]
    PayoutQueue(#[from] PayoutQueueError),
    #[error("PayjoinError - Utxo: {0}")]
    Utxo(#[from] UtxoError),
    #[error("PayjoinError - Wallet: {0}")]
    Wallet(#[from] WalletError),
    #[error("PayjoinError - XPub: {0}")]
    XPub(#[from] XPubError),
    #[error("PayjoinError - Join: {0}")]
    Join(#[from] tokio::task::JoinError),
    #[error("PayjoinError - Serde: {0}")]
    Serde(#[from] serde_json::Error),
}

impl PayjoinError {
    pub(super) fn protocol(e: impl std::fmt::Display) -> Self {
        Self::Protocol(e.to_string())
    }
}

impl From<SigningClientError> for PayjoinError {
    fn from(e: SigningClientError) -> Self {
        Self::Signer(e.to_string())
    }
}
