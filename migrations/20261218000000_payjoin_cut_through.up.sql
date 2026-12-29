CREATE TABLE bria_payjoin_sessions (
  id UUID PRIMARY KEY NOT NULL,
  account_id UUID REFERENCES bria_accounts(id) NOT NULL,
  wallet_id UUID REFERENCES bria_wallets(id) NOT NULL,
  keychain_id UUID NOT NULL,
  payout_queue_id UUID REFERENCES bria_payout_queues(id) NOT NULL,
  address VARCHAR NOT NULL,
  plan JSONB DEFAULT NULL,
  payjoin_tx_id VARCHAR DEFAULT NULL,
  resolution VARCHAR DEFAULT NULL,
  closed BOOLEAN NOT NULL DEFAULT FALSE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  modified_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE bria_payjoin_session_events (
  id UUID REFERENCES bria_payjoin_sessions(id) NOT NULL,
  sequence INT NOT NULL,
  event JSONB NOT NULL,
  recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE(id, sequence)
);

CREATE TABLE bria_payjoin_seen_inputs (
  account_id UUID REFERENCES bria_accounts(id) NOT NULL,
  tx_id VARCHAR NOT NULL,
  vout INTEGER NOT NULL,
  payjoin_session_id UUID REFERENCES bria_payjoin_sessions(id) NOT NULL,
  UNIQUE(account_id, tx_id, vout)
);

ALTER TABLE bria_payouts
  ADD COLUMN payjoin_session_id UUID REFERENCES bria_payjoin_sessions(id) DEFAULT NULL;
ALTER TABLE bria_utxos
  ADD COLUMN payjoin_session_id UUID REFERENCES bria_payjoin_sessions(id) DEFAULT NULL;
