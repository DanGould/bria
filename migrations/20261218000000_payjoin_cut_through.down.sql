ALTER TABLE bria_utxos DROP COLUMN payjoin_session_id;
ALTER TABLE bria_payouts DROP COLUMN payjoin_session_id;
DROP TABLE bria_payjoin_seen_inputs;
DROP TABLE bria_payjoin_session_events;
DROP TABLE bria_payjoin_sessions;
