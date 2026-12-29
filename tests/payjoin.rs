mod helpers;

use std::{
    collections::{HashMap, HashSet},
    str::FromStr,
    time::Duration,
};

use anyhow::{anyhow, Context};
use bdk::bitcoin::{
    bip32::{DerivationPath, ExtendedPrivKey, ExtendedPubKey},
    secp256k1::{rand::RngCore, Secp256k1},
};
use bitcoincore_rpc::{Client as BitcoindClient, RpcApi};
use payjoin::{
    persist::{InMemoryPersister, OptionalTransitionOutcome},
    send::v2::SenderBuilder,
    PjParam, Uri,
};
use serde_json::{json, Value};
use serial_test::serial;

use bria::{
    app::*,
    payjoin::{PayjoinConfig, PayjoinCutThrough, PayjoinSessionStatus},
    payout::{PayoutSelectionMode, Payouts},
    payout_queue::*,
    primitives::*,
    profile::Profile,
    xpub::*,
};

const QUEUE_RATE_SAT_VB: f32 = 2.0;
const RESOLUTION_DEPTH: u32 = 2;
const SESSION_EXPIRATION: Duration = Duration::from_secs(600);

/// A mailroom acting as payjoin directory, and a second one acting as OHTTP relay, both on
/// localhost. The directory serves TLS with a self-signed certificate the relay trusts.
struct Mailroom {
    directory: url::Url,
    relay: url::Url,
    ohttp_keys: payjoin::OhttpKeys,
    _dirs: Vec<tempfile::TempDir>,
}

impl Mailroom {
    async fn start() -> anyhow::Result<Self> {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()])?;
        let cert_der = cert.cert.der().to_vec();
        let mut root_store = rustls::RootCertStore::empty();
        root_store.add(rustls::pki_types::CertificateDer::from(cert_der.clone()))?;

        let directory_dir = tempfile::tempdir()?;
        let config = payjoin_mailroom::config::Config::new(
            "127.0.0.1:0".parse().expect("valid listener address"),
            directory_dir.path().to_path_buf(),
            Duration::from_secs(2),
            None,
        );
        let tls = axum_server::tls_rustls::RustlsConfig::from_der(
            vec![cert_der.clone()],
            cert.key_pair.serialize_der(),
        )
        .await?;
        let (directory_port, _) =
            payjoin_mailroom::serve_manual_tls(config, Some(tls), root_store.clone(), None).await?;

        let relay_dir = tempfile::tempdir()?;
        let config = payjoin_mailroom::config::Config::new(
            "127.0.0.1:0".parse().expect("valid listener address"),
            relay_dir.path().to_path_buf(),
            Duration::from_secs(2),
            None,
        );
        let (relay_port, _) =
            payjoin_mailroom::serve_manual_tls(config, None, root_store, None).await?;

        let directory = url::Url::parse(&format!("https://127.0.0.1:{directory_port}"))?;
        let relay = url::Url::parse(&format!("http://127.0.0.1:{relay_port}"))?;
        // The directory's OHTTP keys, fetched through the relay as a client would.
        let keys_client = reqwest::Client::builder()
            .add_root_certificate(reqwest::tls::Certificate::from_der(&cert_der)?)
            .proxy(reqwest::Proxy::all(relay.as_str())?)
            .http1_only()
            .timeout(Duration::from_secs(10))
            .build()?;
        let keys_url = directory.join("/.well-known/ohttp-gateway")?;
        let mut ohttp_keys = None;
        for _ in 0..20 {
            match fetch_ohttp_keys(&keys_client, &keys_url).await {
                Ok(keys) => {
                    ohttp_keys = Some(keys);
                    break;
                }
                Err(e) => {
                    eprintln!("fetching OHTTP keys: {e:?}");
                    tokio::time::sleep(Duration::from_millis(250)).await
                }
            }
        }
        Ok(Self {
            directory,
            relay,
            ohttp_keys: ohttp_keys.ok_or_else(|| anyhow!("directory did not serve OHTTP keys"))?,
            _dirs: vec![directory_dir, relay_dir],
        })
    }
}

async fn fetch_ohttp_keys(
    client: &reqwest::Client,
    url: &url::Url,
) -> anyhow::Result<payjoin::OhttpKeys> {
    let res = client
        .get(url.as_str())
        .header("Accept", "application/ohttp-keys")
        .send()
        .await?
        .error_for_status()?;
    payjoin::OhttpKeys::decode(&res.bytes().await?).map_err(|e| anyhow!("{e}"))
}

fn rpc(wallet: Option<&str>) -> anyhow::Result<BitcoindClient> {
    let url = match wallet {
        Some(w) => format!("{}/wallet/{w}", helpers::bitcoind_rpc()),
        None => helpers::bitcoind_rpc(),
    };
    // Wallet writes can take many seconds on a busy disk, longer than the default timeout.
    let transport = bitcoincore_rpc::jsonrpc::simple_http::SimpleHttpTransport::builder()
        .url(&url)?
        .timeout(Duration::from_secs(120))
        .auth("rpcuser", Some("rpcpassword"))
        .build();
    Ok(BitcoindClient::from_jsonrpc(
        bitcoincore_rpc::jsonrpc::Client::with_transport(transport),
    ))
}

/// A bitcoind wallet with mature coinbase outputs, shared across tests, that funds the others.
fn miner_wallet() -> anyhow::Result<BitcoindClient> {
    let root = rpc(None)?;
    let miner = rpc(Some("miner"))?;
    // Tests in other processes share the wallet and may be creating or loading it right now,
    // which fails these calls until they are done.
    let mut balance = miner.get_balance(None, None);
    for _ in 0..60 {
        if balance.is_ok() {
            break;
        }
        let _ = root.create_wallet("miner", None, None, None, None);
        let _ = root.load_wallet("miner");
        std::thread::sleep(Duration::from_millis(500));
        balance = miner.get_balance(None, None);
    }
    if balance.context("miner wallet did not load")? < bdk::bitcoin::Amount::from_btc(1.0)? {
        helpers::gen_blocks(&miner, 101)?;
    }
    Ok(miner)
}

fn random_name(prefix: &str) -> String {
    format!(
        "{prefix}_{:08x}",
        bdk::bitcoin::secp256k1::rand::thread_rng().next_u32()
    )
}

/// Creates a Bria wallet over a fresh key, with a bitcoind wallet holding the private key as
/// its remote signer. Returns the wallet name and the signer's bitcoind wallet name.
async fn wallet_with_fresh_signer(
    app: &App,
    profile: &Profile,
) -> anyhow::Result<(String, String)> {
    let secp = Secp256k1::new();
    let mut seed = [0u8; 32];
    bdk::bitcoin::secp256k1::rand::thread_rng().fill_bytes(&mut seed);
    let master = ExtendedPrivKey::new_master(bdk::bitcoin::Network::Regtest, &seed)?;
    let path = DerivationPath::from_str("m/84'/1'/0'")?;
    let account = master.derive_priv(&secp, &path)?;
    let tpub = ExtendedPubKey::from_priv(&secp, &account);
    let origin = format!("[{}/84'/1'/0']", master.fingerprint(&secp));

    let root = rpc(None)?;
    let signer_wallet = random_name("signer");
    root.create_wallet(&signer_wallet, None, None, None, None)?;
    let signer = rpc(Some(&signer_wallet))?;
    let mut public = Vec::new();
    for (branch, internal) in [(0, false), (1, true)] {
        let private = format!("wpkh({origin}{account}/{branch}/*)");
        let info: Value = root.call("getdescriptorinfo", &[json!(private)])?;
        let checksum = info["checksum"].as_str().expect("checksum");
        let imported: Value = signer.call(
            "importdescriptors",
            &[json!([{
                "desc": format!("{private}#{checksum}"),
                "active": true,
                "internal": internal,
                "timestamp": "now",
            }])],
        )?;
        assert!(
            imported[0]["success"].as_bool().unwrap_or(false),
            "{imported}"
        );
        let info: Value = root.call(
            "getdescriptorinfo",
            &[json!(format!("wpkh({origin}{tpub}/{branch}/*)"))],
        )?;
        public.push(info["descriptor"].as_str().expect("descriptor").to_string());
    }

    let wallet_name = random_name("wallet");
    let (_, fingerprints) = app
        .create_descriptors_wallet(
            profile,
            wallet_name.clone(),
            public[0].clone(),
            public[1].clone(),
        )
        .await?;
    for fingerprint in fingerprints {
        app.set_signer_config(
            profile,
            fingerprint.to_string(),
            SignerConfig::Bitcoind(BitcoindSignerConfig {
                endpoint: format!("{}/wallet/{signer_wallet}", helpers::bitcoind_rpc()),
                rpc_user: "rpcuser".to_string(),
                rpc_password: "rpcpassword".to_string(),
            }),
        )
        .await?;
    }
    Ok((wallet_name, signer_wallet))
}

async fn wait_for<T, F, Fut>(what: &str, secs: u64, mut f: F) -> anyhow::Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<Option<T>>>,
{
    for _ in 0..secs * 2 {
        if let Some(v) = f().await? {
            return Ok(v);
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Err(anyhow!("timed out waiting for {what}"))
}

/// Funds the wallet with one UTXO per amount and waits until Bria has settled them all.
async fn fund_and_settle(
    app: &App,
    profile: &Profile,
    wallet_name: &str,
    miner: &BitcoindClient,
    amounts: &[u64],
) -> anyhow::Result<()> {
    for amount in amounts {
        let (_, addr) = app
            .new_address(profile, wallet_name.to_string(), None, None)
            .await?;
        let addr = bdk::bitcoin::Address::from_str(&addr.to_string())?.assume_checked();
        miner.send_to_address(
            &addr,
            bdk::bitcoin::Amount::from_sat(*amount),
            None,
            None,
            None,
            None,
            None,
            None,
        )?;
    }
    helpers::gen_blocks(miner, 3)?;
    wait_for("wallet UTXOs to settle", 60, || async move {
        let (_, keychains) = app.list_utxos(profile, wallet_name.to_string()).await?;
        let settled = keychains
            .iter()
            .flat_map(|k| k.utxos.iter())
            .filter(|u| u.utxo_settled_ledger_tx_id.is_some())
            .count();
        Ok((settled == amounts.len()).then_some(()))
    })
    .await
}

struct Sender {
    rpc: BitcoindClient,
    original_hex: String,
    persister: InMemoryPersister<payjoin::send::v2::SessionEvent>,
    polling: Option<payjoin::send::v2::Sender<payjoin::send::v2::PollingForProposal>>,
}

impl Sender {
    /// Builds and signs the Original for the URI at `sat_per_vb`, which is also the minimum fee
    /// rate the sender accepts for the proposal, and posts it to the directory.
    async fn post_original(
        rpc: BitcoindClient,
        uri: &str,
        deposit_sats: u64,
        sat_per_vb: u32,
        relay: &url::Url,
        http: &reqwest::Client,
    ) -> anyhow::Result<Self> {
        let pj_uri = Uri::from_str(uri)
            .map_err(|e| anyhow!("{e}"))?
            .assume_checked()
            .check_pj_supported()
            .map_err(|_| anyhow!("URI does not support payjoin"))?;
        let PjParam::V2(pj_param) = pj_uri.extras().pj_param() else {
            return Err(anyhow!("expected a BIP 77 URI"));
        };
        let amount_btc = deposit_sats as f64 / 100_000_000.0;
        let funded: Value = rpc.call(
            "walletcreatefundedpsbt",
            &[
                json!([]),
                json!([{ pj_uri.address().to_string(): amount_btc }]),
                json!(0),
                json!({ "feeRate": sat_per_vb as f64 / 100_000.0, "lockUnspents": true }),
            ],
        )?;
        let processed: Value = rpc.call(
            "walletprocesspsbt",
            &[
                funded["psbt"].clone(),
                json!(true),
                json!("ALL"),
                json!(false),
            ],
        )?;
        let finalized: Value = rpc.call("finalizepsbt", &[processed["psbt"].clone()])?;
        let original_hex = finalized["hex"]
            .as_str()
            .expect("finalized Original")
            .to_string();
        let psbt = payjoin::bitcoin::Psbt::from_str(processed["psbt"].as_str().expect("psbt"))?;

        let persister = InMemoryPersister::default();
        let with_reply_key =
            SenderBuilder::from_parts(psbt, pj_param, pj_uri.address(), pj_uri.amount())
                .build_recommended(payjoin::bitcoin::FeeRate::from_sat_per_vb_u32(sat_per_vb))?
                .save(&persister)?;
        let (req, ctx) = with_reply_key.create_v2_post_request(relay.as_str())?;
        let res = post(http, req).await?;
        let polling = with_reply_key
            .process_response(&res, ctx)
            .save(&persister)?;
        Ok(Self {
            rpc,
            original_hex,
            persister,
            polling: Some(polling),
        })
    }

    /// Polls for the proposal. The sender library's checks pass when this returns `Some`.
    async fn poll_proposal(
        &mut self,
        relay: &url::Url,
        http: &reqwest::Client,
    ) -> anyhow::Result<Option<payjoin::bitcoin::Psbt>> {
        let polling = self.polling.take().expect("sender is polling");
        let (req, ctx) = polling.create_poll_request(relay.as_str())?;
        let res = post(http, req).await?;
        match polling.process_response(&res, ctx).save(&self.persister)? {
            OptionalTransitionOutcome::Progress(psbt) => Ok(Some(psbt)),
            OptionalTransitionOutcome::Stasis(polling) => {
                self.polling = Some(polling);
                Ok(None)
            }
        }
    }

    fn sign_and_broadcast(&self, proposal: &payjoin::bitcoin::Psbt) -> anyhow::Result<String> {
        let processed: Value = self
            .rpc
            .call("walletprocesspsbt", &[json!(proposal.to_string())])?;
        let finalized: Value = self
            .rpc
            .call("finalizepsbt", &[processed["psbt"].clone()])?;
        assert!(
            finalized["complete"].as_bool().unwrap_or(false),
            "{finalized}"
        );
        let hex = finalized["hex"].as_str().expect("hex").to_string();
        let txid: String = self.rpc.call("sendrawtransaction", &[json!(hex)])?;
        Ok(txid)
    }

    fn broadcast_original(&self) -> anyhow::Result<String> {
        Ok(self
            .rpc
            .call("sendrawtransaction", &[json!(self.original_hex)])?)
    }
}

async fn post(http: &reqwest::Client, req: payjoin::Request) -> anyhow::Result<Vec<u8>> {
    let res = http
        .post(req.url)
        .header("Content-Type", req.content_type)
        .body(req.body)
        .send()
        .await?;
    Ok(res.bytes().await?.to_vec())
}

/// A database for one test. Every app on a database shares its job queue, and each account in
/// it keeps a long-running outbox job on the maintenance runner, so on the database the rest of
/// the suite uses, this test's wallet sync could wait behind the accounts of other tests.
async fn fresh_database() -> anyhow::Result<sqlx::PgPool> {
    use sqlx::{
        postgres::{PgConnectOptions, PgPoolOptions},
        ConnectOptions,
    };
    let options = PgConnectOptions::from_str(&helpers::pg_con())?;
    let name = random_name("payjoin");
    let mut admin = options.clone().connect().await?;
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await?;
    let pool = PgPoolOptions::new()
        .max_connections(20)
        .connect_with(options.database(&name))
        .await?;
    sqlx::migrate!().run(&pool).await?;
    Ok(pool)
}

struct Setup {
    app: App,
    pool: sqlx::PgPool,
    profile: Profile,
    wallet_name: String,
    queue_name: String,
    signer_wallet: String,
    miner: BitcoindClient,
    payees: BitcoindClient,
    mailroom: Mailroom,
    cut_through: PayjoinCutThrough,
    http: reqwest::Client,
}

/// Sessions expire after `expiration`.
async fn setup(utxos: &[u64], expiration: Duration) -> anyhow::Result<Setup> {
    let pool = fresh_database().await?;
    let mut config = AppConfig::default();
    config.blockchain.electrum_url = helpers::electrum_url();
    let signer_encryption = config.signer_encryption.clone();
    let app = App::run(pool.clone(), config).await?;
    let profile = helpers::create_test_account(&pool).await?;
    let miner = miner_wallet()?;
    let payees_name = random_name("payees");
    rpc(None)?.create_wallet(&payees_name, None, None, None, None)?;
    let payees = rpc(Some(&payees_name))?;

    let (wallet_name, signer_wallet) = wallet_with_fresh_signer(&app, &profile).await?;
    let queue_name = random_name("queue");
    app.create_payout_queue(
        &profile,
        queue_name.clone(),
        None,
        Some(PayoutQueueConfig {
            trigger: PayoutQueueTrigger::Manual,
            ..Default::default()
        }),
    )
    .await?;
    fund_and_settle(&app, &profile, &wallet_name, &miner, utxos).await?;

    let mailroom = Mailroom::start().await?;
    let http = reqwest::Client::new();
    let cut_through = PayjoinCutThrough::new(
        &pool,
        signer_encryption,
        PayjoinConfig {
            directory: mailroom.directory.clone(),
            ohttp_relay: mailroom.relay.clone(),
            ohttp_keys: mailroom.ohttp_keys.clone(),
            electrum_url: helpers::electrum_url(),
            max_payouts: 100,
            resolution_depth: RESOLUTION_DEPTH,
            max_fee_rate: bdk::FeeRate::from_sat_per_vb(10.0),
            expiration,
        },
        http.clone(),
    );
    Ok(Setup {
        app,
        pool,
        profile,
        wallet_name,
        queue_name,
        signer_wallet,
        miner,
        payees,
        mailroom,
        cut_through,
        http,
    })
}

impl Setup {
    /// Starts a session, has a new sender post its Original for `DEPOSIT`, and processes it into
    /// a posted proposal.
    async fn proposal_sent(&self) -> anyhow::Result<(PayjoinSessionId, Sender, bitcoin::Txid)> {
        // Funded first: the session's expiration, which one test keeps short, starts with it.
        let sender_rpc = self.funded_sender().await?;
        let (session_id, uri) = self
            .cut_through
            .create_session(
                self.profile.account_id,
                self.wallet_name.clone(),
                self.queue_name.clone(),
                None,
            )
            .await?;
        let sender = Sender::post_original(
            sender_rpc,
            &uri,
            DEPOSIT,
            QUEUE_RATE_SAT_VB as u32,
            &self.mailroom.relay,
            &self.http,
        )
        .await?;
        let PayjoinSessionStatus::ProposalSent { payjoin_tx_id } = self.process(session_id).await?
        else {
            return Err(anyhow!("expected a proposal"));
        };
        Ok((session_id, sender, payjoin_tx_id))
    }

    /// Processes the session until it is no longer waiting for a confirmation.
    async fn resolved(&self, id: PayjoinSessionId) -> anyhow::Result<PayjoinSessionStatus> {
        wait_for("session to resolve", 30, || async move {
            Ok(match self.process(id).await? {
                PayjoinSessionStatus::ProposalSent { .. } => None,
                other => Some(other),
            })
        })
        .await
    }

    /// A new bitcoind wallet holding one confirmed coin. The receiver looks up the Original's
    /// inputs on the electrum server, which lists a coin only once it has indexed the coin's
    /// transaction, so this waits until the server lists it.
    async fn funded_sender(&self) -> anyhow::Result<BitcoindClient> {
        let name = random_name("sender");
        rpc(None)?.create_wallet(&name, None, None, None, None)?;
        let sender = rpc(Some(&name))?;
        let addr = sender.get_new_address(None, None)?.assume_checked();
        self.miner.send_to_address(
            &addr,
            bdk::bitcoin::Amount::from_sat(2 * DEPOSIT),
            None,
            None,
            None,
            None,
            None,
            None,
        )?;
        helpers::gen_blocks(&self.miner, 1)?;
        let info: Value = sender.call("getaddressinfo", &[json!(addr.to_string())])?;
        let script =
            bdk::bitcoin::ScriptBuf::from_hex(info["scriptPubKey"].as_str().context("script")?)?;
        wait_for("the electrum server to index the sender's coin", 60, || {
            let script = script.clone();
            async move {
                let indexed = tokio::task::spawn_blocking(move || {
                    use electrum_client::ElectrumApi;
                    let client = electrum_client::Client::new(&helpers::electrum_url())?;
                    Ok::<_, electrum_client::Error>(
                        !client.script_list_unspent(&script)?.is_empty(),
                    )
                })
                .await?;
                // A failed lookup is retried like an empty one.
                Ok(indexed.unwrap_or(false).then_some(()))
            }
        })
        .await?;
        Ok(sender)
    }

    /// Processes the session and returns whether it is still waiting. It must be while `tx_id`
    /// has fewer than `RESOLUTION_DEPTH` confirmations. Other tests mine on the same node, so
    /// the count is read after the status: it only grows, so a status read below the depth
    /// was read below it too.
    async fn waiting_below_depth(&self, id: PayjoinSessionId, tx_id: &str) -> anyhow::Result<bool> {
        let status = self.process(id).await?;
        let waiting = matches!(status, PayjoinSessionStatus::ProposalSent { .. });
        let tx: Value = self
            .miner
            .call("getrawtransaction", &[json!(tx_id), json!(true)])?;
        if tx["confirmations"].as_u64().unwrap_or(0) < RESOLUTION_DEPTH as u64 {
            assert!(waiting, "resolved below the resolution depth: {status:?}");
        }
        Ok(waiting)
    }

    async fn submit_payout(&self, sats: u64) -> anyhow::Result<(PayoutId, String)> {
        let addr = self.payees.get_new_address(None, None)?.assume_checked();
        let (id, _) = self
            .app
            .submit_payout_to_address(
                &self.profile,
                self.wallet_name.clone(),
                self.queue_name.clone(),
                addr.to_string(),
                Satoshis::from(sats),
                None,
                None,
            )
            .await?;
        Ok((id, addr.to_string()))
    }

    async fn process(&self, id: PayjoinSessionId) -> anyhow::Result<PayjoinSessionStatus> {
        Ok(self
            .cut_through
            .process_session(id, bdk::FeeRate::from_sat_per_vb(QUEUE_RATE_SAT_VB))
            .await?)
    }

    async fn unbatched_ids(&self) -> anyhow::Result<Vec<PayoutId>> {
        let queue = PayoutQueues::new(&self.pool)
            .find_by_name(self.profile.account_id, self.queue_name.clone())
            .await?;
        let mut tx = self.pool.begin().await?;
        let unbatched = Payouts::new(&self.pool)
            .list_unbatched(
                &mut tx,
                self.profile.account_id,
                queue.id,
                PayoutSelectionMode::Payout,
            )
            .await?;
        Ok(unbatched
            .into_tx_payouts()
            .into_values()
            .flatten()
            .map(|(id, _, _)| PayoutId::from(id))
            .collect())
    }

    async fn reserved_utxos(&self) -> anyhow::Result<i64> {
        let (n,): (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM bria_utxos WHERE account_id = $1 AND payjoin_session_id IS NOT NULL",
        )
        .bind(uuid::Uuid::from(self.profile.account_id))
        .fetch_one(&self.pool)
        .await?;
        Ok(n)
    }

    /// Triggers the queue and waits until the batcher has put `payout` in a broadcast batch.
    /// Returns the batch's payouts and its transaction id.
    async fn batch_containing(&self, payout: PayoutId) -> anyhow::Result<(Vec<PayoutId>, String)> {
        self.app
            .trigger_payout_queue(&self.profile, self.queue_name.clone())
            .await?;
        let batch_id = wait_for("payout to be batched", 60, || async move {
            Ok(self
                .app
                .find_payout(&self.profile, payout)
                .await?
                .payout
                .batch_id)
        })
        .await?;
        let (batch, payouts, _) = self.app.get_batch(&self.profile, batch_id).await?;
        let tx_id = batch.bitcoin_tx_id.to_string();
        let tx_ref = &tx_id;
        wait_for("batch to be broadcast", 60, || async move {
            let found: Result<Value, _> = self
                .miner
                .call("getrawtransaction", &[json!(tx_ref), json!(true)]);
            Ok(found.ok().map(|_| ()))
        })
        .await?;
        Ok((
            payouts.into_values().flatten().map(|p| p.id).collect(),
            tx_id,
        ))
    }

    /// Who owns a script: the Bria wallet, the sender, a named payout, or nobody known.
    fn owner(
        &self,
        sender: &BitcoindClient,
        address: &str,
        payouts: &[(String, String)],
    ) -> String {
        if let Some((label, _)) = payouts.iter().find(|(_, a)| a == address) {
            return label.clone();
        }
        let is_mine = |client: &BitcoindClient| {
            client
                .call::<Value>("getaddressinfo", &[json!(address)])
                .map(|info| info["ismine"].as_bool().unwrap_or(false))
                .unwrap_or(false)
        };
        if is_mine(&rpc(Some(&self.signer_wallet)).expect("signer rpc")) {
            "bria".to_string()
        } else if is_mine(sender) {
            "sender".to_string()
        } else {
            "unknown".to_string()
        }
    }

    /// One transaction's inputs and outputs by owner, with its vsize and fee.
    fn describe(
        &self,
        sender: &BitcoindClient,
        tx_id: &str,
        payouts: &[(String, String)],
    ) -> anyhow::Result<Value> {
        let tx: Value = self
            .miner
            .call("getrawtransaction", &[json!(tx_id), json!(true)])?;
        let mut inputs = Vec::new();
        let mut total_in = 0u64;
        for vin in tx["vin"].as_array().context("vin")? {
            let prev: Value = self
                .miner
                .call("getrawtransaction", &[vin["txid"].clone(), json!(true)])?;
            let out = &prev["vout"][vin["vout"].as_u64().context("vout")? as usize];
            let sats = btc_to_sats(&out["value"]);
            total_in += sats;
            let address = out["scriptPubKey"]["address"].as_str().unwrap_or_default();
            inputs.push(json!({ "owner": self.owner(sender, address, payouts), "sats": sats }));
        }
        let mut outputs = Vec::new();
        let mut total_out = 0u64;
        for out in tx["vout"].as_array().context("vout")? {
            let sats = btc_to_sats(&out["value"]);
            total_out += sats;
            let address = out["scriptPubKey"]["address"].as_str().unwrap_or_default();
            outputs.push(json!({ "owner": self.owner(sender, address, payouts), "sats": sats }));
        }
        Ok(json!({
            "txid": tx_id,
            "vsize": tx["vsize"],
            "fee_sats": total_in - total_out,
            "inputs": inputs,
            "outputs": outputs,
        }))
    }
}

fn btc_to_sats(v: &Value) -> u64 {
    (v.as_f64().expect("amount") * 100_000_000.0).round() as u64
}

fn write_report(name: &str, report: &Value) -> anyhow::Result<()> {
    let text = serde_json::to_string_pretty(report)?;
    println!("{name}: {text}");
    if let Ok(dir) = std::env::var("PAYJOIN_REPORT_DIR") {
        std::fs::create_dir_all(&dir)?;
        std::fs::write(format!("{dir}/{name}.json"), text)?;
    }
    Ok(())
}

const DEPOSIT: u64 = 10_000_000;
const PAYOUTS: [u64; 3] = [6_000_000, 5_000_000, 3_000_000];
const WALLET_UTXO: u64 = 8_000_000;

/// The deposit and the wallet's 8M UTXO together pay three queued payouts in the sender's
/// transaction; while the Payjoin is pending the batcher pays only payouts submitted later.
#[tokio::test]
#[serial]
async fn payjoin_pays_queued_payouts() -> anyhow::Result<()> {
    // A second, smaller UTXO funds the payout submitted while the Payjoin is pending.
    let s = &setup(&[WALLET_UTXO, 3_000_000], SESSION_EXPIRATION).await?;
    let mut payouts = Vec::new();
    for (i, sats) in PAYOUTS.iter().enumerate() {
        let (id, addr) = s.submit_payout(*sats).await?;
        payouts.push((id, format!("payout{}", i + 1), addr));
    }

    let (session_id, uri) = s
        .cut_through
        .create_session(
            s.profile.account_id,
            s.wallet_name.clone(),
            s.queue_name.clone(),
            None,
        )
        .await?;
    assert_eq!(
        s.process(session_id).await?,
        PayjoinSessionStatus::AwaitingOriginal
    );

    let sender_rpc = s.funded_sender().await?;
    let mut sender = Sender::post_original(
        sender_rpc,
        &uri,
        DEPOSIT,
        QUEUE_RATE_SAT_VB as u32,
        &s.mailroom.relay,
        &s.http,
    )
    .await?;
    let PayjoinSessionStatus::ProposalSent { payjoin_tx_id } = s.process(session_id).await? else {
        return Err(anyhow!("expected a proposal"));
    };

    // Reserved payouts are out of the batcher's reach and cannot be cancelled.
    let unbatched = s.unbatched_ids().await?;
    for (id, _, _) in payouts.iter() {
        assert!(
            !unbatched.contains(id),
            "reserved payout is still unbatched"
        );
    }
    assert!(s
        .app
        .cancel_payout(&s.profile, payouts[0].0, false)
        .await
        .is_err());
    assert_eq!(s.reserved_utxos().await?, 1);

    // A payout submitted now is batched on its own, from the other UTXO.
    let (late, late_addr) = s.submit_payout(1_000_000).await?;
    let (batched, batch_tx_id) = s.batch_containing(late).await?;
    assert_eq!(batched, vec![late]);
    let batch_tx: Value = s
        .miner
        .call("getrawtransaction", &[json!(batch_tx_id), json!(true)])?;
    let (_, keychains) = s.app.list_utxos(&s.profile, s.wallet_name.clone()).await?;
    let reserved = keychains
        .iter()
        .flat_map(|k| k.utxos.iter())
        .find(|u| u64::from(u.value) == WALLET_UTXO)
        .context("reserved UTXO")?;
    for vin in batch_tx["vin"].as_array().context("vin")? {
        assert_ne!(
            vin["txid"].as_str(),
            Some(reserved.outpoint.txid.to_string().as_str()),
            "batch spends the reserved UTXO"
        );
    }

    let mut proposal = None;
    for _ in 0..30 {
        proposal = sender.poll_proposal(&s.mailroom.relay, &s.http).await?;
        if proposal.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let proposal = proposal.context("sender received no proposal")?;
    let broadcast = sender.sign_and_broadcast(&proposal)?;
    assert_eq!(broadcast, payjoin_tx_id.to_string());
    s.waiting_below_depth(session_id, &broadcast).await?;

    helpers::gen_blocks(&s.miner, RESOLUTION_DEPTH as u64)?;
    let status = wait_for("payjoin to resolve", 30, || async move {
        Ok(match s.process(session_id).await? {
            PayjoinSessionStatus::ProposalSent { .. } => None,
            other => Some(other),
        })
    })
    .await?;
    assert_eq!(
        status,
        PayjoinSessionStatus::PaidByPayjoin {
            tx_id: payjoin_tx_id
        }
    );
    for (id, _, _) in payouts.iter() {
        let payout = s.app.find_payout(&s.profile, *id).await?.payout;
        assert_eq!(payout.batch_id, None);
        assert_eq!(payout.outpoint.map(|o| o.txid), Some(payjoin_tx_id));
    }

    let mut labels: Vec<(String, String)> = payouts
        .iter()
        .map(|(_, l, a)| (l.clone(), a.clone()))
        .collect();
    labels.push(("late_payout".to_string(), late_addr));
    write_report(
        "payjoin",
        &json!({
            "payjoin": s.describe(&sender.rpc, &payjoin_tx_id.to_string(), &labels)?,
            "late_batch": s.describe(&sender.rpc, &batch_tx_id, &labels)?,
        }),
    )?;
    Ok(())
}

/// The sender broadcasts its Original instead. The payouts stay reserved until the Original is
/// confirmed deeply enough, then return to the queue and the batcher pays them from the deposit
/// and the wallet's UTXO: the two-transaction baseline for the same transfer.
#[tokio::test]
#[serial]
async fn fallback_returns_payouts_to_queue() -> anyhow::Result<()> {
    let s = &setup(&[WALLET_UTXO], SESSION_EXPIRATION).await?;
    let mut payouts = Vec::new();
    for (i, sats) in PAYOUTS.iter().enumerate() {
        let (id, addr) = s.submit_payout(*sats).await?;
        payouts.push((id, format!("payout{}", i + 1), addr));
    }
    let (session_id, uri) = s
        .cut_through
        .create_session(
            s.profile.account_id,
            s.wallet_name.clone(),
            s.queue_name.clone(),
            None,
        )
        .await?;
    let sender_rpc = s.funded_sender().await?;
    let sender = Sender::post_original(
        sender_rpc,
        &uri,
        DEPOSIT,
        QUEUE_RATE_SAT_VB as u32,
        &s.mailroom.relay,
        &s.http,
    )
    .await?;
    let PayjoinSessionStatus::ProposalSent { payjoin_tx_id } = s.process(session_id).await? else {
        return Err(anyhow!("expected a proposal"));
    };

    let original_tx_id = sender.broadcast_original()?;
    s.waiting_below_depth(session_id, &original_tx_id).await?;
    helpers::gen_blocks(&s.miner, 1)?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    if s.waiting_below_depth(session_id, &original_tx_id).await? {
        let unbatched = s.unbatched_ids().await?;
        assert!(payouts.iter().all(|(id, _, _)| !unbatched.contains(id)));
    }

    helpers::gen_blocks(&s.miner, RESOLUTION_DEPTH as u64)?;
    let status = wait_for("fallback to resolve", 30, || async move {
        Ok(match s.process(session_id).await? {
            PayjoinSessionStatus::ProposalSent { .. } => None,
            other => Some(other),
        })
    })
    .await?;
    assert_eq!(
        status,
        PayjoinSessionStatus::Released {
            tx_id: original_tx_id.parse()?
        }
    );
    assert_ne!(original_tx_id, payjoin_tx_id.to_string());
    let unbatched = s.unbatched_ids().await?;
    assert!(payouts.iter().all(|(id, _, _)| unbatched.contains(id)));
    assert_eq!(s.reserved_utxos().await?, 0);

    // The deposit must settle before the batcher can spend it.
    helpers::gen_blocks(&s.miner, 2)?;
    wait_for("deposit to settle", 60, || async move {
        let (_, keychains) = s.app.list_utxos(&s.profile, s.wallet_name.clone()).await?;
        Ok(keychains
            .iter()
            .flat_map(|k| k.utxos.iter())
            .any(|u| u64::from(u.value) == DEPOSIT && u.utxo_settled_ledger_tx_id.is_some())
            .then_some(()))
    })
    .await?;
    let (batched, batch_tx_id) = s.batch_containing(payouts[0].0).await?;
    let batched: HashSet<PayoutId> = batched.into_iter().collect();
    let expected: HashSet<PayoutId> = payouts.iter().map(|(id, _, _)| *id).collect();
    assert_eq!(batched, expected);

    let labels: Vec<(String, String)> = payouts
        .iter()
        .map(|(_, l, a)| (l.clone(), a.clone()))
        .collect();
    write_report(
        "baseline",
        &json!({
            "deposit": s.describe(&sender.rpc, &original_tx_id, &labels)?,
            "batch": s.describe(&sender.rpc, &batch_tx_id, &labels)?,
        }),
    )?;
    Ok(())
}

/// A payout is never both cancelled and reserved. Both append an event to the payout under its
/// row lock, and whichever commits second is rejected as a concurrent modification.
#[tokio::test]
#[serial]
async fn reservation_and_cancellation_exclude_each_other() -> anyhow::Result<()> {
    let s = &setup(&[WALLET_UTXO], SESSION_EXPIRATION).await?;
    let payouts = Payouts::new(&s.pool);
    let account_id = s.profile.account_id;
    let profile_id = s.profile.id;
    let (session_id, _) = s
        .cut_through
        .create_session(
            account_id,
            s.wallet_name.clone(),
            s.queue_name.clone(),
            None,
        )
        .await?;
    let outpoint: bitcoin::OutPoint =
        "4010e27ff7dc6d9c66a5657e6b3d94b4c4e394d968398d16fefe4637463d194d:0".parse()?;

    // A cancellation holds the lock; the reservation waits for it and then fails.
    let (cancelled, _) = s.submit_payout(1_000_000).await?;
    let mut cancel_op = s.pool.begin().await?;
    let mut payout = payouts
        .find_by_id_for_cancellation(&mut cancel_op, account_id, cancelled)
        .await?;
    payout.cancel_payout(profile_id, false)?;
    payouts.update(&mut cancel_op, payout).await?;
    let reserve = tokio::spawn({
        let pool = s.pool.clone();
        async move {
            let mut tx = pool.begin().await?;
            Payouts::new(&pool)
                .reserve_for_payjoin(
                    &mut tx,
                    account_id,
                    session_id,
                    &HashMap::from([(cancelled, outpoint)]),
                )
                .await?;
            tx.commit().await?;
            Ok::<_, anyhow::Error>(())
        }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !reserve.is_finished(),
        "reservation did not wait for the lock"
    );
    cancel_op.commit().await?;
    assert!(reserve.await?.is_err(), "reserved a cancelled payout");

    // A reservation holds the lock; the cancellation waits for it and then fails.
    let (reserved, _) = s.submit_payout(1_000_000).await?;
    let mut tx = s.pool.begin().await?;
    payouts
        .reserve_for_payjoin(
            &mut tx,
            account_id,
            session_id,
            &HashMap::from([(reserved, outpoint)]),
        )
        .await?;
    let cancel = tokio::spawn({
        let payouts = payouts.clone();
        let pool = s.pool.clone();
        async move {
            let mut op = pool.begin().await?;
            let mut payout = payouts
                .find_by_id_for_cancellation(&mut op, account_id, reserved)
                .await?;
            payout.cancel_payout(profile_id, false)?;
            payouts.update(&mut op, payout).await?;
            op.commit().await?;
            Ok::<_, anyhow::Error>(())
        }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !cancel.is_finished(),
        "cancellation did not wait for the lock"
    );
    tx.commit().await?;
    assert!(cancel.await?.is_err(), "cancelled a reserved payout");
    Ok(())
}

/// The sender broadcasts neither transaction. Once the session has expired, the wallet
/// broadcasts the Original itself, and the payouts return to the queue when it confirms.
#[tokio::test]
#[serial]
async fn wallet_broadcasts_original_after_expiry() -> anyhow::Result<()> {
    let expiration = Duration::from_secs(10);
    let s = &setup(&[WALLET_UTXO], expiration).await?;
    let (payout, _) = s.submit_payout(3_000_000).await?;
    let (session_id, sender, _) = s.proposal_sent().await?;

    tokio::time::sleep(expiration).await;
    assert!(matches!(
        s.process(session_id).await?,
        PayjoinSessionStatus::ProposalSent { .. }
    ));
    let decoded: Value = s
        .miner
        .call("decoderawtransaction", &[json!(sender.original_hex)])?;
    let original_tx_id = decoded["txid"].as_str().context("txid")?.to_string();
    // In the mempool, or in a block another test mined meanwhile (found through the txindex).
    let broadcast: Result<Value, _> = s
        .miner
        .call("getrawtransaction", &[json!(original_tx_id), json!(true)]);
    assert!(
        broadcast.is_ok(),
        "the wallet did not broadcast the Original"
    );

    helpers::gen_blocks(&s.miner, RESOLUTION_DEPTH as u64)?;
    assert_eq!(
        s.resolved(session_id).await?,
        PayjoinSessionStatus::Released {
            tx_id: original_tx_id.parse()?
        }
    );
    assert!(s.unbatched_ids().await?.contains(&payout));
    assert_eq!(s.reserved_utxos().await?, 0);
    Ok(())
}

/// A confirmed transaction spending only an input the wallet contributed makes the Payjoin
/// invalid, so the payouts return to the queue even though the sender broadcast nothing.
#[tokio::test]
#[serial]
async fn conflicting_spend_of_wallet_input_releases_payouts() -> anyhow::Result<()> {
    let s = &setup(&[WALLET_UTXO], SESSION_EXPIRATION).await?;
    let (payout, _) = s.submit_payout(3_000_000).await?;
    let (session_id, _sender, _) = s.proposal_sent().await?;

    let (_, keychains) = s.app.list_utxos(&s.profile, s.wallet_name.clone()).await?;
    let reserved = keychains
        .iter()
        .flat_map(|k| k.utxos.iter())
        .find(|u| u64::from(u.value) == WALLET_UTXO)
        .context("reserved UTXO")?;
    let signer = rpc(Some(&s.signer_wallet))?;
    let to = s.payees.get_new_address(None, None)?.assume_checked();
    let raw: String = signer.call(
        "createrawtransaction",
        &[
            json!([{ "txid": reserved.outpoint.txid.to_string(), "vout": reserved.outpoint.vout }]),
            json!([{ to.to_string(): (WALLET_UTXO - 1_000) as f64 / 100_000_000.0 }]),
        ],
    )?;
    let signed: Value = signer.call("signrawtransactionwithwallet", &[json!(raw)])?;
    assert!(signed["complete"].as_bool().unwrap_or(false), "{signed}");
    let conflict_tx_id: String = signer.call("sendrawtransaction", &[signed["hex"].clone()])?;

    helpers::gen_blocks(&s.miner, RESOLUTION_DEPTH as u64)?;
    assert_eq!(
        s.resolved(session_id).await?,
        PayjoinSessionStatus::Released {
            tx_id: conflict_tx_id.parse()?
        }
    );
    assert!(s.unbatched_ids().await?.contains(&payout));
    assert_eq!(s.reserved_utxos().await?, 0);
    Ok(())
}

/// A sender paying more than the queue's rate makes the wallet pay that rate for the weight it
/// adds. At the queue's rate the three payouts below would fit with 1,500 sats to spare; at the
/// sender's 9 sat/vB the wallet's added outputs cost more than 500 of it. The plan leaves the
/// third payout in the queue so that the wallet's change stays above its minimum.
#[tokio::test]
#[serial]
async fn change_covers_a_sender_fee_rate_above_the_queue_rate() -> anyhow::Result<()> {
    const SENDER_SAT_VB: u32 = 9;
    let s = &setup(&[WALLET_UTXO], SESSION_EXPIRATION).await?;
    let amounts = [
        6_000_000,
        5_000_000,
        DEPOSIT + WALLET_UTXO - 11_000_000 - 1_500,
    ];
    let mut payouts = Vec::new();
    for (i, sats) in amounts.iter().enumerate() {
        let (id, addr) = s.submit_payout(*sats).await?;
        payouts.push((id, format!("payout{}", i + 1), addr));
    }
    let (session_id, uri) = s
        .cut_through
        .create_session(
            s.profile.account_id,
            s.wallet_name.clone(),
            s.queue_name.clone(),
            None,
        )
        .await?;
    let mut sender = Sender::post_original(
        s.funded_sender().await?,
        &uri,
        DEPOSIT,
        SENDER_SAT_VB,
        &s.mailroom.relay,
        &s.http,
    )
    .await?;
    let PayjoinSessionStatus::ProposalSent { payjoin_tx_id } = s.process(session_id).await? else {
        return Err(anyhow!("expected a proposal"));
    };
    assert_eq!(s.unbatched_ids().await?, vec![payouts[2].0]);

    // The sender's library rejects a proposal paying less than its minimum fee rate.
    let mut proposal = None;
    for _ in 0..30 {
        proposal = sender.poll_proposal(&s.mailroom.relay, &s.http).await?;
        if proposal.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let proposal = proposal.context("sender received no proposal")?;
    assert_eq!(
        sender.sign_and_broadcast(&proposal)?,
        payjoin_tx_id.to_string()
    );

    let labels: Vec<(String, String)> = payouts
        .iter()
        .map(|(_, l, a)| (l.clone(), a.clone()))
        .collect();
    let tx = s.describe(&sender.rpc, &payjoin_tx_id.to_string(), &labels)?;
    let change: Vec<u64> = tx["outputs"]
        .as_array()
        .context("outputs")?
        .iter()
        .filter(|o| o["owner"] == "bria")
        .map(|o| o["sats"].as_u64().unwrap_or_default())
        .collect();
    assert_eq!(change.len(), 1, "{tx}");
    assert!(change[0] >= 1_000, "{tx}");
    Ok(())
}
