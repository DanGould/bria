mod helpers;

use std::{str::FromStr, time::Duration};

use bdk::bitcoin::{
    bip32::{DerivationPath, ExtendedPrivKey, ExtendedPubKey},
    secp256k1::{rand::RngCore, Secp256k1},
};
use bitcoincore_rpc::RpcApi;
use rand::distributions::{Alphanumeric, DistString};
use serde_json::{json, Value};

use bria::app::*;

/// A database of its own, so the number of accounts in it is exactly what the test creates.
async fn fresh_database() -> anyhow::Result<sqlx::PgPool> {
    let pg_host = std::env::var("PG_HOST").unwrap_or("localhost".to_string());
    let name = format!(
        "maintenance_{}",
        Alphanumeric
            .sample_string(&mut rand::thread_rng(), 12)
            .to_lowercase()
    );
    let admin =
        sqlx::PgPool::connect(&format!("postgres://user:password@{pg_host}:5432/pg")).await?;
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&admin)
        .await?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(20)
        .connect(&format!("postgres://user:password@{pg_host}:5432/{name}"))
        .await?;
    sqlx::migrate!().run(&pool).await?;
    Ok(pool)
}

/// Public descriptors (external, internal) of a key nobody has used before.
fn fresh_descriptors(bitcoind: &bitcoincore_rpc::Client) -> anyhow::Result<(String, String)> {
    let secp = Secp256k1::new();
    let mut seed = [0u8; 32];
    bdk::bitcoin::secp256k1::rand::thread_rng().fill_bytes(&mut seed);
    let master = ExtendedPrivKey::new_master(bdk::bitcoin::Network::Regtest, &seed)?;
    let account = master.derive_priv(&secp, &DerivationPath::from_str("m/84'/1'/0'")?)?;
    let tpub = ExtendedPubKey::from_priv(&secp, &account);
    let origin = format!("[{}/84'/1'/0']", master.fingerprint(&secp));
    let mut descriptors = Vec::new();
    for branch in [0, 1] {
        let info: Value = bitcoind.call(
            "getdescriptorinfo",
            &[json!(format!("wpkh({origin}{tpub}/{branch}/*)"))],
        )?;
        descriptors.push(info["descriptor"].as_str().expect("descriptor").to_string());
    }
    Ok((descriptors.remove(0), descriptors.remove(0)))
}

/// Starts Bria with default settings on a database holding `accounts` accounts, pays a wallet
/// of the last account and reports whether wallet sync recorded the deposit.
async fn deposit_is_detected(accounts: usize) -> anyhow::Result<bool> {
    let pool = fresh_database().await?;
    let bitcoind = helpers::bitcoind_client().await?;
    let mut config = AppConfig::default();
    let electrum_host = std::env::var("ELECTRUM_HOST").unwrap_or("localhost".to_string());
    config.blockchain.electrum_url = format!("{electrum_host}:50001");
    let outbox_respawn = config.jobs.respawn_all_outbox_handlers_delay;
    let app = App::run(pool.clone(), config).await?;

    let mut profile = None;
    for _ in 0..accounts {
        profile = Some(helpers::create_test_account(&pool).await?);
    }
    let profile = profile.expect("at least one account");
    // Give `respawn_all_outbox_handlers` time to start an outbox job for each account.
    tokio::time::sleep(outbox_respawn * 3).await;

    let (external, internal) = fresh_descriptors(&bitcoind)?;
    let wallet = "deposits".to_string();
    app.create_descriptors_wallet(&profile, wallet.clone(), external, internal)
        .await?;
    let (_, address) = app
        .new_address(&profile, wallet.clone(), None, None)
        .await?;
    let address = bdk::bitcoin::Address::from_str(&address.to_string())?.assume_checked();
    helpers::fund_addr(&bitcoind, &address, 100_000_000)?;
    helpers::gen_blocks(&bitcoind, 1)?;

    for _ in 0..90 {
        let (_, keychains) = app.list_utxos(&profile, wallet.clone()).await?;
        if keychains.iter().any(|keychain| !keychain.utxos.is_empty()) {
            return Ok(true);
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    Ok(false)
}

#[tokio::test]
async fn deposit_is_detected_with_one_account() -> anyhow::Result<()> {
    assert!(deposit_is_detected(1).await?);
    Ok(())
}

#[tokio::test]
async fn deposit_is_detected_with_two_accounts() -> anyhow::Result<()> {
    assert!(deposit_is_detected(2).await?);
    Ok(())
}
