//! Conversions between bdk's `bitcoin` 0.30 types and the `bitcoin` 0.32 types `payjoin` uses.
//!
//! Both versions share the consensus and BIP 174 encodings, so values cross by serializing
//! them in one version and parsing them in the other.

use bdk::bitcoin::hashes::Hash as _;
use payjoin::bitcoin as pj;
use payjoin::bitcoin::hashes::Hash as _;

use bdk::bitcoin as bb;

pub fn psbt_to_pj(psbt: &bb::psbt::PartiallySignedTransaction) -> pj::Psbt {
    pj::Psbt::deserialize(&psbt.serialize()).expect("PSBT encoding is version independent")
}

pub fn psbt_from_pj(psbt: &pj::Psbt) -> bb::psbt::PartiallySignedTransaction {
    bb::psbt::PartiallySignedTransaction::deserialize(&psbt.serialize())
        .expect("PSBT encoding is version independent")
}

pub fn txid_to_pj(txid: bb::Txid) -> pj::Txid {
    pj::Txid::from_byte_array(txid.to_byte_array())
}

pub fn txid_from_pj(txid: pj::Txid) -> bb::Txid {
    bb::Txid::from_byte_array(txid.to_byte_array())
}

pub fn outpoint_to_pj(outpoint: bb::OutPoint) -> pj::OutPoint {
    pj::OutPoint {
        txid: txid_to_pj(outpoint.txid),
        vout: outpoint.vout,
    }
}

pub fn outpoint_from_pj(outpoint: pj::OutPoint) -> bb::OutPoint {
    bb::OutPoint {
        txid: txid_from_pj(outpoint.txid),
        vout: outpoint.vout,
    }
}

pub fn script_to_pj(script: &bb::Script) -> pj::ScriptBuf {
    pj::ScriptBuf::from_bytes(script.to_bytes())
}

pub fn script_from_pj(script: &pj::Script) -> bb::ScriptBuf {
    bb::ScriptBuf::from(script.to_bytes())
}

pub fn network_to_pj(network: bb::Network) -> pj::Network {
    pj::Network::from_core_arg(network.to_core_arg()).expect("bdk network is a known network")
}

/// Converts a PSBT input by carrying it in a one-input PSBT spending `outpoint`.
pub fn psbt_input_to_pj(outpoint: bb::OutPoint, input: bb::psbt::Input) -> pj::psbt::Input {
    let tx = bb::Transaction {
        version: 2,
        lock_time: bb::absolute::LockTime::ZERO,
        input: vec![bb::TxIn {
            previous_output: outpoint,
            ..Default::default()
        }],
        output: vec![],
    };
    let mut carrier = bb::psbt::PartiallySignedTransaction::from_unsigned_tx(tx)
        .expect("carrier transaction has no signatures");
    carrier.inputs[0] = input;
    psbt_to_pj(&carrier).inputs.remove(0)
}

pub fn fee_rate_to_pj(fee_rate: bdk::FeeRate) -> pj::FeeRate {
    // 1 sat/vB is 250 sat per 1000 weight units.
    pj::FeeRate::from_sat_per_kwu((fee_rate.as_sat_per_vb() * 250.0).ceil() as u64)
}
