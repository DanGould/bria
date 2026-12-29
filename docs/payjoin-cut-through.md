# Payjoin cut-through

This is a proof of concept. It runs on regtest in `tests/payjoin.rs`. Nothing
in the daemon calls it yet. It has no gRPC method, no job and no ledger
accounting. The last two sections list what a production version needs and the
questions that are open.

## What it does

A Bria wallet with payouts waiting in a queue can receive a deposit as a
[BIP 77](https://github.com/bitcoin/bips/blob/master/bip-0077.md) Payjoin. The
sender and Bria cooperate on one transaction. Bria replaces the deposit output
of the sender's transaction with the queued payouts and one change output, and
adds one or more inputs from the wallet. The sender checks the result, signs it
and broadcasts it. That transaction does the work of a deposit and a payout
batch.

The sender's wallet has to support BIP 77. A wallet that does not sends to the
address in the same URI, and Bria sees an ordinary deposit.

## How a session runs

`PayjoinCutThrough` in `src/payjoin/` has two entry points.

`create_session(account_id, wallet_name, payout_queue_name, amount)` takes a
new external address from the wallet, starts a receiver session bound to that
wallet and that payout queue, stores it, and returns a `bitcoin:` URI carrying
the `pj=` parameter.

`process_session(id, fee_rate)` moves the session as far as it can go and
returns its status. A caller polls it. `fee_rate` is the rate Bria pays for the
weight it adds, and the tests pass the queue's rate. One caller at a time
advances a session, under a Postgres advisory lock, because a call can post to
the directory, sign and reserve.

When the sender's transaction (the Original) arrives, Bria:

1. Checks it. It must pay at least 1 sat/vB, every input
   must exist and be unspent according to the Electrum server, no input may be
   a UTXO Bria has recorded for the account, and no input may have been used
   in an earlier session of the account.
2. Chooses payouts. It reads the queue's unbatched payouts for this wallet,
   oldest first, and takes each one that the deposit plus the settled,
   unreserved UTXOs of the session's keychain can cover, up to `max_payouts`.
   It picks wallet inputs to cover the payouts, a fee budget for what Bria
   adds and 1,000 sats of change. If no payout fits, it still answers with a
   Payjoin that has at least one wallet input and no payouts. If the keychain
   has no settled UTXO, it declines.
3. Sets fees. The rate is the higher of `fee_rate` and the sender's minimum.
   The sender's extra contribution pays for Bria's inputs, up to the limit the
   sender set. Bria pays the rest, and the payout and change outputs, out of
   its change. The proposal fails if Bria's share is more than the weight it
   adds would cost at the higher of `fee_rate` and `max_fee_rate`. The
   sender's minimum is not known when payouts are chosen, so the fee budget in
   step 2 uses that upper rate.
4. Signs its inputs with the wallet's remote signer.
5. Reserves the chosen payouts and UTXOs in one database transaction, then
   posts the proposal.

If output substitution is disabled for the session, the deposit
output stays as it is and takes Bria's change, and the wallet's inputs alone
fund the payouts.

Bria declines when the keychain has no settled UTXO, when the `payjoin` crate
refuses the outputs, inputs or fee, or when the reservation fails. It then
sends no proposal, tries to broadcast the Original itself, closes the session
and reports `Declined`. An Original that fails the checks in step 1 gets an
error reply first. A signer, database or network error goes back to the
caller, and the next call tries again.

### Reservations

A reserved payout has `payjoin_session_id` set and a `ReservedForPayjoin`
event. `list_unbatched` leaves it out, so the batcher cannot pay it, and
`cancel_payout` refuses it. A reserved UTXO is left out of coin selection for
batches and for fee estimates. If a payout was batched or cancelled, or a UTXO
reserved, in the meantime, the reservation is rolled back as a whole and Bria
declines as described above.

### How a session ends

A signed proposal stays valid after its session expires, so expiry alone
releases nothing. Once a session has reserved anything, each call first asks
the Electrum server for a transaction that spends an input of the Original or
an input Bria contributed.

| What is confirmed `resolution_depth` deep | Status | Payouts |
|---|---|---|
| The Payjoin | `PaidByPayjoin` | Marked paid (`PaidByPayjoin` event) with their outpoint |
| The Original, or any other spend of one of those inputs | `Released` | Back in the queue (`PayjoinReservationReleased` event), UTXOs freed |
| Nothing, session not expired | `ProposalSent` | Stay reserved |
| Nothing, session expired | `ProposalSent` | Stay reserved. While the Electrum server shows no spend of those inputs at all, Bria tries to broadcast the Original itself on each call, and the row above applies once it confirms |

`resolution_depth` is at least 1, because a transaction in the mempool can
still be replaced by the other one. A session resolves once, under a row lock.

## The transaction from a regtest run

`payjoin_pays_queued_payouts` sets up a wallet with an 8,000,000 sat UTXO and
three queued payouts of 6,000,000, 5,000,000 and 3,000,000 sats. A sender
with a 20,000,000 sat coin deposits 10,000,000 sats at 2 sat/vB.

| | Owner | Sats |
|---|---|---|
| in | Bria wallet | 8,000,000 |
| in | sender | 20,000,000 |
| out | payout 1 | 6,000,000 |
| out | payout 2 | 5,000,000 |
| out | payout 3 | 3,000,000 |
| out | Bria change | 3,999,814 |
| out | sender change | 9,999,582 |

The transaction is 301 vB with a fee of 604 sats. The sender paid 418 sats
(20,000,000 - 10,000,000 - 9,999,582), which is the 282 sat fee of its
Original plus 136 sats for Bria's input. Bria paid 186 sats
(8,000,000 + 10,000,000 - 14,000,000 - 3,999,814). Transaction ids and output
order differ from run to run.

`fallback_returns_payouts_to_queue` produces the same transfer as two
transactions. The sender broadcasts the Original (141 vB) and the batcher then
pays the three payouts from the deposit and the 8,000,000 sat UTXO (270 vB).
That is 411 vB, so the Payjoin uses 110 vB less (27%). Compare sizes and not
fees. The batcher takes its rate from the fee estimator, so the batch's fee
depends on the estimate at the time of the run.

## Running it

With the development dependencies up and the database migrated:

```
make reset-deps
make payjoin-demo
```

`make payjoin-demo` runs the two tests above and prints, for each, the
transactions it made as JSON, with the owner of every input and output, the
size and the fee. Set `PAYJOIN_REPORT_DIR` to a directory to get the reports
as `payjoin.json` and `baseline.json`.

The numbers in the section above are from such a run. No test asserts those
exact sizes and fees.

All six tests run with the rest of the suite (`cargo nextest run`) or alone:

```
cargo nextest run --test payjoin
```

| Test | What it shows |
|---|---|
| `payjoin_pays_queued_payouts` | The transaction above. While it is pending, its payouts cannot be batched or cancelled, and a payout submitted later is batched without the reserved UTXO. After confirmation the payouts are marked paid. |
| `fallback_returns_payouts_to_queue` | The sender broadcasts the Original. The payouts return to the queue at the resolution depth and the batcher pays them. |
| `wallet_broadcasts_original_after_expiry` | The sender broadcasts nothing. After expiry Bria broadcasts the Original and releases the payouts when it confirms. |
| `conflicting_spend_of_wallet_input_releases_payouts` | A confirmed spend of only Bria's contributed input releases the payouts. |
| `change_covers_a_sender_fee_rate_above_the_queue_rate` | A sender at 9 sat/vB against a queue at 2 sat/vB. A payout that would push Bria's change under 1,000 sats stays in the queue. |
| `reservation_and_cancellation_exclude_each_other` | A payout is never both cancelled and reserved. This one runs no sender. |

Each test starts a Payjoin directory and an OHTTP relay in process
([payjoin-mailroom](https://crates.io/crates/payjoin-mailroom), a test-only
dependency) and gives the Bria wallet a bitcoind remote signer over a new key.
The tests that run a sender use the `payjoin` crate with a bitcoind wallet.
Each test also creates a database of its own next to the one in `PG_CON` and
leaves it there, so the role in `PG_CON` must be allowed to create databases.
The development one is. `make reset-deps` removes them.

The test helpers read `PG_CON`, `BITCOIND_RPC` and `ELECTRUM_URL` when they
are set, for services that are not on the docker-compose ports.

## Where the code is

| Path | What |
|---|---|
| `src/payjoin/mod.rs` | `PayjoinCutThrough`: sessions, payout and input selection, signing, reservation, resolution |
| `src/payjoin/persister.rs` | The session event log of the `payjoin` crate, stored in Postgres |
| `src/payout/` | `ReservedForPayjoin`, `PayjoinReservationReleased` and `PaidByPayjoin` events, and the repo calls that reserve, release and mark paid |
| `src/utxo/` | Reserving UTXOs and leaving reserved ones out of selection |
| `src/wallet/keychain/wallet.rs` | Finalizing only the wallet's own inputs of a PSBT, and building a PSBT input for a UTXO |
| `migrations/20261218000000_payjoin_cut_through.*.sql` | `bria_payjoin_sessions`, its event and seen-input tables, and `payjoin_session_id` on payouts and UTXOs |
| `tests/payjoin.rs` | The six tests |

## What a production version still needs

1. Ledger accounting. With output substitution the deposit address receives
   nothing on chain, so wallet sync books the Payjoin as an external spend of
   Bria's UTXO. The
   on-chain net is right, but the deposit is never credited, the payouts stay
   encumbered, and the whole fee, including the sender's share, is booked to
   Bria. It needs a template that credits the deposit from the session and
   settles the payouts with only Bria's fee, and the outbox events consumers
   expect for payouts (committed, broadcast, settled). A payout paid by a
   Payjoin emits none of them today.
2. An earlier way out of a stalled proposal. Unless something else spends one
   of the inputs first, payouts stay reserved until the session expires and
   the Original confirms. Spending one of Bria's contributed inputs in the
   next batch would conflict with the Payjoin and end it sooner. The result of
   Bria's own broadcast of the Original is ignored today, and an Original
   whose fee no longer gets it mined keeps the reservation until something
   spends its inputs. That needs the broadcast result logged and a release an
   operator can trigger. A proposal is also reserved before the directory has
   confirmed receiving it.
3. A real check that the Original can be broadcast. Electrum has no
   `testmempoolaccept`, so beyond the minimum fee rate the check is only that
   every input exists and is unspent. It reads the Electrum server's index, so
   an Original spending a coin from a block the server has not indexed yet is
   refused.
4. A gRPC API (create session, status), a job that polls sessions, and
   configuration for the directory and relay. Directory and Electrum calls
   need timeouts, because a call holds the session's advisory lock and a pool
   connection for as long as it runs. Signing holds three pool connections at
   once (the lock, and two in the signer lookup), which a small or busy pool
   would feel.
5. Signers other than a single bitcoind or LND key. A multisig wallet or a
   slow signer has to answer within the time the sender waits.
6. Reorgs of `resolution_depth` blocks or more after a payout was marked paid
   or released. Pinning one input of the dead Payjoin into the batch that later
   pays the released payouts would make the two transactions conflict at any
   depth.
7. Housekeeping. `bria_payjoin_seen_inputs` grows without cleanup. Resolution
   assumes the signers sign with `SIGHASH_ALL`. That is the default of
   bitcoind and LND, and nothing checks it.

## Open questions

1. Payouts leave in a transaction the batcher did not build. Which ledger
   templates and outbox events should that produce so that consumers see a
   normal payout lifecycle?
2. Deposits are credited by address today. Is crediting one from the Payjoin
   session (the amount in its Original) acceptable, given that with output
   substitution the deposit address itself receives nothing on chain?
3. Which queues should be eligible? The proof of concept takes payouts from
   one named queue, oldest first, and ignores the queue's trigger. Should it
   respect `tx_priority` and manual triggers, or be opt-in per queue?
4. The sender sees payout destinations and amounts before broadcast, and can
   hold the payouts until the session expires by broadcasting nothing. Is
   that acceptable, and what expiry would suit?
