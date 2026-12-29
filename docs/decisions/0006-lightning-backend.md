# 6. One Lightning backend trait for instance and agent

Date: 2026-11-10

## Status

Accepted (contract: `crates/bipnip-ln`)

## Context

`mostrod` speaks only to LND (fedimint-tonic-lnd 0.4). Its `EscrowBackend` trait (`src/escrow.rs`) covers
hold invoices with Mostro's own preimage; payouts, `channel_facts` and `get_node_info` call LND directly.
An LNbits request (#514) was closed. Hold-invoice subscriptions are lost when LND restarts (#1078).

bipnip needs LND, Core Lightning and LDK on both sides: the instance (fiat escrow, bonds, graph checks) and
the agent (hold invoices by external hash, opens, channel checks, `signmessage`).

## Decision

- `bipnip-ln::LightningBackend` (MIT OR Apache-2.0) is the one trait: node info, `sign_message`, hold
  invoices by a caller-chosen hash (add, state, settle, cancel), plain invoices, payments, connect,
  open, channels with a peer, graph lookups. Keys cross it as hex strings, so callers on either
  secp256k1 stack can use it.
- Implementations (M1): **LND** via fedimint-tonic-lnd 0.4 (the crate `mostrod` already uses) with a
  baked macaroon limited to the RPCs listed in the trait; **Core Lightning** via cln-grpc with a
  restricted rune, hold invoices through a plugin chosen in the M0 spike; **LDK** via ldk-node
  (`receive_for_hash` / `claim_for_hash` / `fail_for_hash`) or ldk-server's API, decided in the spike.
  Eclair later.
- `bipnipd` moves every direct LND call behind the trait; Mostro's escrow (own preimage) becomes "the
  instance generates P, then `add_hold_invoice(H)`", so one code path serves both.
- Subscriptions re-establish after a node restart and reconcile state by polling
  `hold_invoice_state` (fixes #1078 for every backend).

## Consequences

- The fork's largest upstream diff is this refactor; it is also the most useful piece to offer upstream.
- Each backend gets the same conformance tests in the regtest harness.

## Notes from the LND implementation (2026-11-15)

- `pay_invoice` returns a `PaymentState` after a bounded wait and `payment_state(hash)` follows it: a payment
  to a hold invoice stays in flight until the payee settles, so "pay and return the preimage" cannot be the
  contract. A wait that runs out never cancels the payment.
- The LND backend is behind the `lnd` cargo feature because building `fedimint-tonic-lnd` needs `protoc`;
  the default workspace build (web host, offline builders) does not.
- Measured on LND v0.21.5-beta (`itest/ln`): settling an already-settled hold invoice again succeeds (a retry
  after a lost reply is safe); a preimage matching no invoice, and the right preimage for an unpaid invoice,
  are refused; a brand-new channel can fail the first payment (`failure reason 5`), so callers retry.

## Notes from the LDK and Core Lightning implementations (2026-11-17)

Both were built on what real nodes answered (`spikes/ldk-m3/RESULTS.md`, `spikes/cln-m3/RESULTS.md`), not on
the plan above, which had guessed two things wrong.

- **A backend may lack a capability, and says so.** `BackendError::Unsupported` is an answer the callers
  handle: the conformance run goes on past it, and the agent refuses beforehand what its node cannot do (an
  agent on a node that cannot hold a payment offers no lease). Two capabilities may be missing: hold invoices
  and `graph_channels`. Everything else is required of every backend.
- **LDK is an LDK Server (`ldk-server`) over gRPC, not an embedded `ldk-node`**: the agent sits beside the
  runner's node, as with LND. It pays, opens channels and signs; **it offers no hold invoices**, so an LDK node
  buys leases and joins rings but does not sell. The server can make an invoice on a caller's hash, but its
  lock time is fixed (42 blocks, which left 6 blocks to claim), a held payment cannot be looked up (the only
  signal is a best-effort event; the payment list shows a payment the same way after the node gave it back),
  and an unpaid invoice cannot be cancelled. Offering that to a seller could cost it a channel opened for
  nothing. A lock time on `Bolt11ReceiveForHash` and a lookup of a held payment with its claim deadline would
  lift this.
- **Core Lightning is the node's own JSON-RPC socket, not `cln-grpc` with a rune.** Hold invoices come from the
  `hold` plugin (BoltzExchange/hold), whose commands are ordinary RPC methods on that socket; the other
  candidate (daywalker90/holdinvoice) cannot make an invoice on a hash the caller chose. The socket is the
  whole node: there is no narrower credential for a local client, and the agent must run as a user the node
  lets in. Through the plugin's RPC a hold invoice always locks for 80 blocks.
- **A node may limit the lock time of its hold invoices** (`max_hold_cltv_delta`). The seller asks for no more
  than its node gives, and an offer whose confirmation wait does not fit is refused when it is made.
  `add_hold_invoice` still refuses a request it cannot honour rather than shorten it.
- **Paying an invoice again is not an error on any backend**: while the payment is under way or once it is
  made, the answer is where that payment stands. LND and LDK refuse the repeat with an error of their own and
  Core Lightning refuses one and answers the other; each backend turns that into the same answer.
- **`graph_channels` exists only on LND.** LDK's and Core Lightning's graphs name a channel by short channel
  id, not by funding outpoint. Only an instance needs it (to judge a bond), and the instance runs on LND.
- **Nodes that follow the chain by polling lag a block for a moment** (Core Lightning, LDK Server). Callers
  wait for a count of confirmations; they do not assert it right after a block.


### Notes (2026-11-18): three lookups for watching a lease

- **A plain invoice has its own lookup (`invoice_state`)**, given the invoice's text: unpaid, paid,
  expired, or unknown (since 2026-12-23: Core Lightning no longer has it, and its `autoclean` plugin or its
  user may have deleted it after it was paid). Before this, a seller and a bond claimant asked about their
  plain invoices through `hold_invoice_state`, which Core Lightning answers from the `hold` plugin only and
  LDK does not answer at all, so on those nodes a completion share or a bond claim could never be seen paid.
- **"No such payment" is an answer only from `payment_lookup`.** `payment_state` keeps refusing an unknown
  hash, and LND's refusals all look alike to a caller, so code that asks "did money already leave?" (the
  run's grant, a bond payment, a second completion invoice) asks `payment_lookup`, which says `None` only
  when the node says plainly it has no payment for that hash.
- **`closed_channel` tells a closing or closed channel apart from one never seen**, with the closer when
  the node knows it and the close height where it gives one (LND gives both; Core Lightning gives the
  closer and no height). LDK Server keeps no record of closed channels and answers `Unsupported`.
- **`close_lag_blocks` says for how many blocks the node can go on listing a closed channel as open**
  (#104): LND 2, since it notices a close by its peer only at the close's third confirmation; Core
  Lightning and LDK 0. A lease counts a block as one its channel was open in only that far below the tip.
  `closed_channel` marks a close the node has noticed but not made final (`settling`) when the node gives
  its height once it is (LND), and a lease waits for that height whenever the answer turns on it.
- **A channel's confirmations follow its funding transaction through a reorg.** LND keeps a channel's
  short channel id when a reorg moves the funding transaction, so its backend counts a channel it funded
  from the wallet's record of that transaction (read within a day either side of the block the id names;
  the macaroon needs `onchain:read`). A channel it did not fund, or funded from another wallet, is
  counted from the block LND's chain RPC (`chainrpc.ChainKit`, through a small client of our own, since
  `fedimint-tonic-lnd` does not carry it) shows holding the funding transaction: first the block the id
  names, then those around it, nearest first, within a day either side (#106). What it finds is kept with
  the block's hash, so a later look costs one call while the chain keeps that block; a funding transaction
  in none of those blocks counts 0. A look reads at most 12 blocks and the next goes on where it stopped
  (0 until found); a search is tied to the hash of the last block in its range, read before it starts, so
  a reorg during it makes the look fail and the search start again. The lease watch starts its count again whenever a look puts the funding
  transaction in another block (#104).
- These are required of every backend (no default bodies), so a wrapper such as the agent's `Guard`
  cannot silently miss one.

### Notes (2026-12-28): a spliced channel is the same channel

- **`ChannelView::channel_id` is the id that a channel keeps through every splice.** Core Lightning and LDK
  Server list a spliced channel under its new funding outpoint, with the capacity and the confirmations that
  go with it. By its outpoint alone, a leased channel looked closed after a splice, and an old channel looked
  like a new one. LND does not splice and gives no id: there a channel is known by its outpoint alone.
- **Whoever notes a channel to know it again notes both names** (`ChannelView::names`): the channels that were
  there before a lease or a ring, the ones that a run of ours opened, and the ones it was promised or paid
  for. An open is answered with the outpoint alone. A ring member asks for the id in the same step, for its ring
  can end before the next one. A seller notes it at its next look, and a buyer at every look until it has paid:
  a channel has to be confirmed before it can be spliced.
- **A look finds what is there when it looks.** When a channel is spliced and then closed between two looks,
  the watch asks for the close at the outpoint it knew last. If the node does not know that one any more, the
  lease ends without a word on who closed it or when. The same goes for a channel that was spliced before the
  agent had looked at it once, because the agent was stopped all that time.
- **Runs written before this have no id.** They are read as before and note the one of their own channel at
  their next look. The channels that were there before such a run stay known by their outpoints alone. An older
  agent refuses the state of a run that has an id.
