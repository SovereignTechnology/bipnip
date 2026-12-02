# Executor API: how bipnip asks for a channel open

bipnip agrees *who* opens *what* to *whom*; an executor makes the funding transaction. Two executors:

| executor | how | when |
|---|---|---|
| `PlainNode` | the node's own `open_channel` (`bipnip-ln`) | M1 onward, every backend |
| `VortexNg` | a local request to `vortex-ngd` | when vortex-ng's Lightning milestone (its M4) lands; atomic rings after its M5 |

ADR 0012 (the CoinJoin channel cycle) is what most of these requests are for: mixing, opening inside a
round, and mixing a channel's close.

vortex-ng is a separate project with its own rules (JoinMarket semantics, Nostr transport only). bipnip
talks to it across a process boundary and never shares crates with it, so either can release alone. This
file is the contract both sides build to; vortex-ng adopts it through its own ADR when it starts the work.

## Transport

A unix socket owned by the user running both daemons (mode 0600), newline-delimited JSON, one request per
connection, then a stream of status lines. No network listener.

## `OpenIntent`: one channel (a lease, a ring edge, or the cycle's own channel)

```json
{
  "type": "open_intent",
  "version": 2,
  "intent_id": "<uuid v4, chosen by bipnip>",
  "peer_node": "<66 hex>",
  "peer_addr": "<host:port or onion:port>",
  "capacity_sat": 2000000,
  "announce": false,
  "channel_type": "taproot",
  "fund_from": "wallet",
  "mixdepth": 4,
  "max_fee_sat": 6000,
  "conflict_confirmations": 3,
  "deadline_unix": 1762905600
}
```

- vortex-ng runs a coinjoin in which its taker output IS the funding output of this channel
  (vortex-ng ADR 0004: the taker opens and signs last). The pit follows the channel type: `taproot` →
  `tr0`, `anchors` → `wsh0`. LND refuses to announce a taproot channel, so `announce: true` needs
  `anchors`; the executor refuses the other pairing.
- `capacity_sat` is the round's amount: the funding output is one of the round's equal outputs.
- `fund_from`: `wallet` (vortex-ng's own wallet, from `mixdepth`) or `node` (the node's wallet coins, the
  node signing, as vortex-ng's `--from-lnd`). A `wsh0` round can only be funded from the wallet.
- `max_fee_sat` caps maker fees plus the taker's mining fee; above it the executor fails the intent rather
  than run the round.
- `conflict_confirmations` (at least 1) is how deep a transaction that conflicts with a broadcast funding
  transaction must be before the executor gives that funding up (below). bipnip sets it to the agreed
  `min_confirmations` of the lease or ring the channel belongs to: the depth at which the channel itself would
  have counted. Version 1 intents (no `fund_from`, `mixdepth`, `max_fee_sat`, `conflict_confirmations`) are
  refused.
- Status lines: `{"intent_id", "state": "accepted" | "pending_channel" | "broadcast" | "confirmed" |
  "conflicted" | "failed", "funding_outpoint"?: "txid:vout", "funding_tx"?: "<hex>", "reason"?: "..."}`.
  `broadcast` carries the outpoint bipnip reports to the counterparty, and the whole transaction, so a lease
  buyer that asked for a CoinJoin-funded channel can see the round's equal outputs (ADR 0012).
- **Before broadcast**, `failed` (or a deadline that passes first) means the funding transaction never went
  out. The executor has cancelled its pending channel (before the commitment step) or abandoned it (after
  it). bipnip may retry with `PlainNode` when the terms allow it.
- **Once a broadcast was attempted**, the deadline no longer ends the intent, and the channel is never
  abandoned. This includes a broadcast whose outcome is unknown, which the executor reports as `broadcast`.
  The attempt is live until its funding transaction confirms (`confirmed`), or until another transaction
  that spends one of its inputs has `conflict_confirmations` confirmations (`conflicted`).
  - A conflict in the mempool, or with fewer confirmations, leaves the state at `broadcast`: either
    transaction may still confirm, and a funding that does ends the intent as `confirmed`.
  - If a reorg takes the conflicting transaction out of the chain before that depth, its count starts again
    from its next confirmation.
  - Only at `conflicted` does the executor abandon the node's pending channel, and only then may bipnip retry
    with `PlainNode`. Never while the first funding may still confirm: a second open would commit the
    capacity twice.
  - A reorg deeper than `conflict_confirmations` is outside this contract, as one deeper than a lease's
    `min_confirmations` is for the leased channel.

## `MixIntent`: rounds with nothing opened

```json
{"type": "mix_intent", "version": 1, "intent_id": "<uuid>", "pit": "tr0", "rounds": 3,
 "from_mixdepth": 0, "gap_secs": [600, 3600], "max_fee_sat": 9000, "deadline_unix": 1762905600}
```

Phase 1 of the CoinJoin channel cycle (ADR 0012): `rounds` taker rounds one after another, each into the
next mixdepth, each leaving out the makers (nick and bond) already used in this intent. The status lines are
`OpenIntent`'s, with `"round": n` added, the round's txid on each `broadcast`, and `"state": "done"` at the end.
Each round follows these rules:

- **Depth.** A round is `confirmed` when its transaction has five confirmations, the depth makers ask of the
  coin the next round commits to. It is `conflicted` when a transaction spending one of its inputs has five
  confirmations. Until then it stays `broadcast`, and a reorg restarts the count, as for `OpenIntent`. The
  depth is fixed: a `MixIntent` carries no `conflict_confirmations`.
- **A round that ends `failed` or `conflicted` ends the intent.** No later round runs, since each round spends
  the coin the one before it makes. The rounds before it stay done. A failed round spent nothing, and neither
  did a conflicted one whose conflicting transaction spent only makers' inputs: the round's own coins stay
  in the mixdepth the last confirmed round paid them to, or in `from_mixdepth` if no round confirmed. A
  conflicting transaction that spent one of the round's own inputs was signed with the executor wallet's keys,
  by another spend of those coins (vortex-ng's `<wallet>.claims` keeps its own commands off a coin while a
  round holds it): those inputs are spent, and the `conflicted` line names that transaction's txid in
  `reason`. The executor does not track that transaction's outputs, which may pay back into the same wallet.
- **No retry inside an intent.** bipnip may send a new `MixIntent` from that mixdepth. The makers of every
  round that reached its broadcast, a conflicted round's included, stay out of later rounds for a week
  (vortex-ng's avoid ledger). The makers of a round that failed before its broadcast are not recorded and may
  be chosen again.
- **The deadline** stops rounds that have not started. A round already broadcast is followed to `confirmed`
  or `conflicted`. If rounds then remain, the intent ends `failed` with the reason `deadline`.

`RemixIntent` (below) follows the same rules, its `outpoint` standing for `from_mixdepth`.

## `Address` and `RemixIntent`: the way out of a channel

- `{"type": "address", "version": 1, "intent_id": "<uuid>", "pit": "tr0"}` answers
  `{"intent_id", "address": "<bech32m>"}`: a fresh wallet address for a cooperative close's delivery
  address. The executor records it as a close coin, because a taproot mutual close looks on chain like any
  key-path spend.
- `{"type": "remix_intent", "version": 1, "intent_id": "<uuid>", "outpoint": "txid:vout", "rounds": 1,
  "max_fee_sat": 3000, "deadline_unix": …}` mixes a close's output again (vortex-ng ADR 0008), with
  status lines as for `MixIntent`.

## `RingIntent`: a whole ring in one transaction

```json
{
  "type": "ring_intent",
  "version": 1,
  "ring_id": "<order id>",
  "members": [{"node": "<66 hex>", "addr": "<host:port>"}],
  "my_index": 0,
  "capacity_sat": 2000000,
  "announce": true,
  "deadline_unix": 1762905600
}
```

Every member's agent sends the same `RingIntent`; the executors build one transaction holding every edge's
funding output, each member funding its own outgoing channel. This needs a vortex-ng specification
extending JoinMarket-NG's JMP-0014 rings (private taproot channels among makers) to regular, announced
channels; that specification is vortex-ng's to write, and the project owner reads it before anything is
posted upstream.

## Security

- Amounts and peers in an intent are checked by the agent's policy before the request is sent; vortex-ngd
  re-checks them against its own limits.
- The socket carries no keys, macaroons or preimages.
