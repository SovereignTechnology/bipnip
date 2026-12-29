# Executor API: how bipnip asks for a channel open

bipnip agrees *who* opens *what* to *whom*; an executor makes the funding transaction. Two executors:

| executor | how | when |
|---|---|---|
| `PlainNode` | the node's own `open_channel` (`bipnip-ln`) | M1 onward, every backend |
| `VortexNg` | a local request to `vortexd`, vortex-ng's daemon | on regtest, signet and testnet: `OpenIntent` and `Address`, and `MixIntent` and `RemixIntent` if its owner allows mixes; atomic rings after vortex-ng's M5 |

ADR 0012 (the CoinJoin channel cycle) is what most of these requests are for: mixing, opening inside a
round, and mixing a channel's close.

vortex-ng is a separate project with its own rules (JoinMarket semantics, Nostr transport only). bipnip
talks to it across a process boundary and never shares crates with it, so either can release alone. This
file is the contract both sides build to; vortex-ng adopts it in its ADR 0009.

## Transport

A unix socket owned by the user running both daemons (mode 0600), newline-delimited JSON, one request per
connection, then a stream of status lines. No network listener.

- **Taking a request up again.** After a lost connection, or a restart of either side, bipnip sends the same request
  again: the same `intent_id` with the same fields. Nothing is started twice. The first line back is the present
  state with all that is known by then, so lines missed in between are lost without harm; a state may be skipped.
- **A line with `error` and no `state`** says nothing about the `intent_id`: a request may be running under it, or run
  later. The same id is in use with other fields, say, or the executor could not write down how far the request has
  come, or it refused the request while another connection could still have brought the same one. It is not `failed`:
  bipnip asks again with the first request's fields before it opens anything else for that id. Such a line names the
  `intent_id` if the executor got as far as reading one. It does not when the request is no JSON object, or has no
  `type` or no valid `intent_id`, or is of a kind without states and wrong in itself.
- **If a request is sent again while an earlier connection still waits for its answer**, the answer on the later
  connection counts: `failed` on the earlier one does not speak for it.
- **At most sixteen `OpenIntent`s can be open at once**, and as many mixes, counted apart. `vortexd` refuses one more.
- **A request that is refused is not remembered.** `failed` says that nothing runs under its id now. The same request
  sent again later is looked at anew, and may run then. So before bipnip goes another way, it writes down that it does,
  and never sends that id again.

## `OpenIntent`: one channel (a lease, a ring edge, or the cycle's own channel)

```json
{
  "type": "open_intent",
  "version": 2,
  "intent_id": "<uuid v4, chosen by bipnip, in lower case with hyphens>",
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
  node signing, as vortex-ng's `--from-lnd`). A `wsh0` round can only be funded from the wallet. `vortexd` refuses
  `node` for every open so far.
- `max_fee_sat` caps maker fees plus the taker's mining fee; above it the executor fails the intent rather
  than run the round.
- `conflict_confirmations` (at least 1) is how deep a broadcast funding transaction must be before the executor
  counts it as confirmed, and one that conflicts with it before the executor gives that funding up (below). bipnip
  sets it to the agreed `min_confirmations` of the lease or ring the channel belongs to: the depth at which the
  channel itself would have counted.
  Version 1 intents (no `fund_from`, `mixdepth`, `max_fee_sat`, `conflict_confirmations`) are
  refused.
- Status lines: `{"intent_id", "state": "accepted" | "pending_channel" | "broadcast" | "confirmed" |
  "conflicted" | "failed", "funding_outpoint"?: "txid:vout", "funding_tx"?: "<hex>", "reason"?: "..."}`.
  `broadcast` carries the outpoint bipnip reports to the counterparty, and the whole transaction, so a lease
  buyer that asked for a CoinJoin-funded channel can see the round's equal outputs (ADR 0012).
- **Before broadcast**, `failed` means the funding transaction never went out and never will. The executor has
  cancelled its pending channel (before the commitment step) or abandoned it (after it). bipnip may retry with
  `PlainNode` when the terms allow it.
  - **Once the deadline has passed, bipnip takes the request up again (above) and goes by the first line of the
    answer.** If that says `accepted`, `pending_channel` or `failed`, the transaction never went out and never will: the
    executor brings no request to `broadcast` after its deadline (`vortexd`: nor in the last minute before it). If it
    says `broadcast`, `confirmed` or `conflicted`, the next point holds. A line from before the deadline proves nothing,
    since a `broadcast` line can be lost with its connection. Nor does an `error` line, or no answer: bipnip asks again
    until it has one.
  - The peer is not told that a channel was let go. One that had signed may refuse another open from the same node for
    up to 2016 blocks (LND takes one pending channel from a peer unless set otherwise), and one that had only accepted
    the open for about ten minutes. So a retry with the same peer can fail for that alone.
  - An executor that was stopped before it asked the peer to sign may leave an open without coins at the node. It
    commits nothing, and the node gives it up by itself.
- **Once a broadcast was attempted**, the deadline no longer ends the intent, and the channel is never
  abandoned. This includes a broadcast whose outcome is unknown, which the executor reports as `broadcast`.
  The attempt is live until its funding transaction has `conflict_confirmations` confirmations (`confirmed`), or
  until another transaction that spends one of its inputs has (`conflicted`).
  - A conflict in the mempool, or either transaction with fewer confirmations, leaves the state at `broadcast`:
    the other one may still be the one that stays. bipnip does not wait for `confirmed` to use the channel: that is
    the node's to say.
  - If a reorg takes one of them out of the chain before that depth, its count starts again from its next
    confirmation, and the executor sends the funding transaction again.
  - Only at `conflicted` does the executor abandon the node's pending channel, and only then may bipnip retry
    with `PlainNode`. Never while the first funding may still confirm: a second open would commit the
    capacity twice.
  - After `conflicted`, bipnip never sends the `funding_tx` it was given, nor asks the lease buyer to. The channel is
    gone, so what that transaction pays into it would be lost. The executor sends it no more either, but it cannot take
    back the copies that are out: any node that saw the broadcast has one. Only the conflict's depth keeps them from
    confirming.
  - A reorg of `conflict_confirmations` blocks or more is outside this contract, as one of `min_confirmations` or more
    is for the leased channel.

## `MixIntent`: rounds with nothing opened

```json
{"type": "mix_intent", "version": 1, "intent_id": "<uuid>", "pit": "tr0", "rounds": 3,
 "from_mixdepth": 0, "gap_secs": [600, 3600], "max_fee_sat": 9000, "deadline_unix": 1762905600}
```

Phase 1 of the CoinJoin channel cycle (ADR 0012): `rounds` taker rounds one after another, each into the
next mixdepth, each leaving out the makers (nick and bond) already used in this intent.

`gap_secs` is the least and the most seconds from a round's five confirmations to the start of the next one; the time
is drawn anew for each.

Status lines: `{"intent_id", "state": "accepted" | "broadcast" | "confirmed" | "done" | "conflicted" | "failed",
"round"?: n, "txid"?: "<txid>", "mixdepth"?: n, "reason"?: "..."}`.

- `round` is the round the line tells of, counted from 1, and `txid` that round's transaction. On `failed` and
  `conflicted` every round before `round` is confirmed. A `failed` line names no `txid`, since that round sent none.
  `accepted` has no `round`, and neither has the `failed` of a request the executor does not take on.
- `mixdepth` is where the intent's coins are, on every line but `accepted` and `broadcast`, as far as the executor
  knows it.
- The last round's confirmation is told as `done`, with no `confirmed` line before it.

Each round follows these rules:

- **Coins.** The first round takes the coins of `from_mixdepth` that were in a block when the executor first looked,
  once all of them are deep enough (below). Coins that something else on that wallet holds or has spent by then are
  left out, and so is one that arrived later and is not deep enough yet. If that leaves none, the executor looks again
  from time to time. With nothing there for an hour, the intent ends `failed`; coins that something else holds are
  waited for until the deadline. Each later round spends only the coin the round before it paid, and no other that
  lies in the same mixdepth. While the executor's Bitcoin node is still reading blocks, or does not answer, no round
  starts. That hour then begins again, as it does when the executor starts again.
- **Fees.** `max_fee_sat` is for all rounds together, and each may cost at most an equal share of it.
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
  (vortex-ng's avoid ledger). The makers of a round that failed earlier may be chosen again, unless it stopped between
  the last signature and the broadcast: they are recorded just before that.
- **The deadline** stops rounds that have not started. A round already broadcast is followed to `confirmed`
  or `conflicted`. If rounds then remain, the intent ends `failed` with the reason `deadline`. The executor may say so
  before the deadline itself, as soon as no further round could be out in time. A round that was under way and could not
  be broadcast in time ends the intent as `failed` too, with a reason of its own. Once the deadline has passed, the
  first line of an answer tells, as for `OpenIntent`: after `accepted`, `confirmed` or `failed` no further round goes
  out.
- **Bounds.** `vortexd` takes at most ten rounds, a gap of at most a day, and a `deadline_unix` at most a week away:
  that is how long a maker stays out, and past it a maker could be in two rounds of one intent. If the deadline is
  further away than that when a round is due, `vortexd`'s clock is behind: no round starts, and after an hour of it
  the intent ends `failed`. Its owner also sets how many rounds may be asked for in a day, and what each may cost. If
  the owner lowers that cost, or allows no mixes at all any more, this counts for the rounds that have not started yet
  too: the intent then ends `failed`.

`RemixIntent` (below) follows the same rules, its `outpoint` standing for `from_mixdepth`.

## `Address` and `RemixIntent`: the way out of a channel

- `{"type": "address", "version": 1, "intent_id": "<uuid>", "pit": "tr0"}` answers
  `{"intent_id", "address": "<bech32m>"}`: a fresh wallet address, of mixdepth 0, for a cooperative close's delivery
  address. The executor writes it down before it answers, and gives the same `intent_id` the same address again. The
  only other answer is a line with `error` (above): an `Address` has no states, so none is `failed`. That is also what
  comes while the executor's Bitcoin node is still reading blocks, which may pay the address; bipnip asks again later.
  The answer can take minutes, since the executor reads the wallet's blocks first, for one new address after another.
  `vortexd` gives out at most 20 new ones in any 24 hours.
- `{"type": "remix_intent", "version": 1, "intent_id": "<uuid>", "outpoint": "txid:vout", "rounds": 1,
  "max_fee_sat": 3000, "deadline_unix": …}` mixes a close's output again, with status lines as for `MixIntent`.
  - It names the coin, because a taproot mutual close looks on chain like any key-path spend. The executor does not
    check that a close paid it: any coin of its wallet will do.
  - The close may still be unconfirmed: the first round waits until it is deep enough. A coin that the executor's
    Bitcoin node does not know, or knows as spent, is looked for for an hour before the intent ends `failed`. One that
    something else on the wallet holds is waited for until the deadline.
  - It mixes that coin alone. A `MixIntent` from mixdepth 0 also takes a close's coin, but together with whatever else
    is there, which links them.
  - Between its rounds are 5 to 30 minutes.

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

- Amounts and peers in an intent are checked by the agent's policy before the request is sent. vortexd checks the
  amounts, and how many channels and rounds of mixes were asked for in a day, against its own limits once more, but not
  the peers.
- The socket carries no keys, macaroons or preimages.
