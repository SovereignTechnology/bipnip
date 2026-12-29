# 12. The CoinJoin channel cycle

Date: 2026-12-01

## Status

Accepted. Not built yet: the stages and what each needs are under "Building it". The executor side is
`docs/executor-api.md`; the CoinJoin side is vortex-ng's ADR 0004 and its JMP draft
`jmp-draft-channel-funding-outputs.md`.

## Context

A trade's sats can be private on Lightning and still be linked on chain: the coins that funded a channel,
and the coins a close pays out, are ordinary wallet coins anyone can follow. bipnip already names vortex-ng
as its CoinJoin executor (ADR 0003: the seller opens "from its node's wallet, or as a vortex-ng coinjoin
output"). This ADR puts that to work for the whole life of the sats: mixed before they enter a channel, spent
in a Mostro trade over channels nobody can see, mixed again when they leave.

![The CoinJoin channel cycle: four phases in a loop](../img/coinjoin-cycle.svg)

### The diagram in plain English

1. **Mix.** Your coins go through several taproot JoinMarket CoinJoins (vortex-ng, `tr0` rounds), each with
   new makers. At the end they are taproot outputs with nothing visible tying them to where they came from.
2. **Open channels inside CoinJoins.** In a CoinJoin round you take as the taker, your own equal output is
   not a wallet coin but a Lightning channel's funding output. Two channels come out of this phase:
   - **Channel 1**, from you (the initiator) to a liquidity seller, paid for with your mixed coins.
   - **Channel 2**, from that seller to the person you will trade with (the accepting peer): liquidity the
     peer bought from the seller, a bipnip lease, funded in the seller's own CoinJoin round.

   Both are private taproot channels, so on chain each funding output looks like every other equal P2TR
   output of its round. Each channel is funded in its own funder's round (channel 1 in yours, channel 2 in
   the seller's), so the two never need to share a round, open at the same time, or close together. Funding
   both in one shared round is later work: it needs a change to the JMP draft (see Later).
3. **Trade.** A standard Mostro trade. You are the BTC seller: you pay the Mostro instance's hold invoice over
   channel 1, and the liquidity seller forwards it. When the fiat is confirmed, the instance pays the buyer's
   invoice, which reaches the accepting peer through the seller over channel 2.
4. **Close and mix again.** Each channel closes cooperatively when its owner is done with it, paying
   straight to a fresh vortex-ng address, and those coins go back into the phase 1 mixing.

## Decision

### Who does what

- **vortex-ng** does every on-chain step: the mixing rounds, the rounds whose taker output funds a channel,
  and the CoinJoins after the closes. It runs as bipnip's executor (`vortexd`, `docs/executor-api.md`) and
  holds its own wallet; bipnip never sees those keys.
- **bipnip** chooses what to open and buys the liquidity: an `OpenIntent` for channel 1, a lease (funded by
  the seller's executor) for channel 2. It checks every channel on its own node as today.
- **Mostro** is untouched. The trade runs on any Mostro instance, upstream mostrod or bipnipd, with any Mostro
  client.

### The channel is the taker's own output

A channel funding output is only ever the **taker's** equal output, as vortex-ng's JMP draft says. JoinMarket
makers see an ordinary round and need nothing new, so the round stays compatible with JoinMarket-NG. The taker
gets the channel's first commitment signed by its peer before it signs the round, so a round that fails
leaves no funded output without a way back.

### Options

Every choice is a parameter of the run or of the channel:

| parameter | values | default |
|---|---|---|
| `funding` | `coinjoin` (a vortex-ng round) · `wallet` (the node's own wallet, as today) | `coinjoin` in the cycle; a lease offer says which it allows |
| `announce` | `private` · `public` | `private` |
| `channel_type` | `taproot` · `anchors` | `taproot` if private, `anchors` if public |
| pit | follows the type: `taproot` → `tr0`, `anchors` → `wsh0` | |
| `fund_from` | vortex-ng wallet · the node's wallet (vortex-ng `--from-lnd`) | vortex-ng wallet |
| `mix_rounds` | rounds before the open, each with makers not used earlier in the cycle | 3 |
| `capacity` | the round's amount, so the funding output is one of the equal outputs | from the trade size plus reserve |
| `max_coinjoin_fee_sat` | maker and mining fees together | 0: parked for `bipnip approve`, as every policy limit |
| `payout_invoice` | `hint` (a hop hint through the seller) · `blinded` | `hint` (see "What we measured") |
| `close_to` | a fresh vortex-ng address · the node's wallet | vortex-ng |
| `remix_rounds` | rounds after the close | 1 |
| channel 1's peer | the lease seller · any other node (keeps the seller off payment 1's route; see Privacy) | the lease seller |

**Public channels.** LND refuses to announce a taproot channel, so a public channel is an anchors channel
(P2WSH) funded in a `wsh0` round, whose outputs have exactly the BOLT 3 funding script's shape. Announcing
it labels that output as a channel and names both nodes; its inputs stay mixed. `wsh0` rounds have only
vortex-ng makers today, since no JoinMarket implementation has that pit. Bonds work on public channels only,
because the instance reads the public graph to judge them.

### Mostro compatibility

- No field, action or order-event tag is added to Mostro: `SmallOrder` is `deny_unknown_fields`, and nothing
  in the cycle needs the instance to know about it.
- The payer pays the hold invoice from its own node with the first hop pinned to channel 1. A payer needs no
  route hint, so this works on any instance whose node has public channels, which every instance needs anyway.
- The payee hands the instance an invoice that reaches it over channel 2. It must pass the instance's payout
  checks: final CLTV delta at most 144, at least an hour left, the exact amount, and routing fees within
  0.2 % (bipnipd `src/lightning/invoice.rs`, `src/lightning/mod.rs`). The helper that makes the invoice checks
  channel 2's fee against that cap first.
- The liquidity parts stay in bipnip's own kinds: optional `channel_type` and `funding` tags on 38735
  (unknown tags are ignored there), optional fields that are left out when unset (the payloads are
  `deny_unknown_fields`), and a `bipnip-lease:v2` contract that binds `channel_type` and `funding`. v1 leases
  keep working.

### Privacy, and an addendum to ADR 0004

ADR 0004 says a fiat trade is never linked to the node-bound liquidity identity by default. In the cycle the
payout goes to the lease buyer's node, so the instance sees that node in the payout invoice. Any Mostro payout
invoice shows the payee's node; what is new is that this node is also a bound liquidity node. So:

- The cycle is opt-in for each run.
- A private lease sends its node binding only to the seller (ADR 0004 already allows this for unannounced
  nodes).
- The docs advise buying the lease on a different instance from the one the trade runs on.
- When channel 1 is bought from the seller of channel 2 (as drawn, and the default), the seller is payment 1's
  first hop, so no route leaves it out: it forwards both payments and can match their amounts against public
  orders. `bipnip cycle pay` says so before it pays. Buying channel 1 from a different node keeps the seller
  off the first hop of payment 1 only: pathfinding may still route payment 1 through the seller. So when
  channel 1's peer is another node, `bipnip cycle pay` also leaves the channel 2 seller out of the rest of the
  route (LND `QueryRoutes` with `ignored_nodes`, then `SendToRouteV2`; Core Lightning `getroute` with
  `exclude`) and refuses to pay when no route avoids it. Then the seller forwards only the payout.

## What we measured

Spikes S1 and S2, 2026-12-01, four LND v0.21.8 nodes on regtest standing in for the initiator, the seller,
the accepting peer and the instance's node, with the instance's payout limits applied by hand (vortex-ng
`tools/lnd-spike`). These are LND's answers; the same steps against a real bipnipd and mostro-cli are the
end-to-end test's.

- LND opens a **private taproot channel** through its PSBT funding shim (`psbt_shim` with `no_publish`, then
  `psbt_verify` with `skip_finalize`; the transaction is signed and broadcast outside the open). The
  transaction had three equal P2TR outputs, the funding output one of them, and the channel opened private and
  stayed out of the graph. The opening node's own wallet built and funded that transaction
  (`wallet psbt fund`), so this shows the order of the calls, not an open from a transaction the node did not
  build. vortex-ng's channel-open test (`regtest_open`) shows that one: its opening node's wallet is empty. The
  same held for LND's production taproot type (`TAPROOT`, `lncli --channel_type taproot`) and for the older
  staging one (`SIMPLE_TAPROOT`, `taproot-staging`); vortex-ng uses the production type.
- LND **refuses a public taproot channel** ("taproot channels must be private").
- A **public anchors channel** funded the same way opened with a P2WSH funding output and was announced.
- Cancelling before the commitment signatures (`shim_cancel`) leaves nothing pending. After them, abandoning
  the channel needs `AbandonChannel` with `i_know_what_i_am_doing` (`pending_funding_shim_only` is refused
  there: LND no longer counts the channel as externally funded); the peer keeps the pending channel until its
  own timeout.
- A **taproot mutual close** to a delivery address is one input with one 64-byte key-path signature: on chain
  it looks like any single-key taproot spend.
- The **payer's leg** works as Mostro's escrow needs it: the initiator paid a hold invoice on the instance's
  node with its first hop pinned to its private taproot channel (by the channel's real SCID); the invoice
  was accepted, settled, and the payment succeeded.
- A **payout with a hop hint** through the seller reached the payee over its private taproot channel within
  the instance's limits (final CLTV delta 80, fee under 0.2 %). The hint names the channel by its alias SCID,
  so the real funding outpoint is not in the invoice.
- A **payout to a blinded path** did not work: the seller, as the path's introduction node, answered
  `InvalidBlinding` every time, with one blinded hop and with LND's defaults. Whether the private taproot
  channel or its alias is the cause is still to find out. `hint` is the default until it works.

## Building it

1. vortex-ng: a mix plan (`vortex-ng mix --rounds N`, with the makers already used left out), then the
   channel open in the taker (`ChannelFunder`, the commitment step before signing), then `vortexd` as the
   executor.
2. bipnip: the buyer checks the channel type (ADR 0003 says it does; `ChannelView` has no type yet), the v2
   lease contract and tags, the executor in the seller's run, the buyer's check that a CoinJoin-funded
   channel came from a real round, policy for the buyer's own opens, then `bipnip cycle`
   (`open`, `pay`, `invoice`, `close`, `status`).
3. One end-to-end test (`itest/cycle/run-cycle.sh`): all four phases with upstream mostro-cli on both sides of
   the trade.

## Later

Both channels in one round (needs the JMP draft to allow more than one channel output, or a maker's); a
single transaction that closes and mixes at once (no node signs a close into a bigger transaction today);
atomic rings (`RingIntent`); Core Lightning and LDK as funders; public taproot channels once taproot gossip
ships; mainnet.

## Consequences

- Sats that pass through a trade start and end as mixed taproot coins, and the channels between are invisible
  on chain when private.
- Every private-channel run is LND-only for now: LND is the one implementation with taproot channels.
- A public channel trades privacy for announcement and bonds, in a smaller CoinJoin crowd.
- The instance, and upstream Mostro, change in nothing.
