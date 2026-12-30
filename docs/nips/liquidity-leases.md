Liquidity Leases over Mostro instances
======================================

`draft` · bipnip, 2026-11-10 · requires: the node-binding draft, Mostro protocol v2

A seller opens a Lightning channel of agreed capacity to a buyer and keeps it open for an agreed number of
blocks; the buyer pays a fee. An instance (a `bipnipd`) coordinates, but never holds the payment or its
preimage: **the buyer keeps the preimage until its own node has verified the channel**.

## Roles and identities

- **Seller** and **buyer**: agents with a node and a node binding (kind 31735). The identity they prove
  in Mostro's transport for a lease is their node-bound key.
- **Instance**: publishes the order, checks bindings and rules against its own node's graph, relays
  messages, records ratings, and holds the optional buyer bond.

## Lease order (kind 38735, `k` = `lease`)

Published and signed by the instance after a seller's `lease-offer`, `d` = order id. Tags (one value each
unless noted):

| tag | meaning |
|---|---|
| `k` | `lease` |
| `s` | status: `pending`, `in-progress`, `success`, `canceled`, `expired` |
| `node` | the seller's node key (66 hex); the seller's binding must verify |
| `network` | as in the binding |
| `capacity` | `<min_sat>` `<max_sat>` (two values) |
| `duration` | lease length in blocks |
| `fee` | `<base_sat>` `<ppm of capacity>` (two values) |
| `split` | upfront share in percent (1–100); the rest is paid at lease end |
| `fee_caps` | `<max base msat>` `<max ppm>` the seller promises not to exceed on this channel |
| `confs` | confirmations the buyer waits for before releasing the preimage |
| `announce` | `true` or `false` |
| `channel_type` | `anchors` or `taproot` (repeatable) |
| `rules` | optional: what the buyer's node must show in the public graph, one `name=value` value per rule set, in this order: `min_channels=<n>`, `min_capacity_sat=<sat>`; absent when none is set |
| `bond` | buyer bond in sat, or `0` |
| `expiration` | NIP-40 |

Implemented so far (`bipnip-core`, `lease`, `lease_message` and `lease_order`): `node`, `network`,
`capacity`, `duration`, `fee`, `split`, `confs`, `announce`, `bond`, `rules` and the expiry. `fee_caps` and
`channel_type` are not part of the v1 contract yet. Until the contract names a type, the buyer's agent takes
an anchors or a taproot channel, the only types an offer can name, and refuses any other, or one whose type
its node does not report. The rules are not in the contract text: they decide who
may take the offer, not what is leased. The buyer's bond works as described under
[The buyer's bond](#the-buyers-bond): the `bond` tag and the offer's `bond_sat` (0, or at least 1 000 sat,
at most the smallest capacity on offer, announced channels only). The bond is not in the contract text:
the buyer agrees to it by paying the instance's bond invoice.

### Status

| `s` | when |
|---|---|
| `pending` | the offer is open |
| `in-progress` | a buyer took it; the lease is being set up |
| `success` | the seller reported the lease active |
| `canceled` | withdrawn by the seller, canceled by either party before the lease was active, or stalled |
| `expired` | nobody took it in time |

- The instance republishes the order when its status changes, each event dated after the last, so a relay
  always keeps the newest.
- `expiration` is the offer's expiry, whatever the status. Relays drop the event then, so the instance
  publishes nothing for the order after that point; in practice `expired` is implied by the event
  disappearing, and a client must treat a `pending` order past its `expiration` as closed.
- An order that is canceled before its first event reached a relay is never published.
- A lease with no setup step for 48 hours (the longest a hold invoice lives) is canceled by the instance and
  both parties are told. This is bookkeeping: by then the buyer's payment has timed out and been refunded.
  If the seller settled but never reported the lease active, the channel and the payment stand between the
  two nodes regardless of what the instance records.
- An instance in maintenance mode accepts no new offers and no new takes; leases under way continue.

## The contract

The buyer writes the contract; both sides refer to it by its id. Canonical text (ASCII, no spaces):

```
bipnip-lease:v1:<network>:<seller node>:<buyer node>:<capacity_sat>:<duration_blocks>:<fee_base_sat>:
<fee_ppm>:<upfront_percent>:<min_confirmations>:<announce 0|1>:<payment_hash>:<created_at>
```

The lease id is the SHA-256 of that text, in hex. The fee is `fee_base_sat + floor(capacity_sat ×
fee_ppm / 1 000 000)`; the upfront share is `ceil(fee × upfront_percent / 100)` and the completion share
is the rest. Seller and instance refuse a contract whose terms are not exactly the offer's at a capacity
inside the offer's range, so nothing a buyer writes can change the price.

## Messages

Mostro protocol v2 messages with these actions; all but the first carry the order id. The payload is
`{"lease": {"<name>": {…}}}`. Unknown fields are refused.

| action | direction | payload |
|---|---|---|
| `lease-offer` | seller → instance; echoed back with the order id | `offer`: network, seller node, the seller's binding event, capacity range, duration, fee, split, confirmations, announce, expiry |
| `take-lease` | buyer → instance → seller | `take`: the contract text, the buyer's binding event, optionally the buyer's node address |
| `lease-invoice` | seller → instance → buyer; and seller → buyer, *peer*, with proof of identity | `invoice`: lease id, BOLT 11 hold invoice |
| `lease-channel-opened` | seller → instance → buyer | `channel`: lease id, funding txid, output index |
| `lease-preimage` | buyer → seller, *peer* only | `preimage`: lease id, preimage |
| `lease-active` | seller → instance → buyer | none |
| `lease-completion-invoice` | seller → instance → buyer | `invoice`: lease id, BOLT 11 invoice |
| `lease-bond-invoice` | instance → buyer, when the offer asks for a bond | `invoice`: lease id, a hold invoice on the instance's node |
| `lease-bond-claim` | instance → seller: none ("the buyer's bond is owed to you"); seller → instance: `invoice`: lease id, the seller's own invoice | |

Each side learns the other's trade key from the instance (`trade-pubkey`), and the buyer will send the
preimage to the one it was told. An instance that named a key of its own would hold the preimage while the
payment is still locked. So the seller shows its key itself: it sends its `lease-invoice` a second time,
from its trade key straight to the buyer's, with the transport's identity proof for its node-bound key. That
proof covers the message and the trade key it is sent from, so an instance cannot reuse it for another key.
The buyer pays nothing until such a message for this lease has come from the key the instance named. It also
shows that the seller was told the buyer's real key: sent to any other, the message would not have arrived.

A binding carried in a message must verify and bind that node, on that network, to the Nostr key that
sent the message. That shows the node once vouched for the key. Whether it has been revoked since is looked
up on the relays: by the instance when an offer or a take comes in, and by the buyer before it takes an order
and before each payment (below). The seller does not look for a revocation by the buyer's node: it is paid
for the channel it opens, whoever the buyer is.

A payment comes long after that check: hours after a take, or a lease's whole length. Right before each
one (the upfront share, the completion share, a bond) the buyer's agent asks the relays for the newest
statement of the node it is about to pay, and pays only if that is a `bind` on the lease's network; for a
bond, a `bind` to the instance's own key. After a `revoke`, or when no relay answers or one that does
cannot be read to the end, nothing is paid and the agent looks again later. (A relay that is down, or
refuses to be asked at all, counts as one that does not answer; ADR 0004 lists what this look can miss.)
The lease does not end by it: a seller that revoked its binding is paid once its node is bound again, if
the invoice is still good then. The completion share alone is also paid while the relays hold no binding
of the node, unless a `revoke` or a `bind` on another network is the newest statement the agent has read
of it, with or without those dated more than ten minutes ahead of its clock: the share is earned by then,
and a relay that dropped an old event revokes nothing. The share can still be lost to a long wait: a
seller may bill it eight times and bipnip's agent stops a week after the lease ended, so a share held back
past the last invoice stays unpaid. An upfront share that is locked already is not called back: only the
channel decides whether `P` is released (below), whatever became of the binding since.

In a lease with a bond every payment to the instance's node keeps to the bond's rule, whatever it is for. A
node is bound to one key at a time, so the node on which an instance takes bonds must stay bound to the
instance's key. A seller must not run on it: the binding in its offer would take the place of the
instance's, and hold up every bond to that instance.

A seller with no answer to its `lease-offer` sends it again while the offer can be taken: unchanged,
from the same identity and trade key, under the same request id. An instance that was down when the
first copy reached the relays never reads it. The instance answers a repeat with the order its first
copy made, so a repeat never makes a second order, and refuses it (`not_allowed_by_status`) once that
order has ended, or was never taken and has expired.

An instance says it does this with its liquidity revision (below), 1 or higher. A seller sends its offer
again only to such an instance. To any other it sends the offer once, since a second copy could make a
second order; an offer such an instance missed while it was down goes unanswered and ends.

## Liquidity revision

An instance advertises the revision of these drafts it speaks in its info event (kind 38385), in the tag
`["liquidity_revision", "<n>"]`, beside `protocol_version`. Upstream Mostro clients ignore the tag. An
agent reads it from the newest info event the instance signed, as it reads `pow`, and reads it again from
time to time: an instance can be upgraded while the agent runs.

| revision | what it adds |
|---|---|
| none | the tag is absent, has no value, or the value is not a whole number: a daemon that predates it |
| `1` | a repeated `lease-offer`, `ring-offer` or `take-ring-slot` is answered with what its first copy made (the same order or seat); [Messages](#messages) here and in the rings draft |

An agent sends a `lease-offer`, `ring-offer` or `take-ring-slot` again only to an instance at revision 1 or
higher, and to any other instance only once. An instance that refuses lease and ring actions altogether
(one that escrows with Cashu, say) advertises no revision.

## Flow

All messages are Mostro protocol v2 messages (kind 14, NIP-44) unless marked *peer*, which go directly
between the two trade keys over the same transport.

1. **Take.** The buyer's agent generates a random 32-byte preimage `P`, computes `H = sha256(P)`, writes
   the contract (capacity, the offer's terms, both nodes, `H`) and sends `take-lease` with the order id,
   the contract, its binding event and, if needed, its node address. The instance checks the binding,
   the contract against the offer, and the rules against its own graph. If the offer asks for a bond,
   the take waits here: the instance sends the buyer a `lease-bond-invoice`, and goes on only once that
   payment is locked (an hour at most; otherwise the lease is canceled and the seller was never asked).
2. **Invoice.** The instance forwards the take to the seller. The seller's agent has its **own node**
   create a hold invoice on `H` for the upfront share, valid ≤ 48 h, `min_final_cltv_expiry_delta` within
   the instance's `payment_cltv_limit` and at least `confs` + 36 blocks (room to open, confirm and
   settle before the payment would go back), and sends it (`lease-invoice`) to the instance. Once it also
   knows the buyer's trade key, it sends the same straight to the buyer (*peer*), with proof of its identity.
3. **Pay.** The buyer's agent waits until the seller has shown its trade key that way
   ([Messages](#messages)). It checks the invoice that the instance passed on: payee = the seller's bound
   node key, payment hash = `H`, amount = the upfront share for the chosen capacity, expiry and CLTV within
   limits. It pays; the HTLC is held at the seller's node. The instance knows `H` as well, so until the seller
   has shown its key the agent takes no payment on `H` that its node reports for this one.
4. **Open.** When its node reports the invoice accepted, the seller opens the channel to the buyer
   (from its wallet or as a vortex-ng coinjoin output) and sends `lease-channel-opened` with the funding
   outpoint.
5. **Verify and release** (*peer*). The buyer's agent waits until its own node shows a channel with:
   remote = the seller's node, the agreed capacity, seller as initiator, the agreed channel type and
   announce flag, at least `confs` confirmations, and it was not there before the lease. A splice gives an
   old channel a new funding outpoint, so the agent also compares the id that a channel keeps through a
   splice, where its node gives one. By that id it also knows the reported channel again if a splice moves it
   before `P` has gone out, and checks it as it is after the splice. Then it sends `P` to the seller's trade key
   (`lease-preimage`). Before this point `P` is never sent anywhere, and it never goes to the instance.
6. **Settle.** The seller's agent checks that `P` hashes to `H`, settles the hold invoice with it and
   reports `lease-active`.
7. **Completion.** At `funding height + duration`, the seller sends an ordinary invoice for the remaining
   share (`lease-completion-invoice`); the buyer's agent pays it if its node still sees the channel open.
   The invoice's description is `bipnip lease <id> completion`, with the first 16 hex digits of the lease id.
   The buyer's agent refuses any other: two leases with one seller can have the same share, and the bill of
   one could be passed on as the other's.
8. **The watch and the end.** Both agents watch the channel on their own node from the moment the lease is
   active until it has the lease's length in confirmations, or is gone. The seller bills the completion share
   then; an invoice that expires unpaid may be replaced (the instance relays a new one once the last has
   expired, up to eight). The buyer pays one completion invoice per lease, and pays it when its own node saw
   the lease through, even if the channel is gone when the bill arrives.

   A splice closes nothing. The channel moves to another funding transaction and is still the same one: the
   lease goes on, counted from the first funding transaction, as long as the channel holds at least the
   leased capacity. A splice that leaves it with less ends the lease in the block that holds the splice.
9. **Outcomes.** Each party may publish a kind 8735 outcome (the liquidity-outcomes draft).

## The buyer's bond

An offer may ask its buyer for a bond, so that a buyer who walks away from an opened channel pays for
it. It is a hold invoice on the instance's own node, for a preimage only the instance knows, on the same
terms as a ring's bond (`liquidity-rings.md`): the buyer's agent pays it only if it pays the node the
instance's own binding names, for exactly the order's bond, with a final CLTV delta of at most 720 blocks,
and only up to the limit the buyer set on its own agent. It refuses one with the payment hash of the lease
itself: the buyer's own preimage would pay it.

- **Returned** when the seller reports the lease active; when the lease is canceled before the seller
  reported a channel; and when the seller itself cancels.
- **Decided at the end of the bond window** (48 hours from the take unless the instance sets less) when
  the lease never became active after the seller reported a channel, whether the buyer canceled or just
  went quiet. The instance looks in its own node's graph for the outpoint the seller reported: between
  the two nodes, of the contract's capacity, and not there when the bond was locked. If it is there, the
  bond is taken and owed to the seller; if not, it is returned. The seller's word alone never takes it.
- **Paid on.** The instance tells the seller (`lease-bond-claim` without a payload); the seller answers
  with an invoice for the bond less the 1% routing reserve. When its own node shows that paid, the seller
  cancels the lease's hold invoice, so the buyer's upfront payment goes back: a seller is paid the bond or
  the fee, never both. An unclaimed bond stays with the instance after seven days.

What the buyer trusts the instance with is what a ring member does: the bond itself, the instance's view
of the graph, and liveness. What the seller trusts it with is being paid on a bond that was taken.

## Failure handling

| case | result |
|---|---|
| the instance names a trade key that is not the other side's | the buyer never hears from the seller, and pays nothing |
| seller never opens | the seller cancels, or the HTLC times out; the buyer is refunded; negative outcome |
| channel differs from the terms | the buyer does not release `P`; the invoice expires; dispute if the seller claims otherwise |
| buyer withholds `P` after a verified open | with a bond: once the bond window has ended, an announced channel visible in the instance's own graph → the buyer's bond is paid on to the seller, who then gives the upfront payment back. Without a bond, or unannounced: the upfront payment times out and the seller keeps a channel it was not paid for; a solver may later decide from the signed messages |
| seller closes early | completion share unpaid; negative outcome |
| a splice leaves less than the leased capacity | the lease ends there: completion share unpaid; `closed-early` with the closer `unknown` |
| seller raises fees above `fee_caps` | negative outcome; buyer may close |

## Limits

- Hold windows ≤ 48 h: held HTLCs tie up liquidity on every node in the payment path.
- A splice takes both nodes, and a node does not say which of them asked for it. So a buyer with a balance in
  the channel can splice it out, keep the rest of the fee, and is not named for it. The same goes for a seller
  that takes its own liquidity back, which then goes without the completion share.
- A seller's node must support hold invoices on an external hash (LND `AddHoldInvoice`, Core Lightning with
  a hold-invoice plugin, LDK `receive_for_hash`).
