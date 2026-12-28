# 4. Node ↔ Nostr key binding, and keeping fiat trades unlinked

Date: 2026-11-10

## Status

Accepted (normative text: `docs/nips/node-binding.md`; code: `bipnip-core` `node_binding`)

## Context

The project owner wants Nostr identities bound to Lightning node keys so "the lightning node does have to
be involved in the social aspect", via "signed attestation + optional node-derived key". No NIP binds a
node key to a Nostr key (checked 2026-11-10). Mostro's instance info event (kind 38385) self-asserts
`lnd_node_pubkey` with no proof from the node.

Every implementation signs messages the same way: `zbase32(31 + recid ‖ compact_sig(sha256d("Lightning
Signed Message:" ‖ msg)))` (LND, Core Lightning's `zbase` field, LDK, ldk-node); Eclair returns the same
65 bytes as hex. A node's own `verifymessage` only accepts keys already in its graph.

## Decision

- **A binding is signed by both keys.** The node signs a canonical statement
  `nostr-node-binding:v1:<bind|revoke>:<network>:<nostr pubkey hex>:<node pubkey hex>:<unix seconds>`;
  the Nostr key signs the addressable event that carries the statement and the node's signature
  (`d` = node key). Verifiers recover the node key from its signature themselves.
- **The node key is the authority.** For one node the newest node-signed statement wins; a revocation
  is a node-signed `revoke` statement and wins ties. A stolen Nostr key cannot keep a binding alive, and
  a replayed old binding loses to the newer revocation. One node binds one Nostr key at a time.
- **Optional node-derived key:** the Nostr key is derived inside the node so it is recoverable from the
  node's seed and needs no separate backup: Core Lightning `makesecret`; LND's signer with a dedicated key
  locator and Schnorr `SignMessage` (the M0 spike must show its output is a valid Nostr signature
  without exporting the key). LDK and Eclair use the attestation only.
- **Privacy split:** the node-bound key is the **liquidity identity**. Fiat trades keep Mostro's
  identity key (index 0 of the NIP-06 path) or Mostro's full-privacy mode and are never linked to the
  node by default: a public node key tied to fiat trades would deanonymise the trader.
- Unannounced or Tor-only nodes may send their binding only to counterparties (inside encrypted
  messages) instead of publishing it.
- **Instances publish a proven binding** next to kind 38385 instead of trusting the self-asserted field.

## Consequences

- Binding a node publishes its key next to a Nostr identity. For the project owner's own mainnet node
  that is a decision he makes himself, later.
- Verification needs no Lightning node and works in the browser (the code is pure and wasm-clean).
- A node key compromise is fatal to the binding (as it is to the node).

## Addendum (2026-12-01): the CoinJoin channel cycle

ADR 0012 routes a fiat trade's payout to a lease buyer's node, which the instance then sees in the payout
invoice. That run is opt-in, a private lease sends its binding only to the seller, and the docs advise a
different instance for the lease than for the trade. ADR 0012's "Privacy" section has the rest.

## Note (2026-11-15): where the liquidity identity comes from

The agent derives the liquidity identity from the same mnemonic as the Mostro keys, on its own NIP-06
account: `m/44'/1237'/38735'/0/0` (Mostro's identity and trade keys are on account 38383). One backup
restores everything, and the node-bound key shares no derivation branch with the fiat identity, so the two
are never the same key and cannot be linked without the mnemonic. The node-derived variant (the key held
inside LND or derived by Core Lightning) remains an option on top; the M0 spike showed LND can sign Nostr
events with a derived key that never leaves the node.

## Addendum (2026-12-21): the binding is looked up again before every payment

A run checked a binding once, when it started, and paid up to a lease's length later. The invoice cannot
show a node that was taken over in between: it still pays the node that was agreed on. The agent now asks
the relays for the payee's newest statement right before each payment it makes, and holds the payment back
after a revocation (`crates/bipnip-agent/src/payee.rs`; the rules are in the lease and ring drafts).

- **There is no maximum age.** A binding stands until its node says otherwise. An age limit would make
  every seller sign again on a schedule, and would still pay a node revoked a minute ago.
- **The look reads everything that names the node, and asks by key as well.** Anyone may publish events that
  name a node, and a relay gives only so many for one request. So the agent reads back to the oldest, and
  also asks for what was published under each key that the node was bound to since its last revocation (the
  latest 20), one key at a time, where nobody else's events can stand in front
  (`crates/bipnip-agent/src/statements.rs`). It asks for that with the node's name and without it, because
  the search by name of some relays can end early. A revocation is found most surely under the key the
  binding was under, which is where the agent's own `bind --revoke --publish` puts it. It counts by the
  node's signature alone, also in an event that has expired or is not valid: a relay may hold nothing
  better.
- **A run with a bond reads the instance's node in this way when it starts, too.** It keeps the node it starts
  with, so with one that was revoked under another key, or bound to another since, it would wait until that
  node is bound to the instance again. When a relay that answers does not give all it holds, or none shows the
  binding by the node's name, the run does not start, and an older node of the instance does not stand in. A
  relay that gives nothing at all is left out here as well, so one that alone holds the newest binding, or a
  revocation, is missed. That is a relay that is not connected within ten seconds, or lets the first question
  time out. All of it may take 40 seconds, because the daemon looks at no other run meanwhile: a relay that
  takes more than about five seconds for each answer can keep a run with a bond from starting.
- **When no relay answers, or one that does cannot be read to the end, the payment waits.** Paying anyway
  would let whoever can cut the agent off from its relays, or flood one of them, hide a revocation. The
  relays are asked again after 30 seconds, and then after twice as long each time, up to ten minutes, and
  once more two minutes before the invoice expires. The cost is that they can delay a payment. An
  upfront or bond invoice that expires meanwhile costs the lease or the ring, not the money. In a lease with
  a bond, an upfront share that goes out a day or more late may leave the channel too little time to be
  confirmed before the bond window ends, and then the instance takes the buyer's bond. In a ring with a bond
  and a window of only an hour or two, one bond that goes out late does the same to every member. A
  completion share does cost its seller the money once the last invoice for it expires. The seller's agent
  stops replacing expired ones a week after the lease ended, so a seller that revoked its binding should
  bind its node again within that week.
- **A payment that the agent's own node cannot make waits as well.** Each try asks the relays first. Tried
  at every step, a payment without a route would open a connection to every relay every five seconds. Some
  relays soon turn such an agent away, and then a revocation that only they hold is missed. So the second
  try waits for at least five seconds, and each one after it for twice as long as the last, up to ten
  minutes. Here too it is tried once more two minutes before the invoice expires. Whatever error the node
  gives, the invoice is kept until it has expired: a node that is just starting may call that a refusal.
  Each payment waits by itself. When three or more wait at once, a relay that lets an address connect only
  once every five minutes still turns the agent away in the end.
- **What it does not cover:** a node taken over whose owner has not revoked it; a relay that withholds a
  revocation, or no longer has it: whoever holds the Nostr key it was published under can have it deleted,
  or put something newer in its place; and a relay that is down, or refuses to be asked, while another
  answers, if only it holds the revocation. Such a relay is left out of the read, or it alone would hold
  every payment: one that wants a login or a fee refuses every time. One that turns the agent away for
  asking too often is left out like it. One that refuses part-way does hold the payment, and the run says
  which one it is.
  A revocation should go to every relay the binding went to. A flood can also hide a revocation that was
  published under a key the agent does not ask for, on a relay that gives fewer than 100 events for a
  request, or that leaves expired ones out of an answer only after it has cut it to size: what such a relay
  sends looks like all it has. On a relay whose search by name can end early, a single event may do that.
  The same goes for a relay whose store fails without a word, or that gives notice of it and still sends
  something; one that sends nothing but the notice is asked again. The binding itself may be missing from
  such an answer too. An upfront share or a bond then waits until another relay shows it, even if a request
  by key would: a revocation may be missing in the same way. A completion share that a revocation holds back
  is owed, so for that one the agent still asks by the key its seller had at the take. When the new binding is
  under another key, the share waits as well.
- **What is out is not called back.** The upfront share is locked at the seller's node once it is paid,
  and the buyer's agent releases it when its own node has verified the channel, whatever the relays say by
  then.
- **What was read of a node is kept** for the run, until the agent restarts: whoever holds the Nostr key can
  have its events deleted, and relays drop old ones. A revocation, or a binding on another network or (for a
  bond) to another key, stands until the node signs a newer binding that fits. A binding that only the agent
  remembers ends what came before it, but pays nobody by itself. Both hold also when the binding's event
  has expired since a look counted it. A statement dated more than ten minutes
  ahead of the agent's clock counts once the clock gets there. Until then a revocation among them only holds
  back a completion share for whose node the relays show no binding. A node that signs about 1,000 of those
  is not paid in that run any more. After a restart only what the relays still hold counts. The key a
  lease's seller was bound to when the order was taken is stored with the run, so that what it published is
  asked for then too.
- **A bond is known by the node it pays.** In a lease with a bond, a seller whose node is also the
  instance's is held to the bond's rule for its own shares too. A node is bound to one Nostr key at a time,
  so one on which an instance takes bonds must stay bound to the instance's. No agent may sell from it or
  publish a binding of it: that would take the place of the instance's binding, and every bond to the
  instance would wait until it publishes its own again.
- **What the relays learn.** Each look names the payee's node, on a connection of its own, but from the same
  network address as the one the agent reads its messages on. By that a relay can link the agent's trade
  keys to the node, and see when a payment to it is due, also one that is then held back. It does not see
  the invoice or the amount. That no more looks follow tells it that the payment went out or was given up.
