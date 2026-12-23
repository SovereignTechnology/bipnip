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
the relays for the payee's newest statement right before each payment it makes, and holds the payment
back after a revocation (`crates/bipnip-agent/src/payee.rs`; the rules are in the lease and ring drafts).

- **There is no maximum age.** A binding stands until its node says otherwise. An age limit would make
  every seller sign again on a schedule, and would still pay a node revoked a minute ago.
- **When no relay answers, the payment waits.** Paying anyway would let whoever can cut the agent off from its
  relays hide a revocation. The cost is that they can delay a payment, and so can someone who floods a relay
  with events that name the node. An upfront or bond invoice that expires meanwhile costs the lease or the
  ring, not the money. A completion share does cost its seller the money once the last invoice for it expires.
  The seller's agent stops replacing expired ones a week after the lease ended, so a seller that revoked its
  binding should bind its node again within that week.
- **What it does not cover:** a node taken over whose owner has not revoked it; a relay that withholds a
  revocation; and one that is down, or refuses to be asked, while another answers, if only it holds the
  revocation. Such a relay is left out of the read, or it alone would hold every payment: one that wants a
  login or a fee refuses every time. One that refuses part-way does hold the payment. A revocation should go to
  every relay the binding went to. Nor does it see past a flood dated to the revocation's own second on a
  relay that gives fewer than 100 events a page, if that relay holds nothing older that names the node: a
  short page of repeats with nothing behind it is taken for all there is.
- **What was read of a node is kept** for the run, until the agent restarts: whoever holds the Nostr key can
  have its events deleted, and relays drop old ones. A revocation, or a binding on another network or (for a
  bond) to another key, stands until the node signs a newer binding that fits. A binding that only the agent
  remembers ends what came before it, but pays nobody by itself. A statement dated more than ten minutes ahead
  of the agent's clock counts once the clock gets there; a node that signs over 1,000 of those is not paid in
  that run any more. After a restart only what the relays still hold counts.
- **A bond is known by the node it pays.** In a lease with a bond, a seller whose node is also the instance's
  is held to the bond's rule for its own shares too, and waits if the relays lost that node's binding.
- **What the relays learn.** Each lookup names the payee's node, on the connection the agent also reads its
  messages with. A relay can link the agent's trade keys to that node and see when a payment to it is due, also
  one that is then held back. It does not see the invoice, the amount or whether the payment went out.
