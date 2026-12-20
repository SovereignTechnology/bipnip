# Upstream pins

bipnip forks Mostro and follows these revisions. Moving a pin is deliberate: merge the upstream release on
a branch, read its diff (protocol, escrow, migrations), resolve conflicts, run upstream's and bipnip's
tests, and record it below.

| what | revision | date | why |
|---|---|---|---|
| `MostroP2P/mostro` release `v0.20.2` (tag object `5e123b0b`) | commit `fe2a9052808157b038ae4800a7b1d3785810f277` | 2026-10-28 | fork point of `bipnipd` (GPL-3.0-or-later since v0.19.2) |
| `MostroP2P/mostro-core` release `v0.17.3` (tag object `a85ca6a3`) | commit `97a1fa84fa81d92368c852b943eabf3711564aa2` | 2026-10-07 | fork point of `bipnip-core` (MIT) |
| Mostro protocol | transport v2 (kind 14 + NIP-44), kinds 38383–38389, 8383 | as of v0.20.2 | wire compatibility with upstream apps |
| `nostr-protocol/nips` master | `b587c619c2ea662d40b40976aeccf6ac8d6ba9eb` | 2026-11-10 | kind registry checked for 31735, 38735, 8735 |
| `smallworlnd/publsp` HEAD | `07d5891aef9c4e6e4f44aaff24cf453b69baafa2` | 2026-11-10 | its kind 39735 offers, read for ADR 0005 |
| `lightningdevkit/rust-lightning` main, `lightning/src/util/message_signing.rs` | read 2026-11-10 | 2026-11-10 | message-signing test vectors in `bipnip-core` |

## Lightning implementations

| implementation | version | used for |
|---|---|---|
| LND | 0.21.x (booty's signet lab runs 0.21.5-beta) | hold invoices by hash, opens, `signmessage`, the instance's escrow |
| Core Lightning | v26.06.10 (the Ubuntu 22.04 build), with the `hold` plugin v0.3.3 (BoltzExchange/hold, MIT) | the same except the instance's escrow, over the node's JSON-RPC socket (`cln-rpc` 0.7); hold invoices through the plugin, 80 blocks of lock time |
| LDK | LDK Server (`lightningdevkit/ldk-server`) at `d7e7a2e708664af922c53c786ad6a5df622f5dd8` (2026-11-12), the revision `ldk-server-client` is taken from | paying, opens, `signmessage`; no hold invoices yet (ADR 0006) |
| Eclair | 0.14.x | later; `signmessage` returns hex |

### Known bugs in the pinned versions

- **Core Lightning v26.06.10 aborts for good after some reorgs (#100).** A node with two or more
  channels whose funding transactions are reorged out after reaching `CHANNELD_NORMAL` keeps their
  old short channel ids. If the new chain puts one of them where another still holds its id (same
  height, another position), `lightningd` aborts in `channel_scid_map_add` (`FATAL SIGNAL 6`), and
  again on every start. Reproduced by `itest/ln/cln-reorg-crash.sh`. It exits 0 while every
  scenario still does what v26.06.10 was seen to do. On any other exit, read its `RESULT` lines
  and its summary: a changed outcome can be a fix or a step that failed. The only way back found
  is a database edit (clear `channels.scid` from the fork height up, with the node stopped and
  backed up). Not reported upstream yet. The soak's reorgs no longer trigger it.
- **LND 0.21.5 keeps a channel's short channel id when a reorg moves its funding transaction, and lists a
  channel its peer closed on chain as open and active until the close has three confirmations (#104).**
  Together they let a seller on LND bill a lease that a reorg and an early close cut short (soak run 6).
  The LND backend counts a channel it funded from its wallet, which follows the funding transaction, and
  says its close lag is 2 blocks (ADR 0006). Shown by `itest/ln/lnd-reorg-watch.sh`, which exits 0 while
  LND still does both; on any other exit, read its `RESULT` lines: a fixed LND can let the lag shrink.

## Toolchain

Rust 1.94.0 (`rust-toolchain.toml`), upstream Mostro's pin, in all three repos.

## History

- 2026-11-10: initial pins (M0).
- 2026-11-17: Core Lightning and LDK Server pinned for the two new backends (Phase 3 spikes).
- 2026-12-09: Core Lightning v26.06.10's reorg abort noted under the pins (#100).
- 2026-12-13: LND 0.21.5's kept short channel ids and late-seen closes noted under the pins (#104).
