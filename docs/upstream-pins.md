# Upstream pins

bipnip forks Mostro and RoboSats' frontend and follows these revisions. Moving a pin is deliberate:
merge the upstream release on a branch, read its diff (protocol, escrow, migrations), resolve conflicts,
run upstream's and bipnip's tests, and record it below.

| what | revision | date | why |
|---|---|---|---|
| `MostroP2P/mostro` release `v0.20.2` (tag object `5e123b0b`) | commit `fe2a9052808157b038ae4800a7b1d3785810f277` | 2026-10-28 | fork point of `bipnipd` (GPL-3.0-or-later since v0.19.2) |
| `MostroP2P/mostro-core` release `v0.17.3` (tag object `a85ca6a3`) | commit `97a1fa84fa81d92368c852b943eabf3711564aa2` | 2026-10-07 | fork point of `bipnip-core` (MIT) |
| `MostroP2P/mostro` release `v0.20.5` (tag object `02e77e50`) | commit `eadb2b69434c46acd013edac90517ef0a8aeb38c` | 2026-12-17 | merged into `bipnipd` with v0.20.4 (bipnipd #26); v0.20.3 before it (bipnipd #13) |
| `MostroP2P/mostro-core` release `v0.17.5` (tag object `1c9378a0`) | commit `1999c3f61279759414d889d404ee355c70398716` | 2026-11-29 | merged into `bipnip-core` (bipnip-core #11) |
| `MostroP2P/mostro-core` release `v0.18.0` (tag object `e913ca5f`) | commit `5a421d1ca6b40048c16c22c7836e2c56c2129faa` | 2026-12-16 | merged into `bipnip-core` (bipnip-core #22) |
| `RoboSats/robosats` release `v0.8.9-alpha` (lightweight tag) | commit `80fbfdb25e15f81e4f97b69db9ef1f816dd066e9` | 2026-12-02 | its `frontend/`, by `git subtree split`, merged into `bipnip-web` (bipnip-web #8) |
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
- 2026-12-20: release merges recorded: Mostro v0.20.5 (bipnipd #26), mostro-core v0.17.5 (bipnip-core #11),
  RoboSats v0.8.9-alpha (bipnip-web #8). What upstream changes next is tracked in
  [`upstream-watch.md`](upstream-watch.md).
- 2026-12-29: mostro-core v0.18.0 (bipnip-core #22).
