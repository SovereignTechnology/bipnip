# Upstream watch

**Rule: before writing a fix for a bug that exists upstream, run `scripts/upstream-watch.sh`.** If upstream
already has a fix merged or in flight, either wait for the release that carries it, or carry a marked patch:
a `Drop-when:` tag in the code and a row in [`upstream-watch.tsv`](upstream-watch.tsv), so the patch is
dropped when upstream catches up instead of living on as a silent divergence. The script reports every
`Drop-when:` that has come due.

bipnip carries three forks, each with a fetch-only `upstream` remote:

| fork | upstream | base |
|---|---|---|
| `bipnipd` | `MostroP2P/mostro` | the merge-base of `main` and `upstream/main` (v0.20.5 since bipnipd #26) |
| `bipnip-core` | `MostroP2P/mostro-core` | the merge-base of `main` and `upstream/main` |
| `bipnip-web` | `RoboSats/robosats` (`frontend/`, by `git subtree split`) | upstream tag `v0.8.9-alpha` (since bipnip-web #8) |

Revisions and release merges are recorded in [`upstream-pins.md`](upstream-pins.md).

## Running it

```sh
scripts/upstream-watch.sh            # fetches each fork's upstream remote, then reports
scripts/upstream-watch.sh --no-fetch # uses the refs already fetched
```

It needs `git` and an authenticated `gh` (read-only API calls), and expects the forks checked out next to
this repo (`BIPNIP_FORKS_DIR` overrides). It never merges, checks out or pushes: the only write is
`git fetch upstream` in each fork and its own snapshot file (`~/.local/state/bipnip/upstream-watch.snapshot`).

For each row of the TSV it prints the upstream issue or PR state; for each upstream repo the latest release;
for each fork the upstream commits since the fork's base that touch the watched paths (in bipnipd:
`src/rpc/`, `src/app/admin_*.rs`, `src/app/release.rs`, anything named `bond*`, `src/db.rs`,
`src/lightning/mod.rs`); and every `Drop-when:` condition, in the TSV or in a fork's code, that is due.

Exit status: **0** nothing changed since the last run and nothing is due; **1** something changed (the
changes are listed) or a drop-when is due; **2** a lookup failed (the snapshot is then left as it was).

## The table

`upstream-watch.tsv`, tab-separated, one row per upstream item:

| column | meaning |
|---|---|
| `id` | `UW-NN`, never reused |
| `component` | fork and area |
| `upstream_repo` | `owner/repo` |
| `item` | `#N`, an issue or PR there; `-` for a fork-only change with nothing upstream to follow |
| `fork_status` | `carried-fix`: the fork carries its own patch. `waiting-upstream`: the fork carries nothing and takes upstream's fix when it is released. `dropped-by-fork`: nothing carried any more, upstream's fix is in the fork's base |
| `drop_when` | when the fork's patch (or the row) should go, below |
| `notes` | what the fork does, in a line; issue numbers and file paths only |

The table holds issue numbers, file paths and one-line descriptions only: no secrets, no reproduction
steps, no exploit detail. Security reports go privately to the maintainers first (see each project's
`SECURITY.md`); a row is added once the issue is public.

## `Drop-when:` conditions

The same grammar in the TSV and in code comments of a fork:

| form | due when |
|---|---|
| `owner/repo#N` | that issue is closed, or that PR is merged or closed |
| `owner/repo@tag` | upstream has that tag (the release that carries the fix is out) |
| `YYYY-MM-DD` | the date is reached (a review date when no upstream event fits) |
| `-` | never (a fork-only change) |

In code, next to the carried patch:

```rust
// Drop-when: MostroP2P/mostro#900 (upstream makes the RPC token mandatory)
```

When one comes due: on the next release merge, take upstream's version, check that it covers what the patch
did (its tests, or ours run against it), remove the patch and its tag, and set the row to `dropped-by-fork`.

## History: issues inherited from Mostro (fiat and bond paths)

This section replaces `docs/security/inherited-issues.md`. Its rows are now in the table (UW-08 to UW-15);
the text below is kept as the record of how each was decided.

Open upstream issues in `MostroP2P/mostro` that the fork (`bipnipd`, v0.20.2) inherited, checked on
2026-11-15. Rule then: each is fixed, or gated so the affected path cannot run, **before any bipnip money path
ships** (M2). A fix is first looked for upstream (merged → take it on the next release merge); otherwise bipnip
fixes it with a regression test first, and offers it upstream after the duplicate check and after the project
owner reads it.

| # | severity | issue | plan (2026-11-15) |
|---|---|---|---|
| 807 | HIGH | Admin gRPC has no code-level authentication (fix PR #877 open) | Gated: RPC off by default, bound to 127.0.0.1; v0.20.2 accepts an optional `auth_token` for the mutating RPCs. Follow #877; don't duplicate it. |
| 1102 | — | The daemon key acts as a dispute solver over Nostr, bypassing the solver checks and the takeover rule | Fix in M1. |
| 808 | HIGH | Swallowed order-status DB writes cause DB↔Nostr divergence (take_sell/flow) | Fix in M1, regression test. |
| 904 | MEDIUM | `release_action` settles the hold invoice before its CAS guard | Fix in M1, regression test. |
| 836 | — | Nostr keys logged in cleartext across modules | Fix in M1 structurally. |
| 1078 | — | Hold-invoice subscriptions lost when LND restarts | Fixed by design in `bipnip-ln` (ADR 0006). |
| 1014 | — | LND credential and settings file permissions | Fix in M1. |
| 954 | — | `SQLITE_BUSY` under concurrent writes drops user actions | Fix in M1, concurrency regression test. |

Also, by design rather than a filed issue: escrow preimages (fiat trades) sat in SQLite in cleartext. Lease and
ring preimages never reach the instance (ADR 0003).

**2026-11-25 (final for H1).** bipnipd main (76f3213) has Mostro v0.20.3 merged (bipnipd #13).
- 807: gated only, left to upstream (the owner, 2026-11-25). The planned refusal to start with the RPC on and
  no token was not built then; tracked as bipnipd #19. Upstream's #877 was stalled.
- 1102: fixed, bipnipd #14 (both event loops refuse the daemon key as a solver; the RPC keeps it).
- 808: audited 2026-11-24; the sites named use compare-and-swap and no write before a publish has its
  failure swallowed. Nothing to change.
- 904: fixed, bipnipd #2 (the release is claimed by compare-and-swap before the settle; a failed settle hands
  the claim back by compare-and-swap so the seller can retry).
- 836: left to upstream (PR #842); v0.20.3 stopped logging DM payloads and receiver keys (#1123).
- 1078: fixed, bipnipd #17 (`keep_watching`). 1014: fixed, fork-only, bipnipd #16. 954: fixed, bipnipd #3.
- Preimages at rest: sealed, bipnipd #18 (NIP-44 to the daemon's own key, bound to the row).
- The fiat flow is checked end to end with upstream's `mostro-cli` (`itest/ln/run-fiat.sh`), and the
  week-long soak (`itest/soak/`, on booty) runs the merged bipnipd.

**2026-11-15.** Checked with the duplicate guard before any work: #807 claimed upstream by PR #877 and #1014
by PR #890; #836 touched by PR #842; #1102, #808, #904, #1078, #954 free. #904 on bipnipd branch
`fix/904-release-claim-before-settle`, regression test first.

**2026-12-08.** Upstream closed #807 on 2026-12-04 with the token still optional (#934) and moved the question
of a mandatory, per-operator credential to #900; #877 was closed unmerged as superseded. #808 was closed as
completed the same day, #836 as not planned on 2026-12-05 (PR #842 still open). Upstream also narrowed #809
to `admin_settle` and #810 to the final conditional write, and recorded in #1146 why claiming a status before
the Lightning call was withdrawn (#961, #963, #972). Fork work from the 2026-12-07 audit (RPC gate, settle
idempotency, stranded-payout re-drive, `admin_cancel` compare-and-swap) is in review and not yet merged;
the rows say where each stands.
