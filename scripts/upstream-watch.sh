#!/usr/bin/env bash
# upstream-watch.sh: what moved upstream since the last run, for every item in
# docs/upstream-watch.tsv and every fork's watched paths. Read-only towards the
# forks' branches: it fetches the `upstream` remote and never merges, checks out
# or pushes anything. Rules: docs/upstream-watch.md.
#
# Usage: scripts/upstream-watch.sh [--no-fetch] [--state FILE]
#   --no-fetch   skip `git fetch upstream` in the forks (use the refs already there)
#   --state FILE where the last run's snapshot lives
#                (default: ${XDG_STATE_HOME:-~/.local/state}/bipnip/upstream-watch.snapshot)
# Env: BIPNIP_FORKS_DIR (default: the directory holding this repo) — where
#      bipnipd, bipnip-core and bipnip-web are checked out.
# Needs: bash 4+, git, gh (authenticated; read-only API calls).
#
# Exit: 0 nothing changed and no drop-when has come due; 1 something changed
# since the last run, or a drop-when has come due; 2 the watch itself failed.
set -uo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
root=$(cd "$here/.." && pwd -P)
tsv="$root/docs/upstream-watch.tsv"
forks_dir=${BIPNIP_FORKS_DIR:-$(dirname "$root")}
state=${XDG_STATE_HOME:-$HOME/.local/state}/bipnip/upstream-watch.snapshot
fetch=1

while [ $# -gt 0 ]; do
  case "$1" in
    --no-fetch) fetch=0 ;;
    --state) shift; state=${1:?--state needs a file} ;;
    -h|--help) sed -n '2,17p' "$0"; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
  shift
done

# fork | upstream repo | base (merge-base, or tag:<upstream tag> for a subtree split) | watched pathspecs (upstream side)
FORKS=(
  "bipnipd|MostroP2P/mostro|merge-base|src/rpc :(glob)src/app/admin_*.rs src/app/release.rs :(glob)**/bond* :(glob)**/bond*/** src/db.rs src/lightning/mod.rs"
  "bipnip-core|MostroP2P/mostro-core|merge-base|src"
  "bipnip-web|RoboSats/robosats|tag:v0.8.9-alpha|frontend/src/components/Dialogs frontend/src/utils/nostr.ts frontend/src/models/Federation.model.ts frontend/package.json"
)

command -v gh >/dev/null || { echo "gh is not installed" >&2; exit 2; }
[ -r "$tsv" ] || { echo "cannot read $tsv" >&2; exit 2; }

today=$(date -u +%F)
snapshot_error() {
  echo "could not save snapshot to $state" >&2
  exit 2
}

snap=$(mktemp) || snapshot_error
staged=
trap 'rm -f -- "$snap"; if [ -n "$staged" ]; then rm -f -- "$staged"; fi' EXIT

save_snapshot() {
  local dir
  dir=$(dirname -- "$state") && mkdir -p -- "$dir" && [ ! -d "$state" ] &&
    staged=$(mktemp "$dir/.upstream-watch.XXXXXXXX") &&
    cp -- "$snap" "$staged" && mv -f -- "$staged" "$state" || snapshot_error
  staged=
}

failures=0
due=0

# State of an issue or PR: "open", "closed", "closed (not_planned)" or "merged".
item_state() { # repo number
  gh api "repos/$1/issues/$2" \
    --jq 'if .pull_request and .pull_request.merged_at then "merged"
          elif .state == "closed" and (.state_reason // "") != "" and .state_reason != "completed" then "closed (\(.state_reason))"
          else .state end' 2>/dev/null
}

declare -A release_cache=()
latest_release() { # repo
  if [ -z "${release_cache[$1]+x}" ]; then
    local rel
    rel=$(gh api "repos/$1/releases/latest" --jq .tag_name 2>/dev/null) || return 2
    [ -n "$rel" ] || return 2
    release_cache[$1]=$rel
  fi
}

tag_exists() { # repo tag
  local refs ref
  # A successful lookup can return zero refs or refs with the same prefix.
  refs=$(gh api "repos/$1/git/matching-refs/tags/$2" --jq '.[].ref' 2>/dev/null) || return 2
  while IFS= read -r ref; do
    [ "$ref" = "refs/tags/$2" ] && return 0
  done <<<"$refs"
  return 1
}

# Returns 0 if due (prints a reason), 1 if pending, or 2 on lookup failure.
drop_due() { # condition default_repo
  local cond=$1 repo=$2 st
  case "$cond" in
    -|'') return 1 ;;
    [0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9])
      [[ "$today" > "$cond" || "$today" == "$cond" ]] && { echo "date $cond reached"; return 0; }
      return 1 ;;
    *@*)
      local r=${cond%@*} t=${cond#*@}
      [ -n "$r" ] || r=$repo
      if tag_exists "$r" "$t"; then
        echo "$r@$t is tagged"
        return 0
      elif [ "$?" -eq 2 ]; then
        echo "$r@$t could not be read" >&2
        return 2
      fi
      return 1 ;;
    *#*)
      local r=${cond%#*} n=${cond#*#}
      [ -n "$r" ] || r=$repo
      [[ "$n" =~ ^[0-9]+$ ]] || { echo "unreadable drop-when '$cond'"; return 0; }
      st=$(item_state "$r" "$n") || st=""
      case "$st" in
        closed|'closed ('*')'|merged) echo "$r#$n is $st"; return 0 ;;
        "") echo "$r#$n could not be read" >&2; return 2 ;;
      esac
      return 1 ;;
    *) echo "unreadable drop-when '$cond'"; return 0 ;;
  esac
}

echo "== upstream items (docs/upstream-watch.tsv)"
while IFS=$'\t' read -r id component repo item status drop _notes; do
  case "$id" in ''|'#'*|id) continue ;; esac
  st="-"
  if [[ "$item" =~ ^#([0-9]+)$ ]]; then
    st=$(item_state "$repo" "${BASH_REMATCH[1]}") || st=""
    if [ -z "$st" ]; then st="UNREADABLE"; failures=$((failures + 1)); fi
  fi
  printf 'item\t%s\t%s%s\t%s\n' "$id" "$repo" "$item" "$st" >>"$snap" || snapshot_error
  ref=$repo$item
  [ "$item" = "-" ] && ref=$repo
  printf '  %-6s %-28s %-24s %-22s %s\n' "$id" "$component" "$ref" "$st" "[$status]"
  if reason=$(drop_due "$drop" "$repo"); then
    printf 'due\t%s\t%s\n' "$id" "$reason" >>"$snap" || snapshot_error
    printf '         DROP-WHEN DUE: %s (drop_when %s)\n' "$reason" "$drop"
    due=$((due + 1))
  elif [ "$?" -eq 2 ]; then
    failures=$((failures + 1))
  fi
done <"$tsv"

echo
echo "== upstream releases"
for repo in $(printf '%s\n' "${FORKS[@]}" | cut -d'|' -f2 | sort -u); do
  if ! latest_release "$repo"; then
    echo "  $repo: latest release could not be read" >&2
    failures=$((failures + 1))
    continue
  fi
  rel=${release_cache[$repo]}
  printf 'release\t%s\t%s\n' "$repo" "$rel" >>"$snap" || snapshot_error
  printf '  %-24s latest release %s\n' "$repo" "$rel"
done

echo
echo "== forks: upstream commits on watched paths since the fork's base"
for spec in "${FORKS[@]}"; do
  IFS='|' read -r fork repo base paths <<<"$spec"
  dir="$forks_dir/$fork"
  if ! git -C "$dir" rev-parse --git-dir >/dev/null 2>&1; then
    echo "  $fork: not checked out at $dir, skipped"
    failures=$((failures + 1))
    continue
  fi
  if [ "$fetch" = 1 ] && ! git -C "$dir" fetch --quiet --tags upstream 2>/dev/null; then
    echo "  $fork: git fetch upstream failed"
    failures=$((failures + 1))
  fi
  head=$(git -C "$dir" rev-parse --verify --quiet upstream/main) || head=""
  if [ -z "$head" ]; then
    echo "  $fork: no upstream/main ref"
    failures=$((failures + 1))
    continue
  fi
  case "$base" in
    merge-base) from=$(git -C "$dir" merge-base main upstream/main) || from="" ;;
    tag:*) from=$(git -C "$dir" rev-parse --verify --quiet "${base#tag:}^{commit}") || from="" ;;
  esac
  if [ -z "$from" ]; then
    echo "  $fork: cannot resolve base '$base'"
    failures=$((failures + 1))
    continue
  fi
  read -r -a pathspecs <<<"$paths"
  if ! commits=$(git -C "$dir" log --no-merges --format='%h %ad %s' --date=short "$from..$head" -- "${pathspecs[@]}"); then
    echo "  $fork: git log failed" >&2
    failures=$((failures + 1))
    continue
  fi
  n=0
  [ -n "$commits" ] && n=$(printf '%s\n' "$commits" | wc -l)
  newest=${commits%%$'\n'*}
  printf 'fork\t%s\t%s\t%s\n' "$fork" "${newest%% *}" "$n" >>"$snap" || snapshot_error
  printf '  %s: base %s (%s), upstream/main %s, %s commit(s) on watched paths\n' \
    "$fork" "$(git -C "$dir" describe --tags --always "$from" 2>/dev/null)" "$base" "${head:0:12}" "$n"
  [ -n "$commits" ] && printf '%s\n' "$commits" | sed 's/^/      /'

  # Drop-when tags written in the fork's own code (see docs/upstream-watch.md).
  if tags=$(git -C "$dir" grep -n -I -E 'Drop-when:[[:space:]]*[^[:space:]]+' -- . ':!node_modules'); then
    :
  elif [ "$?" -eq 1 ]; then
    continue
  else
    echo "  $fork: git grep failed" >&2
    failures=$((failures + 1))
    continue
  fi
  while IFS= read -r line; do
    [ -n "$line" ] || continue
    cond=$(sed -E 's/.*Drop-when:[[:space:]]*([^[:space:]]+).*/\1/' <<<"$line")
    where=${line%%:*}
    rest=${line#*:}
    lineno=${rest%%:*}
    if reason=$(drop_due "$cond" "$repo"); then
      printf 'due\t%s:%s:%s\t%s\n' "$fork" "$where" "$lineno" "$reason" >>"$snap" || snapshot_error
      printf '      DROP-WHEN DUE in %s:%s:%s: %s\n' "$fork" "$where" "$lineno" "$reason"
      due=$((due + 1))
    elif [ "$?" -eq 2 ]; then
      failures=$((failures + 1))
    else
      printf '      drop-when pending in %s:%s:%s (%s)\n' "$fork" "$where" "$lineno" "$cond"
    fi
  done <<<"$tags"
done

echo
if [ "$failures" -gt 0 ]; then
  echo "watch incomplete: $failures lookup(s) failed; snapshot not saved" >&2
  exit 2
fi
if [ ! -f "$state" ]; then
  save_snapshot
  echo "first run: snapshot saved to $state"
  [ "$due" -gt 0 ] && { echo "$due drop-when condition(s) due"; exit 1; }
  exit 0
fi
changed=0
if ! cmp -s "$state" "$snap"; then
  changed=1
  echo "== changed since the last run"
  diff <(sort "$state") <(sort "$snap") | sed -n 's/^</  was:/p; s/^>/  now:/p'
fi
save_snapshot
[ "$due" -gt 0 ] && echo "$due drop-when condition(s) due"
if [ "$changed" = 1 ] || [ "$due" -gt 0 ]; then exit 1; fi
echo "nothing changed upstream since the last run"
exit 0
