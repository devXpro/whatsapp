#!/usr/bin/env bash
# The vendor guard. whatsmeow is pinned and vendored, never bumped by a bot (docs/BUMP.md). A range of commits that
# changes anything under vendor/, or the whatsmeow line of go.mod, must add an entry to docs/BUMP.md: a heading
#
#   ## YYYY-MM-DD: <old whatsmeow commit, 12 hex> -> <new whatsmeow commit, 12 hex>: what changed and who read it
#
# naming the whatsmeow commit the range starts from and the one it ends on (the same commit twice when only another
# vendored dependency changed). A range that touches neither needs nothing. Fails otherwise.
#
# Usage: vendor-guard.sh <base> [head, default HEAD]
#   base: the commit the range starts from (a PR's base, a push's "before"). An all-zero or unknown base (a new branch
#   or a force-push) means: the merge base with origin/main, else the first commit.
set -euo pipefail

base=${1:?usage: vendor-guard.sh <base> [head]}
head=${2:-HEAD}

if ! git cat-file -e "${base}^{commit}" 2>/dev/null; then
  base=$(git merge-base origin/main "$head" 2>/dev/null || git rev-list --max-parents=0 "$head" | tail -1)
fi

# The whatsmeow pin of a revision: the 12-hex commit of its pseudo-version (or the version itself, for a tag).
pin() {
  git show "$1:go.mod" | awk '
    $1 == "go.mau.fi/whatsmeow" { print $2; exit }
    $1 == "require" && $2 == "go.mau.fi/whatsmeow" { print $3; exit }' | sed -E 's/^v[0-9.]+-[0-9]{14}-([0-9a-f]{12})$/\1/'
}

old=$(pin "$base")
new=$(pin "$head")
if [ -z "$new" ]; then
  echo "vendor-guard: FAIL, go.mod names no go.mau.fi/whatsmeow" >&2
  exit 1
fi

vendor_changed=$(git diff --name-only "$base" "$head" -- vendor | head -1)
if [ -z "$vendor_changed" ] && [ "$old" = "$new" ]; then
  echo "vendor-guard: OK, vendor/ and the whatsmeow pin ($new) are unchanged"
  exit 0
fi

# The headings the range adds to docs/BUMP.md.
added=$(git diff -U0 "$base" "$head" -- docs/BUMP.md | grep -E '^\+## ' || true)
ok=0
while IFS= read -r line; do
  [ -z "$line" ] && continue
  if [[ "$line" =~ ^\+##\ [0-9]{4}-[0-9]{2}-[0-9]{2}: && "$line" == *"$old"* && "$line" == *"$new"* ]]; then
    ok=1
  fi
done <<<"$added"

if [ "$ok" -ne 1 ]; then
  {
    echo "vendor-guard: FAIL, this range changes vendor/ or the whatsmeow pin ($old -> $new) without a docs/BUMP.md entry."
    echo "Add a heading like:"
    echo "  ## $(date +%Y-%m-%d): $old -> $new: what changed, who read the diff"
    echo "and follow the checklist in docs/BUMP.md."
  } >&2
  exit 1
fi
echo "vendor-guard: OK, docs/BUMP.md has an entry for $old -> $new"
