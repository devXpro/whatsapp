#!/usr/bin/env bash
# Tests vendor-guard.sh in throwaway repositories. Usage: .github/scripts/vendor-guard-test.sh
set -euo pipefail

guard=$(cd "$(dirname "$0")" && pwd)/vendor-guard.sh
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

OLD=aaaaaaaaaaaa
NEW=bbbbbbbbbbbb
gomod() { printf 'module x\n\nrequire (\n\tgo.mau.fi/whatsmeow v0.0.0-20261222190848-%s\n)\n' "$1"; }

repo=$tmp/repo
mkdir -p "$repo/vendor/a" "$repo/docs"
cd "$repo"
git init -q
git config user.email t@example.invalid
git config user.name t
gomod $OLD >go.mod
echo one >vendor/a/a.go
printf '# Bumps\n\n## 2026-01-01: %s -> %s: initial pin\n' $OLD $OLD >docs/BUMP.md
git add -A && git commit -q -m base
base=$(git rev-parse HEAD)

fails=0
expect() { # expect <ok|fail> <name>
  local want=$1 name=$2 got=ok
  "$guard" "$base" HEAD >/dev/null 2>&1 || got=fail
  if [ "$got" = "$want" ]; then echo "PASS $name"; else echo "FAIL $name (wanted $want, got $got)"; fails=$((fails + 1)); fi
  git reset -q --hard "$base"
}

expect ok "no change"
echo docs >README.md && git add -A && git commit -q -m docs
expect ok "change outside vendor and go.mod"

echo two >vendor/a/a.go && git commit -qam vendor
expect fail "vendor change without an entry"

echo two >vendor/a/a.go
printf '\n## 2026-02-02: %s -> %s: zap added\n' $OLD $OLD >>docs/BUMP.md
git commit -qam "vendor + entry"
expect ok "vendor change with an entry (same commit twice)"

gomod $NEW >go.mod && git commit -qam pin
expect fail "pin change without an entry"

gomod $NEW >go.mod
printf '\n## 2026-02-02: %s -> %s: only the old one named\n' $OLD $OLD >>docs/BUMP.md
git commit -qam "pin + wrong entry"
expect fail "pin change, entry does not name the new commit"

gomod $NEW >go.mod
echo three >vendor/a/a.go
printf '\n## 2026-02-02: %s -> %s: bump, diff read\n' $OLD $NEW >>docs/BUMP.md
git commit -qam "pin + vendor + entry"
expect ok "pin change with an entry naming both commits"

echo two >vendor/a/a.go
printf '\n### 2026-02-02: %s -> %s: wrong heading level\n' $OLD $OLD >>docs/BUMP.md
git commit -qam "wrong heading"
expect fail "entry with a wrong heading level"

echo two >vendor/a/a.go
printf '\n## no date: %s -> %s: undated\n' $OLD $OLD >>docs/BUMP.md
git commit -qam "undated"
expect fail "entry without a date"

echo two >vendor/a/a.go
git commit -qam vendor
rm -rf vendor/a && git commit -qam "delete vendored file"
expect fail "deleting a vendored file counts"

# A new branch: an all-zero base falls back to the first commit.
git checkout -q -b feature
echo two >vendor/a/a.go && git commit -qam vendor
if "$guard" 0000000000000000000000000000000000000000 HEAD >/dev/null 2>&1; then
  echo "FAIL zero base accepted a vendor change without an entry"; fails=$((fails + 1))
else
  echo "PASS zero base is handled"
fi

[ "$fails" -eq 0 ] || { echo "$fails failure(s)" >&2; exit 1; }
echo "vendor-guard-test: all passed"
