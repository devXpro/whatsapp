#!/usr/bin/env bash
# Runs every fuzz target of the module for FUZZTIME (default 30s, at most 60s) each, one at a time (go test allows one
# -fuzz target per run), and makes sure no fuzzer process of this run is left behind. On a crash it prints the failing
# input from testdata/fuzz. Packages are the arguments; with none, every package under internal/ with a fuzz target.
# Usage: .github/scripts/fuzz.sh [./internal/ipc ...]
set -euo pipefail

fuzztime=${FUZZTIME:-30s}
case "$fuzztime" in
  *s) secs=${fuzztime%s} ;;
  *) echo "fuzz.sh: FUZZTIME must be seconds, like 30s (got $fuzztime)" >&2; exit 2 ;;
esac
if ! [[ "$secs" =~ ^[0-9]+$ ]] || [ "$secs" -gt 60 ]; then
  echo "fuzz.sh: FUZZTIME is at most 60s (got $fuzztime)" >&2
  exit 2
fi

if [ "$#" -gt 0 ]; then
  pkgs=("$@")
else
  pkgs=()
  while IFS= read -r d; do
    pkgs+=("./$d")
  done < <(grep -rl --include='*_test.go' '^func Fuzz' internal 2>/dev/null | while IFS= read -r f; do dirname "$f"; done | sort -u)
fi
if [ "${#pkgs[@]}" -eq 0 ]; then
  echo "fuzz.sh: no fuzz targets yet"
  exit 0
fi

# Stop whatever fuzz workers this script started, on any exit.
cleanup() { pkill -P $$ 2>/dev/null || true; }
trap cleanup EXIT

failed=0
for pkg in "${pkgs[@]}"; do
  targets=$(go test -run '^$' -list '^Fuzz' "$pkg" | grep '^Fuzz' || true)
  for t in $targets; do
    echo "::group::$pkg $t ($fuzztime)"
    if ! go test -run '^$' -fuzz "^${t}\$" -fuzztime "$fuzztime" "$pkg"; then
      failed=1
      echo "::endgroup::"
      echo "FUZZ FAILURE in $pkg $t; failing inputs follow (replay: go test -run '$t/<file>' $pkg)"
      # Committed seeds are tracked; a crasher is the new, untracked file.
      git ls-files --others --exclude-standard -- "$pkg/testdata/fuzz/$t" | while read -r f; do
        echo "--- $f"
        cat "$f"
      done
    else
      echo "::endgroup::"
    fi
  done
done
exit "$failed"
