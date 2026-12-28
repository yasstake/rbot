#!/usr/bin/env bash
# Scan a committed snapshot and the commits introduced since the base ref.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
head=$(git rev-parse --verify "${1:-HEAD}^{commit}")
base=${2:-}
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir "$tmp/tree"
git archive "$head" | tar -x -C "$tmp/tree"
scan() {
    local result=0
    # Never print scanner output, source snippets, commit metadata or matched values.
    gitleaks "$@" --config .gitleaks.toml --ignore-gitleaks-allow \
        --gitleaks-ignore-path "$tmp" --redact --exit-code 42 \
        --report-path "$tmp/report.json" > /dev/null 2>&1 || result=$?
    case $result in
        0) return ;;
        42) python3 - "$tmp/report.json" "$tmp/tree/" <<'PY'
import json, sys
with open(sys.argv[1]) as report:
    for finding in json.load(report):
        path = finding["File"].removeprefix(sys.argv[2])
        print("Finding", ascii(path), "line", finding["StartLine"], finding["RuleID"])
PY
            exit 1 ;;
        *) echo "Sensitive data scan failed (exit $result)." >&2; exit 2 ;;
    esac
}
scan dir "$tmp/tree"
if [[ -n "$base" ]]; then
    # A new branch has no old head, and after a force-push the clone does not have it.
    # Then scan from where the branch left main, or everything if there is no main.
    main=$(git merge-base "$head" refs/remotes/origin/main 2> /dev/null || true)
    if [[ "$base" =~ ^0+$ ]]; then
        base=$main
    elif [[ "$base" =~ ^[0-9a-f]{40}$ ]] && ! git cat-file -e "$base" 2> /dev/null; then
        base=$main
        # After a force-push of main itself nobody knows what is new. Scan everything.
        if [[ "$base" == "$head" ]]; then base=; fi
    else
        base=$(git rev-parse --verify "$base^{commit}")
    fi
    if [[ "$base" != "$head" ]]; then
        scan git --log-opts="${base:+$base..}$head" .
    fi
fi
echo "Sensitive data scan passed."
