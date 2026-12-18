#!/usr/bin/env bash
set -euo pipefail

# Cargo.lock includes optional Polars cloud dependencies. Only exempt these
# two advisories while quick-xml is absent from every target's build graph.
graph=$(cargo tree --locked --workspace --all-features --target all --prefix none --format '{p}')
[[ -n "$graph" ]] || exit 1
args=()
if ! grep -q '^quick-xml ' <<<"$graph"; then
    echo 'quick-xml is absent from the workspace build graph (including tests).'
    args+=(--ignore RUSTSEC-2026-0194 --ignore RUSTSEC-2026-0195)
fi
cargo audit "${args[@]}" "$@"
