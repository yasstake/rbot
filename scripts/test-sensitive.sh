#!/usr/bin/env bash
set -euo pipefail
root=$(git rev-parse --show-toplevel)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cd "$tmp"
git init -q
git config user.name Fixture
git config user.email fixture.invalid
cp "$root/.gitleaks.toml" .
check() { bash "$root/scripts/check-sensitive.sh" "$@"; }
git add .gitleaks.toml
git commit -qm baseline
check HEAD
base=$(git rev-parse HEAD)
{
    printf 'API_KEY="%s"\n' samplevalue
    printf 'PASSWORD=%s\n' anotherexample
    printf '%s%s\n' '-----BEGIN ' 'OPENSSH PRIVATE KEY-----'
    printf '%s@%s\n' person example.invalid
    printf '%s-%04d-%04d\n' 090 0 0
    printf '/%s/%s/\n' Users fixture
    printf '%s: %s\n' 住所 架空の住所
} > sample.txt
git add sample.txt
git commit -qm fixture
expect_failure() {
    if check "$@" > report; then exit 1; fi
    for rule in literal-credential unquoted-credential private-key-header personal-email personal-phone personal-home personal-field; do
        grep -q "$rule" report || { echo "Missing rule $rule"; exit 1; }
    done
    if grep -qE 'samplevalue|anotherexample|fixture|example.invalid' report; then exit 1; fi
}
expect_failure HEAD
git rm -q sample.txt
git commit -qm cleanup
check HEAD
expect_failure HEAD "$base"
# After a force-push the old head is not in the clone. Look back to main, or at everything.
gone=1111111111111111111111111111111111111111
expect_failure HEAD "$gone"
git update-ref refs/remotes/origin/main "$base"
expect_failure HEAD "$gone"
# main itself was force-pushed: nothing lies between it and HEAD, but its history must be scanned.
git update-ref refs/remotes/origin/main HEAD
expect_failure HEAD "$gone"
# A new branch that adds nothing to main, and a valid base that is HEAD.
check HEAD 0000000000000000000000000000000000000000
check HEAD "$(git rev-parse HEAD)"
# An object that is there but is no commit is a mistake, not a lost head.
if check HEAD "$(git rev-parse HEAD:.gitleaks.toml)" 2> /dev/null; then exit 1; fi
if check HEAD no-such-ref 2> /dev/null; then exit 1; fi
echo "Snapshot, history and output redaction checks passed."
