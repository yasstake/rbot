# Dependency security

The Dependency audits workflow runs on Mondays at 07:17 JST and by manual
dispatch. Pushes and pull requests run the separate sensitive data scan. Check each failing job in Actions.
Review the advisory, update the affected dependency or its parent, then run
the checks below and the relevant tests before merging.

## Rust

Commit Cargo.lock with dependency changes. Install cargo-audit with
`cargo install cargo-audit --locked --version 0.23.0` and run
`bash scripts/audit-rust.sh`. Run `cargo audit` for the unfiltered report.

Polars can resolve optional cloud support into Cargo.lock even when the build
only uses local CSV and Parquet readers. The script conditionally excludes
RUSTSEC-2026-0194 and RUSTSEC-2026-0195 only when quick-xml is absent from
the full workspace tree across targets and features. Check with
`cargo tree --locked --workspace --all-features --target all -i quick-xml`.
Remove the exception once the lockfile no longer resolves an affected version.
Investigate unmaintained packages separately using `cargo tree -i NAME`.

## Python and npm

The Python job resolves the build and runtime requirements in pyproject.toml
with Python 3.12. It does not inspect existing user environments. Run
`pip-audit` in deployed environments to check the installed versions.

npm supports the optional wscat WebSocket diagnostic tool. Only the npm
audit job needs npm. Run `npm audit --package-lock-only --ignore-scripts`
without installing the tool.

## GitHub

Dependabot checks Cargo, pip, npm and GitHub Actions weekly. Enable Dependabot
alerts and security updates in the repository security settings for automatic
security pull requests. Review and test updates before merging.


## Sensitive data

The Sensitive data scan workflow checks the committed snapshot on every push
except ref deletions, on pull requests targeting main and on manual dispatch.
Pushes and PRs also scan incoming commit diffs. New branches use the merge
base with origin/main. Manual dispatch scans the selected snapshot only.

The scan uses Gitleaks defaults and .gitleaks.toml rules for credentials,
private key headers, email addresses, Japanese phone numbers, user home
paths and selected fields such as postal addresses and personal identifiers.
Findings show the rule, file path and line number. Avoid sensitive filenames.
Matches require review. Arbitrary names, unlabelled data, images, binary
files and encoded data can escape detection. Git author metadata is outside
the scope of this code scan.

Actions runs after GitHub receives the push. To check before sending, install
Gitleaks 8.30.1 and Python 3.9+ and run
`bash scripts/check-sensitive.sh HEAD origin/main`. To check ongoing changes
to an existing branch, use its remote-tracking ref as the second argument.
Run `bash scripts/test-sensitive.sh` to test detection and redaction using
synthetic fixtures in a temporary repository.

If a real credential reaches the remote, revoke or rotate it promptly and
coordinate history cleanup. Deleting it from the latest commit alone leaves
earlier copies accessible.
