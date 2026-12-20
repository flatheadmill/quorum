#!/usr/bin/env bash
set -euo pipefail
if [[ $# != 1 ]]; then
  echo "usage: $0 <sealed-compatibility-oracle>" >&2
  exit 2
fi
oracle=$(cd -P -- "$1" && pwd -P)
cd -P -- "$(dirname "$0")/.."
unset CARGO_TARGET_DIR
tool=tools/recorded-time-custody
runner=$tool/target/release/recorded-time-custody
cargo build --manifest-path "$tool/Cargo.toml" --locked --offline --release
"$runner" replacement prepare "$oracle"
(
  set -ex
  cargo fmt --all --check
  cargo test --offline --locked --no-fail-fast
  cargo clippy --offline --locked --all-targets -- -D warnings
  cargo build --offline --locked
  cargo test --manifest-path "$tool/Cargo.toml" --locked --offline
  "$runner" replacement run "$oracle"
) 2>&1 | tee target/replacement-evidence/validation.txt
"$runner" replacement seal
