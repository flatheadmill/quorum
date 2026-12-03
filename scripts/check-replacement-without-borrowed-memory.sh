#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ $# -lt 1 || $# -gt 2 ]]; then
  echo "usage: $0 <sealed-compatibility-oracle> [external-probe-bundle]" >&2
  exit 2
fi
export PYTHONDONTWRITEBYTECODE=1
python3 scripts/replacement_evidence.py preflight "$@"
evidence=target/replacement-evidence
rm -rf -- "$evidence"
mkdir -p "$evidence"
validate() {
  set -ex
  cargo fmt --check
  cargo test --locked --no-fail-fast
  python3 -m unittest discover -s tests -p 'test_replacement_compatibility.py'
  cargo clippy --locked --all-targets -- -D warnings
  cargo build --locked
  python3 scripts/replacement_evidence.py run "$@"
}
set +e
(validate "$@") 2>&1 | tee "$evidence/validation.txt"
status=${PIPESTATUS[0]}
set -e
python3 scripts/replacement_evidence.py seal
exit "$status"
