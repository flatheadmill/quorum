#!/bin/sh
# Only this entry creates a subject. No existing checkout/target is evidence.
set -eu
umask 077
export PATH="$HOME/.cargo/bin:/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin"
repo=$(cd -P -- "$(dirname "$0")/.." && pwd -P)
exec /usr/bin/env -i HOME="$HOME" PATH="$PATH" LC_ALL=C \
    RUSTUP_TOOLCHAIN=1.95.0-aarch64-apple-darwin GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null \
    /bin/sh -s -- "$repo" "$@" <<'ISOLATED'
set -eu
repo=$1
script=scripts/check-recorded-time-and-progress.sh
tool=tools/recorded-time-custody
base=091dc3e757bd0187f6f6875c06b90d566cf60f52
fail() { echo "$*" >&2; exit 1; }
canon() { (cd -P -- "$1" && pwd -P); }

shift
mode=final
seen=
driver= rev= inputs= probes= out= bench= audit= br= ar= plan= seat= pin=
while [ "$#" -gt 0 ]; do
    case " $seen " in *" $1 "*) fail "duplicate argument: $1";; esac
    seen="$seen $1"
    case "$1" in
        --review|--no-probes) :;;
        *) case "${2-}" in ''|--*) fail "missing value: $1";; esac;;
    esac
    case "$1" in
        --review) [ "$mode" = final ] || fail "conflicting mode"; mode=review; shift; continue;;
        --no-probes) [ "$mode" = final ] || fail "conflicting mode"; mode=no-probes; shift; continue;;
        --seat) [ "$mode" = final ] || fail "conflicting mode"; mode=seat; seat=$2;;
        --driver-sha256) driver=$2;;
        --candidate) rev=$2;;
        --inputs) inputs=$(canon "$2");;
        --probes) probes=$(canon "$2");;
        --bench-plan) bench=$2;;
        --bench-receipt) br=$2;;
        --audit-plan) audit=$2;;
        --audit-receipt) ar=$2;;
        --plan) plan=$(canon "$2");;
        --plan-sha256) pin=$2;;
        --out) out=$(canon "$(dirname "$2")")/$(basename "$2");;
        *) fail "unknown argument: $1";;
    esac
    shift 2
done
[ -n "$out" ] && [ "${#rev}" = 40 ] || fail "need full --candidate and fresh --out"
case "$rev" in *[!0-9a-f]*) fail "not a commit id";; esac
digest() { case "$1" in *[!0-9a-f]*) fail "bad digest";; esac; [ "${#1}" = 64 ] || fail "missing digest"; }
digest "$driver"
case "$mode" in
    review)
        [ "$rev" = "$base" ] && [ -n "$inputs" ] && [ -z "$plan$pin$probes$bench$br$audit$ar" ] || fail "review is base-only, no probes"
        set --;;
    seat)
        [ -n "$plan" ] && [ -z "$inputs$probes$bench$br$audit$ar" ] || fail "one isolated --plan required"
        case "$seat" in bench|audit) :;; *) fail "unknown seat";; esac
        digest "$pin"; inputs=$plan; set -- "$seat" "$plan" "$pin";;
    no-probes)
        [ -n "$inputs" ] && [ -z "$plan$pin$probes$bench$br$audit$ar" ] || fail "--no-probes needs --inputs and forbids probe evidence"
        mode=final; set -- --no-probes;;
    final)
        [ -n "$inputs" ] && [ -n "$probes" ] && [ -z "$plan$pin" ] || fail "need --inputs and --probes"
        for d in "$bench" "$br" "$audit" "$ar"; do digest "$d"; done
        set -- "$probes" "$bench" "$br" "$audit" "$ar";;
esac
for parent in "$repo" "$inputs" "$probes"; do
    [ -z "$parent" ] || case "$out/" in "$parent/"*) fail "nested output";; esac
done
mkdir "$out"
tmp=$(mktemp -d /private/tmp/quorum-gate.XXXXXXXX)
echo "scratch: $tmp" >&2
mkdir "$tmp/work" "$tmp/temp"
export TMPDIR="$tmp/temp"
for p in / /private /private/tmp "$HOME"; do
    for f in config config.toml; do [ ! -e "$p/.cargo/$f" ] || fail "ambient Cargo config"; done
done
subject=$tmp/subject
{
    git clone --quiet --no-checkout --no-hardlinks "$repo" "$subject"
    cd "$subject"
    git checkout --quiet --detach "$rev"
    [ "$(git rev-parse HEAD)" = "$rev" ] && [ -z "$(git status --porcelain)" ] || fail "not a clean candidate"
    if [ "$mode" = review ]; then
        mkdir -p "$tool/src"
        cp "$repo/$script" "$script"
        for f in .gitignore Cargo.toml Cargo.lock README.md SEAT.md; do
            cp "$repo/$tool/$f" "$tool/"
        done
        cp "$repo/$tool/"*.sb "$repo/$tool/"*.sha256 "$repo/$tool/"*.tsv "$tool/"
        cp "$repo/$tool/src/"*.rs "$tool/src/"
    fi
    cmp "$repo/$script" "$script"
    git ls-files --cached --others --exclude-standard -- "$script" "$tool" >"$tmp/paths"
    LC_ALL=C sort "$tmp/paths" >"$tmp/driver.paths"
    if [ "$mode" != review ]; then
        git diff --name-only --no-renames "$base" HEAD >"$tmp/delta"
        cmp "$tmp/driver.paths" "$tmp/delta" || fail "candidate delta differs from driver paths"
    fi
    while IFS= read -r file; do
        [ -f "$file" ] && [ ! -L "$file" ] || fail "not a driver file"
        /usr/bin/shasum -a 256 "$file"
    done <"$tmp/driver.paths" >"$out/driver.sha256"
    actual=$(/usr/bin/shasum -a 256 "$out/driver.sha256")
    [ "${actual%% *}" = "$driver" ] || fail "unreviewed driver"
    export CUSTODY_DRIVER_SHA256="$driver"
    [ "$(rustc -V)" = "rustc 1.95.0 (59807616e 2026-04-14)" ] || fail "unrecognized compiler"
    [ "$(cargo -V)" = "cargo 1.95.0 (f2d3ce0bd 2026-03-21)" ] || fail "unrecognized Cargo"
    cargo build --locked --offline --release --bin quorum
    manifest=$tool/Cargo.toml
    cargo fmt --manifest-path "$manifest" --check
    cargo clippy --manifest-path "$manifest" --locked --offline --all-targets -- -D warnings
    cargo test --manifest-path "$manifest" --locked --offline
    cargo build --manifest-path "$manifest" --locked --offline --release
} >"$out/build.log" 2>&1
exec "$subject/$tool/target/release/recorded-time-custody" "$rev" "$inputs" "$out" "$tmp/work" "$mode" "$@"
ISOLATED
