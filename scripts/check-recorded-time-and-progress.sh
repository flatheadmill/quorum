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
base=27c4c31e06ec5ffe49324c9bb6ae44c00a25bf07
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
        --review) fail "overlay review belongs to the historical 27c4c31 launcher";;
        --no-probes) :;;
        *) case "${2-}" in ''|--*) fail "missing value: $1";; esac;;
    esac
    case "$1" in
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
[ "$(git -C "$repo" rev-parse HEAD)" = "$rev" ] &&
    [ -z "$(git -C "$repo" status --porcelain --untracked-files=all)" ] || fail "need clean launcher checkout at candidate"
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
    cmp "$repo/$script" "$script"
    for dir in . "$tool"; do
        for file in config config.toml; do [ ! -e "$dir/.cargo/$file" ] || fail "subject Cargo config"; done
    done
    git diff --exit-code "$base" HEAD -- src Cargo.toml Cargo.lock build.rs || fail "product changed"
    # A pinned delta includes deletions and modes. Bind *all* present bytes
    # as well, including unchanged driver files, before running any build.
    git diff-tree -r --no-commit-id --no-abbrev --no-renames --raw "$base" HEAD >"$out/reviewed.delta"
    [ -s "$out/reviewed.delta" ] || fail "missing reviewed delta"
    delta=$(/usr/bin/shasum -a 256 "$out/reviewed.delta")
    git ls-files --stage >"$tmp/index"
    awk -F '\t' 'NF != 2 || $2 !~ /^[a-zA-Z0-9_.\/-]+$/ {exit 1}' "$tmp/index" || fail "unsafe index path"
    {
        printf '# %s %s\n' "$base" "${delta%% *}"
        while read -r index_mode oid stage file; do
            case "$index_mode:$stage" in 100644:0|100755:0) :;; *) fail "non-regular index entry";; esac
            [ -f "$file" ] && [ ! -L "$file" ] &&
                [ "$(git hash-object --no-filters -- "$file")" = "$oid" ] || fail "not the committed bytes: $file"
            /usr/bin/shasum -a 256 -- "$file"
        done <"$tmp/index"
    } >"$out/driver.sha256"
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
