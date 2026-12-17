# One independent recorded-time probe

Only after the primary assigns your seat and pins the clean candidate.
Use your own fresh root. Do not inspect another seat, the driver inventory
or the custody map. Choose the bounded experiment, factory, prediction
and falsifier yourself using Quorum's public interface. Retain findings
even if they contradict the prediction. Reproduction does not decide
whether a finding is right.

1. Assemble a new `plan/`. Start with the exact locked external crate
   template. From the candidate checkout:

```sh
d=tools/recorded-time-custody
sed -e 's/recorded-time-custody/recorded-time-probe/g' \
    -e 's|path = "../.."|path = "../quorum"|' "$d/Cargo.toml" >"$PLAN/Cargo.toml"
sed 's/recorded-time-custody/recorded-time-probe/g' "$d/Cargo.lock" >"$PLAN/Cargo.lock"
```

   Add nonempty `prediction.md`, `falsifier.md`, `src/main.rs`, any
   `src/` Rust modules (no other targets or build scripts), optional
   `input/` static files and `plan.json`. No links or other files.
   The primary supplies the candidate commit, tree and implementation
   tuple. Exact contract; replace placeholders and list **all** output
   file paths sorted, relative to the supplied raw directory:

```json
{
  "seat": "bench",
  "revision": "<full commit>",
  "tree": "<full tree>",
  "implementation": {
    "crate_name":"quorum","version":"0.1.0","dirty":false,
    "revision":"<full commit>","source_sha256":"<source digest>"
  },
  "cargo_lock_sha256": "cf31af4bdbfc6bc289a762b58d93ded66737411fe723fd4c72c0afdc87263713",
  "toolchain": "1.95.0-aarch64-apple-darwin",
  "profile": "release",
  "dependency": "../quorum",
  "factory": "<your public factory and experiment>",
  "argv": ["../target/release/recorded-time-probe","../raw"],
  "env": {},
  "outputs": ["explanation.md","report.json","tape.jsonl"]
}
```

   Use `audit` instead for that seat. Working directory is the plan copy.
   No runtime environment supplied. Read only your own `input/`. Write
   deterministic files to the argument directory, including a nonempty
   explanation, raw candidate tape and a JSON report with at least
   `implementation` (the complete actual tuple) and `tape_sha256` for
   `tape.jsonl`. Use `.jsonl` for tapes with candidate headers, not for
   unrelated data. Every tape must project through finalization or
   refusal; include the full history. A registered scenario requires
   strict candidate replay and zero uncertified answers. Give a private
   factory experiment its own scenario name. The gate records its
   projection and prefix counts, not a claim of independent replay of
   that factory. Stdout and stderr also have to reproduce exactly.
   Exit zero for a completed experiment, including a falsified prediction.

2. **Before executing**, seal every plan file except the checksum manifest
   itself (lowercase SHA-256, two spaces, relative path, LF). For example,
   using simple file names without whitespace:

```sh
(cd "$PLAN" && find . -type f ! -path ./SHA256SUMS | LC_ALL=C sort |
  xargs shasum -a 256 >SHA256SUMS && shasum -a 256 SHA256SUMS)
```

   Send the digest to the primary; freeze the plan. Only then run the
   following on the pinned host, after authenticating the launcher
   against the primary's independently supplied driver manifest and
   its SHA-256 (`$DRIVER`), outside any enclosing sandbox that
   prevents macOS sandbox-exec. Never reuse an output directory.

```sh
scripts/check-recorded-time-and-progress.sh --candidate "$CANDIDATE" \
  --driver-sha256 "$DRIVER" --seat "$SEAT" --plan "$PLAN" --plan-sha256 "$PRE_RUN_DIGEST" --out "$NEW_OUTPUT"
```

3. Return the untouched plan and `$NEW_OUTPUT/receipt/` separately. Pin
   the SHA-256 of `receipt/SHA256SUMS` out of band. Do not add anything
   to either seal. Send your interpretation separately.

The gate uses the same isolated build/run procedure from the sealed plan.
A fresh directory named by seat and plan hash keeps absolute paths stable
for deterministic Rust binaries. It is moved aside after success. An
occupied path blocks execution; there is no reuse or overwrite. Build is
offline, locked and release in a new target with a clean detached sibling
`quorum/`, canonical dependency checked via metadata. Only the sealed
template, trusted checked-out packages and cached registry dependencies
are allowed. Runtime file restrictions assume a trusted local macOS host
and ordinary seat cooperation, not a hostile OS or a security audit.
