# Negative Tick absence and reversing `both.jsonl`

Three alone hears bell five. Why does that matter? Two saved its vote
and crashed before the bell. Zero came back after it. If the bench
rings for every live process, the two missing listeners tell us which
event came first. Counting only the listeners we heard misses it.

The consistent-cut reader found one unfilmed reversal in
`target/absence/both-orig-k1.jsonl` (`messenger::film(true, true)`): even under the
shared-Tick reading (`reading == 1`, positive Tick attendance),

* **A:** `[2,0]` has a majority of votes (completed when Two saves `[2,0]`),
* **B:** Zero is reborn (and Zero takes `"successor-only"`)

still report **`either order`**, whereas only `A` before `B` was filmed.

Can `B` before `A` actually run with those exact six endpoint lanes?

## Reproduce

From `experiments/resume`:

```sh
cargo test --locked --offline clocks::absence -- --nocapture
# Optional: write the five JSONL tapes (orig k=1, rev/fwd k=2, rev/fwd k=10)
ABSENCE_OUT=target/absence cargo test --locked --offline clocks::absence -- --nocapture
```

Here `both.jsonl` means the same film as `target/post/both.jsonl` in
[the messenger experiment](NO-OVERLAP.md), not a last-letter capture.
Unlike Six clocks, this reader skips external admissions and drops,
renames IDs by local and link counts, and removes `parent_desire_id`.
R1 and R2 use the bench's `when` to align bells across lanes. That
alignment is extra evidence, not something the six lanes imply.

The test regenerates all four messenger films directly from
`messenger::film` (no external or scratch inputs), builds four spaced
Schema-2 runs (`k = 2` and `k = 10`, both `B` before `A` and `A` before
`B`), verifies byte-for-byte 6-lane equality (`[181, 142, 144, 104, 2, 133]`),
`Mode::Strict` replay, and `paxos_account::examine`, and evaluates three
cut readings:

* **R0:** wires only.
* **R1:** wires + positive `Tick` attendance (`reading == 1`).
* **R2:** wires + positive `Tick` attendance + **negative `Tick` absence**
  (for every `Tick` multiple `T`, any node crashed before `T` precedes
  `T` and any node recovering after `T` follows both `T` and earlier crashes).

## Three-way split

1. **Fixed header (`tick_interval = 1`) — impossible.**
   In `both.jsonl`, `Zero` and `Two` never crash in inc 1 and each receive
   15 inc-1 `Tick`s before horizon `N`. Under Schema-2 `Simulator::step`,
   every live node receives every `Tick`, message delivery runs before
   `Tick`, and `recover` runs only between steps (`!self.stepping`).
   Therefore `recover_tick(0) = N - 15 = recover_tick(2)`. Because `Two`
   saves `[2,0]` (`A`) and crashes (`arm_crash`, `K = 1`) during message
   delivery inside `step(t_save)`, `recover_tick(2) >= t_save`, so
   `recover_tick(0) >= t_save` and `recover(0)` (`B`) runs strictly after
   `step(t_save)` finishes — regardless of `base_latency`, `jitter`,
   partitions, or horizon.

2. **Fixed `both.jsonl` shared-Tick alignment (`M = 6, N = 20`) at any `tick_interval` — impossible.**
   In `both.jsonl`, `Two` attends `T_4` and misses `T_5` (4 inc-0 `Tick`s),
   `Zero` misses `T_5` (inc-1 `Tick`s begin at `T_6`, aligned with `Three`'s
   6th inc-0 `Tick`), and `Three` ticks alone at `T_5`. Positive attendance
   (`R1`) joins `T_5` with nobody, missing the constraint. Adding negative
   `Tick` absence (`R2`) links `Two:Save([2,0]) < Two:crash < T_5(Three) < Zero:recover < Zero:Client(NEW)`
   and flips `both.jsonl` from `either order` to **`A first, always`**.

3. **Freeing `tick_interval` (`k >= 2`, `M = 5, N = 19`) with the exact same six lanes — runnable in both orders.**
   When `k >= 2`, `Two` saves `[2,0]`, crashes, and recovers on a non-Tick
   step strictly between `T_4 = 4k` and `T_5 = 5k`, so nobody among
   `{0, 1, 2, 3}` misses `T_5`. Both `A` and `B` sit in `(T_4, T_5)`:

   * `rev (k = 2, M = 5)`: Zero reborn at `t = 8` (after `T_4 = 8`), Zero
     takes NEW at `t = 8`, Two saves `[2,0]` at `t = 9`, `T_5 = 10`, horizon `38`.
   * `fwd (k = 2, M = 5)`: Two saves `[2,0]` at `t = 9`, Zero reborn & NEW
     at end of `t = 9`.
   * `rev (k = 10, M = 5)` / `fwd (k = 10, M = 5)`: cleanly separated at
     `t = 41` vs `t = 42`, `T_5 = 50`, horizon `190`.

   All four `M = 5` films match `both.jsonl` byte-for-byte on all six lanes
   and wire clocks (`R0`), keep `One and Two hold [2,0] together = definitely`
   and `Three holds [2,0] with One or Two = never`, and remain **`either order`**
   even under **`R2`**, with both orders now filmed.
