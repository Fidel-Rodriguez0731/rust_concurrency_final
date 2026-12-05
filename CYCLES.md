# CYCLES: Final::Cycles Concurrency & Scheduling Report

## 0. Perplexity

When first inspecting `rust_concurrency_final`, `CLIENT.md`, and the starter code in `src/solution.rs`, several assumptions and design choices stood out immediately:

* **Hardcoded budget vs. `CPU_BUDGET`:** `free_cap` used a literal `100` with `min(100)` rather than referencing a named budget constant, and `CPU_BUDGET` was not exported from `crate::client::policy` (which caused a compile error when imported directly from `crate::client::policy`).
* **Deferred budget reservation:** `on_dispatch` incremented `workers_reserved` and `dispatched` while intentionally skipping `cpu_reserved` and `peak_cpu` until `on_start`, assuming tasks sitting in the channel or waiting to start did not consume CPU budget.
* **Early stop condition:** `should_stop` checked `c.completed > 0 && c.completed == c.arrived` alongside `e` (empty queue) and `z` (producer finished), creating a risk of stopping early if all currently arrived tasks finish during an arrival gap before new tasks arrive.
* **Strict FIFO queue in `Policy::pop`:** `pop` only checked `self.q[0]` and returned `None` whenever the front task did not fit within the current `Capacity`, even if a smaller task later in `self.q` could fit immediately.
* **Mutex lock lifetime in `run_worker`:** The `while let Ok(x) = rx.lock().unwrap().recv()` pattern held the `MutexGuard` across loop iterations/expressions rather than explicitly scoping and releasing the lock right after receiving a task.

Running `cargo test` on the unmodified starter code confirmed real bugs: `10 passed; 7 failed; 1 ignored` (including failures across budget handling, arrival gaps, wakeups, expensive-task limits, scheduled producer arrivals, and slow-arrival worker acceptance). This raised two core questions: how to enforce worker and CPU budget invariants accurately across asynchronous dispatch and execution, and how to improve throughput without starving tasks or breaking baseline invariants.

---

## 1. Comprehension

### System Architecture
The system coordinates asynchronous task arrival, capacity-aware scheduling, and parallel worker execution:

* **Producer & Arrival Stream:** Generates tasks with arrival times, CPU costs (`cpu_cost`), and durations (`duration_ms`), feeding them into the scheduler and tracking arrival state until arrivals close.
* **Policy & Queue (`Policy` / `Solution`):** Buffers `WaitingTask` items and selects the next eligible task given remaining `Capacity` (`slots` and `budget`) and elapsed time `t`.
* **Manager & `Pool`:** Tracks counters (`arrived`, `dispatched`, `started`, `completed`, `workers_reserved`, `cpu_reserved`, `peak_workers`, `peak_cpu`), checks `should_stop`, dispatches tasks over `mpsc` channels to `NUM_WORKERS` worker threads, and records task lifecycle timestamps (`arrival`, `start`, `finish`) relative to `p.origin()`.
* **Worker Threads (`run_worker`):** Pull `WaitingTask` items from the shared `Arc<Mutex<mpsc::Receiver<WaitingTask>>>`, execute `p.start_task(w, &t)`, `t.run()`, and `p.finish_task(w, &t)`, and return `Vec<TaskRecord>` entries.

### Core Invariants
1. **Worker slot bound:** Active/reserved worker slots must never exceed `NUM_WORKERS` (and `free_cap().slots` must never underflow).
2. **CPU budget bound:** Reserved CPU budget must never exceed `CPU_BUDGET` (`100`), and `free_cap().budget` must never underflow.
3. **Conservation & completion:** Every arrived task must be dispatched, started, and completed cleanly without lost tasks or double-counted completions.
4. **No premature shutdown:** The engine must not stop while arrivals are still open (`!arrivals_closed`) or while queued/in-flight work remains incomplete.

### Root Causes of Initial Failures
* **Late CPU budget accounting:** Reserving `cpu_reserved` in `on_start` rather than `on_dispatch` allowed multiple large tasks to be dispatched past the budget before workers started them, violating CPU budget limits and `peak_cpu` accuracy.
* **Premature stop logic:** Treating `c.completed == c.arrived` as a stop trigger when `e` (empty queue) was true caused premature termination during gaps between arrivals before the producer finished.
* **Head-of-line blocking:** Only inspecting index `0` in `Policy::pop` stalled smaller fitting tasks behind a large task waiting for budget or slots.
* **Lock scope discipline:** Holding `rx.lock()` across `while let` instead of acquiring, receiving, and dropping the guard before running tasks risked unnecessary lock contention.

---

## 2. Engagement

### Iterative Subcycles (`Attempt -> Consultation -> Implementation`)

#### Subcycle 1: Correctness Fixes in `src/solution.rs`
* **Attempt:** Inspected the 7 failing tests from the starter run (`10 passed; 7 failed; 1 ignored`) and traced failures to budget reservation timing, premature termination during arrival gaps, and strict front-of-queue blocking.
* **Consultation:** Confirmed that budget must be reserved at dispatch (`on_dispatch`), `on_start` should only record task start (`started += 1`), `should_stop` must require both an empty waiting queue and closed arrivals (`waiting_empty && arrivals_closed`), `free_cap` should use saturating subtraction against the `100`-unit CPU budget, and `run_worker` should scope the `rx` mutex lock to receiving one item before calling `t.run()`.
* **Implementation:** Updated `src/solution.rs` with those fixes and ran `cargo test`. Caught compiler error `E0432` (`unresolved import crate::client::policy::CPU_BUDGET`), defined `const CPU_BUDGET: u32 = 100;` in `src/solution.rs`, re-ran `cargo test`, and achieved `17 passed; 0 failed; 1 ignored` in `0.25s`.

#### Subcycle 2: Non-Blocking Scheduling, Aging, & Regression Tests
* **Attempt:** Evaluated how `Policy::pop` affects makespan and fairness when mixed task sizes arrive under finite slots and CPU budget.
* **Consultation:** Chose to select the shortest fitting task (`duration_ms`, tie-broken by `arrived_at`) to reduce head-of-line blocking and improve throughput, while adding an aging rule (`AGING_THRESHOLD = Duration::from_millis(250)`) that prioritizes aged fitting tasks so longer tasks are not indefinitely starved.
* **Implementation:** Implemented shortest-fitting selection with aging in `Solution::pop` in `src/solution.rs`, kept `Baseline` and existing client tests in `src/tests.rs` untouched, and added regression tests at the bottom of `src/tests.rs` (`policy_pop_skips_non_fitting_head_of_line_task`, `policy_pop_prioritizes_aged_fitting_task`, and `delayed_arrivals_do_not_shut_down_early`), bringing `cargo test` to `20 passed; 0 failed; 1 ignored` in `0.28s`.

### Verification & Benchmark Results
* **Unit test suite (`cargo test`):** `20 passed; 0 failed; 1 ignored` (completed in `0.28s`).
* **Full 1,000-task comparison (`cargo test -- --ignored compare_solution_with_baseline -- --nocapture`):** Passed (`1 passed; 0 failed`) across debug benchmark runs (`410.90s` and `396.92s` total test execution times).
* **Makespan & Timing Metrics:** See the generated CSV directories under `runs/` (and `cargo run` output if run separately) for exact per-run makespan, average wait time, and average turnaround time values; both `Baseline` and `Solution` completed all workload tasks while respecting `peak_workers <= NUM_WORKERS` and `peak_cpu <= CPU_BUDGET`.

---

## 3. Discourse

* **Reserving at dispatch vs. reserving at start:** In a concurrent dispatcher with an asynchronous channel between manager and workers, waiting until `on_start` to reserve CPU budget creates a window where more work is dispatched than the budget allows. Reserving `workers_reserved` and `cpu_reserved` immediately in `on_dispatch`—and using saturating arithmetic in `free_cap`—keeps capacity accounting aligned with dispatched work. The trade-off is that budget stays reserved from dispatch until release rather than only during active execution, which is safer and simpler for enforcing hard capacity limits.
* **Throughput vs. FIFO fairness & starvation:** Strict FIFO (`self.q[0]` only) preserves arrival order at the cost of head-of-line blocking whenever a large task cannot fit. Picking the shortest fitting task (`min_by_key` on `duration_ms`) shortens average completion/turnaround time by letting small tasks slip past blocked large tasks, while the `250ms` aging check prevents long-waiting fitting tasks from being perpetually bypassed. Tuning the aging threshold involves balancing tail latency/fairness against short-job throughput.

---

## 4. Reflections

* **What went well:** Isolating the starter bugs against the 7 failing tests made the root causes clear, and fixing `on_dispatch`, `free_cap`, `should_stop`, `run_worker`, and `Policy::pop`—paired with targeted regression tests in `src/tests.rs`—brought the test suite to `20 passed; 0 failed` while passing the 1,000-task `compare_solution_with_baseline` benchmark.
* **Challenges encountered:** Running the full 1,000-task comparison twice in unoptimized debug mode takes several minutes per run (`396.92s`–`410.90s`), wrapped commands in PowerShell can split arguments if not kept on one line, `crate::client::policy::CPU_BUDGET` had to be defined locally as a constant in `src/solution.rs`, and the report file had to be named `CYCLES.md` in uppercase at the repository root while keeping `Baseline` and client tests untouched.
* **Next steps with more time:** Run release-mode benchmarks (`cargo test --release`) and inspect `runs/` CSV logs (`task_timings.csv` and `monitor.csv`) across multiple seeds to evaluate sensitivity to the aging threshold and workload burstiness.