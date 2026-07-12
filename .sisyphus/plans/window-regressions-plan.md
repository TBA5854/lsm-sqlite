# Window Regressions Plan

## TL;DR
> Make the two remaining slow queries faster by tightening the direct window path: `RANK` and `ROW_NUMBER`.
>
> Deliverables:
> - narrower `try_direct_window` fast paths
> - less heap churn / fewer conversions in `Rank` and `RowNumber`
> - benchmark proof via `profile_regression` and `bench_big`
>
> Estimated Effort: Short
> Parallel Execution: YES - 2 tasks + final verification
> Critical Path: profile current window cost → optimize rank/rownum → verify in benchmarks

---

## Context

### Original Request
User wants a last pass on the two slow window queries.

### Interview Summary
**Key Discussions**:
- Scope is narrowed to `WIN rank amt` and `WIN rownum` only.
- Goal is a final performance pass, not a broad refactor.

**Research Findings**:
- `try_direct_window` in `src/database.rs` handles both queries.
- `Rank` uses parallel top-K heaps and then boxes output rows with `Value`.
- `RowNumber` uses per-partition heaps and also boxes rows at the end.
- `profile_regression.rs` already gives the timing breakdown we need to validate progress.

### Metis Review
**Identified Gaps** (addressed):
- Keep the plan limited to the two window regressions.
- Make the verification explicit so we can tell whether the last pass actually helped.

---

## Work Objectives

### Core Objective
Reduce the runtime of the last two slow queries by trimming the cost of `try_direct_window` and its output materialization.

### Concrete Deliverables
- Faster `WIN rank amt`
- Faster `WIN rownum`
- A regression profile showing the improvement

### Definition of Done
- [ ] `cargo run --release --bin profile_regression` shows lower totals for both window regressions
- [ ] `cargo run --release --bin bench_big` shows the two window queries improved or at least not worse

### Must Have
- Improve both window regressions.

### Must NOT Have (Guardrails)
- No join or group-by rewrites.
- No new generic window engine.
- No semantic changes to rank or partition numbering.

---

## Verification Strategy (MANDATORY)

> ZERO HUMAN INTERVENTION — all verification is agent-executed.

### Test Decision
- **Infrastructure exists**: YES
- **Automated tests**: Tests-after
- **Framework**: existing Rust benchmarks / profile harness

### QA Policy
Every task includes agent-executed QA scenarios.

---

## Execution Strategy

### Parallel Execution Waves

```
Wave 1:
├── Task 1: Profile current rank/rownum cost [quick]

Wave 2:
├── Task 2: Optimize WIN rank amt [deep]
└── Task 3: Optimize WIN rownum [deep]

Wave FINAL:
└── Task F1: Re-run profile_regression and bench_big [unspecified-high]
```

### Dependency Matrix
- **1**: — → 2-3
- **2-3**: 1 → F1
- **F1**: 2-3

### Agent Dispatch Summary
- **1**: `quick`
- **2**: `deep`
- **3**: `deep`
- **F1**: `unspecified-high`

---

## TODOs

- [ ] 1. Profile the current window regressions

  **What to do**:
  - Use `src/bin/profile_regression.rs` to capture the current totals for `WIN rank amt` and `WIN rownum`.
  - Record how much is kernel time versus cache-load time.

  **Must NOT do**:
  - Do not change code yet.
  - Do not broaden scope to other queries.

  **Recommended Agent Profile**:
  - **Category**: `quick`
    - Reason: just confirm the current baseline.
  - **Skills**: `[]`

  **Parallelization**:
  - **Can Run In Parallel**: NO
  - **Parallel Group**: Sequential
  - **Blocks**: Tasks 2-3
  - **Blocked By**: None

  **References**:
  - `src/bin/profile_regression.rs` - existing phase breakdown harness
  - `src/database.rs:try_direct_window` - the window execution path

  **Acceptance Criteria**:
  - [ ] Baseline timings captured for both window queries.
  - [ ] Dominant phase identified for each.

  **QA Scenarios (MANDATORY)**:
  ```
  Scenario: Capture baseline window timings
    Tool: Bash
    Preconditions: repo builds
    Steps:
      1. Run `cargo run --release --bin profile_regression`
      2. Extract `WIN rank amt` and `WIN rownum` timings
    Expected Result: baseline numbers recorded
    Evidence: .sisyphus/evidence/task-1-window-baseline.txt

  Scenario: No scope creep into other queries
    Tool: Bash
    Preconditions: profile harness unchanged
    Steps:
      1. Confirm only the two window queries are in scope for this plan
      2. Confirm no group-by/join tasks are introduced
    Expected Result: scope stays narrow
    Evidence: .sisyphus/evidence/task-1-scope-check.txt
  ```

- [ ] 2. Speed up `WIN rank amt`

  **What to do**:
  - Reduce heap churn in the `Rank` branch.
  - Avoid unnecessary per-row boxing during output materialization.
  - Keep the typed gather pattern as long as possible.

  **Must NOT do**:
  - Do not change rank semantics or tie handling.
  - Do not refactor the entire window engine.

  **Recommended Agent Profile**:
  - **Category**: `deep`
    - Reason: ranking path is heap-heavy and order-sensitive.
  - **Skills**: `[]`

  **Parallelization**:
  - **Can Run In Parallel**: YES
  - **Parallel Group**: Wave 2
  - **Blocks**: F1
  - **Blocked By**: Task 1

  **References**:
  - `src/database.rs:4145-4203` - `Rank` branch in `try_direct_window`
  - `src/execution/operators/top_n.rs:gather_typed` - typed output pattern to imitate

  **Acceptance Criteria**:
  - [ ] `WIN rank amt` is faster in `profile_regression`.
  - [ ] Tie ranks remain correct.

  **QA Scenarios (MANDATORY)**:
  ```
  Scenario: Rank query improves
    Tool: Bash
    Preconditions: benchmark loaded
    Steps:
      1. Run the rank query in `profile_regression`
      2. Compare the new total to baseline
    Expected Result: lower total time
    Evidence: .sisyphus/evidence/task-2-rank-improved.txt

  Scenario: Rank ties remain correct
    Tool: Bash
    Preconditions: small deterministic test dataset
    Steps:
      1. Run a rank query with duplicate amounts
      2. Verify equal values share rank
    Expected Result: correctness preserved
    Evidence: .sisyphus/evidence/task-2-rank-ties.txt
  ```

- [ ] 3. Speed up `WIN rownum`

  **What to do**:
  - Reduce partition bookkeeping overhead.
  - Keep partition row numbering in tight loops with minimal heap churn.
  - Reduce any unnecessary conversions while emitting rows.

  **Must NOT do**:
  - Do not change partition semantics.
  - Do not introduce a generic fallback engine.

  **Recommended Agent Profile**:
  - **Category**: `deep`
    - Reason: row-number path has both partitioning and sorting constraints.
  - **Skills**: `[]`

  **Parallelization**:
  - **Can Run In Parallel**: YES
  - **Parallel Group**: Wave 2
  - **Blocks**: F1
  - **Blocked By**: Task 1

  **References**:
  - `src/database.rs:4205-4294` - `RowNumber` branch in `try_direct_window`
  - `src/execution/operators/window.rs` - baseline semantics for row_number

  **Acceptance Criteria**:
  - [ ] `WIN rownum` is faster in `profile_regression`.
  - [ ] Partitioned numbering remains correct.

  **QA Scenarios (MANDATORY)**:
  ```
  Scenario: Row-number query improves
    Tool: Bash
    Preconditions: benchmark loaded
    Steps:
      1. Run the row-number query in `profile_regression`
      2. Compare the new total to baseline
    Expected Result: lower total time
    Evidence: .sisyphus/evidence/task-3-rownum-improved.txt

  Scenario: Partition resets remain correct
    Tool: Bash
    Preconditions: small deterministic test dataset
    Steps:
      1. Run partitioned row-number query with repeated statuses
      2. Verify numbering restarts per partition
    Expected Result: correctness preserved
    Evidence: .sisyphus/evidence/task-3-rownum-partition.txt
  ```

---

## Final Verification Wave

- [ ] F1. Verify both window queries against baseline

  **What to do**:
  - Run `cargo run --release --bin profile_regression`.
  - Run `cargo run --release --bin bench_big`.
  - Confirm both queries improved or at least did not regress.

  **Output**:
  - before/after timings
  - pass/fail per query
  - notes on remaining bottlenecks

---

## Commit Strategy

- One commit after the window-only optimization wave if clean.
- Final verification commit after the two queries are measured.

## Success Criteria

### Verification Commands
```bash
cargo run --release --bin profile_regression
cargo run --release --bin bench_big
```

### Final Checklist
- [ ] `WIN rank amt` improved
- [ ] `WIN rownum` improved
- [ ] No group-by/join/count regressions introduced
