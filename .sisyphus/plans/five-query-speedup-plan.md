# Five-Query Speedup Plan

## TL;DR
> Make the five losing big-bench queries faster by tightening the exact hot paths they hit: metadata/count overhead, join+group aggregation, 3-key group-by SUM, and the two window-function paths.
>
> Deliverables:
> - per-query profiling harness for the five regressions
> - targeted fast-path improvements in `database.rs`, `aggregate.rs`, `window.rs`, `top_n.rs`
> - benchmark proof against `bench_big` and `profile_regression`
>
> Estimated Effort: Medium
> Parallel Execution: YES - 2 waves
> Critical Path: profiling harness → query-specific optimizations → regression benchmark

---

## Context

### Original Request
User wants a plan to make the five losing queries faster.

### Interview Summary
**Key Discussions**:
- The five target regressions are `COUNT(*)`, `JOIN GB tier`, `GB 3col SUM`, `WIN rank amt`, `WIN rownum`.
- The goal is speedups, not a rewrite of unrelated benchmark paths.

**Research Findings**:
- `COUNT(*)` already uses the metadata shortcut path in `src/database.rs`.
- `JOIN GB tier` goes through the direct join-aggregation path and still pays for join build/probe work.
- `GB 3col SUM` is handled by the group-aggregation path and likely needs a more specialized 3-key fast path.
- The window losses go through `try_direct_window`; `Rank` and `RowNumber` still do heap/sort-heavy work.

### Metis Review
**Identified Gaps** (addressed):
- Add explicit profiling so improvements are measured on the exact five queries.
- Keep scope limited to the losing paths only.
- Verify each change with the matching benchmark binary.

---

## Work Objectives

### Core Objective
Reduce the runtime of the five losing queries by attacking the actual hot paths they use, while preserving existing wins elsewhere.

### Concrete Deliverables
- profiling output for the five queries
- faster metadata/count execution
- faster join+group-by path for `JOIN GB tier`
- faster 3-key SUM group-by path
- faster rank/row-number window paths

### Definition of Done
- [ ] `cargo run --release --bin profile_regression` shows lower totals for the five target queries
- [ ] `cargo run --release --bin bench_big` shows improved TiBeAtDB timings for the five target queries
- [ ] No regressions in the other benchmark categories

### Must Have
- Improve the five losing queries first.

### Must NOT Have (Guardrails)
- No unrelated query-family rewrites.
- No broad storage-layer changes.
- No extra abstraction if a local fast path is enough.

---

## Verification Strategy (MANDATORY)

> ZERO HUMAN INTERVENTION — all verification is agent-executed.

### Test Decision
- **Infrastructure exists**: YES
- **Automated tests**: Tests-after
- **Framework**: existing Rust benches / regression binary

### QA Policy
Every task includes agent-executed QA scenarios and evidence.

---

## Execution Strategy

### Parallel Execution Waves

```
Wave 1 (foundation):
├── Task 1: Add/extend regression profiling for the five queries [quick]

Wave 2 (parallel optimizations):
├── Task 2: COUNT(*) overhead cleanup [quick]
├── Task 3: JOIN GB tier fast path tightening [deep]
├── Task 4: GB 3col SUM fast path [deep]
├── Task 5: WIN rank amt path [deep]
└── Task 6: WIN rownum path [deep]

Wave FINAL (verification):
└── Task F1: Run profile_regression + bench_big and compare against baseline [unspecified-high]
```

### Dependency Matrix
- **1**: — → 2-6
- **2-6**: 1 → F1
- **F1**: 2-6

### Agent Dispatch Summary
- **1**: `quick`
- **2**: `quick`
- **3**: `deep`
- **4**: `deep`
- **5**: `deep`
- **6**: `deep`
- **F1**: `unspecified-high`

---

## TODOs

- [ ] 1. Add profiling for the five regressions

  **What to do**:
  - Extend or use `src/bin/profile_regression.rs` so it captures the five target queries.
  - Record total, parse/bind, cache-load, and kernel-style numbers for each one.

  **Must NOT do**:
  - Do not add new benchmark families.
  - Do not change query semantics.

  **Recommended Agent Profile**:
  - **Category**: `quick`
    - Reason: small harness change with clear output.
  - **Skills**: `[]`
  - **Skills Evaluated but Omitted**: none

  **Parallelization**:
  - **Can Run In Parallel**: NO
  - **Parallel Group**: Sequential
  - **Blocks**: Tasks 2-6
  - **Blocked By**: None

  **References**:
  - `src/bin/profile_regression.rs` - existing query breakdown harness
  - `src/database.rs:try_direct_window`, `try_direct_join_agg`, `try_direct_group_agg`, `try_metadata_answer` - where the five queries route

  **Acceptance Criteria**:
  - [ ] Harness prints per-query timing breakdowns for all five targets.
  - [ ] Output can be compared against previous runs.

  **QA Scenarios (MANDATORY)**:
  ```
  Scenario: Profile all five queries
    Tool: Bash
    Preconditions: repo builds
    Steps:
      1. Run `cargo run --release --bin profile_regression`
      2. Confirm all five labels appear in the output
      3. Confirm each label has numeric timing fields
    Expected Result: five-query profile table is printed
    Evidence: .sisyphus/evidence/task-1-profile-output.txt

  Scenario: Unknown query stays unsupported
    Tool: Bash
    Preconditions: profile harness unchanged for non-target queries
    Steps:
      1. Run a query outside the five targets through the harness if supported
      2. Confirm it is not added to the five-query table
    Expected Result: only target queries are profiled
    Evidence: .sisyphus/evidence/task-1-negative.txt
  ```

- [ ] 2. Trim COUNT(*) overhead

  **What to do**:
  - Keep the metadata shortcut path hot and remove any unnecessary work in the count-only path.
  - Ensure the result path stays minimal and avoids avoidable load/materialization.

  **Must NOT do**:
  - Do not touch non-count query paths.
  - Do not degrade correctness for filtered counts.

  **Recommended Agent Profile**:
  - **Category**: `quick`
    - Reason: focused hot-path cleanup.
  - **Skills**: `[]`
  - **Skills Evaluated but Omitted**: none

  **Parallelization**:
  - **Can Run In Parallel**: YES
  - **Parallel Group**: Wave 2
  - **Blocks**: F1
  - **Blocked By**: Task 1

  **References**:
  - `src/database.rs:try_metadata_answer` - current count shortcut
  - `src/database.rs:480-527` - shortcut routing

  **Acceptance Criteria**:
  - [ ] `COUNT(*)` gets measurably faster in `profile_regression`.
  - [ ] No other query family changes behavior.

  **QA Scenarios (MANDATORY)**:
  ```
  Scenario: Count stays metadata-fast
    Tool: Bash
    Preconditions: 10M-row benchmark loaded
    Steps:
      1. Run the count query through the regression binary
      2. Confirm the count path reports near-zero load cost
    Expected Result: count path remains O(1)-style
    Evidence: .sisyphus/evidence/task-2-count-fast.txt

  Scenario: Filtered count still works
    Tool: Bash
    Preconditions: benchmark loaded
    Steps:
      1. Run `SELECT COUNT(*) FROM events WHERE status = 1`
      2. Confirm correct row count is returned
    Expected Result: correctness preserved
    Evidence: .sisyphus/evidence/task-2-count-filtered.txt
  ```

- [ ] 3. Speed up JOIN GB tier

  **What to do**:
  - Tighten the join build/probe path in `try_direct_join_agg`.
  - Prefer dense/flat lookup structures where the key range is small.
  - Keep the `tier` group-by path compact.

  **Must NOT do**:
  - Do not generalize to all joins.
  - Do not add expensive Value-based fallback work to the fast path.

  **Recommended Agent Profile**:
  - **Category**: `deep`
    - Reason: join fast paths have multiple branches and data-shape dependencies.
  - **Skills**: `[]`
  - **Skills Evaluated but Omitted**: none

  **Parallelization**:
  - **Can Run In Parallel**: YES
  - **Parallel Group**: Wave 2
  - **Blocks**: F1
  - **Blocked By**: Task 1

  **References**:
  - `src/database.rs:4171-4486` - direct join aggregation fast path
  - `src/bin/profile_regression.rs:144-167` - join breakdown logic

  **Acceptance Criteria**:
  - [ ] `JOIN GB tier` is faster than the baseline run.
  - [ ] The join path still returns correct grouped results.

  **QA Scenarios (MANDATORY)**:
  ```
  Scenario: Join-group query improves
    Tool: Bash
    Preconditions: benchmark data loaded
    Steps:
      1. Run `SELECT u.tier, COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id GROUP BY u.tier`
      2. Capture total timing from profile output
    Expected Result: timing drops vs baseline
    Evidence: .sisyphus/evidence/task-3-join-tier.txt

  Scenario: Join-filtered path still correct
    Tool: Bash
    Preconditions: benchmark data loaded
    Steps:
      1. Run `SELECT COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id WHERE e.status = 1 AND u.tier > 2`
      2. Check the returned count
    Expected Result: correct result with no regression
    Evidence: .sisyphus/evidence/task-3-join-filtered.txt
  ```

- [ ] 4. Speed up GB 3col SUM

  **What to do**:
  - Add or tighten the 3-key integer aggregation fast path.
  - Reduce final materialization overhead for the grouped SUM result.

  **Must NOT do**:
  - Do not slow down 1-key or 2-key group-by paths.
  - Do not switch the whole engine to generic `Vec<Value>` grouping.

  **Recommended Agent Profile**:
  - **Category**: `deep`
    - Reason: multi-key group-by fast paths are the core bottleneck.
  - **Skills**: `[]`
  - **Skills Evaluated but Omitted**: none

  **Parallelization**:
  - **Can Run In Parallel**: YES
  - **Parallel Group**: Wave 2
  - **Blocks**: F1
  - **Blocked By**: Task 1

  **References**:
  - `src/database.rs:4171-4486` - join/group aggregation plumbing
  - `src/execution/operators/aggregate.rs:555-789` - typed group-by fast paths

  **Acceptance Criteria**:
  - [ ] `GB 3col SUM` improves in `bench_big`.
  - [ ] Grouped output stays correct.

  **QA Scenarios (MANDATORY)**:
  ```
  Scenario: 3-key SUM group-by improves
    Tool: Bash
    Preconditions: benchmark loaded
    Steps:
      1. Run `SELECT status, level, user_id, SUM(amount) FROM events GROUP BY status, level, user_id`
      2. Compare timing to prior run
    Expected Result: faster than baseline
    Evidence: .sisyphus/evidence/task-4-gb3-sum.txt

  Scenario: 3-key COUNT stays correct
    Tool: Bash
    Preconditions: benchmark loaded
    Steps:
      1. Run `SELECT status, level, user_id, COUNT(*) FROM events GROUP BY status, level, user_id`
      2. Verify result shape and correctness
    Expected Result: correct grouped count remains intact
    Evidence: .sisyphus/evidence/task-4-gb3-count.txt
  ```

- [ ] 5. Speed up WIN rank amt

  **What to do**:
  - Reduce heap churn and row materialization in the rank path.
  - Keep the winner gathering column-first where possible.

  **Must NOT do**:
  - Do not break tie handling or ordering semantics.
  - Do not regress `TOPN` paths that share helpers.

  **Recommended Agent Profile**:
  - **Category**: `deep`
    - Reason: window ranking involves ordering and heap tradeoffs.
  - **Skills**: `[]`
  - **Skills Evaluated but Omitted**: none

  **Parallelization**:
  - **Can Run In Parallel**: YES
  - **Parallel Group**: Wave 2
  - **Blocks**: F1
  - **Blocked By**: Task 1

  **References**:
  - `src/database.rs:3974-4070` - direct rank window path
  - `src/execution/operators/top_n.rs:149-206` - typed gather pattern

  **Acceptance Criteria**:
  - [ ] `WIN rank amt` improves in `bench_big`.
  - [ ] Ranks remain correct for ties.

  **QA Scenarios (MANDATORY)**:
  ```
  Scenario: Rank window improves
    Tool: Bash
    Preconditions: benchmark loaded
    Steps:
      1. Run `SELECT id, amount, RANK() OVER (ORDER BY amount DESC) AS rnk FROM events LIMIT 1000`
      2. Confirm timing improvement and correct row count
    Expected Result: faster rank path
    Evidence: .sisyphus/evidence/task-5-win-rank.txt

  Scenario: Rank ties stay stable
    Tool: Bash
    Preconditions: benchmark loaded
    Steps:
      1. Run a small rank query with duplicate amounts
      2. Verify equal values share the same rank
    Expected Result: semantics preserved
    Evidence: .sisyphus/evidence/task-5-win-rank-ties.txt
  ```

- [ ] 6. Speed up WIN rownum

  **What to do**:
  - Reduce per-partition heap work and avoid avoidable boxing in the row-number path.
  - Keep partition scanning compact.

  **Must NOT do**:
  - Do not change partition semantics.
  - Do not add a new generic window engine.

  **Recommended Agent Profile**:
  - **Category**: `deep`
    - Reason: row-number path has partitioning and ordering concerns.
  - **Skills**: `[]`
  - **Skills Evaluated but Omitted**: none

  **Parallelization**:
  - **Can Run In Parallel**: YES
  - **Parallel Group**: Wave 2
  - **Blocks**: F1
  - **Blocked By**: Task 1

  **References**:
  - `src/database.rs:4073-4164` - row-number window path
  - `src/execution/operators/window.rs` - baseline window semantics

  **Acceptance Criteria**:
  - [ ] `WIN rownum` improves in `bench_big`.
  - [ ] Partitioned row numbers remain correct.

  **QA Scenarios (MANDATORY)**:
  ```
  Scenario: Row number window improves
    Tool: Bash
    Preconditions: benchmark loaded
    Steps:
      1. Run `SELECT id, status, ROW_NUMBER() OVER (PARTITION BY status ORDER BY amount DESC) AS rn FROM events LIMIT 1000`
      2. Confirm timing improvement and correct row count
    Expected Result: faster rownum path
    Evidence: .sisyphus/evidence/task-6-win-rownum.txt

  Scenario: Partitioned row numbers stay correct
    Tool: Bash
    Preconditions: benchmark loaded
    Steps:
      1. Run a small partitioned row-number query with repeated statuses
      2. Verify numbering restarts per partition
    Expected Result: semantics preserved
    Evidence: .sisyphus/evidence/task-6-win-rownum-partition.txt
  ```

---

## Final Verification Wave

- [ ] F1. Verify all five target queries against baseline

  **What to do**:
  - Run `cargo run --release --bin profile_regression` and `cargo run --release --bin bench_big`.
  - Compare the five target timings against the pre-change baseline.
  - Confirm no major regressions in neighboring queries.

  **Output**:
  - `Passed/Failed` by query
  - before/after timings
  - notes on any residual bottlenecks

---

## Commit Strategy

- One commit after each isolated optimization wave if it is clean.
- Final integration commit after all five query paths improve and verification passes.

## Success Criteria

### Verification Commands
```bash
cargo run --release --bin profile_regression
cargo run --release --bin bench_big
```

### Final Checklist
- [ ] Five target queries improved
- [ ] No major regressions elsewhere
- [ ] Bench output saved and reviewed
