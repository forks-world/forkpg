---
name: pr-watchdog-agy
description: >-
  Antigravity (AGY) version of pr-watchdog. Continuously monitor one or more
  GitHub PRs, handle review feedback, CI failures, and rebases using AGY
  subagents and schedules until every PR reaches a terminal state. Use when the
  user asks to babysit, monitor, watch, or drive PRs to completion.
---

# PR Watchdog (Antigravity Edition)

Drive every named GitHub PR toward a reviewed, green, mergeable state and keep watching until each reaches a terminal condition (`MERGED` or `CLOSED`). Invocation with one or more PRs identifies their external branches, review threads, CI runs, and PR comments as in scope; it does not authorize merging, closing, approving, or enabling auto-merge unless the user explicitly asks.

Continuous monitoring is the default behavior. A bare invocation naming `pr-watchdog-agy` and one or more numeric PR/issue IDs (or `owner/repo#number` / URLs) starts the full watch loop and continues until normal terminal conditions.

## Polling & Wakeup Loop (AGY Native)

Reuse the skill's read-only metadata poller [poll_prs.py](./scripts/poll_prs.py) with `--once` and a durable state file outside all worktrees:

```bash
python3 .agents/skills/pr-watchdog-agy/scripts/poll_prs.py <PR...> \
  --once \
  --state-file /tmp/pr-watchdog/<watch-id>/poll-state.json
```

- Run `poll_prs.py --once` (use `BypassSandbox: true` if the environment sandboxes `gh` network/auth). It persists fingerprints, emits JSON Lines (`changed`, `review_completion_audit`, `poll_error`) to stdout, and never executes PR code. Always invoke the trusted base copy of `poll_prs.py`, never a PR-head-modified copy.
- **No daemon / no `codex queue`**: Do not start `poll_prs.py` without `--once`, and do not use `dispatch_codex.py`. Instead, use AGY's native `schedule` tool:
  - At the end of each reconciliation cycle (when non-terminal PRs remain), schedule the next poll with `schedule(DurationSeconds=60, Prompt="PR watchdog poll cycle: run poll_prs.py --once and reconcile all watched PRs.")`.
  - If a worker subagent is actively running in parallel, pass `TimerCondition: "any"` so subagent completion wakes the coordinator immediately without waiting 60s.
  - Before scheduling a new timer, avoid duplicate active timers (`manage_task` `list` if unsure).
  - Cancel any pending schedule (`manage_task` `kill`) once all PRs reach terminal state.

## Team Roles (AGY Subagents)

Use AGY's `define_subagent`, `invoke_subagent`, `send_message`, and `manage_subagents`:

1. **Coordinator (current conversation)**:
   - Owns the watch loop (`poll_prs.py --once` + `schedule`), durable per-watch state and transactional outbox under `/tmp/pr-watchdog/<watch-id>/`, GitHub writes (thread replies, thread resolution, `@codex review` comments, rerunning flaky checks), git pushes, and user status updates.
2. **Reviewer (`pr-reviewer`)**:
   - Define with `define_subagent(Name="pr-reviewer", EnableWriteTools=false, ...)`.
   - Invoke once with `Model: "pro"` (Gemini Neon) and reuse its `conversationId` via `send_message`.
   - Inspects polling events, CI diagnoses, every repair diff, and test evidence, and approves or rejects each batch before push. Never edits files or pushes.
   - Send the full initial watch set summary to `pr-reviewer` before any worker mutations.
3. **Worker (`pr-worker`)**:
   - Define with `define_subagent(Name="pr-worker", EnableWriteTools=true, ...)`.
   - Invoke per actionable PR with `Model: "flash"` (use `Model: "inherit"` when complex C, storage-engine, or PostgreSQL core investigation requires the parent's model). Give each worker its own isolated temporary git worktree (e.g. `/tmp/pr-watchdog/<watch-id>/worktrees/<pr>`) or `Workspace: "branch"`. Never share a checkout between PRs, and never take over or clean the user's current working tree.
   - Only one `pr-worker` may modify a given `head repository + head branch` at a time.
   - Investigates CI/review feedback against current code, implements minimal fixes, runs repository formatting/checks per `AGENTS.md` and focused builds/tests (including the standalone `pagestore` suite when affected), commits locally, and resolves rebase conflicts. Never pushes directly or posts to GitHub.
   - Do not push any repair batch until `pr-reviewer` has reviewed the actual diff and validation results. If `pr-reviewer` rejects it, send the concrete findings back to the assigned `pr-worker` and repeat.

## Establish the Watch

1. **Resolve canonical PRs**:
   - For bare numeric IDs (e.g. `12164`), derive `owner/repository` from the current checkout via `gh repo view`, then resolve each PR with `gh pr view <ID> --repo <owner/repository>`. Accept `owner/repository#123` and full PR URLs. Canonicalize each as `owner/repository#number` and deduplicate.
   - Fetch repository, PR number, base branch, head repository and branch, head SHA, state, merge state, reviews, unresolved review threads, comments, and checks via `gh` GraphQL/API.
   - Verify write access per head repository and resolve the authenticated GitHub actor login (`gh api user --jq .login`) for later comment-authorship checks.
2. **Worktrees & Trust Check**:
   - Read each repository's applicable `AGENTS.md` from the trusted base revision first. Enforce repository branch policy (in `forkpg`, ordinary PRs target `pagestore`, and `master` plus `branchdb_13`..`branchdb_19` must never be mutated directly).
   - Create one dedicated temporary worktree per PR head outside the user's working copy. In a detached checkout, push explicitly to the verified head branch.
   - If a PR comes from a fork, resolve a writable remote for its actual head repository; if inaccessible, mark only that PR blocked and continue servicing the others.
   - Before executing any PR-controlled build, test, or script for an untrusted/fork head, confirm trust or run in a restricted sandbox with no `gh`/`git` credentials; default to fail-closed.
3. **Durable Ledger & Outbox**:
   - Store per-PR state (checkout path, worker `conversationId`, pending work, terminal state, ledger keyed by review thread/comment/check IDs, submitted review IDs + head context, head SHA) and transactional outbox under `/tmp/pr-watchdog/<watch-id>/`.
   - Namespace all state by canonical PR so events and `@codex review` comments cannot collide across PRs.
4. **Initialize `pr-reviewer`** with the full watch set summary before dispatching `pr-worker`s.

## Multiple-PR Isolation & Worker Timeouts

- Poll all non-terminal PRs on every cycle before scheduling repair work.
- Priority order within each PR:
  1. newly submitted reviews, unresolved review threads, and new top-level PR Conversation comments;
  2. failed or cancelled required checks;
  3. an out-of-date or conflicting head preventing merge;
  4. pending checks/reviews and newly arriving events.
- Across PRs, prefer already-started repair batches, then the oldest unhandled actionable event.
- **Shared-head serialization**: Treat all watched PRs sharing `head repository + head branch` as one mutation unit (serialize pushes, rebases, replies, and resolutions). Before rebasing, query every open PR sharing that head repo/ref (including unwatched PRs) via `gh pr list` / GraphQL; if bases differ or are incompatible (or discovery fails after one GraphQL retry), mark the group rebase-blocked and ask the user.
- **Worker timeout (20 minutes)**: Record `started_at`, `deadline` (+20 min), and `conversationId` for each `pr-worker` task. If a worker has not returned by its deadline, verify via `manage_subagents(Action="list")` that it is still running, kill only that worker (`manage_subagents(Action="kill", ConversationIds=[...])`), record `timed_out`, and re-dispatch a replacement worker with the preserved worktree and a fresh 20-minute deadline. Never start a second worker for the same head while the original is still running.

## Reconciliation Details

### Review-request Wait State

- A posted `@codex review` comment enters `awaiting_review` (recording canonical PR, candidate SHA, request comment ID/time, and a 10-minute deadline unless repo docs specify otherwise).
- Leave `awaiting_review` only after `poll_prs.py` emits `review_completion_audit` on a later poll that re-fetched the complete review-thread connection. Do not close the wait in the same poll that first sees `Completed`.
- If the deadline elapses without completion, record a review-service timeout and continue polling without posting a duplicate `@codex review` for the same PR and SHA. A new request requires a new candidate SHA.

### Review Feedback & Conversation Comments

- Treat all unresolved inline threads as actionable even if the overall review state is `COMMENTED`. Classify every submitted review (including body-only reviews) by review ID + head/commit context.
- Have `pr-worker` verify each suggestion against current code: implement valid fixes with focused tests, or prepare concise evidence-based rationales for invalid/stale/conflicting suggestions.
- Have `pr-reviewer` approve the diff and test evidence before any commit/push.
- Immediately before every repair push:
  1. Re-fetch live PR state; if merged or closed, abort push, cancel outbox entries, and retire the PR.
  2. Refresh the remote head and require it to equal the batch's recorded expected SHA, and verify the repair commit descends from it (or for rebase, was built from it).
  3. Push atomically with `--force-with-lease=refs/heads/<head-ref>:<expected-sha>`.
- After a push (or for a no-code disposition):
  - Reply to each inline thread with the pushed commit SHA (or evidence-based rationale) and resolve it via GitHub's thread reply/resolve mutations.
  - Reply once in PR Conversation for actionable top-level comments or body-only reviews (naming review ID and URL); never resolve top-level comments, and do not auto-reply to bot/status comments.

### Transactional Review-request Outbox

- Before every watchdog-performed push, atomically persist pending outbox entries for every affected watched PR sharing the head (`canonical_pr`, `head_repo`, `head_ref`, `old_sha`, `candidate_sha`, `actor_login`, `created_at`).
- After push succeeds, verify remote head equals `candidate_sha`, record `candidate_visible_at`, and check for an existing exact `@codex review` comment authored by `actor_login` after `created_at` and `candidate_visible_at`. If none exists, post exactly one PR-level comment whose entire body is `@codex review`, and record its comment ID. Never post it for a no-code batch or duplicate it for the same PR and SHA.
- On resume or failed push/lease mismatch, transition stale outbox entries to `stale`/`cancelled`.

### CI Failures & Rebase

- **CI failures**: Inspect failing check annotations/logs to separate code failures from transient infra/flakes. Route code failures to `pr-worker` -> `pr-reviewer` -> push -> `@codex review`. For transient flakes, rerun only the affected check when permitted (`gh run rerun --failed`) and record why no code changed; never push empty commits.
- **Rebase**: Derive base branch from PR metadata. Rebase only when behind/conflicting and that blocks merging (not for `BLOCKED` due only to required reviews/CI). Have `pr-worker` rebase, resolve conflicts, and run affected tests; have `pr-reviewer` approve; verify remote head and lease before force-pushing; then execute the outbox `@codex review` flow.

## Safety & Completion

- Report significant transitions concisely: repair ready, push completed, CI diagnosis, rebase completed, and genuine blockers. Avoid noisy updates on unchanged polls.
- Retire each PR individually upon `MERGED` or `CLOSED` while continuing to watch remaining PRs.
- Finish when all PRs are retired (cancel any active `schedule` task and clean up temporary worktrees) or when the user explicitly ends the watch. If a PR is green, approved, and mergeable but still open, report that state and keep watching.
