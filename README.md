# Cross-Framework Sink Recovery Fixture

[Standalone public repository](https://github.com/xka0085-byte/cross-framework-sink-fixture), current pinned version [`v0.1.2`](https://github.com/xka0085-byte/cross-framework-sink-fixture/tree/v0.1.2).

A small, synthetic fixture for the external-side-effect recovery boundary discussed in [LangGraph #9749](https://github.com/langchain-ai/langgraph/issues/9749).

This project uses **SQLite, Python threading, and events only**. It does **not** run LangGraph, make HTTP requests, contact Gitea, or perform real remote/business side effects. It is a deterministic policy fixture, not an end-to-end LangGraph integration test or a LangGraph fix.

## Run

Requires Python 3.10+ and the standard library only.

```bash
python -B -m unittest -v test_sink_policy
```

Expected: 6 tests pass.

## The six cases

1. **Duplicate write after commit**: model a destination commit followed by a lost reply. Recovery finds the existing row and performs no additional dispatch. The durable key is derived from the business operation (`order:<id>:charge`), not from a retry attempt.
2. **Undispatched intent**: a `PREPARED` journal entry with no request in flight may be claimed and dispatched exactly once. A later lookup finds the committed row.
3. **Held-request negative control**: pause the first request after dispatch but before the destination commits. Recovery observes an empty sink lookup while the journal remains `IN_FLIGHT`. It returns `UNRESOLVED`, makes zero extra dispatches, and leaves the sink empty while the original request is held. Release the original request once, then assert exactly one commit and one row; a subsequent lookup returns `FOUND` without another dispatch.

4. **Duplicate matching rows**: even identical rows for the same operation key are ambiguous and require `NEEDS_REVIEW`.
5. **Amount mismatch**: corrupt the destination row's amount after dispatch; recovery with the original payload requires `NEEDS_REVIEW`. A retry payload altered to match the corrupted row also remains in review.
6. **Attempt ID mismatch**: corrupt the destination row's attempt ID after dispatch; recovery with the original payload requires `NEEDS_REVIEW`.

The sink table uses an independent row ID so duplicate operation-key rows can be tested. The fake dispatch atomically skips insertion when a row for the stable operation key already exists; this models its normal idempotent submission path without hiding malformed destination data. The first dispatch persists expected `amount` and `attempt_id` in the journal before the sink request can be held; recovery-claimed `PREPARED` intents persist those values in the claim transaction. Recovery returns `FOUND` only for exactly one destination row matching the journal's immutable expectation and the supplied payload; a changed retry payload never resets that expectation. JSON payload strings remain accepted; when absent, `attempt_id` defaults to the stable operation key for the original three cases. Any present row set that does not match persistently marks the journal `NEEDS_REVIEW`; subsequent recoveries remain in review without an extra dispatch or commit. `dispatch_count` counts calls into the fake sink; `commit_count` counts rows inserted by fake dispatch, while persisted row counts can also include deliberately injected anomalies.

## Claims and limits

- **Transport attempt counts are not business commit counts.** A timed-out or still-running request can later commit; an empty lookup while its journal says `IN_FLIGHT` does not prove that the effect will never arrive.
- The fixture asserts only this modeled recovery policy. It does not establish LangGraph runner behavior, remote exactly-once delivery, durability across real process/power loss, or any particular external destination's idempotency semantics.
- The prior-commit and undispatched cases are controls; the held-request case is the negative control for the empty-lookup race.

## Relationship to #9749

The issue discusses a runner-side stable child-task identity proposal, which may allow a completed `@task` result to be reused after a parent retry. This fixture covers the separate sink-side uncertainty that remains when a request's effect and its reply/checkpoint become separated. It is not evidence for or against a runner fix.

The issue author referenced this pinned [empty-lookup policy contract fixture](https://github.com/xbstack/langgraph-timeout-resume-side-effect-repro/blob/a852111235d38d3b4c0c4dbe8f7ca274e93fa976/repro/empty_lookup_policy_contract.py). This repository adds explicit dispatch and commit counters and groups that race with duplicate-write and undispatched-intent controls.

## Reproducibility

`test-results.txt` records the verification run. The held-request race also passed 100 consecutive isolated repetitions (`100/100`). `evidence.md` records the scope and evidence boundaries.

No LangGraph code is vendored or modified here.
