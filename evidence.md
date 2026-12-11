# LangGraph #9749 sink fixture evidence

Date: 2026-12-10. Local test-only artifact. No commit, push, PR, or comment was made.

## Added negative control

`test_held_first_request_empty_lookup_is_negative_control` starts one sink dispatch and pauses it immediately before the durable sink commit. While that dispatch is still in flight, recovery queries the sink and receives an empty result. The fixture journal is still `IN_FLIGHT`; recovery returns `UNRESOLVED`; the test asserts the dispatch count remains one and committed rows remain zero. The test then releases the original request exactly once, joins it, and asserts one committed row, one commit, unchanged dispatch count, and subsequent `FOUND` reconciliation.

The operation key is derived from the durable business operation (`order:<id>:charge`), not a retry attempt. The fake sink's primary key enforces the idempotency boundary.

## Test result

```text
python -B -m unittest -v test_sink_policy
Ran 3 tests in 0.047s
OK
```

The held-request negative control was additionally run 100 times independently: **100/100 passed**. Initial test runs found SQLite handles were not explicitly closed on Windows; the fixture connection context manager was corrected, then the suite passed.

## Boundary

The fixture uses local SQLite and Python threading/events. It does not import or execute LangGraph, contact an HTTP server, invoke a real remote side effect, or verify LangGraph runtime behavior. It tests the fake sink's recovery policy contract only.

Issue context: [LangGraph #9749](https://github.com/langchain-ai/langgraph/issues/9749), especially [x1ao's runner-half question](https://github.com/langchain-ai/langgraph/issues/9749#issuecomment-7456627097) and [held-request negative-control suggestion](https://github.com/langchain-ai/langgraph/issues/9749#issuecomment-7579886844). The latest issue comments were re-read after the test; no maintainer response to the runner-half task-ID approach was visible. Therefore this local fixture remains unpublished pending the user's stated maintainer-response gate.

Files: `sink_fixture.py`, `test_sink_policy.py`, `README.md`, `test-results.txt`, `test-results.json`.
