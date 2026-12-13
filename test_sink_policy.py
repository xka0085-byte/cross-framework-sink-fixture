from __future__ import annotations

import tempfile
import threading
import unittest
from pathlib import Path

from sink_fixture import SinkFixture


class SinkRecoveryPolicyTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.sink = SinkFixture(Path(self.temp.name) / "sink.sqlite")

    def test_duplicate_write_after_commit_reuses_business_operation(self) -> None:
        """A lost reply after commit must reconcile, not dispatch a second write."""
        operation = "order:order-1001:charge"
        self.sink.prepare(operation)
        self.sink.mark_in_flight(operation)

        committed = self.sink.dispatch(operation, '{"amount":1200}')
        dispatches_after_first = self.sink.dispatch_count
        recovered = self.sink.recover(operation, '{"amount":1200}')

        self.assertTrue(committed)
        self.assertEqual(recovered, "FOUND")
        self.assertEqual(self.sink.dispatch_count, dispatches_after_first)
        self.assertEqual(self.sink.commit_count, 1)
        self.assertEqual(self.sink.row_count(operation), 1)

    def test_undispatched_prepared_intent_can_progress(self) -> None:
        """A durable intent with no dispatch in flight is safe to advance."""
        operation = "order:order-1002:charge"
        self.sink.prepare(operation)

        recovered = self.sink.recover(operation, '{"amount":1800}')

        self.assertEqual(recovered, "DISPATCHED")
        self.assertEqual(self.sink.dispatch_count, 1)
        self.assertEqual(self.sink.commit_count, 1)
        self.assertEqual(self.sink.row_count(operation), 1)
        self.assertEqual(self.sink.state(operation), "COMMITTED")
        self.assertEqual(self.sink.recover(operation, '{"amount":1800}'), "FOUND")
        self.assertEqual(self.sink.dispatch_count, 1)

    def test_duplicate_matching_rows_need_review(self) -> None:
        operation = "order:order-1004:charge"
        payload = '{"amount":1200,"attempt_id":"attempt-4"}'
        self.sink.prepare(operation)
        self.sink.mark_in_flight(operation)
        self.assertTrue(self.sink.dispatch(operation, payload))
        with self.sink._connect() as db:
            db.execute(
                "INSERT INTO sink(operation_key, amount, attempt_id, payload) "
                "VALUES (?, ?, ?, ?)",
                (operation, 1200, "attempt-4", payload),
            )
        self.assertEqual(self.sink.row_count(operation), 2)
        self.assertEqual(self.sink.recover(operation, payload), "NEEDS_REVIEW")
        self.assertEqual(self.sink.dispatch_count, 1)
        self.assertEqual(self.sink.commit_count, 1)
        self.assertEqual(self.sink.row_count(operation), 2)
        self.assertEqual(self.sink.state(operation), "NEEDS_REVIEW")
        self.assertEqual(self.sink.recover(operation, payload), "NEEDS_REVIEW")
        self.assertEqual(self.sink.dispatch_count, 1)
        self.assertEqual(self.sink.commit_count, 1)

    def test_amount_mismatch_needs_review(self) -> None:
        operation = "order:order-1005:charge"
        payload = '{"amount":1200,"attempt_id":"attempt-5"}'
        self.sink.prepare(operation)
        self.sink.mark_in_flight(operation)
        self.assertTrue(self.sink.dispatch(operation, payload))
        with self.sink._connect() as db:
            db.execute("UPDATE sink SET amount=200 WHERE operation_key=?", (operation,))
        self.assertEqual(self.sink.recover(operation, payload), "NEEDS_REVIEW")
        self.assertEqual(self.sink.dispatch_count, 1)
        self.assertEqual(self.sink.commit_count, 1)
        self.assertEqual(self.sink.row_count(operation), 1)
        self.assertEqual(self.sink.state(operation), "NEEDS_REVIEW")
        self.assertEqual(self.sink.recover(operation, payload), "NEEDS_REVIEW")
        self.assertEqual(self.sink.dispatch_count, 1)
        self.assertEqual(self.sink.commit_count, 1)

        changed_operation = "order:order-1005-retry:charge"
        self.sink.prepare(changed_operation)
        self.sink.mark_in_flight(changed_operation)
        self.assertTrue(self.sink.dispatch(changed_operation, payload))
        with self.sink._connect() as db:
            db.execute("UPDATE sink SET amount=200 WHERE operation_key=?", (changed_operation,))
        self.assertEqual(
            self.sink.recover(changed_operation, '{"amount":200,"attempt_id":"attempt-5"}'),
            "NEEDS_REVIEW",
        )
        self.assertEqual(self.sink.state(changed_operation), "NEEDS_REVIEW")
        self.assertEqual(self.sink.dispatch_count, 2)
        self.assertEqual(self.sink.commit_count, 2)

    def test_attempt_id_mismatch_needs_review(self) -> None:
        operation = "order:order-1006:charge"
        payload = '{"amount":1200,"attempt_id":"attempt-6"}'
        self.sink.prepare(operation)
        self.sink.mark_in_flight(operation)
        self.assertTrue(self.sink.dispatch(operation, payload))
        with self.sink._connect() as db:
            db.execute("UPDATE sink SET attempt_id='wrong' WHERE operation_key=?", (operation,))
        self.assertEqual(self.sink.recover(operation, payload), "NEEDS_REVIEW")
        self.assertEqual(self.sink.dispatch_count, 1)
        self.assertEqual(self.sink.commit_count, 1)
        self.assertEqual(self.sink.row_count(operation), 1)
        self.assertEqual(self.sink.state(operation), "NEEDS_REVIEW")
        self.assertEqual(self.sink.recover(operation, payload), "NEEDS_REVIEW")
        self.assertEqual(self.sink.dispatch_count, 1)
        self.assertEqual(self.sink.commit_count, 1)

    def test_held_first_request_empty_lookup_is_negative_control(self) -> None:
        """An empty lookup cannot authorize redispatch while the first request is held."""
        operation = "order:order-1003:charge"
        payload = '{"amount":2400}'
        self.sink.prepare(operation)
        self.sink.mark_in_flight(operation)
        entered = threading.Event()
        release = threading.Event()
        worker_errors: list[BaseException] = []
        release_calls = 0

        def release_once() -> None:
            nonlocal release_calls
            if release_calls != 0:
                raise AssertionError("the held request release must be signaled exactly once")
            release_calls += 1
            release.set()

        def first_request() -> None:
            try:
                self.sink.dispatch(
                    operation,
                    payload,
                    entered=entered,
                    release=release,
                    gate_timeout=5,
                )
            except BaseException as exc:  # surfaced in the main test thread below
                worker_errors.append(exc)

        worker = threading.Thread(target=first_request, name="held-first-sink-request")
        worker.start()
        try:
            self.assertTrue(entered.wait(2), "first request did not reach the held sink")
            self.assertEqual(self.sink.lookup(operation), None)
            self.assertEqual(self.sink.state(operation), "IN_FLIGHT")

            dispatches_while_held = self.sink.dispatch_count
            self.assertEqual(dispatches_while_held, 1)
            self.assertEqual(self.sink.recover(operation, payload), "UNRESOLVED")
            empty_queries = [
                observation
                for observation in self.sink.lookup_observations
                if observation == (operation, None)
            ]
            self.assertEqual(len(empty_queries), 2, "assert the pre-recovery and recovery lookups were empty")
            self.assertEqual(self.sink.dispatch_count, dispatches_while_held)
            self.assertEqual(self.sink.commit_count, 0)
            self.assertEqual(self.sink.row_count(operation), 0)
        finally:
            # Release the single held submission exactly once, then join it.
            release_once()
            worker.join(timeout=5)

        self.assertFalse(worker.is_alive(), "held request failed to finish after release")
        self.assertEqual(worker_errors, [])
        self.assertEqual(release_calls, 1)
        self.assertTrue(release.is_set())
        self.assertEqual(self.sink.dispatch_count, 1, "recovery must not dispatch a duplicate")
        self.assertEqual(self.sink.commit_count, 1, "one external effect should commit")
        self.assertEqual(self.sink.row_count(operation), 1)
        self.assertEqual(self.sink.state(operation), "COMMITTED")
        self.assertEqual(self.sink.recover(operation, payload), "FOUND")
        self.assertEqual(self.sink.dispatch_count, 1)
        self.assertEqual(self.sink.commit_count, 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
