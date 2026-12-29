#!/usr/bin/env python3
"""Mock tests for refresh_scan rate-limit handling. No network."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import refresh_scan as rs


class FakeClock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


class BackoffTests(unittest.TestCase):
    def test_retry_after_is_floor_and_capped(self):
        self.assertEqual(rs.backoff_delay(0, retry_after=30, jitter=0), 30)
        self.assertEqual(rs.backoff_delay(0, retry_after=9999, jitter=0), 180)

    def test_exponential_with_jitter(self):
        self.assertEqual(rs.backoff_delay(0, jitter=0), 4)
        self.assertEqual(rs.backoff_delay(2, jitter=0.5), 17)
        self.assertLessEqual(rs.backoff_delay(10, jitter=1), 62)

    def test_parse_retry_after_seconds(self):
        self.assertEqual(rs.parse_retry_after("45"), 45.0)
        self.assertIsNone(rs.parse_retry_after(None))
        self.assertIsNone(rs.parse_retry_after("garbage"))


class GateTests(unittest.TestCase):
    def test_429_cluster_opens_shared_cooldown(self):
        clock = FakeClock()
        gate = rs.YahooGate(min_interval=0, clock=clock.monotonic,
                            sleep=clock.sleep)
        gate.acquire()
        gate.report_429()
        first_until = gate.cooldown_until
        self.assertGreaterEqual(first_until, 15)
        gate.report_429()
        self.assertGreater(gate.cooldown_until, first_until)
        gate.acquire()  # must wait out the cooldown, not hammer
        self.assertGreaterEqual(clock.now, gate.cooldown_until)
        self.assertEqual(gate.total_429, 2)

    def test_pacing_spaces_request_starts(self):
        clock = FakeClock()
        gate = rs.YahooGate(min_interval=0.5, clock=clock.monotonic,
                            sleep=clock.sleep)
        gate.acquire()
        gate.acquire()
        self.assertGreaterEqual(clock.now, 0.5)


class FetchAllTests(unittest.TestCase):
    def test_second_pass_after_cooldown_recovers_missing(self):
        calls = {}

        def fake_yahoo(ticker, gate=None, attempts=2, start=rs.START,
                       sleep=None):
            calls[ticker] = calls.get(ticker, 0) + 1
            if ticker == "BBB" and calls[ticker] == 1:
                gate.report_429()
                raise RuntimeError("yahoo failed: 429")
            return object()

        sleeps = []
        with mock.patch.object(rs, "fetch_yahoo", fake_yahoo), \
                mock.patch.object(rs, "fetch_stooq") as stooq:
            dfs = rs.fetch_all(["SPY", "AAA", "BBB"], sleep=sleeps.append)
        self.assertEqual(sorted(dfs), ["AAA", "BBB", "SPY"])
        self.assertIn(rs.SECOND_PASS_COOLDOWN, sleeps)
        stooq.assert_not_called()

    def test_stooq_circuit_breaker_and_cap(self):
        def fake_yahoo(ticker, gate=None, attempts=2, start=rs.START,
                       sleep=None):
            raise RuntimeError("yahoo failed: 429")

        with mock.patch.object(rs, "fetch_yahoo", fake_yahoo), \
                mock.patch.object(
                    rs, "fetch_stooq",
                    side_effect=RuntimeError("bot-challenge")) as stooq:
            dfs = rs.fetch_all(["SPY"] + [f"T{i}" for i in range(20)],
                               sleep=lambda s: None)
        self.assertEqual(dfs, {})
        # Circuit breaker: stops after 3 consecutive failures, no storm.
        self.assertEqual(stooq.call_count,
                         rs.STOOQ_MAX_CONSECUTIVE_FAILURES)


if __name__ == "__main__":
    unittest.main()
