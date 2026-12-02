# -*- coding: utf-8 -*-
"""Targeted wringer tests for the lat_ops arm64 tolerance fix.

Contract (card t_23b94891, mirroring the sanitize philosophy of the
bw_mem tolerance fix, 07c45f2):

- x86_64 legacy behaviour is behaviourally preserved: exactly-4-token
  ``nano()`` rows (<dtype> <label>: <latency> nanoseconds) produce exactly
  the rows the strict parser posted before, byte for byte — including its
  un-validated ``operation[:-1]`` strip.
- arm64 variants never crash the play again: prefix tokens, trailing
  extras, banners / WARNING / usage lines, rusage-style columns and empty
  lines are captured as a documented ``lat_ops: cannot parse`` note
  instead of raising ``ValueError: too many values to unpack (expected 4)``
  (taskresults 2261466-2261467, run 800, m9g.2xlarge arm64, 2026-12-02
  17:43:10Z).

Empirical check (local qemu containers, $0, no CB fleet): intel/lmbench
master (+ tirpc, built exactly like ``tasks/install_lmbench.yml``) run in
amd64 and arm64 ubuntu:22.04 containers with the playbook's redirect shape
(``run_lat_ops.yml`` ``>> $file 2>&1``) produced canonical 4-token rows
only — the same lab outcome as the bw_mem incident (t_6a86bdf0): the
non-canonical line content that killed the fleet run (m9g's merged
stdout/stderr capture) is not reproducible in the lab, so the tolerance
is class-wide and anchored on nano()'s source-fixed
``... <label: <number> nanoseconds`` signature (lib_timing.c). Real both
architectures' captures are pinned verbatim in
``tests/test_wringers_lat_ops_fixtures.py``.
"""
import io
import unittest

try:
    from unittest import mock
except ImportError:  # pragma: no cover - python 2 fallback
    import mock

from cb_client.wringers import LatOpsWringer

def _wringer(parallelism=8, warmup=1, repetitions=1):
    """Build a LatOpsWringer with a stubbed REST client."""
    wringer = LatOpsWringer(
        warmup=warmup, repetitions=repetitions, parallelism=parallelism,
        input_=io.StringIO(''),
    )
    wringer.client = mock.Mock()
    wringer.client.post_result.return_value = mock.Mock(status_code=200)
    return wringer


def _posts(wringer, stdout):
    """Feed stdout to the wringer and return the kwargs it posted."""
    wringer.input_ = io.StringIO(stdout)
    wringer.run()
    return list(wringer.client.post_result.call_args_list)


def _rows(wringer, stdout):
    """Feed stdout to the wringer and return the rows it posted."""
    return [call[1]['data'] if call[1] else None for call in _posts(wringer, stdout)]


def _triples(rows):
    """Project rows onto the historic triple, for byte-parity asserts."""
    return [{'dtype': r['dtype'], 'operation': r['operation'],
             'latency': r['latency']} for r in rows]


class LatOpsX86ParityTestCase(unittest.TestCase):
    """x86_64 output keeps posting the exact rows the play produced."""

    def test_canonical_capture_posted_identically(self):
        stdout = (
            'integer bit: 0.14 nanoseconds\n'
            'integer add: 0.00 nanoseconds\n'
            'int64 bit: 0.14 nanoseconds\n'
            'float bogomflops: 0.63 nanoseconds\n'
        )
        rows = _rows(_wringer(), stdout)
        self.assertEqual(
            [
                {'dtype': 'integer', 'operation': 'bit', 'latency': '0.14'},
                {'dtype': 'integer', 'operation': 'add', 'latency': '0.00'},
                {'dtype': 'int64', 'operation': 'bit', 'latency': '0.14'},
                {'dtype': 'float', 'operation': 'bogomflops', 'latency': '0.63'},
            ],
            _triples(rows))

    def test_row_context_fields(self):
        rows = _rows(_wringer(parallelism=4, warmup=2, repetitions=3),
                     'integer bit: 0.14 nanoseconds\n')
        self.assertEqual(1, len(rows))
        row = rows[0]
        self.assertEqual(4, row['parallelism'])
        self.assertEqual(2, row['warmup'])
        self.assertEqual(3, row['repetitions'])

    def test_zero_latency_row_keeps_string_latency(self):
        # x86 capture: `integer add: 0.00 nanoseconds` posts the string
        # latency unchanged — always what the strict parser sent.
        rows = _rows(_wringer(), 'integer add: 0.00 nanoseconds\n')
        self.assertEqual(
            [{'dtype': 'integer', 'operation': 'add', 'latency': '0.00'}],
            _triples(rows))

    def test_four_token_rows_keep_historic_unvalidated_semantics(self):
        # The strict parser stripped the LAST character of token 2 and
        # posted whatever remained: a 4-token line without the nano()
        # signature was history's behaviour, not a contract — preserved
        # here (byte-parity means no NEW validation on the historic path).
        rows = _rows(_wringer(), '1 2 3 4\n')
        self.assertEqual(
            {'dtype': '1', 'operation': '', 'latency': '3'}, _triples(rows)[0])

    def test_server_error_is_swallowed_like_before(self):
        # Legacy wringer recorded the ServerError but did not raise out of
        # run(): the play kept alive. Tolerance preserves that.
        wr = _wringer()
        wr.client.post_result.return_value.status_code = 500
        wr.client.post_result.return_value.content = 'boom'
        wr.input_ = io.StringIO('integer bit: 0.14 nanoseconds\n')
        wr.run()  # must not raise


class LatOpsArm64ToleranceTestCase(unittest.TestCase):
    """Every arm64 non-canonical line class ends as a note, never a crash."""

    def test_prefix_pollution_row_posts_the_triple(self):
        # The proven incident class (run 800): the merged capture carried
        # the nano signature behind leading tokens. The anchor wins.
        rows = _rows(_wringer(),
                     'WARNING integer bit: 2.34 nanoseconds\n')
        self.assertEqual(
            [{'dtype': 'integer', 'operation': 'bit', 'latency': '2.34'}],
            [{'dtype': r['dtype'], 'operation': r['operation'],
              'latency': r['latency']} for r in rows])

    def test_trailing_extras_row_posts_the_triple(self):
        rows = _rows(_wringer(),
                     'integer bit: 2.34 nanoseconds (0.10%)\n')
        self.assertEqual(
            [{'dtype': 'integer', 'operation': 'bit', 'latency': '2.34'}],
            [{'dtype': r['dtype'], 'operation': r['operation'],
              'latency': r['latency']} for r in rows])

    def test_inf_nan_anchor_never_posts(self):
        # Non-finite values are never a real measurement: the anchored
        # (>4-token) path rejects them as a note.
        rows = _rows(_wringer(), 'float add: inf nanoseconds extra\n')
        self.assertEqual([], rows)

    def test_child_shaped_line_never_posts(self):
        # bw_mem precedent: child summary lines are not ultra-crash rows.
        rows = _rows(_wringer(),
                     'child 7: 1416.63 3265.20 3265.20 '
                     'time_per_iter_stddev=0.00%\n')
        self.assertEqual([], rows)

    def test_rusage_shaped_line_never_posts(self):
        rows = _rows(_wringer(),
                     'real=1.23 sys=0.45 user=0.12 idle=0.01 stall=2% '
                     'rd=0 wr=0 min=0 maj=0 ctx=0\n')
        self.assertEqual([], rows)

    def test_banners_and_short_lines_never_post(self):
        rows = _rows(_wringer(),
                     'lat_ops [-W <warmup>] [-N <repetitions>] '
                     '[-P <parallel>] \n'
                     'usage: lat_ops\n'
                     'WARNING\n'
                     '1\n'
                     '2 3\n'
                     '\n')
        self.assertEqual([], rows)

    def test_mixed_capture_keeps_rows_and_never_raises(self):
        # Incident regression (taskresults 2261466/2261467 stand-in): a
        # merged arm64 capture of any shape completes with rc 0, zero
        # ValueError, and rows only for the recognisable triples.
        stdout = (
            'integer bit: 0.14 nanoseconds\n'
            'lat_ops [-W <warmup>] [-N <repetitions>] [-P <parallel>] \n'
            'WARNING integer add: 0.01 nanoseconds\n'
            'child 7: 1416.63 3265.20 3265.20 time_per_iter_stddev=0.00%\n'
            'real=1.23 sys=0.45 user=0.12 idle=0.01 stall=2% rd=0 wr=0\n'
            'int64 bit: 0.14 nanoseconds (0.10%)\n'
            '1\n'
            ''
        )
        rows = _rows(_wringer(), stdout)
        self.assertEqual(
            [
                {'dtype': 'integer', 'operation': 'bit', 'latency': '0.14'},
                {'dtype': 'integer', 'operation': 'add', 'latency': '0.01'},
                {'dtype': 'int64', 'operation': 'bit', 'latency': '0.14'},
            ],
            [
                {'dtype': r['dtype'], 'operation': r['operation'],
                 'latency': r['latency']} for r in rows])

    def test_empty_input_posts_nothing(self):
        rows = _rows(_wringer(), '')
        self.assertEqual([], rows)


if __name__ == '__main__':
    unittest.main()
