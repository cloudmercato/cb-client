# -*- coding: utf-8 -*-
"""Targeted wringer tests for the bw_mem arm64 tolerance fix.

Contract (card t_6a86bdf0, mirroring the sanitize philosophy 713e1ee1):

- x86_64 legacy behaviour is behaviourally preserved: well-formed
  ``size lat`` lines produce exactly the same rows the strict parser
  posted before.
- arm64 variants never crash the play again: extra tokens, a bench
  label in front of the pair, banners / WARNING / usage lines and
  empty lines are captured as a documented note instead of raising
  ``ValueError: too many values to unpack (expected 2)``
  (taskresults 2261231-2261240, run 791, 2026-12-02 13:47:59Z).

Empirical check (local qemu arm64 container, $0, no CB fleet): intel
lmbench master + tirpc built exactly like `tasks/install_lmbench.yml` and
run with the exact playbook command produced canonical two-token lines
(`1416.63 9497.64`) — the non-conforming extra lines of the incident run
came from that VM's merged stdout/stderr capture (`2>&1`), not from the
bench's own success path; the tolerance therefore covers every
authoritative shape rather than betting on one reconstruction.
"""
import io
import unittest

try:
    from unittest import mock
except ImportError:  # pragma: no cover - python 2 fallback
    import mock

from cb_client.wringers import BwMemWringer

def _wringer(operation='fwr'):
    """Build a BwMemWringer with a stubbed REST client."""
    wringer = BwMemWringer(
        parallelism=8, warmup=1, repetitions=1, operation=operation,
        input_=io.StringIO(''),
    )
    wringer.client = mock.Mock()
    wringer.client.post_result.return_value = mock.Mock(status_code=200)
    return wringer


def _post_rows(wringer, stdout):
    """Feed stdout to the wringer and return the rows it posted."""
    wringer.input_ = io.StringIO(stdout)
    wringer.run()
    rows = []
    for call in wringer.client.post_result.call_args_list:
        # post_result is always called with keyword arguments.
        rows.append(call[1]['data'])
    return rows


class BwMemX86ParityTestCase(unittest.TestCase):
    """x86_64 output keeps posting the exact rows the play produced."""

    def test_canonical_two_token_lines(self):
        stdout = '1351.00 1743.38\n1351.00 1755.11\n1351.00 1738.02\n'
        rows = _post_rows(_wringer(), stdout)
        self.assertEqual(
            [
                {'size': 1351, 'latency': 1743.38},
                {'size': 1351, 'latency': 1755.11},
                {'size': 1351, 'latency': 1738.02},
            ],
            [{'size': r['size'], 'latency': r['latency']} for r in rows])

    def test_row_context_fields(self):
        rows = _post_rows(_wringer(operation='frd'), '1351.00 1743.38\n')
        self.assertEqual(1, len(rows))
        row = rows[0]
        self.assertEqual(8, row['parallelism'])
        self.assertEqual(1, row['warmup'])
        self.assertEqual(1, row['repetitions'])
        self.assertEqual('frd', row['operation'])

    def test_server_error_is_swallowed_like_before(self):
        # Legacy wringer recorded the ServerError but did not raise out of
        # run(): keep that contract so x86 plays behave the same way.
        wringer = _wringer()
        wringer.client.post_result.return_value = mock.Mock(
            status_code=400, content='bad request')
        wringer.input_ = io.StringIO('1351.00 1743.38\n')
        try:
            wringer.run()
        except Exception as err:  # pragma: no cover - regression guard
            self.fail('run() raised %r on a server error' % err)

    def test_no_row_on_empty_input(self):
        rows = _post_rows(_wringer(), '')
        self.assertEqual([], rows)


class BwMemArmToleranceTestCase(unittest.TestCase):
    """arm64 shapes parse when possible and never crash."""

    def test_label_first_variant_is_parsed(self):
        stdout = 'bw_mem_fwr 1351.00 1743.38\n'
        rows = _post_rows(_wringer(operation='fwr'), stdout)
        self.assertEqual(1, len(rows))
        self.assertEqual(1351, rows[0]['size'])
        self.assertEqual(1743.38, rows[0]['latency'])

    def test_extra_tokens_are_ignored(self):
        # Trailing extras after the pair: the first numeric pair wins.
        stdout = '1351.00 1743.38 1743.41 time_per_iter_stddev=0.02%\n'
        rows = _post_rows(_wringer(), stdout)
        self.assertEqual(1, len(rows))
        self.assertEqual(1351, rows[0]['size'])
        self.assertEqual(1743.38, rows[0]['latency'])

    def test_incident_shapes_never_raise(self):
        # taskresults 2261231-2261240: any non-two-token line raised
        # ValueError in the strict parser and failed the play.
        stdout = (
            '\n'
            'Usage: bw_mem [-P <parallelism>] [-W <warmup>] [-N <repetitions>]'
            ' [-v] <size> what [conflict]\n'
            'bw_mem_fwr 1351.00 1743.38\n'
            '1351.00 1743.61\n'
            'WARNING: something odd happened\n'
            'child 0: 1743.99\n'
            '1351.00\n'
            'bw_mem_fwr 1351.00\n'
            '1351.00 1745.00 1745.01 time_per_iter_stddev=0.01%\n'
        )
        rows = _post_rows(_wringer(), stdout)
        posted = [(r['size'], r['latency']) for r in rows]
        self.assertIn((1351, 1743.38), posted)
        self.assertIn((1351, 1743.61), posted)
        self.assertIn((1351, 1745.00), posted)
        self.assertEqual(3, len(posted))

    def test_non_finite_tokens_rejected_without_raise(self):
        # inf/nan would raise int(float(...)): the tolerant parser drops
        # them with the note instead.
        rows = _post_rows(_wringer(), '1351.00 inf\n1351.01 nan\n')
        self.assertEqual([], rows)


if __name__ == '__main__':
    unittest.main()
