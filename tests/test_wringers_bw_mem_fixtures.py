# -*- coding: utf-8 -*-
"""Real-capture fixtures for the bw_mem arm64 tolerance fix.

Inputs lifted verbatim from a local aarch64 capture of intel/lmbench master
(+ tirpc, built exactly like ``tasks/install_lmbench.yml``) run in a qemu
arm64 container with the playbook's redirect shape (``>> file 2>&1``,
``run_bw_mem.yml``):

- ``bwmem_arm64_nov_x2.txt`` — canonical, no ``-v``: one two-token line per
  invocation (``1416.63 20210.52``), which is what the strict parser always
  expected and still what most legs produce.
- ``bwmem_arm64_verbose_x3.txt`` — with ``-v`` (the only source-level way
  ``adjusted_bandwidth`` emits more than two tokens, ``src/bw_mem.c:478-484``):
  each aggregate line grows two trailing tokens
  (``1416.63 26019.04 21663.57 time_per_iter_stddev=34.89%``), plus eight
  ``child N:`` summary lines per invocation (``src/bw_mem.c:500``).

The run-791 incident (taskresults 2261231-2261240, arm64 m9g.2xlarge, project
CB 256) crashed on a single ``ValueError: too many values to unpack
(expected 2)`` but the VM's merged capture did not survive (VMs
terminated+archived); the contract is therefore class-wide: every
non-canonical line yields a documented skipped-line note and the play keeps
alive, whatever the arm64 side emitted.
"""
import io
import unittest

try:
    from unittest import mock
except ImportError:  # pragma: no cover - python 2 fallback
    import mock

from cb_client.wringers import BwMemWringer

# Verbatim from the -v capture (3 aggregates x 8 child lines).
VERBOSE_CAPTURE = """1416.63 26019.04 21663.57 time_per_iter_stddev=34.89%
child 0: 1416.63 3265.20 3265.20 time_per_iter_stddev=0.00%
child 1: 1416.63 3261.87 3261.87 time_per_iter_stddev=0.00%
child 2: 1416.63 3580.99 3580.99 time_per_iter_stddev=0.00%
child 3: 1416.63 3768.12 3768.12 time_per_iter_stddev=0.00%
child 4: 1416.63 3012.77 3012.77 time_per_iter_stddev=0.00%
child 5: 1416.63 2016.02 2016.02 time_per_iter_stddev=0.00%
child 6: 1416.63 3242.95 3242.95 time_per_iter_stddev=0.00%
child 7: 1416.63 1514.03 1514.03 time_per_iter_stddev=0.00%
1416.63 24642.53 21592.20 time_per_iter_stddev=30.68%
1416.63 19645.36 19800.90 time_per_iter_stddev=5.74%
"""

NOCAPTURE_CONTROL = "1416.63 20210.52\n1416.63 19929.63\n"


def _wringer():
    wringer = BwMemWringer(
        parallelism=8, warmup=1, repetitions=1, operation='fwr',
        input_=io.StringIO(''),
    )
    wringer.client = mock.Mock()
    wringer.client.post_result.return_value = mock.Mock(status_code=200)
    return wringer


def _rows(wr):
    return [call[1] for call in wr.client.post_result.call_args_list]


class RealVerboseCaptureTest(unittest.TestCase):
    """The -v aggregate line keeps its pair; child lines are notes-only."""

    def test_capture_never_raises_and_posts_the_pairs(self):
        wr = _wringer()
        wr.input_ = io.StringIO(VERBOSE_CAPTURE)
        wr.run()  # must not raise ValueError, SystemExit, anything
        rows = _rows(wr)
        self.assertEqual([r['data']['size'] for r in rows], [1416, 1416, 1416])
        self.assertEqual(
            [r['data']['latency'] for r in rows],
            [26019.04, 24642.53, 19645.36])
        for row in rows:
            self.assertEqual(row['bench_name'], 'bw_mem')
            self.assertEqual(row['data']['parallelism'], 8)
            self.assertEqual(row['data']['operation'], 'fwr')


class RealCanonicalCaptureTest(unittest.TestCase):
    """The no-``-v`` capture is byte-canonical: the historic x86_64 shape."""

    def test_control_posts_two_rows_identically(self):
        wr = _wringer()
        wr.input_ = io.StringIO(NOCAPTURE_CONTROL)
        wr.run()
        rows = _rows(wr)
        self.assertEqual(
            [(r['data']['size'], r['data']['latency']) for r in rows],
            [(1416, 20210.52), (1416, 19929.63)])


if __name__ == '__main__':
    unittest.main()
