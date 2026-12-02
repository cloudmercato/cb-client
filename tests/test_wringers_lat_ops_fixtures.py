# -*- coding: utf-8 -*-
"""Real-capture fixtures for the lat_ops arm64 tolerance fix.

Inputs lifted verbatim from local qemu ubuntu:22.04 containers built
exactly like ``tasks/install_lmbench.yml`` (intel/lmbench master tarball,
loaded from the exact playbook template patch — ``-ltirpc``,
``-I/usr/include/tirpc`` — before ``# now go ahead``) and run with the
playbook's exact redirect shape (``run_lat_ops.yml``:
``lat_ops -P/-W/-N >> $file 2>&1``):

- ``X86_64_CAPTURE`` — the byte-canonical control, linux/amd64 jammy,
  ``-P 1 -W 1 -N 1``: one 4-token row per measured operation
  (``integer bit: 0.14 nanoseconds``), what the strict parser always got.
- ``ARM64_CAPTURE`` — the incident-class build, linux/arm64 jammy (qemu),
  ``-P 1 -W 1 -N 1``: still canonical rows, but arm64 numbers (the lab
  cannot reproduce the m9g merged-capture noise that killed run 800 —
  same lab outcome as the bw_mem exercise t_6a86bdf0; the tolerance is
  therefore class-wide, anchored on nano()'s source-fixed signature).
- ``ARM64_P8_CAPTURE`` — the parallelism extremity, ``-P 8 -W 1 -N 3``,
  proving the parallel-children path does not grow the per-line shape.

The run-800 incident (taskresults 2261466-2261467, arm64 m9g.2xlarge,
project 256) crashed on the first non-4-token line of its merged capture
but the VMs were terminated+archived, so the contract is class-wide:
every non-conforming line yields a documented skipped line note and the
play keeps alive, whatever the arm64 side emitted.
"""
import io
import unittest

try:
    from unittest import mock
except ImportError:  # pragma: no cover - python 2 fallback
    import mock

from cb_client.wringers import LatOpsWringer

X86_64_CAPTURE = """integer bit: 0.14 nanoseconds
integer add: 0.00 nanoseconds
integer mul: 0.65 nanoseconds
integer div: 2.09 nanoseconds
integer mod: 2.30 nanoseconds
int64 bit: 0.14 nanoseconds
int64 add: 0.00 nanoseconds
int64 mul: 0.64 nanoseconds
int64 div: 2.41 nanoseconds
int64 mod: 2.17 nanoseconds
float add: 0.63 nanoseconds
float mul: 0.63 nanoseconds
float div: 2.32 nanoseconds
double add: 0.63 nanoseconds
double mul: 0.64 nanoseconds
double div: 2.76 nanoseconds
float bogomflops: 0.63 nanoseconds
double bogomflops: 1.00 nanoseconds
"""

ARM64_CAPTURE = """integer bit: 0.14 nanoseconds
integer add: 0.01 nanoseconds
integer mul: 0.65 nanoseconds
integer div: 2.50 nanoseconds
integer mod: 3.24 nanoseconds
int64 bit: 0.14 nanoseconds
int64 add: 0.01 nanoseconds
int64 mul: 0.64 nanoseconds
int64 div: 2.63 nanoseconds
int64 mod: 2.99 nanoseconds
float add: 3.07 nanoseconds
float mul: 5.61 nanoseconds
float div: 3.86 nanoseconds
double add: 4.57 nanoseconds
double mul: 7.72 nanoseconds
double div: 6.52 nanoseconds
float bogomflops: 8.95 nanoseconds
double bogomflops: 15.27 nanoseconds
"""

ARM64_P8_CAPTURE = """integer bit: 0.14 nanoseconds
integer add: 0.01 nanoseconds
integer mul: 0.63 nanoseconds
integer div: 2.50 nanoseconds
integer mod: 3.22 nanoseconds
int64 bit: 0.14 nanoseconds
int64 add: 0.00 nanoseconds
int64 mul: 0.62 nanoseconds
int64 div: 2.63 nanoseconds
int64 mod: 2.94 nanoseconds
float add: 3.06 nanoseconds
float mul: 5.62 nanoseconds
float div: 3.84 nanoseconds
double add: 4.59 nanoseconds
double mul: 7.66 nanoseconds
double div: 6.74 nanoseconds
float bogomflops: 17.06 nanoseconds
double bogomflops: 28.52 nanoseconds
"""


def _wringer(parallelism=8, warmup=1, repetitions=1):
    wringer = LatOpsWringer(
        warmup=warmup, repetitions=repetitions, parallelism=parallelism,
        input_=io.StringIO(''),
    )
    wringer.client = mock.Mock()
    wringer.client.post_result.return_value = mock.Mock(status_code=200)
    return wringer


def _rows(wr, stdout):
    wr.input_ = io.StringIO(stdout)
    wr.run()  # must not raise, ever
    return list(wr.client.post_result.call_args_list)


def _dol(capture):
    """Parse the canonical triples straight from a pinned capture."""
    out = []
    for line in capture.strip().splitlines():
        dtype, label, latency, _unit = line.split()
        out.append((dtype, label[:-1], latency))
    return out


class RealCanonicalCapturesTest(unittest.TestCase):
    """Real x86_64 and arm64 captures post identically, line for line."""

    def _check(self, wr, capture):
        calls = _rows(wr, capture)
        self.assertEqual(len(_dol(capture)), len(calls))
        for (dtype, operation, latency), call in zip(_dol(capture), calls):
            row = call[1]['data']
            self.assertEqual(dtype, row['dtype'])
            self.assertEqual(operation, row['operation'])
            self.assertEqual(latency, row['latency'])
            self.assertEqual('lat_ops', call[1]['bench_name'])
        rows = [call[1]['data'] for call in calls]
        return rows

    def test_x86_64_capture(self):
        self._check(_wringer(), X86_64_CAPTURE)

    def test_arm64_capture(self):
        rows = self._check(_wringer(), ARM64_CAPTURE)
        # arm64-specific number sanity: the float ops of the incident
        # build are far slower than x86 in the lab capture.
        self.assertEqual('3.07', rows[10]['latency'])   # float add
        self.assertEqual('15.27', rows[17]['latency'])  # double bogomflops

    def test_arm64_p8_capture(self):
        self._check(_wringer(), ARM64_P8_CAPTURE)


if __name__ == '__main__':
    unittest.main()
