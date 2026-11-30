CloudBeast Client
=================

This module helps to interact with CloudBeast server from command-mine. For
example, upload benchmark data to master:

::

    mybench-cmd | cb_client bench_name

Configuration comes from `/etc/cb_client.json`, `~/.cb_client.json` or
`./.cb_client.json` (first match), or from `CB_CLIENT_*` environment
variables (`CB_CLIENT_MASTER_URL`, `CB_CLIENT_TOKEN`, ...). The base flags
(`-u`, `-t`, ...) go before the bench name.

MaxxBench results ingestion
---------------------------

MaxxBench (https://github.com/unlap-labs/maxxbench) is an agentic-code
benchmark: a Pier runner executes the agent inside the task container and a
verifier grades the produced patch per test. The results of a run land under
a `jobs/` tree (one directory per job, one per trial inside it) and the task
definitions live in the bench checkout `tasks/` tree. The `maxxbench`
subcommand pushes such a tree into the four CloudBeast collections mirroring
the Pier documents (see `cb_client/maxxbench.py` for the document to
collection mapping) — storage model PR cloudbeast #266:

::

    cb_client -u https://cloudbeast/rest/ -t $MANAGER_TOKEN \
        -b maxxbench \
        --jobs-dir /path/to/jobs \
        --tasks-dir /path/to/bench/tasks \
        --read-token $CB_CLIENT_READ_TOKEN

Notes:

- **Upserts.** Every collection is keyed by its natural key (run
  `run_uuid`; trial `(run, trial_name)`; per-test verdict
  `(trial, name, kind)`; task `task_id`) and re-pushing an identical tree
  updates the rows instead of duplicating them.
- **Auth split.** The Manager token (`-t` / `CB_CLIENT_TOKEN`) is the
  ingestion route (POST); an optional read token
  (`--read-token` / `CB_CLIENT_READ_TOKEN`, a staff or
  `display_maxxbench` account) unlocks the GET-lookup and the read
  side. The `display_maxxbench` service account is the read-only
  persona: once the server exemption is live (cloudbeast master, 2026-11-30),
  its token GETs the four `maxxbench*` collections instead of a 404 —
  GET-lookup during upsert and every dashboard query work with it. The
  PATCH half of the upsert is not exempted on the server and stays a
  staff-call write: hand the ingester a *staff* read token when you want
  re-pushes to update rows in place, or ingest without `--read-token`
  (create-or-skip) and let the `display_maxxbench` token be your reader.
  Without any read token the upsert degrades to create-or-skip: the
  server refuses a duplicated natural key, nothing is duplicated, and
  the parent-row detail is left as-is.
- **Verdict source.** The per-test verdict rows are parsed from the trial
  verifier `ctrf.json` (names carry the `[f2p] ` / `[p2p] ` cohort markers),
  enriched with the per-cohort reports when present.
- **Curation columns.** `test_date` / `is_valid` are server-side
  curation columns of the run collection — the client never writes them.

Querying the collections back (useful for round-trip checks and dashboards):

::

    cb_client -u https://cloudbeast/rest/ --read-token $CB_CLIENT_READ_TOKEN \
        -b maxxbench_read --collection run --run-uuid <uuid>
    cb_client ... -b maxxbench_read --collection test --trial <trial id> \
        --kind f2p --verdict failed

The queried rows print as JSON.
