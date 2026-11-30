"""CloudBeast client hooks for the MaxxBench suite (results ingestion).

MaxxBench (https://github.com/unlap-labs/maxxbench) is an agentic-code
benchmark: a Pier runner executes the LLM agent inside the task container,
a separate verifier grades the produced patch per test, and every artifact
lands under a ``jobs/`` tree.  The CloudBeast storage model (PR #266,
kanban t_36f75f21) mirrors those documents one-to-one in four ``/rest/``
collections:

====================================  ==============================
Pier document                         CloudBeast collection
``jobs/<label>/result.json``          ``/rest/maxxbench/`` (run)
``jobs/<label>/<trial>/result.json``  ``/rest/maxxbench_trial/``
``<trial>/verifier/ctrf.json`` (+ ``reward.json``)  ``/rest/maxxbench_test/``
``tasks/<task>/task.toml`` (bench checkout)  ``/rest/maxxbench_task/``
====================================  ==============================

This module supplies:

* document -> row parsers mirroring the Pier documents field by field
  (the ``raw`` column keeps the verbatim document; the denormalized
  columns are extracted the way CloudBeast expects them server-side);
* :class:`MaxxBenchIngestor` — pushes the rows of one job with
  **idempotent upserts**: every collection is keyed by its natural key
  (``run_uuid``, ``(run, trial_name)`` for trials, ``(trial, name, kind)``
  for per-test verdicts, ``task_id`` for the catalog), so re-pushing an
  identical job updates or skips rows instead of duplicating them;
* :class:`MaxxBenchReader` — queries the four collections back
  (round-trip proofs, playbook integration, dashboards);
* :class:`MaxxBenchWringer` — the ``cb-client maxxbench`` CLI entry,
  registered next to the other bench wringers.

Authentication, following the result-family contract server-side:

* the **Manager-Token** (the ``cb_client.client.Client`` credential) is the
  anonymous ingestion route: it may only POST.  In that mode idempotence
  is create-or-skip — the server refuses a duplicated natural key, the
  re-push then duplicates nothing;
* an optional **DRF token** (``CB_CLIENT_READ_TOKEN`` env var or the
  ``--read-token`` flag) unlocks the read side: GET lookups, i.e. a true
  upsert when the token is a *staff* one (GET lookup then PATCH). A
  ``display_maxxbench`` service-account token acts read-only: its GETs
  reach the server's exempted collections and PATCH calls still answer
  at the server's staff gate — use it to look up and to query, not to
  drive the PATCH upsert.

Tokens come from the environment/config only (never hard-coded, never
logged); collections and status codes are what the module logs.
"""
import json
import logging
import os
from datetime import datetime

try:
    from urllib.parse import urljoin
except ImportError:
    from urlparse import urljoin

import requests

try:
    import tomllib
except ImportError:
    tomllib = None

from . import exceptions
from .settings import get_config

logger = logging.getLogger('cb_client')

MAXXBENCH_COLLECTIONS = {
    'run': 'maxxbench',
    'trial': 'maxxbench_trial',
    'test': 'maxxbench_test',
    'task': 'maxxbench_task',
}

# Pagination cap when walking a filtered listing (never fetch more than
# this without stopping; guards against a server that always returns a
# `next` link).
MAX_PAGINATED_ROWS = 50000

F2P_PREFIX = '[f2p] '
P2P_PREFIX = '[p2p] '
# Verifier CTRF statuses map onto the two allowed verdicts; anything else
# (skipped/pending/other) is warned about and skipped.
CTRF_VERDICTS = {'passed': 'passed', 'failed': 'failed'}

TIMING_BLOCKS = ('environment_setup', 'agent_setup', 'agent_execution',
                 'verifier')


def _load_json(path_or_stream):
    """Read a JSON document from a path or stream, raising ParseError."""
    try:
        if hasattr(path_or_stream, 'read'):
            return json.load(path_or_stream)
        with open(path_or_stream) as fd:
            return json.load(fd)
    except ValueError as e:
        raise exceptions.ParseError('Input is not valid JSON: %s' % e)


def _url(master_url, collection):
    """Full REST url of a maxxbench collection (master_url ends with /rest/)."""
    return urljoin(master_url, MAXXBENCH_COLLECTIONS[collection]) + '/'


def _patch_model_patch(trial_dir):
    """Agent patch text the verifier collected (<trial>/artifacts/model.patch)."""
    patch = os.path.join(trial_dir, 'artifacts', 'model.patch')
    if os.path.isfile(patch):
        with open(patch, 'r', errors='replace') as fd:
            return fd.read()
    return ''


def load_ctrf_reports(verifier_dir):
    """Verifier reports of one trial: merged doc + per-cohort detail docs.

    Returns ``(ctrf, detail_docs)``: ``ctrf`` is the merged, cohort-tagged
    report (``ctrf.json``), ``detail_docs`` the raw per-cohort CTRF
    reports (``base-ctrf.json``/``new-ctrf.json``) that carry per-test
    extra facts (duration, message, trace...) to enrich the verdict rows.
    """
    ctrf_path = os.path.join(verifier_dir, 'ctrf.json')
    ctrf = _load_json(ctrf_path) if os.path.isfile(ctrf_path) else {}
    report_dir = os.path.join(verifier_dir, 'reports')
    detail_docs = []
    if os.path.isdir(report_dir):
        for name in ('base-ctrf.json', 'new-ctrf.json'):
            path = os.path.join(report_dir, name)
            if os.path.isfile(path):
                detail_docs.append(_load_json(path))
    return ctrf, detail_docs


def primary_eval_group(stats):
    """Primary eval group of a JobResult ``stats`` block, or ``None``.

    MaxxBench runs feed a single agent/model pair (the probe's grain);
    the primary group is then the document's only ``evals`` entry.  When
    a run contains several groups the callers keep the primary columns
    empty and rely on the verbatim ``evals``/``raw`` blocks.
    """
    evals = (stats or {}).get('evals') or {}
    if len(evals) != 1:
        return None
    group = next(iter(evals.values()))
    return group if isinstance(group, dict) else None


def parse_job_result(doc, label=None):
    """Pier ``JobResult`` document -> the Run row (``/rest/maxxbench/``).

    ``label`` is the human-readable jobs/ directory name when the caller
    knows it.  The server-side curation columns (``test_date``,
    ``is_valid``) are read-only on this collection: they are never sent.
    """
    stats = doc.get('stats') or {}
    group = primary_eval_group(stats)
    if group:
        pass_at_k = group.get('pass_at_k')
        pass_at_1 = (pass_at_k or {}).get('1')
    else:
        pass_at_k, pass_at_1 = None, None
    data = {
        'run_uuid': doc.get('id'),
        'label': label,
        'started_at': doc.get('started_at'),
        'finished_at': doc.get('finished_at'),
        'updated_at': doc.get('updated_at'),
        'n_total_trials': doc.get('n_total_trials'),
        'n_completed_trials': stats.get('n_completed_trials'),
        'n_errored_trials': stats.get('n_errored_trials'),
        'n_running_trials': stats.get('n_running_trials'),
        'n_pending_trials': stats.get('n_pending_trials'),
        'n_cancelled_trials': stats.get('n_cancelled_trials'),
        'n_retries': stats.get('n_retries'),
        'n_input_tokens': stats.get('n_input_tokens'),
        'n_cache_tokens': stats.get('n_cache_tokens'),
        'n_output_tokens': stats.get('n_output_tokens'),
        'n_api_calls': None,  # provider-side counter, absent from Pier docs
        'cost_usd': stats.get('cost_usd'),
        'pass_at_1': pass_at_1,
        'pass_at_k': pass_at_k,
        'evals': stats.get('evals'),
        'raw': doc,
    }
    if not data['run_uuid']:
        raise exceptions.ParseError('JobResult document has no id (run_uuid)')
    return data


def parse_trial_result(doc, run_pk=None, task_pk=None, model_patch=None):
    """Pier ``TrialResult`` document -> the Trial row (``/rest/maxxbench_trial/``).

    ``run_pk`` is the id of the pushed MaxxBenchRun row (the trial
    collection is a child of the run), ``task_pk`` the registered
    MaxxBenchTask id when one was pushed.  ``model_patch`` is the agent
    patch text read by the caller from ``artifacts/model.patch``; the
    column is a not-null text field, so an absent patch is an empty
    string.
    """
    agent_info = doc.get('agent_info') or {}
    model_info = agent_info.get('model_info') or {}
    agent_result = doc.get('agent_result') or {}
    rewards = (doc.get('verifier_result') or {}).get('rewards')
    timings = {key: doc[key] for key in TIMING_BLOCKS if doc.get(key)} or None
    data = {
        'run': run_pk,
        'task': task_pk,
        'trial_uuid': doc.get('id'),
        'task_name': doc.get('task_name'),
        'trial_name': doc.get('trial_name'),
        'trial_uri': doc.get('trial_uri'),
        'source': doc.get('source'),
        'task_checksum': doc.get('task_checksum'),
        'agent_name': agent_info.get('name'),
        'agent_version': agent_info.get('version'),
        'model_name': model_info.get('name'),
        'model_provider': model_info.get('provider'),
        'started_at': doc.get('started_at'),
        'finished_at': doc.get('finished_at'),
        'timings': timings,
        'n_agent_steps': (doc.get('n_agent_steps')
                          if doc.get('n_agent_steps') is not None
                          else agent_result.get('n_agent_steps')),
        'n_input_tokens': agent_result.get('n_input_tokens'),
        'n_cache_tokens': agent_result.get('n_cache_tokens'),
        'n_output_tokens': agent_result.get('n_output_tokens'),
        'cost_usd': agent_result.get('cost_usd'),
        'peak_context_tokens': agent_result.get('peak_context_tokens'),
        'summarization_count': agent_result.get('summarization_count'),
        'agent_metadata': agent_result.get('metadata'),
        'exception': doc.get('exception_info'),
        'rewards': rewards,
        'reward': (rewards or {}).get('reward'),
        'model_patch': model_patch or '',
        'config': doc.get('config'),
        'raw': doc,
    }
    if not data['trial_uuid']:
        raise exceptions.ParseError('TrialResult document has no id '
                                    '(trial_uuid)')
    if not data['trial_name'] or not data['task_name']:
        raise exceptions.ParseError(
            'TrialResult document has no task_name/trial_name')
    return data


def parse_ctrf(doc, detail_docs=None):
    """Verifier CTRF -> the per-test verdict rows (``/rest/maxxbench_test/``).

    The verifier tags test names with the ``[f2p] `` / ``[p2p] `` cohort
    markers; status maps onto the verdict.  ``detail_docs`` are the
    per-cohort reports of the same trial (``base-ctrf.json``,
    ``new-ctrf.json``) used to enrich each row with the verbatim
    per-test extra facts (duration, message, trace...) when the merged
    report drops them.  Names without a cohort marker raise: the caller
    would push rows the outcome columns cannot classify.
    """
    rows, enriched = [], {}
    for other in (detail_docs or []):
        for test in ((other.get('results') or {}).get('tests') or []):
            extra = {key: value for key, value in test.items()
                     if key not in ('name', 'status')}
            if extra:
                enriched.setdefault(test.get('name'), extra)
    for test in ((doc.get('results') or {}).get('tests') or []):
        name = test.get('name') or ''
        if name.startswith(F2P_PREFIX):
            kind, name = 'f2p', name[len(F2P_PREFIX):]
        elif name.startswith(P2P_PREFIX):
            kind, name = 'p2p', name[len(P2P_PREFIX):]
        else:
            raise exceptions.ParseError(
                'CTRF test name is not [f2p]/[p2p] tagged: %r' % name)
        status = test.get('status')
        if status not in CTRF_VERDICTS:
            logger.warning('maxxbench: test %r has status %r — skipped',
                           name, status)
            continue
        rows.append({'name': name, 'kind': kind, 'verdict': status,
                     'detail': enriched.get(name)})
    return rows


def parse_task_files(task_dir, task_id=None, task_checksum=None, tests=None):
    """Bench checkout ``tasks/<task-id>/`` -> the Task catalog row.

    Reads ``task.toml`` (tomllib, Python 3.11+) and ``instruction.md``.
    ``task_checksum`` / ``tests`` come from the graded trials of the run
    being pushed (the cohort CTRF names); ``config`` keeps the whole
    task.toml content verbatim.
    """
    if tomllib is None:
        raise exceptions.ParseError(
            'task.toml parsing requires Python >= 3.11 (tomllib)')
    toml_path = os.path.join(task_dir, 'task.toml')
    instruction_path = os.path.join(task_dir, 'instruction.md')
    with open(toml_path, 'rb') as fd:
        task_doc = tomllib.load(fd)
    with open(toml_path) as fd:
        raw_config = fd.read()
    instruction = ''
    if os.path.isfile(instruction_path):
        with open(instruction_path, 'r', errors='replace') as fd:
            instruction = fd.read()
    slug = task_id or (task_doc.get('metadata') or {}).get('task_id')
    if not slug:
        raise exceptions.ParseError(
            'Unable to resolve the task id of %r (no --task-id and no '
            '[metadata] task_id in task.toml)' % task_dir)
    task_block = task_doc.get('task') or {}
    metadata_block = task_doc.get('metadata') or {}
    return {
        'task_id': slug,
        'instruction': instruction,
        'package_name': task_block.get('name'),
        'tests': list(tests or []),
        'source': metadata_block.get('source'),
        'task_checksum': task_checksum,
        'environment': task_doc.get('environment'),
        'metadata': metadata_block,
        'config': raw_config,
    }


class MaxxBenchReader(object):
    """Reads the four maxxbench collections back (GET, DRF-token).

    Listings go through the result-family filtersets; the caller needs a
    staff user or a service account holding ``display_maxxbench``.
    Collection pagination is walked transparently.
    """

    def __init__(self, master_url=None, read_token=None):
        config = get_config()
        self.master_url = master_url or config.get('master_url')
        self.read_token = read_token or config.get('read_token')
        if not self.read_token:
            raise exceptions.ParseError(
                'MaxxBenchReader needs a DRF read token '
                '(CB_CLIENT_READ_TOKEN env var or --read-token)')
        if not self.master_url:
            raise exceptions.ParseError(
                'master_url is required (--master-url or the config/env '
                'CB_MASTER_URL), pointing at the /rest/ root')
        self.session = requests.Session()
        self.session.headers.update(
            {'Authorization': 'Token ' + self.read_token})

    def query(self, collection, params=None):
        """Filtered listing of one collection, all pages walked."""
        url = _url(self.master_url, collection)
        rows = []
        while url:
            response = self.session.get(url, params=params, verify=False)
            if response.status_code != 200:
                raise exceptions.ServerError(str(response.content))
            body = response.json()
            if isinstance(body, list):
                rows.extend(body)
                break
            rows.extend(body.get('results') or [])
            url = body.get('next')
            params = None
            if len(rows) > MAX_PAGINATED_ROWS:
                raise exceptions.ServerError('Listing pagination runaway')
        return rows

    def _params(self, values):
        return {key: value for key, value in values.items() if value is not None}

    def get_run(self, run_uuid=None, label=None, agent_name=None,
                model_name=None, model_provider=None, is_valid=None):
        """Filtered run rows (by run uuid, label, agent/model, validity)."""
        return self.query('run', self._params(locals()))

    def get_trials(self, run=None, trial_name=None, task_name=None,
                   trial_uuid=None, agent_name=None, model_name=None,
                   model_provider=None):
        """Filtered trial rows (by run pk, slugs, uuid, agent/model)."""
        rows = self.query('trial', self._params(locals()))
        # `trial_uuid` is not a server-side filter: client-side refinement.
        if trial_uuid:
            return [row for row in rows
                    if row.get('trial_uuid') == str(trial_uuid)]
        return rows

    def get_test_results(self, trial=None, name=None, kind=None, verdict=None):
        """Filtered per-test verdict rows (by trial pk, name, kind, verdict)."""
        return self.query('test', self._params(locals()))

    def get_task(self, task_id=None, package_name=None, source=None):
        """Filtered task-catalog rows (by task id, package, source)."""
        return self.query('task', self._params(locals()))

    def patch(self, collection, pk, data):
        """PATCH one row; server-side curation columns are stripped."""
        url = _url(self.master_url, collection) + '%s/' % pk
        writable = {
            key: value for key, value in data.items()
            if key not in ('id', 'test_date', 'is_valid')
        }
        response = self.session.patch(url, json=writable, verify=False)
        if response.status_code != 200:
            raise exceptions.ServerError(str(response.content))
        return response.json()


class MaxxBenchIngestor(object):
    """Pushes one MaxxBench jobs tree into the four CloudBeast collections.

    Usage::

        ingestor = MaxxBenchIngestor(
            master_url='https://cb.example/rest/', token=<Manager-Token>,
            read_token=<optional staff DRF token>)
        summary = ingestor.push_job('jobs/probe3-novita-dv41f-valibot',
                                    tasks_dir='tasks')

    Idempotence — the natural key of each collection decides a POST
    (create) versus a GET-lookup + PATCH (update):

    * run:    ``run_uuid``
    * trial:  ``(run, trial_name)`` (``trial_uuid`` also stays unique)
    * test:   ``(trial, name, kind)``
    * task:   ``task_id``

    With only the Manager-Token (anonymous ingestion route, no read
    side), the upsert degrades honestly to create-or-skip: a duplicated
    natural key is refused by the server and logged — the re-push of an
    identical run duplicates nothing.
    """

    def __init__(self, master_url=None, token=None, read_token=None,
                 project=None, tag=None, instance=None,
                 is_standalone=None, date=None):
        config = get_config()
        self.master_url = master_url or config.get('master_url')
        self.token = token or config.get('token')
        self.read_token = read_token or config.get('read_token')
        self.project = project
        self.tag = tag
        self.instance = instance
        self.is_standalone = is_standalone
        self.test_date = date or datetime.now().isoformat()
        if not self.token:
            raise exceptions.ParseError(
                'MaxxBenchIngestor needs a Manager token '
                '(--token or the config/env CB_TOKEN)')
        if not self.master_url:
            raise exceptions.ParseError(
                'master_url is required (--master-url or the config/env '
                'CB_MASTER_URL), pointing at the /rest/ root')
        self.reader = (MaxxBenchReader(self.master_url, self.read_token)
                       if self.read_token else None)
        self.session = requests.Session()
        self.session.headers.update(
            {'Authorization': 'Manager-Token ' + self.token})

    # ------------------------------------------------------------------
    # Low-level REST plumbing (Manager-Token POST / DRF-token read side)
    # ------------------------------------------------------------------
    def _metadata(self):
        """Result-family curation dict merged into the run row.

        Keys the caller left unset are simply not sent: ``is_standalone``
        is not nullable server-side, and the read-only ``test_date`` /
        ``is_valid`` columns are ignored by the serializer anyway.
        """
        metadata = {'test_date': self.test_date}
        for key, value in (('tag', self.tag),
                           ('instance', self.instance),
                           ('project', self.project),
                           ('is_standalone', self.is_standalone)):
            if value is not None:
                metadata[key] = value
        return metadata

    def _upsert(self, collection, filters, data):
        """Create or update one row keyed by its natural key.

        ``filters`` is the natural-key filter dict used for the read
        lookup (e.g. ``{'run_uuid': '...'}``).  With a read token, a found
        row is PATCHed; otherwise (or without a read token) the row is
        POSTed.  A POST refused as a duplicate natural key degrades to
        ``(None, False)`` — logged, no exception, no duplicate.

        Returns ``(row, created)``; ``row`` is the API-serialized row
        (its ``id`` feeds the child collections).
        """
        if self.reader:
            found = self.reader.query(collection, filters)
            if found:
                return (self.reader.patch(collection, found[0]['id'], data),
                        False)
        try:
            return self._post(collection, data), True
        except exceptions.ServerError as e:
            if 'already exists' in str(e):
                logger.info(
                    'maxxbench: %s row already present (duplicate natural '
                    'key refused; %s)', collection,
                    'created between the lookup and the push'
                    if self.reader else 'no read token, skipped')
                return None, False
            raise

    def _post(self, collection, data):
        """Manager-Token create (201 -> serialized row)."""
        response = self.session.post(
            _url(self.master_url, collection), json=data, verify=False)
        if response.status_code == 201:
            return response.json()
        raise exceptions.ServerError(str(response.content))

    # ------------------------------------------------------------------
    # Push pipeline
    # ------------------------------------------------------------------
    def push_job(self, job_dir, tasks_dir=None):
        """Push one Pier job directory (run + trials + per-test verdicts).

        ``job_dir`` holds the JobResult ``result.json`` and one directory
        per trial (each with its own ``result.json``, ``verifier/`` and
        ``artifacts/``).  ``tasks_dir`` is the bench checkout ``tasks/``
        directory: when given, the task rows of the graded trials are
        upserted first and referenced by the pushed trials.  Returns a
        summary dict with the created/updated/skipped counters and the
        pushed row ids.
        """
        job_result_path = os.path.join(job_dir, 'result.json')
        if not os.path.isfile(job_result_path):
            raise exceptions.ParseError(
                '%s is not a maxxbench job directory (no result.json)'
                % job_dir)
        doc = _load_json(job_result_path)
        label = os.path.basename(os.path.normpath(job_dir))
        summary = {'job': label, 'run': None, 'run_created': False,
                   'task_created': [], 'trials_created': [],
                   'trials_skipped': [], 'tests_created': [],
                   'tests_updated': [], 'tests_skipped': []}

        # Parse locally first: the graded verdicts decide the tests cohort
        # pushed into the task rows.
        trials = []
        graded_by_task = {}
        for name in sorted(os.listdir(job_dir)):
            trial_dir = os.path.join(job_dir, name)
            if not (os.path.isdir(trial_dir) and os.path.isfile(
                    os.path.join(trial_dir, 'result.json'))):
                continue
            trial_doc = _load_json(os.path.join(trial_dir, 'result.json'))
            ctrf, detail_docs = load_ctrf_reports(
                os.path.join(trial_dir, 'verifier'))
            verdict_rows = parse_ctrf(ctrf, detail_docs)
            trial_data = parse_trial_result(
                trial_doc, model_patch=_patch_model_patch(trial_dir))
            trials.append((trial_doc, trial_data, verdict_rows))
            slug = (trial_doc.get('task_id') or {}).get('path', '')
            slug = slug.split('/')[-1] if slug else ''
            if slug:
                graded_by_task.setdefault(
                    slug, set()).update(r['name'] for r in verdict_rows)

        # 1) Task catalog rows (referenced by the trials, pushed first).
        task_pk_by_slug = {}
        if tasks_dir:
            for slug, graded in sorted(graded_by_task.items()):
                task_dir = os.path.join(tasks_dir, slug)
                if not os.path.isdir(task_dir):
                    logger.warning('maxxbench: task %r not found under %s — '
                                   'pushed without a task row', slug,
                                   tasks_dir)
                    continue
                checksums = {doc.get('task_checksum') for doc, *_ in trials
                             if doc.get('task_checksum')}
                data = parse_task_files(
                    task_dir, task_id=slug, tests=sorted(graded),
                    task_checksum=checksums.pop() if len(checksums) == 1
                    else None)
                row, created = self._upsert('task', {'task_id': slug}, data)
                if row:
                    task_pk_by_slug[slug] = row['id']
                if created:
                    summary['task_created'].append(slug)

        # 2) Run row.
        run_data = parse_job_result(doc, label=label)
        if len(trials) == 1:
            # Single-trial runs keep the primary grain denormalized from
            # the trial document (agent/model identity).
            agent_info = trials[0][0].get('agent_info') or {}
            model_info = agent_info.get('model_info') or {}
            run_data.update({
                'agent_name': agent_info.get('name'),
                'agent_version': agent_info.get('version'),
                'model_name': model_info.get('name'),
                'model_provider': model_info.get('provider'),
            })
        run_row, created = self._upsert(
            'run', {'run_uuid': run_data['run_uuid']},
            dict(run_data, **self._metadata()))
        summary['run'] = (run_row or {}).get('id')
        summary['run_created'] = bool(created)
        if not run_row:
            return summary

        # 3) Trials, then their per-test verdicts.
        for trial_doc, trial_data, verdict_rows in trials:
            slug = (trial_doc.get('task_id') or {}).get('path', '')
            slug = slug.split('/')[-1] if slug else ''
            trial_data['run'] = run_row['id']
            trial_data['task'] = task_pk_by_slug.get(slug)
            row, created = self._upsert(
                'trial',
                {'run': run_row['id'],
                 'trial_name': trial_data['trial_name']},
                trial_data)
            if created:
                summary['trials_created'].append(trial_data['trial_name'])
            else:
                summary['trials_skipped'].append(trial_data['trial_name'])
            if not row:
                continue
            existing = {}
            if self.reader:
                existing = {(r['name'], r.get('kind')): r['id']
                            for r in self.reader.query(
                                'test', {'trial': row['id']})}
            for verdict in verdict_rows:
                key = (verdict['name'], verdict['kind'])
                if key in existing:
                    self.reader.patch('test', existing[key], verdict)
                    summary['tests_updated'].append(key)
                else:
                    try:
                        self._post('test', dict(verdict, trial=row['id']))
                        summary['tests_created'].append(key)
                    except exceptions.ServerError as e:
                        if 'already exists' not in str(e):
                            raise
                        summary['tests_skipped'].append(key)
        return summary


class MaxxBenchWringer(object):
    """``cb-client maxxbench`` wringer: walk a jobs/ tree and push it.

    Unlike the other benches, this suite has no single stdin document:
    the CLI takes ``--jobs-dir`` (a jobs root or one job directory) plus
    the optional ``--tasks-dir`` of the bench checkout.  The optional
    ``--read-token`` (a staff DRF token; a ``display_maxxbench`` token
    only covers its GET lookups) switches the upsert from
    create-or-skip to a true GET+PATCH upsert.
    """

    def __init__(self, input_=None, master_url=None, token=None,
                 read_token=None, jobs_dir=None, tasks_dir=None,
                 project=None, tag=None, is_standalone=None, date=None,
                 **kwargs):
        config = get_config()
        self.master_url = master_url or config.get('master_url')
        self.token = token or config.get('token')
        self.read_token = read_token or config.get('read_token')
        self.jobs_dir = jobs_dir
        self.tasks_dir = tasks_dir
        self.project = project
        self.tag = tag
        self.is_standalone = is_standalone
        self.date = date
        if not self.jobs_dir:
            raise exceptions.ParseError(
                'the maxxbench wringer needs --jobs-dir pointing at a '
                'Pier jobs/ tree or a single job directory')

    def push(self):
        """Push every job directory under ``jobs_dir`` (or the dir itself)."""
        if not os.path.isdir(self.jobs_dir):
            raise exceptions.ParseError(
                'jobs dir %r not found (the maxxbench wringer needs '
                '--jobs-dir pointing at a Pier jobs/ tree or a single job '
                'directory)' % self.jobs_dir)
        ingestor = MaxxBenchIngestor(
            master_url=self.master_url, token=self.token,
            read_token=self.read_token, project=self.project, tag=self.tag,
            is_standalone=self.is_standalone, date=self.date)
        if os.path.isfile(os.path.join(self.jobs_dir, 'result.json')):
            return [ingestor.push_job(self.jobs_dir,
                                      tasks_dir=self.tasks_dir)]
        summaries = []
        for name in sorted(os.listdir(self.jobs_dir)):
            job_dir = os.path.join(self.jobs_dir, name)
            if os.path.isfile(os.path.join(job_dir, 'result.json')):
                summaries.append(ingestor.push_job(
                    job_dir, tasks_dir=self.tasks_dir))
        if not summaries:
            raise exceptions.ParseError(
                'no job directory (with a result.json) under %s'
                % self.jobs_dir)
        return summaries

    def run(self):
        """Public runner: push, print the summary (JSON)."""
        try:
            summaries = self.push()
        except exceptions.CbClientError as e:
            logger.error('maxxbench push failed: %s', e)
            raise SystemExit(1)
        print(json.dumps(summaries, indent=2, sort_keys=True))
        return summaries


def read_collection(collection, run=None, trial=None, trial_uuid=None,
                    run_uuid=None, task_id=None, name=None, kind=None,
                    verdict=None, label=None, trial_name=None,
                    master_url=None, read_token=None):
    """CLI read hook: the queried rows of one collection as a dict list.

    Mirrors the server-side collections/filtersets; unsupported filters
    are silently dropped.
    """
    reader = MaxxBenchReader(master_url=master_url, read_token=read_token)
    if collection == 'run':
        return reader.get_run(run_uuid=run_uuid, label=label)
    if collection == 'trial':
        return reader.get_trials(run=run, trial_uuid=trial_uuid,
                                 trial_name=trial_name)
    if collection == 'test':
        return reader.get_test_results(trial=trial, name=name, kind=kind,
                                       verdict=verdict)
    if collection == 'task':
        return reader.get_task(task_id=task_id)
    raise exceptions.ParseError('Unknown maxxbench collection %r' % collection)
