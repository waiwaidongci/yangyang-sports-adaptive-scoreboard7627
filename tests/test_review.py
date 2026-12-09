"""Cross-session drift review: drift detection, frozen numbered reviews and limits."""
from http.client import HTTPConnection
import json
from pathlib import Path
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from tempfile import TemporaryDirectory
import unittest
from threading import Thread

from service.application import Application
from service.domain import review, workflow
from service.errors import ServiceError
from service.http_api import ApiServer

REPO_ROOT = Path(__file__).resolve().parents[1]
SCOPE = 'track'
SEGMENT = 'wheelchair-racing'

EDITION = {
    'name': 'review-edition',
    'baseline': 'base-board',
    'ttl': 3600,
    'min_sample': 1,
    'scope_floor': 1,
    'holdout_bp': 0,
    'entries': [
        {'key': 'base-board', 'label': 'Baseline reference board', 'channels': ['lap'],
         'height': 90, 'caption_columns': 200, 'audio': True, 'manual': True,
         'static_brightness': 2000},
        {'key': 'stable-board', 'label': 'Stable board', 'channels': ['lap'],
         'height': 90, 'caption_columns': 200, 'audio': True, 'manual': True,
         'static_brightness': 2000},
        {'key': 'recover-board', 'label': 'Recovered board', 'channels': ['lap'],
         'height': 90, 'caption_columns': 200, 'audio': True, 'manual': True,
         'static_brightness': 2000},
        {'key': 'drift-board', 'label': 'Slow drift board', 'channels': ['lap'],
         'height': 90, 'caption_columns': 200, 'audio': True, 'manual': True,
         'static_brightness': 2000},
        {'key': 'small-board', 'label': 'Tiny sample board', 'channels': ['lap'],
         'height': 90, 'caption_columns': 200, 'audio': True, 'manual': True,
         'static_brightness': 2000},
        {'key': 'few-good-board', 'label': 'Few good board', 'channels': ['lap'],
         'height': 90, 'caption_columns': 200, 'audio': True, 'manual': True,
         'static_brightness': 2000},
        {'key': 'sealed-bad-board', 'label': 'Sealed history board', 'channels': ['lap'],
         'height': 90, 'caption_columns': 200, 'audio': True, 'manual': True,
         'static_brightness': 2000},
    ],
}

# Half-open session windows on the shared integer time base.
SESSIONS = [
    ('heat-0', 0, 500, 'Sealed warm-up'),
    ('heat-1', 500, 1500, 'Session one'),
    ('heat-2', 1500, 2500, 'Session two'),
    ('heat-3', 2500, 3500, 'Session three'),
    ('heat-4', 3500, 4500, 'Session four'),
]
OPEN_IDS = ['heat-1', 'heat-2', 'heat-3', 'heat-4']
ALL_IDS = ['heat-0', *OPEN_IDS]
GOOD = 'announcement_read'
BAD = 'announcement_delayed'


class ReviewWorld:
    """A real Application backed by a temporary SQLite file with evidence helpers."""

    def __init__(self, testcase):
        self.directory = TemporaryDirectory()
        testcase.addCleanup(self.directory.cleanup)
        self.db = Path(self.directory.name) / 'review.sqlite3'
        self.app = Application(self.db, workflow.configure, workflow.ACTIONS,
                               workflow.REPLAY_ACTIONS)
        self.app.dispatch('stage-scoreboard-program', EDITION)
        self.app.dispatch('activate-scoreboard-program',
                          {'edition': 1, 'epoch': 0, 'at': 0})
        for sid, start, end, name in SESSIONS:
            self.register(sid, start, end, name)
        self._seq = 0

    def invoke(self, action, data):
        return self.app.dispatch(action, data)[0]

    def register(self, sid, start, end, name=None, scope=SCOPE):
        return self.invoke(review.ACTION_REGISTER_SESSION,
                           {'session_id': sid, 'scope': scope,
                            'name': name or sid, 'started_at': start,
                            'ended_at': end, 'at': start})

    def seal(self, sid, at=4600):
        return self.invoke(review.ACTION_SEAL_SESSION, {'session_id': sid, 'at': at})

    def review(self, review_id='rv-1', as_of=5000, sessions=None, **params):
        data = {'review_id': review_id, 'scope': SCOPE, 'as_of': as_of}
        if sessions is not None:
            data['sessions'] = sessions
        data.update(params)
        return self.invoke(review.ACTION_CREATE, data)

    def read(self, review_id='rv-1'):
        return self.invoke(review.ACTION_READ, {'review_id': review_id})['review']

    def add(self, board, at, label=None, received=None, receipt=None, event=None):
        """Insert one exposure receipt and optionally its outcome directly."""
        self._seq += 1
        receipt = receipt or f'rcp-{self._seq:05d}'
        event = event or f'evt-{self._seq:05d}'
        with self.app.storage.connection() as db:
            db.execute('''INSERT INTO dispatch_receipt
                (receipt, scope, segment, epoch, at, item, request_hash, result)
                VALUES (?,?,?,?,?,?,?,?)''',
                       (receipt, SCOPE, SEGMENT, 1, at, board,
                        f'hash-{self._seq}', '{}'))
            if label is not None:
                db.execute('''INSERT INTO outcome(event, receipt, label, at, received)
                    VALUES (?,?,?,?,?)''',
                           (event, receipt, label, at + 2,
                            at + 4 if received is None else received))
        return receipt

    def pattern(self, board, session_index, good, bad, time_offset=60, step=12):
        _sid, start, _end, _name = SESSIONS[session_index]
        at = start + time_offset
        for _ in range(good):
            self.add(board, at, GOOD)
            at += step
        for _ in range(bad):
            self.add(board, at, BAD)
            at += step


def build_canonical(world):
    """The narrative dataset: stable baseline, recovered board, slow drift,
    tiny samples, and a board whose terrible history lives only in the
    sealed heat-0 session."""
    for index in range(1, 5):
        world.pattern('base-board', index, 10, 0)
    for index in range(1, 5):
        world.pattern('stable-board', index, 9, 1)
    world.pattern('recover-board', 1, 2, 8)
    world.pattern('recover-board', 2, 3, 7)
    world.pattern('recover-board', 3, 4, 6)
    world.pattern('recover-board', 4, 10, 0)
    for index, good in zip(range(1, 5), (10, 9, 8, 6), strict=True):
        world.pattern('drift-board', index, good, 10 - good)
    world.pattern('small-board', 4, 2, 0, time_offset=120)
    world.pattern('few-good-board', 4, 3, 0, time_offset=220)
    world.pattern('sealed-bad-board', 0, 0, 10)
    for index in range(1, 5):
        world.pattern('sealed-bad-board', index, 8, 0)
    world.pattern('sealed-only-bad', 0, 0, 8)


def verdict_map(report):
    return {board['key']: board for board in report['boards']}


class PureStatisticsTests(unittest.TestCase):
    def test_wilson_interval_is_bounded_and_contains_rate(self):
        low, high = review.wilson_interval(9, 10)
        self.assertLessEqual(low, 0.9 <= high)
        self.assertTrue(0 <= low < 0.9 < high <= 1)
        self.assertEqual(review.wilson_interval(0, 0), (0.0, 0.0))

    def test_two_proportion_z_sign(self):
        self.assertGreater(review.two_proportion_z(1, 10, 9, 10), 2.0)
        self.assertEqual(review.two_proportion_z(5, 10, 5, 10), 0.0)
        self.assertIsNone(review.two_proportion_z(0, 0, 10, 10))

    def test_weighted_slope_detects_steady_decline(self):
        slope = review.weighted_slope([(0, 1.0, 10), (1, 0.9, 10),
                                        (2, 0.8, 10), (3, 0.6, 10)])
        self.assertAlmostEqual(slope, -0.13, places=6)
        self.assertEqual(review.weighted_slope([(0, 1, 1)]), 0.0)


class CanonicalReviewTests(unittest.TestCase):
    def setUp(self):
        self.world = ReviewWorld(self)
        build_canonical(self.world)
        self.world.seal('heat-0')
        self.report = self.world.review('rv-canonical', sessions=ALL_IDS)

    def test_report_presents_anomalies_baseline_and_broadcast_range(self):
        self.assertTrue(self.report['created'])
        self.assertEqual(self.report['scope'], SCOPE)
        self.assertEqual(self.report['as_of'], 5000)
        self.assertEqual(self.report['baseline']['key'], 'base-board')
        self.assertEqual(self.report['baseline']['source'], 'active_edition')
        self.assertEqual(self.report['baseline']['rate'], 1.0)
        band = self.report['broadcast_range']
        self.assertEqual(band['reference_key'], 'base-board')
        self.assertAlmostEqual(band['lower_rate'],
                               self.report['baseline']['smoothed_rate'] - 0.15, places=5)
        self.assertEqual(band['upper_rate'], 1.0)
        self.assertIn('drift-board', self.report['anomalous_boards'])
        self.assertIn('recover-board', self.report['broadcastable'])
        self.assertIn('base-board', self.report['broadcastable'])
        self.assertIn('drift-board', self.report['anomaly_keys'])
        # Synonym keys stay aligned with the canonical lists.
        self.assertEqual(self.report['anomaly_keys'], self.report['anomalous_boards'])
        self.assertEqual(self.report['playable_boards'], self.report['broadcastable'])
        self.assertIn('可播范围', self.report['conclusion'])

    def test_small_identical_samples_are_not_judged_bad(self):
        boards = verdict_map(self.report)
        small = boards['small-board']
        self.assertEqual(small['labeled'], 2)
        self.assertEqual(small['verdict'], 'watch')
        self.assertIn('insufficient_sample', small['signals'])
        self.assertNotIn('small-board', self.report['anomalous_boards'])
        self.assertNotEqual(small['verdict'], 'suspended')
        # Three identical good labels clear the default evidence bar.
        few = boards['few-good-board']
        self.assertEqual(few['labeled'], 3)
        self.assertEqual(few['verdict'], 'stable')
        self.assertIn('few-good-board', self.report['broadcastable'])
        # Lowering the bar lets the two-sample identical board clear via the
        # baseline-relative count contrast (no arbitrary score scale).
        relaxed = self.world.review('rv-relaxed', min_labeled=1, sessions=OPEN_IDS)
        relaxed_boards = verdict_map(relaxed)
        self.assertEqual(relaxed_boards['small-board']['verdict'], 'stable')
        self.assertNotIn('small-board', relaxed['anomalous_boards'])

    def test_recovered_board_resumes_even_though_all_history_is_poor(self):
        boards = verdict_map(self.report)
        recovered = boards['recover-board']
        self.assertEqual(recovered['verdict'], 'recovered')
        self.assertIn('latest_session_recovered', recovered['signals'])
        self.assertIn('historical_underperformance', recovered['signals'])
        self.assertLess(recovered['rate'], 0.5)
        # The pooled contrast still records the old failure...
        self.assertTrue(recovered['contrast']['significant'])
        self.assertGreater(recovered['contrast']['deficit_bp'], 3000)
        # ...but the latest mature session is back in the broadcast band and
        # the board is on the broadcastable list.
        self.assertTrue(recovered['latest']['in_band'])
        self.assertEqual(recovered['latest']['session_id'], 'heat-4')
        self.assertIn('recover-board', self.report['recovered_boards'])
        self.assertIn('recover-board', self.report['broadcastable'])
        self.assertNotIn('recover-board', self.report['anomalous_boards'])

    def test_slow_drift_across_sessions_is_flagged(self):
        drift = verdict_map(self.report)['drift-board']
        self.assertEqual(drift['verdict'], 'suspended')
        self.assertIn('slow_drift', drift['signals'])
        trend = drift['trend']
        self.assertGreaterEqual(trend['mature_sessions'], 3)
        self.assertLessEqual(trend['slope_bp_per_session'], -1000)
        self.assertEqual(trend['first_rate'], 1.0)
        self.assertEqual(trend['last_rate'], 0.6)
        self.assertFalse(drift['latest']['in_band'])
        self.assertEqual(self.report['anomalous_boards'], ['drift-board'])
        anomaly = self.report['anomalies'][0]
        self.assertEqual(anomaly['key'], 'drift-board')
        self.assertIn('缓慢漂移', anomaly['headline'])
        # The per-session series is carried in the readable report.
        self.assertEqual([p['session_id'] for p in drift['session_series']], OPEN_IDS)

    def test_sealed_session_is_excluded_from_new_review(self):
        self.assertEqual([e['session_id'] for e in self.report['excluded_sessions']],
                         ['heat-0'])
        self.assertEqual(self.report['excluded_sessions'][0]['reason'], 'sealed')
        self.assertEqual(self.report['counts']['excluded_sealed_sessions'], 1)
        self.assertEqual(self.report['counts']['sessions'], 4)
        boards = verdict_map(self.report)
        # The sealed terrible session never reaches the board aggregates.
        sealed_bad = boards['sealed-bad-board']
        self.assertEqual(sealed_bad['labeled'], 32)
        self.assertEqual([p['session_id'] for p in sealed_bad['session_series']], OPEN_IDS)
        self.assertEqual(sealed_bad['verdict'], 'stable')
        # A board that only had evidence in the sealed session is invisible.
        self.assertNotIn('sealed-only-bad', boards)
        self.assertNotIn('heat-0', [s['session_id'] for s in self.report['sessions']])
        heat_ids = {s['session_id']: s for s in self.report['sessions']}
        # heat-1 labels: base 10 + stable 10 + recover 10 + drift 10 + sealed-bad 8
        self.assertEqual(heat_ids['heat-1']['labeled'], 48)
        self.assertEqual(heat_ids['heat-1']['good'],
                         10 + 9 + 2 + 10 + 8)
        # Default cohort omits sealed sessions automatically and reports them.
        default_report = self.world.review('rv-default')
        self.assertEqual([s['session_id'] for s in default_report['sessions']], OPEN_IDS)
        self.assertEqual([e['session_id'] for e in default_report['excluded_sessions']],
                         ['heat-0'])

    def test_equivalent_scale_keeps_rank_and_list(self):
        # Deterministic rerun with a new number reproduces the same verdicts.
        rerun = self.world.review('rv-rerun', sessions=ALL_IDS)
        self.assertEqual(rerun['anomalous_boards'], self.report['anomalous_boards'])
        self.assertEqual(rerun['broadcastable'], self.report['broadcastable'])
        # Ranks are a monotone ordering of the scale-free smoothed rate:
        # multiplying every displayed score by 100 (an equivalent scale)
        # preserves the ranking exactly.
        rated = [b for b in self.report['boards'] if b['rank'] is not None]
        by_scaled = sorted(rated, key=lambda b: (-b['smoothed_rate'] * 100, b['key']))
        self.assertEqual([b['key'] for b in by_scaled],
                         [b['key'] for b in sorted(rated, key=lambda b: (b['rank'],))])
        self.assertTrue(all(b['headline'] and b['key'] in b['headline']
                            for b in self.report['boards']))

    def test_review_is_readable_by_original_number_after_restart(self):
        stored = self.world.read('rv-canonical')
        self.assertEqual(stored['review_id'], 'rv-canonical')
        self.assertEqual(stored['anomalous_boards'], ['drift-board'])
        # Reopen the database like a service restart.
        self.world.app = Application(self.world.db, workflow.configure, workflow.ACTIONS,
                                     workflow.REPLAY_ACTIONS)
        after_restart = self.world.read('rv-canonical')
        self.assertEqual(after_restart, stored)
        listed = self.world.invoke(review.ACTION_LIST_REVIEWS, {'limit': 10})
        self.assertIn('rv-canonical', [item['review_id'] for item in listed['reviews']])


class ReviewIdempotencyAndFreezeTests(unittest.TestCase):
    def setUp(self):
        self.world = ReviewWorld(self)
        self.world.pattern('base-board', 1, 10, 0)
        self.world.pattern('base-board', 2, 10, 0)
        self.world.pattern('candidate-board', 1, 6, 4)
        self.world.pattern('candidate-board', 2, 7, 3)

    def test_same_review_number_retries_without_new_artifact(self):
        first = self.world.review('rv-once', sessions=OPEN_IDS[:2])
        self.assertTrue(first['created'])
        second = self.world.review('rv-once', sessions=OPEN_IDS[:2])
        self.assertFalse(second['created'])
        report = self.world.read('rv-once')
        self.assertEqual(report, {k: v for k, v in second.items() if k != 'created'})
        with self.world.app.storage.connection() as db:
            count = db.execute('SELECT COUNT(*) FROM drift_review '
                               'WHERE review_id=?', ('rv-once',)).fetchone()[0]
        self.assertEqual(count, 1)
        # Same number with different input is a conflict, not a new review.
        with self.assertRaises(ServiceError) as raised:
            self.world.review('rv-once', sessions=OPEN_IDS[:1])
        self.assertEqual(raised.exception.code, 'review_conflict')
        with self.world.app.storage.connection() as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM drift_review').fetchone()[0], 1)

    def test_concurrent_same_number_creates_exactly_one_review(self):
        body = {'review_id': 'rv-parallel', 'scope': SCOPE, 'as_of': 5000,
                'sessions': ['heat-1', 'heat-2']}
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(
                lambda _: self.world.app.dispatch(review.ACTION_CREATE, dict(body))[0],
                range(12)))
        self.assertEqual({item['review_id'] for item in results}, {'rv-parallel'})
        with self.world.app.storage.connection() as db:
            rows = db.execute('SELECT COUNT(*) FROM drift_review '
                              'WHERE review_id=?', ('rv-parallel',)).fetchone()[0]
        self.assertEqual(rows, 1)
        self.assertTrue(any(item['created'] for item in results))
        self.assertTrue(any(not item['created'] for item in results))
        frozen = self.world.read('rv-parallel')
        self.assertEqual(frozen['review_id'], 'rv-parallel')

    def test_late_records_cannot_overwrite_original_result(self):
        # One exposure exists in heat-1 without an outcome at the early cutoff.
        receipt = self.world.add('late-board', 1000, label=None)
        early = self.world.review('rv-frozen', as_of=1050,
                                  sessions=['heat-1', 'heat-2'])
        early_boards = verdict_map(early)
        self.assertEqual(early_boards['late-board']['labeled'], 0)
        with self.world.app.storage.connection() as db:
            frozen_text = db.execute(
                'SELECT report FROM drift_review WHERE review_id=?',
                ('rv-frozen',)).fetchone()['report']
        # A legitimate feedback record arrives after the review cutoff but
        # inside the service ingest window.
        recorded = self.world.invoke('record-announcement-result', {
            'receipt': receipt, 'event': 'late-event-1', 'at': 1002,
            'received': 1150, 'label': GOOD})
        self.assertTrue(recorded['recorded'])
        # An out-of-band very late record (beyond the action guard) lands too.
        rogue = self.world.add('rogue-board', 1600, BAD, received=99999)
        self.assertTrue(rogue)
        # Re-reading the original number returns the exact frozen snapshot.
        reread = self.world.read('rv-frozen')
        self.assertEqual(json.dumps(reread, sort_keys=True, ensure_ascii=False),
                         json.dumps(json.loads(frozen_text), sort_keys=True,
                                    ensure_ascii=False))
        retry = self.world.review('rv-frozen', as_of=1050,
                                  sessions=['heat-1', 'heat-2'])
        self.assertFalse(retry['created'])
        self.assertEqual(verdict_map(retry)['late-board']['labeled'], 0)
        # A brand-new review at a later cutoff does see the late evidence.
        later = self.world.review('rv-later', as_of=100000,
                                  sessions=['heat-1', 'heat-2'])
        later_boards = verdict_map(later)
        self.assertEqual(later_boards['late-board']['labeled'], 1)
        self.assertEqual(later_boards['rogue-board']['labeled'], 1)
        self.assertEqual(later_boards['rogue-board']['good'], 0)
        self.assertEqual(later_boards['rogue-board']['bad'], 1)

    def test_unknown_review_and_session_are_404(self):
        with self.assertRaises(ServiceError) as raised:
            self.world.read('missing-number')
        self.assertEqual(raised.exception.status, 404)
        self.assertEqual(raised.exception.code, 'unknown_review')
        with self.assertRaises(ServiceError) as raised:
            self.world.review('rv-ghost', sessions=['ghost-session'])
        self.assertEqual(raised.exception.code, 'unknown_session')

    def test_session_registry_conflicts_and_overlap(self):
        with self.assertRaises(ServiceError) as raised:
            self.world.register('heat-overlap', 900, 1600, 'overlapping')
        self.assertEqual(raised.exception.code, 'session_overlap')
        with self.assertRaises(ServiceError) as raised:
            self.world.register('heat-1', 500, 1500, 'different name')
        self.assertEqual(raised.exception.code, 'session_conflict')
        # Identical registration is a retry, not a duplicate.
        again = self.world.register('heat-1', 500, 1500, 'Session one')
        self.assertFalse(again['registered'])
        sealed_again = self.world.seal('heat-1')
        self.assertTrue(sealed_again['changed'])
        self.assertFalse(self.world.seal('heat-1')['changed'])
        with self.assertRaises(ServiceError) as raised:
            self.world.seal('no-such-session')
        self.assertEqual(raised.exception.code, 'unknown_session')
        listing = self.world.invoke(review.ACTION_LIST_SESSIONS, {'scope': SCOPE})
        self.assertEqual({s['session_id'] for s in listing['sessions']},
                         {sid for sid, *_ in SESSIONS})

    def test_invalid_parameters_are_rejected(self):
        with self.assertRaises(ServiceError) as raised:
            self.world.review('rv-bad', min_labeled=0)
        self.assertEqual(raised.exception.status, 422)
        with self.assertRaises(ServiceError) as raised:
            self.world.review('rv-bad', gap_bp=10000)
        self.assertEqual(raised.exception.status, 422)
        with self.assertRaises(ServiceError) as raised:
            self.world.invoke(review.ACTION_REGISTER_SESSION,
                              {'session_id': 'Bad Id', 'scope': SCOPE, 'name': 'x',
                               'started_at': 1, 'ended_at': 2})
        self.assertEqual(raised.exception.status, 422)


class PerformanceTests(unittest.TestCase):
    def test_20000_feedback_readback_under_two_seconds(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        db = Path(directory.name) / 'perf.sqlite3'
        app = Application(db, workflow.configure, workflow.ACTIONS, workflow.REPLAY_ACTIONS)
        app.dispatch('stage-scoreboard-program', EDITION)
        app.dispatch('activate-scoreboard-program', {'edition': 1, 'epoch': 0, 'at': 0})
        session_windows = [(0, 5_000_000), (5_000_000, 10_000_000),
                            (10_000_000, 15_000_000), (15_000_000, 20_000_000)]
        for index, (start, end) in enumerate(session_windows):
            app.dispatch(review.ACTION_REGISTER_SESSION,
                         {'session_id': f'p{index}', 'scope': 'perf-track',
                          'name': f'perf {index}', 'started_at': start, 'ended_at': end})
        total = 20_000
        with app.storage.connection() as db_conn:
            with app.storage.transaction(db_conn):
                for i in range(total):
                    session_index = i % 4
                    start, _end = session_windows[session_index]
                    within = i // 4
                    at = start + within * 900 + 100
                    board = f'board-{i % 5}'
                    receipt = f'perf-rcp-{i:06d}'
                    db_conn.execute('''INSERT INTO dispatch_receipt
                        (receipt, scope, segment, epoch, at, item, request_hash, result)
                        VALUES (?,?,?,?,?,?,?,?)''',
                        (receipt, 'perf-track', SEGMENT, 1, at, board, f'h{i}', '{}'))
                    label = GOOD if i % 3 != 0 else BAD
                    db_conn.execute('''INSERT INTO outcome(event, receipt, label, at, received)
                        VALUES (?,?,?,?,?)''',
                        (f'perf-evt-{i:06d}', receipt, label, at + 2, at + 10))
        body = {'review_id': 'perf-rv', 'scope': 'perf-track', 'as_of': 20_000_000,
                'sessions': ['p0', 'p1', 'p2', 'p3'], 'baseline': 'board-0'}
        started = time.perf_counter()
        result = app.dispatch(review.ACTION_CREATE, body)[0]
        elapsed = time.perf_counter() - started
        self.assertEqual(result['counts']['feedback_records'], total)
        self.assertEqual(result['counts']['exposure_records'], total)
        self.assertLess(elapsed, 2.0, f'20k feedback review took {elapsed:.3f}s')
        # The frozen read-back path is also cheap.
        started_read = time.perf_counter()
        stored = app.dispatch(review.ACTION_READ, {'review_id': 'perf-rv'})[0]
        read_elapsed = time.perf_counter() - started_read
        self.assertLess(read_elapsed, 1.0)
        self.assertEqual(stored['review']['counts']['feedback_records'], total)


class TransportContractsTests(unittest.TestCase):
    def test_cli_walkthrough_and_alias_action(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        db = Path(directory.name) / 'cli.sqlite3'

        def run(*args):
            return subprocess.run([sys.executable, '-m', 'service', '--db', str(db), *args],
                                   cwd=REPO_ROOT, check=True, capture_output=True, text=True)

        actions = run('actions')
        self.assertIn(review.ACTION_CREATE, actions.stdout)
        self.assertIn('create-review', actions.stdout)  # alias is discoverable

        created = json.loads(run(review.ACTION_REGISTER_SESSION, '--json', json.dumps({
            'session_id': 'cli-heat', 'scope': 'cli-track', 'name': 'CLI heat',
            'started_at': 100, 'ended_at': 200})).stdout)['result']
        self.assertTrue(created['registered'])
        sealed = json.loads(run(review.ACTION_SEAL_SESSION, '--json',
                                '{"session_id":"cli-heat","at":300}').stdout)['result']
        self.assertTrue(sealed['changed'])
        review_out = json.loads(run(review.ACTION_CREATE, '--json', json.dumps({
            'review_id': 'cli-rv', 'scope': 'cli-track', 'as_of': 400,
            'sessions': ['cli-heat']})).stdout)['result']
        self.assertTrue(review_out['created'])
        self.assertEqual(review_out['excluded_sessions'][0]['reason'], 'sealed')
        # Same number through the CLI returns the frozen artifact.
        retry = json.loads(run(review.ACTION_CREATE, '--json', json.dumps({
            'review_id': 'cli-rv', 'scope': 'cli-track', 'as_of': 400,
            'sessions': ['cli-heat']})).stdout)['result']
        self.assertFalse(retry['created'])
        read_out = json.loads(run(review.ACTION_READ, '--json',
                                   '{"review_id":"cli-rv"}').stdout)['result']
        self.assertEqual(read_out['review']['review_id'], 'cli-rv')
        # The alias action reaches the same handler/storage.
        alias = json.loads(run('read-review', '--json',
                               '{"review_id":"cli-rv"}').stdout)['result']
        self.assertEqual(alias['review']['review_id'], 'cli-rv')

    def test_http_serves_review_actions(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        app = Application(Path(directory.name) / 'http.sqlite3', workflow.configure,
                          workflow.ACTIONS, workflow.REPLAY_ACTIONS)
        api = ApiServer(('127.0.0.1', 0), app)
        self.addCleanup(api.server_close)
        worker = Thread(target=api.serve_forever, kwargs={'poll_interval': 0.02}, daemon=True)
        worker.start()
        self.addCleanup(worker.join, 2)
        self.addCleanup(api.shutdown)

        def request(method, path, body=None):
            conn = HTTPConnection(*api.server_address, timeout=3)
            self.addCleanup(conn.close)
            payload = json.dumps(body) if body is not None else None
            headers = {'Content-Type': 'application/json'} if body is not None else {}
            conn.request(method, path, payload, headers)
            response = conn.getresponse()
            return response.status, json.loads(response.read())

        status, listed = request('POST', '/v1/actions/register-broadcast-session', {
            'session_id': 'http-heat', 'scope': 'http-track', 'name': 'HTTP heat',
            'started_at': 1, 'ended_at': 2})
        self.assertEqual(status, 200)
        self.assertTrue(listed['result']['registered'])
        status, review_body = request('POST', '/v1/actions/create-drift-review', {
            'review_id': 'http-rv', 'scope': 'http-track', 'as_of': 10,
            'sessions': ['http-heat']})
        self.assertEqual(status, 200)
        self.assertTrue(review_body['result']['created'])
        status, read_body = request('POST', '/v1/actions/read-drift-review',
                                    {'review_id': 'http-rv'})
        self.assertEqual(status, 200)
        self.assertEqual(read_body['result']['review']['review_id'], 'http-rv')
        status, actions_body = request('GET', '/v1/actions')
        self.assertEqual(status, 200)
        self.assertIn('create-drift-review', actions_body['actions'])


if __name__ == '__main__':
    unittest.main()
