"""Cross-session readable drift review (跨场次可读漂移复核).

The feedback stream in :mod:`service.domain.events` is bounded by a single
publication epoch.  Operators need a review that spans several race
sessions (场次) without repeating the two failure modes described by the
operations team:

* judging small-sample boards as bad when their observed performance is
  identical to the baseline (the count-aware contrast below cannot reach
  significance with few labels, and per-session rates shrink toward the
  baseline);
* changing the anomaly list when an equivalent scoring scale is used (the
  verdict only consumes binary read/delayed labels, probability-rate gaps
  and ranks -- never an absolute score on a chosen scale);
* looking only at the latest session, which clears a recovered board but
  misses slow drift (the weighted session trend keeps the whole series);
* pooling all history equally, which keeps a recovered board stopped (the
  latest mature session can clear a board while the old contrast remains
  visible in the frozen report).

Boundary rules enforced here:

* sealed sessions (封存) are never part of a new review; they are listed
  under ``excluded_sessions`` with reason ``sealed``;
* every review is stored as an immutable, numbered artifact and is read
  back by its original ``review_id`` (``read-drift-review`` never
  recomputes);
* creating a review with an existing number retries the same artifact --
  no second review row is written and a different payload under the same
  number is a 409 conflict;
* the report freezes the cutoff (``as_of``) and its computed result, so
  feedback arriving later (including late records inserted out of band)
  cannot overwrite the original result.
"""
import json
import math

from ..codec import encode, payload_hash
from ..errors import ServiceError
from . import editions, strategy

GOOD_LABEL = strategy.LABELS[0]      # announcement_read
BAD_LABEL = strategy.LABELS[1]       # announcement_delayed
Z_ONE_SIDED = 1.6448536269514722     # ~95% one-sided normal threshold

ACTION_REGISTER_SESSION = 'register-broadcast-session'
ACTION_SEAL_SESSION = 'seal-broadcast-session'
ACTION_LIST_SESSIONS = 'list-broadcast-sessions'
ACTION_CREATE = 'create-drift-review'
ACTION_READ = 'read-drift-review'
ACTION_LIST_REVIEWS = 'list-drift-reviews'

ZERO_STATS = {'exposures': 0, 'good': 0, 'bad': 0}


def configure(db):
    db.execute('''CREATE TABLE IF NOT EXISTS broadcast_session(
        session_id TEXT PRIMARY KEY,
        scope TEXT NOT NULL,
        name TEXT NOT NULL,
        started_at INTEGER NOT NULL,
        ended_at INTEGER NOT NULL,
        sealed INTEGER NOT NULL DEFAULT 0 CHECK(sealed IN (0,1)),
        sealed_at INTEGER,
        registered_at INTEGER NOT NULL,
        CHECK(ended_at > started_at)
    )''')
    db.execute('CREATE INDEX IF NOT EXISTS broadcast_session_scope_time '
               'ON broadcast_session(scope, started_at)')
    db.execute('''CREATE TABLE IF NOT EXISTS drift_review(
        review_id TEXT PRIMARY KEY,
        scope TEXT NOT NULL,
        as_of INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        request_digest TEXT NOT NULL,
        report TEXT NOT NULL
    )''')
    # The review reads every receipt in a scope/time band and joins outcomes
    # by the unique receipt index.  This keeps a 20k-feedback readback well
    # below the two-second budget.
    db.execute('CREATE INDEX IF NOT EXISTS dispatch_receipt_scope_time '
               'ON dispatch_receipt(scope, at)')


# ---------------------------------------------------------------------------
# Input validation and small scale-free statistics
# ---------------------------------------------------------------------------

def review_settings(data):
    return {
        'min_labeled': editions.integer(data.get('min_labeled', 3), 'min_labeled', 1, 500),
        'session_min': editions.integer(data.get('session_min', 2), 'session_min', 1, 100),
        'prior_strength': editions.integer(data.get('prior_strength', 4), 'prior_strength', 0, 100),
        'gap_bp': editions.integer(data.get('gap_bp', 1500), 'gap_bp', 0, 9000),
        'trend_bp': editions.integer(data.get('trend_bp', 500), 'trend_bp', 0, 50000),
        'drift_sessions': editions.integer(data.get('drift_sessions', 3), 'drift_sessions', 2, 30),
    }


def wilson_interval(good, labeled, z=Z_ONE_SIDED):
    """Wilson score interval for a binomial good rate; safe at n=0."""
    if labeled <= 0:
        return 0.0, 0.0
    p = good / labeled
    z2 = z * z
    denom = 1 + z2 / labeled
    center = (p + z2 / (2 * labeled)) / denom
    half = z * math.sqrt(p * (1 - p) / labeled + z2 / (4 * labeled * labeled)) / denom
    return max(0.0, center - half), min(1.0, center + half)


def two_proportion_z(good_a, n_a, good_b, n_b):
    """One-sided z statistic for (rate_b - rate_a) with pooled variance.

    Positive values mean board ``a`` performs worse than reference ``b``.
    Returns None when either side has no labels.
    """
    if n_a <= 0 or n_b <= 0:
        return None
    p_a, p_b = good_a / n_a, good_b / n_b
    pooled = (good_a + good_b) / (n_a + n_b)
    variance = max(pooled * (1 - pooled), 1e-12) * (1 / n_a + 1 / n_b)
    se = math.sqrt(variance)
    if se == 0:
        return 0.0
    return (p_b - p_a) / se


def weighted_slope(points):
    """Weighted least-squares slope of y on x for ``(x, y, weight)``."""
    points = list(points)
    total_weight = sum(weight for _, _, weight in points)
    if len(points) < 2 or total_weight <= 0:
        return 0.0
    x_bar = sum(w * x for x, _, w in points) / total_weight
    y_bar = sum(w * y for _, y, w in points) / total_weight
    denominator = sum(w * (x - x_bar) ** 2 for x, _, w in points)
    if denominator == 0:
        return 0.0
    return sum(w * (x - x_bar) * (y - y_bar) for x, y, w in points) / denominator


def _pct(rate):
    return '无标注' if rate is None else f'{rate * 100:.1f}%'


# ---------------------------------------------------------------------------
# Session registry (场次)
# ---------------------------------------------------------------------------

def register_session(db, data):
    session_id = editions.identifier(data['session_id'], 'session_id')
    scope = editions.identifier(data['scope'], 'scope')
    name = strategy.text(data['name'], 'name', 120)
    started = editions.integer(data['started_at'], 'started_at')
    ended = editions.integer(data['ended_at'], 'ended_at')
    if ended <= started:
        raise ValueError('ended_at must follow started_at')
    registered_at = editions.integer(data.get('at', started), 'at')
    existing = db.execute('SELECT * FROM broadcast_session WHERE session_id=?',
                          (session_id,)).fetchone()
    if existing is not None:
        same = (existing['scope'], existing['name'], existing['started_at'],
                existing['ended_at']) == (scope, name, started, ended)
        if not same:
            raise ServiceError(409, 'session_conflict',
                               'Session number was already registered with different bounds')
        return {'session': dict(existing), 'registered': False}
    clash = db.execute('''SELECT session_id FROM broadcast_session
        WHERE scope=? AND started_at < ? AND ended_at > ? LIMIT 1''',
                       (scope, ended, started)).fetchone()
    if clash is not None:
        raise ServiceError(409, 'session_overlap',
                           f'Session window overlaps {clash["session_id"]}')
    db.execute('''INSERT INTO broadcast_session
        (session_id, scope, name, started_at, ended_at, sealed, sealed_at, registered_at)
        VALUES (?,?,?,?,?,0,NULL,?)''',
               (session_id, scope, name, started, ended, registered_at))
    row = db.execute('SELECT * FROM broadcast_session WHERE session_id=?',
                     (session_id,)).fetchone()
    return {'session': dict(row), 'registered': True}


def seal_session(db, data):
    session_id = editions.identifier(data['session_id'], 'session_id')
    at = editions.integer(data['at'], 'at')
    row = db.execute('SELECT * FROM broadcast_session WHERE session_id=?',
                     (session_id,)).fetchone()
    if row is None:
        raise ServiceError(404, 'unknown_session', 'Session does not exist')
    if row['sealed']:
        return {'session': dict(row), 'changed': False}
    db.execute('UPDATE broadcast_session SET sealed=1, sealed_at=? WHERE session_id=?',
               (at, session_id))
    row = db.execute('SELECT * FROM broadcast_session WHERE session_id=?',
                     (session_id,)).fetchone()
    return {'session': dict(row), 'changed': True}


def list_sessions(db, data):
    scope = editions.identifier(data['scope'], 'scope')
    rows = db.execute('''SELECT * FROM broadcast_session WHERE scope=?
        ORDER BY started_at ASC, session_id ASC''', (scope,)).fetchall()
    return {'scope': scope, 'sessions': [dict(row) for row in rows]}


def resolve_sessions(db, scope, requested):
    """Return (eligible sessions in chronological order, excluded records).

    Explicitly named sealed sessions are excluded and reported rather than
    failing the review; when no session list is given every unsealed
    session of the scope participates.
    """
    if requested is None:
        rows = db.execute('''SELECT * FROM broadcast_session WHERE scope=? AND sealed=0
            ORDER BY started_at ASC, session_id ASC''', (scope,)).fetchall()
        sealed_rows = db.execute('''SELECT * FROM broadcast_session WHERE scope=? AND sealed=1
            ORDER BY started_at ASC, session_id ASC''', (scope,)).fetchall()
        excluded = [{'session_id': row['session_id'], 'name': row['name'],
                     'reason': 'sealed', 'started_at': row['started_at'],
                     'ended_at': row['ended_at'], 'sealed_at': row['sealed_at']}
                    for row in sealed_rows]
        return [dict(row) for row in rows], excluded
    if not isinstance(requested, list) or not 1 <= len(requested) <= 60:
        raise ValueError('sessions must contain 1–60 session identifiers')
    ids = [editions.identifier(value, 'sessions') for value in requested]
    if len(set(ids)) != len(ids):
        raise ValueError('sessions must be unique')
    eligible, excluded = [], []
    for session_id in ids:
        row = db.execute('SELECT * FROM broadcast_session WHERE session_id=? AND scope=?',
                         (session_id, scope)).fetchone()
        if row is None:
            raise ServiceError(404, 'unknown_session',
                               f'Session {session_id} does not exist in scope {scope}')
        record = dict(row)
        if record['sealed']:
            excluded.append({'session_id': session_id, 'name': record['name'],
                             'reason': 'sealed', 'started_at': record['started_at'],
                             'ended_at': record['ended_at'], 'sealed_at': record['sealed_at']})
        else:
            eligible.append(record)
    eligible.sort(key=lambda item: (item['started_at'], item['session_id']))
    return eligible, excluded


# ---------------------------------------------------------------------------
# Evidence readback: one set-based aggregation for the whole cohort
# ---------------------------------------------------------------------------

def load_evidence(db, sessions, as_of):
    """Aggregate visible feedback per session and board.

    Feedback visibility follows the existing convention: an outcome counts
    only when ``outcome.received <= as_of``.  Session placement uses the
    exposure time ``dispatch_receipt.at``.  Session windows in one scope are
    registered non-overlapping, so each receipt belongs to exactly one
    session.
    """
    if not sessions:
        return {}
    ids = [session['session_id'] for session in sessions]
    marks = ','.join('?' for _ in ids)
    rows = db.execute(f'''
        SELECT s.session_id AS sid,
               r.item AS item,
               COUNT(*) AS exposures,
               SUM(CASE WHEN o.label=? THEN 1 ELSE 0 END) AS good,
               SUM(CASE WHEN o.label=? THEN 1 ELSE 0 END) AS bad
        FROM broadcast_session s
        JOIN dispatch_receipt r
          ON r.scope = s.scope
         AND r.at >= s.started_at AND r.at < s.ended_at
         AND r.at <= ?
         AND r.item IS NOT NULL
        LEFT JOIN outcome o
          ON o.receipt = r.receipt AND o.received <= ?
        WHERE s.session_id IN ({marks})
        GROUP BY s.session_id, r.item
    ''', (GOOD_LABEL, BAD_LABEL, as_of, as_of, *ids)).fetchall()
    evidence = {}
    for row in rows:
        by_session = evidence.setdefault(row['item'], {})
        by_session[row['sid']] = {
            'exposures': row['exposures'],
            'good': row['good'] or 0,
            'bad': row['bad'] or 0,
        }
    return evidence


# ---------------------------------------------------------------------------
# Board classification (pure over counts; no scale-dependent threshold)
# ---------------------------------------------------------------------------

def build_finding(key, label, by_session, ordered_sessions, anchor, params, floor):
    kappa = params['prior_strength']
    gap = params['gap_bp'] / 10_000
    series = []
    total_good = total_bad = total_exposures = 0
    for index, session in enumerate(ordered_sessions):
        stats = by_session.get(session['session_id'], ZERO_STATS)
        exposures = stats['exposures']
        good, bad = stats['good'], stats['bad']
        labeled = good + bad
        total_exposures += exposures
        total_good += good
        total_bad += bad
        raw_rate = good / labeled if labeled else None
        smoothed = ((good + kappa * anchor['rate_ref']) / (labeled + kappa)
                    if labeled + kappa > 0 else anchor['rate_ref'])
        mature = labeled >= params['session_min']
        series.append({
            'index': index,
            'session_id': session['session_id'],
            'session_name': session['name'],
            'started_at': session['started_at'],
            'ended_at': session['ended_at'],
            'exposures': exposures,
            'labeled': labeled,
            'good': good,
            'bad': bad,
            'rate': round(raw_rate, 5) if raw_rate is not None else None,
            'smoothed_rate': round(smoothed, 5),
            'mature': mature,
            'in_band': smoothed >= floor,
        })
    labeled_total = total_good + total_bad
    rate = total_good / labeled_total if labeled_total else None
    smoothed_total = ((total_good + kappa * anchor['rate_ref']) / (labeled_total + kappa)
                      if labeled_total + kappa > 0 else anchor['rate_ref'])

    zstat = (two_proportion_z(total_good, labeled_total, anchor['good'], anchor['labeled'])
             if anchor['labeled'] > 0 else None)
    deficit_bp = (round((anchor['raw_rate'] - rate) * 10_000)
                  if rate is not None else None)
    magnitude_gap = deficit_bp is not None and deficit_bp >= params['gap_bp']
    contrast = None
    if zstat is not None:
        contrast = {
            'baseline_key': anchor['key'],
            'baseline_rate': round(anchor['raw_rate'], 5),
            'board_rate': round(rate, 5) if rate is not None else None,
            'deficit_bp': deficit_bp,
            'z': round(zstat, 3),
            'significant': bool(zstat >= Z_ONE_SIDED and magnitude_gap),
        }

    # Slow drift: a weighted decline across mature session points with a
    # material endpoint drop, whose latest smoothed value has left the
    # baseline broadcast band.  A latest-session-only view can miss the
    # slope; the full series cannot.
    mature_points = [point for point in series if point['mature'] and point['rate'] is not None]
    trend = None
    drifting = False
    if len(mature_points) >= params['drift_sessions']:
        slope = weighted_slope([(p['index'], p['rate'], p['labeled']) for p in mature_points])
        first_rate = mature_points[0]['rate']
        last_mature = mature_points[-1]
        decline = first_rate - last_mature['rate']
        trend = {
            'mature_sessions': len(mature_points),
            'slope_bp_per_session': round(slope * 10_000, 1),
            'first_rate': round(first_rate, 5),
            'last_rate': round(last_mature['rate'], 5),
            'last_smoothed_rate': last_mature['smoothed_rate'],
            'decline_bp': round(decline * 10_000),
        }
        drifting = (slope <= -params['trend_bp'] / 10_000
                    and decline >= gap
                    and last_mature['smoothed_rate'] < floor)

    last_point = series[-1] if series else None
    latest_healthy = bool(last_point and last_point['mature']
                          and last_point['smoothed_rate'] >= floor)
    persistent = bool(labeled_total >= params['min_labeled']
                      and anchor['labeled'] >= params['min_labeled']
                      and contrast is not None and contrast['significant']
                      and magnitude_gap)
    historical_bad = persistent or any(
        point['mature'] and point['smoothed_rate'] < floor for point in series[:-1])

    signals = []
    if labeled_total < params['min_labeled']:
        signals.append('insufficient_sample')
        verdict = 'watch'
        headline = (f'证据不足：{key} 跨场次仅 {labeled_total} 条已标注反馈'
                    f'（判定下限 {params["min_labeled"]}），与基线同档也不判异常，'
                    f'暂列观察。')
    elif drifting:
        signals.extend(['slow_drift'] + (['persistent_underperformance'] if persistent else []))
        verdict = 'suspended'
        headline = (f'缓慢漂移异常：{key} 在 {trend["mature_sessions"]} 个成熟场次的可读率 '
                    f'{_pct(trend["first_rate"])}→{_pct(trend["last_rate"])}，'
                    f'趋势 {trend["slope_bp_per_session"]:+.0f}bp/场，'
                    f'最新平滑率 {_pct(last_mature["smoothed_rate"])} 低于对照可播下限 '
                    f'{_pct(floor)}，列入异常看板并停播复核。')
    elif persistent and not latest_healthy:
        signals.append('persistent_underperformance')
        verdict = 'suspended'
        headline = (f'持续偏差异常：{key} 累计 {total_good}/{labeled_total} 可读'
                    f'（{_pct(rate)}），对照基线 {anchor["good"]}/{anchor["labeled"]} '
                    f'（{_pct(anchor["raw_rate"])}），缺口 {deficit_bp}bp、z={zstat:.2f}，'
                    f'且最近成熟场次未回到可播范围，列入异常看板。')
    elif persistent and latest_healthy:
        signals.append('latest_session_recovered')
        signals.append('historical_underperformance')
        verdict = 'recovered'
        headline = (f'已恢复准予复播：{key} 最近场次 {last_point["good"]}/{last_point["labeled"]} '
                    f'可读（平滑 {_pct(last_point["smoothed_rate"])}），回到可播下限 '
                    f'{_pct(floor)} 之上；历史累计率 {_pct(rate)} 的旧偏差保留在对照中，'
                    f'不再阻止复播，继续按新场次观察漂移。')
    elif latest_healthy:
        signals.append('within_band')
        verdict = 'stable'
        headline = (f'表现稳定：{key} 累计 {total_good}/{labeled_total} 可读'
                    f'（{_pct(rate)}），对照基线 {_pct(anchor["raw_rate"])}，'
                    f'最新场次位于可播范围 [{_pct(floor)}, 100.0%]。')
    else:
        signals.append('borderline')
        verdict = 'watch'
        headline = (f'需观察：{key} 累计 {total_good}/{labeled_total} 可读（{_pct(rate)}），'
                    f'证据不足以确认异常或恢复，暂不纳入本次可播名单。')

    return {
        'key': key,
        'label': label,
        'verdict': verdict,
        'signals': signals,
        'headline': headline,
        'rank': None,
        'exposures': total_exposures,
        'labeled': labeled_total,
        'good': total_good,
        'bad': total_bad,
        'rate': round(rate, 5) if rate is not None else None,
        'smoothed_rate': round(smoothed_total, 5),
        'latest': ({
            'session_id': last_point['session_id'],
            'session_name': last_point['session_name'],
            'labeled': last_point['labeled'],
            'good': last_point['good'],
            'rate': last_point['rate'],
            'smoothed_rate': last_point['smoothed_rate'],
            'mature': last_point['mature'],
            'in_band': last_point['in_band'],
        } if last_point is not None else None),
        'trend': trend,
        'contrast': contrast,
        'session_series': series,
    }


# ---------------------------------------------------------------------------
# Report assembly and immutable review artifacts
# ---------------------------------------------------------------------------

def assemble_report(db, scope, review_id, as_of, created_at, sessions, excluded,
                    params, baseline_override):
    active = editions.active(db, required=False)
    edition_baseline = None
    labels = {}
    if active is not None and active.get('edition') is not None:
        edition_baseline = active.get('baseline')
        labels = {key: item.get('label', key) for key, item in active.get('entries', {}).items()}
    baseline_key = baseline_override or edition_baseline
    if baseline_key is not None:
        baseline_key = editions.identifier(baseline_key, 'baseline')

    evidence = load_evidence(db, sessions, as_of)

    totals = {}
    pool_good = pool_labeled = 0
    for item, by_session in evidence.items():
        good = sum(stats['good'] for stats in by_session.values())
        bad = sum(stats['bad'] for stats in by_session.values())
        exposures = sum(stats['exposures'] for stats in by_session.values())
        totals[item] = {'good': good, 'bad': bad, 'labeled': good + bad, 'exposures': exposures}
        pool_good += good
        pool_labeled += good + bad
    pool_rate = pool_good / pool_labeled if pool_labeled else 0.5

    kappa = params['prior_strength']
    if baseline_key is not None and baseline_key in totals and totals[baseline_key]['labeled'] > 0:
        base = totals[baseline_key]
        base_good, base_n = base['good'], base['labeled']
        base_raw = base_good / base_n
        base_ref = (base_good + kappa * pool_rate) / (base_n + kappa)
        baseline_source = 'request_override' if baseline_override else 'active_edition'
    else:
        base_good = totals.get(baseline_key, {}).get('good', 0) if baseline_key else 0
        base_n = totals.get(baseline_key, {}).get('labeled', 0) if baseline_key else 0
        base_raw = pool_rate
        base_ref = pool_rate
        baseline_source = 'peer_pool'

    gap = params['gap_bp'] / 10_000
    floor = max(0.0, base_ref - gap)
    anchor = {'key': baseline_key, 'raw_rate': base_raw, 'rate_ref': base_ref,
              'good': base_good, 'labeled': base_n}

    keys = set(evidence)
    if baseline_key is not None:
        keys.add(baseline_key)
    findings = [
        build_finding(key, labels.get(key, key), evidence.get(key, {}),
                      sessions, anchor, params, floor)
        for key in sorted(keys)
    ]
    ranked = sorted((finding for finding in findings if finding['labeled'] > 0),
                    key=lambda finding: (-finding['smoothed_rate'], finding['key']))
    for rank, finding in enumerate(ranked, 1):
        finding['rank'] = rank
    findings.sort(key=lambda finding: (finding['rank'] is None,
                                       finding['rank'] if finding['rank'] is not None else 0,
                                       finding['key']))

    baseline_view = None
    if baseline_key is not None:
        baseline_finding = next((f for f in findings if f['key'] == baseline_key), None)
        low, high = wilson_interval(base_good, base_n)
        baseline_view = {
            'key': baseline_key,
            'label': labels.get(baseline_key, baseline_key),
            'source': baseline_source,
            'exposures': baseline_finding['exposures'] if baseline_finding else 0,
            'good': base_good,
            'labeled': base_n,
            'bad': totals.get(baseline_key, {}).get('bad', 0),
            'rate': round(base_raw, 5),
            'smoothed_rate': round(base_ref, 5),
            'wilson_low': round(low, 5),
            'wilson_high': round(high, 5),
            'rank': baseline_finding['rank'] if baseline_finding else None,
            'verdict': baseline_finding['verdict'] if baseline_finding else None,
            'signals': baseline_finding['signals'] if baseline_finding else [],
            'trend': baseline_finding['trend'] if baseline_finding else None,
            'session_series': baseline_finding['session_series'] if baseline_finding else [],
            'headline': baseline_finding['headline'] if baseline_finding else None,
        }

    session_reports = []
    total_feedback = total_exposures = 0
    for session in sessions:
        sid = session['session_id']
        boards = {}
        session_exposures = session_good = session_bad = 0
        for key, by_session in evidence.items():
            stats = by_session.get(sid)
            if stats is None:
                continue
            boards[key] = dict(stats)
            session_exposures += stats['exposures']
            session_good += stats['good']
            session_bad += stats['bad']
        total_exposures += session_exposures
        total_feedback += session_good + session_bad
        session_reports.append({
            'session_id': sid,
            'name': session['name'],
            'started_at': session['started_at'],
            'ended_at': session['ended_at'],
            'sealed': False,
            'exposures': session_exposures,
            'labeled': session_good + session_bad,
            'good': session_good,
            'bad': session_bad,
            'boards': dict(sorted(boards.items())),
        })

    anomalies = [finding for finding in findings if finding['verdict'] == 'suspended']
    broadcastable = [finding['key'] for finding in findings
                     if finding['verdict'] in ('stable', 'recovered')]
    recovered = [finding['key'] for finding in findings if finding['verdict'] == 'recovered']
    watch = [finding['key'] for finding in findings if finding['verdict'] == 'watch']
    anomaly_keys = [finding['key'] for finding in anomalies]

    conclusion = (
        f'本次复核覆盖 {len(sessions)} 个未封存场次、{len(findings)} 块看板、'
        f'{total_feedback} 条已回读反馈；封存排除 {len(excluded)} 个场次。'
        f'异常看板：{("、".join(anomaly_keys) or "无")}；'
        f'可播范围：{("、".join(broadcastable) or "无明确可播看板")}；'
        f'观察名单：{("、".join(watch) or "无")}。'
    )

    return {
        'review_id': review_id,
        'scope': scope,
        'as_of': as_of,
        'created_at': created_at,
        'scale': {
            'kind': 'binary_label_rate',
            'good_label': GOOD_LABEL,
            'bad_label': BAD_LABEL,
            'unit': 'probability',
            'invariance': ('Verdicts use label counts, baseline-relative rate gaps and '
                           'ranks only; a monotone rescaling of any display score cannot '
                           'change the anomaly list.'),
        },
        'parameters': {**params, 'z_one_sided': Z_ONE_SIDED},
        'baseline': baseline_view,
        'broadcast_range': {
            'reference_key': baseline_key,
            'reference_rate': round(base_ref, 5),
            'gap_bp': params['gap_bp'],
            'lower_rate': round(floor, 5),
            'upper_rate': 1.0,
            'criterion': ('The latest mature session smoothed read rate must stay at or '
                          'above lower_rate; count contrast and session-trend gates also '
                          'apply.'),
        },
        'sessions': session_reports,
        'excluded_sessions': excluded,
        'boards': findings,
        'anomalies': anomalies,
        'anomalous_boards': anomaly_keys,
        'anomaly_keys': anomaly_keys,
        'broadcastable': broadcastable,
        'broadcastable_boards': broadcastable,
        'playable_boards': broadcastable,
        'recovered_boards': recovered,
        'watch_boards': watch,
        'counts': {
            'sessions': len(sessions),
            'excluded_sealed_sessions': len(excluded),
            'boards': len(findings),
            'feedback_records': total_feedback,
            'exposure_records': total_exposures,
            'anomalous': len(anomalies),
            'broadcastable': len(broadcastable),
            'recovered': len(recovered),
            'watch': len(watch),
        },
        'conclusion': conclusion,
    }


def create_review(db, data):
    review_id = editions.identifier(data['review_id'], 'review_id')
    scope = editions.identifier(data['scope'], 'scope')
    as_of = editions.integer(data['as_of'], 'as_of')
    params = review_settings(data)
    digest = payload_hash(data)

    # Business-number idempotency: the same review number always returns the
    # artifact produced by its first creation, even if the database gained
    # later (possibly late) feedback in the meantime.
    existing = db.execute('SELECT request_digest, report FROM drift_review '
                          'WHERE review_id=?', (review_id,)).fetchone()
    if existing is not None:
        if existing['request_digest'] != digest:
            raise ServiceError(409, 'review_conflict',
                               'Review number was already used with different input')
        return {**json.loads(existing['report']), 'created': False}

    sessions, excluded = resolve_sessions(db, scope, data.get('sessions'))
    created_at = editions.integer(data.get('at', as_of), 'at')
    report = assemble_report(db, scope, review_id, as_of, created_at, sessions,
                             excluded, params, data.get('baseline'))
    db.execute('INSERT INTO drift_review(review_id, scope, as_of, created_at, '
               'request_digest, report) VALUES (?,?,?,?,?,?)',
               (review_id, scope, as_of, created_at, digest, encode(report)))
    return {**report, 'created': True}


def read_review(db, data):
    review_id = editions.identifier(data['review_id'], 'review_id')
    row = db.execute('SELECT report FROM drift_review WHERE review_id=?',
                     (review_id,)).fetchone()
    if row is None:
        raise ServiceError(404, 'unknown_review', 'Review number does not exist')
    # Deliberately return the frozen snapshot only; never recompute.
    return {'review': json.loads(row['report'])}


def list_reviews(db, data):
    limit = editions.integer(data.get('limit', 20), 'limit', 1, 100)
    scope = data.get('scope')
    sql = ('SELECT review_id, scope, as_of, created_at, report FROM drift_review')
    args = []
    if scope is not None:
        scope = editions.identifier(scope, 'scope')
        sql += ' WHERE scope=?'
        args.append(scope)
    sql += ' ORDER BY rowid DESC LIMIT ?'
    args.append(limit)
    reviews = []
    for row in db.execute(sql, args):
        report = json.loads(row['report'])
        reviews.append({
            'review_id': row['review_id'],
            'scope': row['scope'],
            'as_of': row['as_of'],
            'created_at': row['created_at'],
            'anomalous_boards': report.get('anomalous_boards', []),
            'broadcastable': report.get('broadcastable', []),
            'counts': report.get('counts', {}),
        })
    return {'reviews': reviews}
