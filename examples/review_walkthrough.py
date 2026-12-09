#!/usr/bin/env python3
"""End-to-end walkthrough of the cross-session readable drift review.

Builds a small venue world with four open race sessions plus one sealed
session, feeds representative feedback patterns (small sample, stable
baseline, recovered board, slow drift, sealed-only history), runs
``create-drift-review`` once, retries the same review number, and prints
the frozen readable report.

Run from the repository root:

    python3 examples/review_walkthrough.py
    python3 examples/review_walkthrough.py --db state/my-review.sqlite3
"""
import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from service.application import Application  # noqa: E402
from service.domain import workflow  # noqa: E402

SCOPE = 'river-track'
SEGMENT = 'wheelchair-racing'
GOOD = 'announcement_read'
BAD = 'announcement_delayed'

EDITION = {
    'name': 'review-walkthrough-edition',
    'baseline': 'aux-board',
    'ttl': 3600,
    'min_sample': 1,
    'scope_floor': 1,
    'holdout_bp': 0,
    'entries': [
        {'key': 'aux-board', 'label': 'auxiliary reference board', 'channels': ['lap'],
         'height': 90, 'caption_columns': 200, 'audio': True, 'manual': True,
         'static_brightness': 2000},
        {'key': 'track-board', 'label': 'main track board', 'channels': ['lap'],
         'height': 90, 'caption_columns': 200, 'audio': True, 'manual': True,
         'static_brightness': 2000},
        {'key': 'recovered-board', 'label': 'recovered board', 'channels': ['lap'],
         'height': 90, 'caption_columns': 200, 'audio': True, 'manual': True,
         'static_brightness': 2000},
        {'key': 'drift-board', 'label': 'slow drift board', 'channels': ['lap'],
         'height': 90, 'caption_columns': 200, 'audio': True, 'manual': True,
         'static_brightness': 2000},
        {'key': 'small-board', 'label': 'small sample board', 'channels': ['lap'],
         'height': 90, 'caption_columns': 200, 'audio': True, 'manual': True,
         'static_brightness': 2000},
    ],
}

# session_id, start, end
SESSIONS = [
    ('heat-sealed', 0, 500),
    ('heat-1', 500, 1500),
    ('heat-2', 1500, 2500),
    ('heat-3', 2500, 3500),
    ('heat-4', 3500, 4500),
]
OPEN = ['heat-1', 'heat-2', 'heat-3', 'heat-4']
ALL = ['heat-sealed', *OPEN]


def build_world(app):
    app.dispatch('stage-scoreboard-program', EDITION)
    app.dispatch('activate-scoreboard-program', {'edition': 1, 'epoch': 0, 'at': 0})
    for sid, start, end in SESSIONS:
        app.dispatch('register-broadcast-session', {
            'session_id': sid, 'scope': SCOPE, 'name': sid,
            'started_at': start, 'ended_at': end, 'at': start})

    seq = 0

    def add(board, at, label):
        nonlocal seq
        seq += 1
        receipt, event = f'walk-rcp-{seq:05d}', f'walk-evt-{seq:05d}'
        with app.storage.connection() as db:
            db.execute('''INSERT INTO dispatch_receipt
                (receipt, scope, segment, epoch, at, item, request_hash, result)
                VALUES (?,?,?,?,?,?,?,?)''',
                (receipt, SCOPE, SEGMENT, 1, at, board, f'walk-h{seq}', '{}'))
            if label:
                db.execute('''INSERT INTO outcome(event, receipt, label, at, received)
                    VALUES (?,?,?,?,?)''', (event, receipt, label, at + 2, at + 4))

    def pattern(board, index, goods, bads, step=12):
        start = SESSIONS[index][1]
        at = start + 60
        for _ in range(goods):
            add(board, at, GOOD)
            at += step
        for _ in range(bads):
            add(board, at, BAD)
            at += step

    # Baseline: consistently readable.
    for index in range(1, 5):
        pattern('aux-board', index, 10, 0)
    # Main board: close to baseline, one delayed per session.
    for index in range(1, 5):
        pattern('track-board', index, 9, 1)
    # Recovered board: poor early sessions, perfect latest session.
    pattern('recovered-board', 1, 2, 8)
    pattern('recovered-board', 2, 3, 7)
    pattern('recovered-board', 3, 4, 6)
    pattern('recovered-board', 4, 10, 0)
    # Slow drift: 100% -> 90% -> 80% -> 60% across the open sessions.
    for index, good in zip(range(1, 5), (10, 9, 8, 6), strict=True):
        pattern('drift-board', index, good, 10 - good)
    # Tiny sample with identical performance: must not be judged bad.
    at = SESSIONS[4][1] + 120
    for _ in range(2):
        add('small-board', at, GOOD)
        at += 12
    # Sealed session holds a terrible history for a board that is perfect
    # afterwards; sealing must keep that history out of the new review.
    pattern('sealed-only-board', 0, 0, 8)
    app.dispatch('seal-broadcast-session', {'session_id': 'heat-sealed', 'at': 4600})


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', default=str(ROOT / 'state' / 'review-walkthrough.sqlite3'))
    parser.add_argument('--review-id', default='walkthrough-001')
    args = parser.parse_args(argv)

    Path(args.db).parent.mkdir(parents=True, exist_ok=True)
    app = Application(args.db, workflow.configure, workflow.ACTIONS,
                      workflow.REPLAY_ACTIONS)
    build_world(app)

    body = {'review_id': args.review_id, 'scope': SCOPE, 'as_of': 5000,
            'sessions': ALL}
    started = time.perf_counter()
    first = app.dispatch('create-drift-review', body)[0]
    elapsed_ms = (time.perf_counter() - started) * 1000
    retry = app.dispatch('create-drift-review', body)[0]
    stored = app.dispatch('read-drift-review', {'review_id': args.review_id})[0]['review']

    print('=' * 78)
    print(f'漂移复核 {args.review_id}  ({elapsed_ms:.1f} ms readback/compute, '
          f'created={first["created"]}, retry_created={retry["created"]})')
    print('=' * 78)
    print(first['conclusion'])
    print()
    baseline = first['baseline']
    band = first['broadcast_range']
    print(f'对照基线: {baseline["key"]} ({baseline["label"]})  '
          f'可读率 {baseline["rate"]:.3f}  平滑 {baseline["smoothed_rate"]:.3f}  '
          f'来源 {baseline["source"]}')
    print(f'可播范围: 最新场次平滑可读率 >= {band["lower_rate"]:.3f} '
          f'(基线 {band["reference_rate"]:.3f} - {band["gap_bp"]}bp)')
    print(f'封存排除: {[e["session_id"] for e in first["excluded_sessions"]]}')
    print()
    for board in first['boards']:
        print(f'[{board["verdict"].upper():9s}] rank={board["rank"]} '
              f'{board["key"]:<18} N={board["labeled"]:>3} '
              f'rate={board["rate"] if board["rate"] is not None else "-"}')
        print(f'    {board["headline"]}')
    print()
    print('异常看板:', first['anomalous_boards'])
    print('可播名单:', first['broadcastable'])
    print('观察名单:', first['watch_boards'])
    print('冻结回读一致:', stored == {k: v for k, v in first.items() if k != 'created'})
    print()
    print('Full frozen report:')
    print(json.dumps(stored, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
