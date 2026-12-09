"""Wire the operator's actions to publication, input, and exposure transactions."""
from . import dispatch, editions, events, live_sources, review, strategy


def configure(db):
    editions.configure(db)
    live_sources.configure(db)
    dispatch.configure(db)
    events.configure(db)
    review.configure(db)


def publish(db, data):
    return editions.move(db, data, dispatch.gate if strategy.SHADOW else None)


def source_view(db, data):
    scope = editions.identifier(data['scope'], 'scope')
    at = editions.integer(data['at'], 'at')
    active = editions.active(db)
    return {'epoch': active['epoch'], 'edition': active['edition'], 'scope': scope,
            'sources': {key: live_sources.view(db, scope, key, at, active['ttl']) for key in active['entries']}}


ACTIONS = {
    strategy.ACTIONS['stage']: lambda db, data: editions.stage(db, data, strategy),
    strategy.ACTIONS['publish']: publish,
    strategy.ACTIONS['bind']: live_sources.binding,
    strategy.ACTIONS['observe']: lambda db, data: live_sources.ingest(db, data, strategy),
    strategy.ACTIONS['decide']: lambda db, data: dispatch.run(db, data, strategy),
    strategy.ACTIONS['feedback']: lambda db, data: events.attribute(db, data, strategy),
    'active-edition': lambda db, data: editions.active(db),
    'edition-history': editions.history,
    'edition-changes': editions.changes,
    'activation-at': editions.by_time,
    'edition-quarantine': editions.quarantine,
    'restore-edition': lambda db, data: editions.move(db, data, restore=True),
    'inspect-source': live_sources.report,
    'inspect-frame': live_sources.frame,
    'source-readiness': lambda db, data: live_sources.readiness(db, data, editions.active(db)),
    'observe-scope': source_view,
    'decision-preview': lambda db, data: strategy.preview(data),
    'read-decision-receipt': dispatch.review,
    'compare-receipt-inputs': dispatch.changes_since_receipt,
    'read-feedback-timeline': events.timeline,
    'read-feedback-summary': lambda db, data: events.summary(db, data, strategy),
    'unresolved-feedback': lambda db, data: events.unresolved(db, data, strategy),
    'sample-outcomes': lambda db, data: events.sample(db, data, strategy),
    # Cross-session readable drift review (跨场次可读漂移复核).
    review.ACTION_REGISTER_SESSION: review.register_session,
    review.ACTION_SEAL_SESSION: review.seal_session,
    review.ACTION_LIST_SESSIONS: review.list_sessions,
    review.ACTION_CREATE: review.create_review,
    review.ACTION_READ: review.read_review,
    review.ACTION_LIST_REVIEWS: review.list_reviews,
    # Naming aliases: same handlers and the same numbered storage, so retry
    # semantics and frozen history are identical under either name.
    'register-session': review.register_session,
    'seal-session': review.seal_session,
    'list-sessions': review.list_sessions,
    'run-drift-review': review.create_review,
    'review-drift': review.create_review,
    'create-review': review.create_review,
    'read-review': review.read_review,
    'get-drift-review': review.read_review,
}
if strategy.SHADOW:
    ACTIONS['mirror-search-query'] = lambda db, data: dispatch.mirror(db, data, strategy)

REPLAY_ACTIONS = {strategy.ACTIONS[action] for action in ('stage', 'publish', 'bind', 'observe', 'feedback')}
REPLAY_ACTIONS.update({review.ACTION_REGISTER_SESSION, review.ACTION_SEAL_SESSION,
                       review.ACTION_CREATE})
