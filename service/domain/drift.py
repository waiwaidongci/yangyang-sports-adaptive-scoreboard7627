"""Compatibility entry point for the cross-session drift review.

The implementation lives in :mod:`service.domain.review`; this module keeps
the alternative domain name ``drift`` importable for callers and tests that
think of the feature as drift review rather than the review artifact.
"""
from .review import (  # noqa: F401
    ACTION_CREATE,
    ACTION_LIST_REVIEWS,
    ACTION_LIST_SESSIONS,
    ACTION_READ,
    ACTION_REGISTER_SESSION,
    ACTION_SEAL_SESSION,
    Z_ONE_SIDED,
    assemble_report,
    build_finding,
    configure,
    create_review,
    list_reviews,
    list_sessions,
    load_evidence,
    read_review,
    register_session,
    resolve_sessions,
    review_settings,
    seal_session,
    two_proportion_z,
    weighted_slope,
    wilson_interval,
)
