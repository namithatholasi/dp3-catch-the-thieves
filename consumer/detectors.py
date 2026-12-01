"""
Fraud detectors for patterns 1-4.

Each check takes one swipe (a dict) and the Redis client, and returns a list of alerts.
An alert is a dict like {"pattern": "card_testing", "card_id": ..., "txn_ids": [...], "event_time": ...}.
main.py adds the round_id and writes each alert to the fraud-alerts topic.

Placeholders for now: the detectors are filled in one pattern at a time in later steps.
"""


def check_swipe(swipe, r):
    """Run every detector on one new (non-duplicate) swipe. Returns a list of alerts."""
    alerts = []
    return alerts


def check_at_eos(r):
    """At EOS every late swipe has arrived: check anything still waiting. Returns a list of alerts."""
    alerts = []
    return alerts
