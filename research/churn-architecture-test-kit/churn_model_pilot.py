"""Reproducible first experiment for Evaluation Integrity Lab."""

import json
import random
import sqlite3
from datetime import date, timedelta

from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score

SEED = 31
SIZE = 3000
HOLDOUT_START = "2025-04-01"
SNAPSHOT_COLUMNS = ("customer_id", "cutoff", "window_start", "label_end", "churn")
EVENT_COLUMNS = ("event_id", "customer_id", "event_date", "available_date", "event_type")


def generate_fixture():
    rng = random.Random(SEED)
    lifecycle_rng = random.Random(SEED + 1)
    snapshots, events = [], []
    first_day = date(2025, 1, 1)
    for customer in range(SIZE):
        cutoff = first_day + timedelta(days=customer % 120)
        label_end = cutoff + timedelta(days=30)
        risk = rng.random()
        churn = int(rng.random() < 0.06 + 0.58 * risk)
        if churn:
            cancellation = cutoff + timedelta(days=lifecycle_rng.randint(1, 30))
            events.append((len(events), customer, cancellation.isoformat(),
                           cancellation.isoformat(), "cancellation"))
        billing_date = cutoff - timedelta(days=lifecycle_rng.randint(1, 30))
        billing_available = billing_date + timedelta(days=lifecycle_rng.randrange(2))
        events.append((len(events), customer, billing_date.isoformat(),
                       billing_available.isoformat(), "billing"))
        snapshots.append((customer, cutoff.isoformat(), (cutoff - timedelta(days=30)).isoformat(),
                          label_end.isoformat(), churn))
        for kind, rate in (("session", 0.7 - 0.45 * risk), ("support", 0.03 + 0.16 * risk)):
            for days_back in range(1, 31):
                if rng.random() < rate:
                    event_date = cutoff - timedelta(days=days_back)
                    available = event_date + timedelta(days=rng.randrange(2))
                    events.append((len(events), customer, event_date.isoformat(), available.isoformat(), kind))
        # A later billing reconciliation backfills a support event into the historical window.
        if rng.random() < (0.78 if churn else 0.06):
            event_date = cutoff - timedelta(days=rng.randrange(2, 15))
            available = cutoff + timedelta(days=rng.randrange(1, 14))
            events.append((len(events), customer, event_date.isoformat(), available.isoformat(), "support"))
    # The label is checkable from the lifecycle records without feeding it into features.
    cancelled = {customer: event_date for _, customer, event_date, _, kind in events
                 if kind == "cancellation"}
    assert all(
        label == int(customer in cancelled and cutoff < cancelled[customer] <= label_end)
        for customer, cutoff, _, label_end, label in snapshots
    )
    return snapshots, events


def feature_sql(corrected):
    availability = "AND e.available_date <= s.cutoff" if corrected else ""
    return f"""
        SELECT s.customer_id, s.cutoff, s.label_end, s.churn,
               SUM(CASE WHEN e.event_type = 'session' THEN 1 ELSE 0 END) AS sessions,
               SUM(CASE WHEN e.event_type = 'support' THEN 1 ELSE 0 END) AS support,
               SUM(CASE WHEN e.available_date > s.cutoff THEN 1 ELSE 0 END) AS late_events
        FROM snapshots s
        LEFT JOIN events e ON s.customer_id = e.customer_id
            AND e.event_date >= s.window_start AND e.event_date < s.cutoff
            {availability}
        GROUP BY s.customer_id, s.cutoff, s.label_end, s.churn
        ORDER BY s.customer_id
    """


def audit_evidence(rows):
    """Rows are source records contributing to the audited feature."""
    late = [row for row in rows if row[4] is not None and row[4] > row[2]]
    missing = sum(row[4] is None for row in rows)
    status = "violation" if late else "inconclusive" if missing or not rows else "clear"
    return {
        "feature": "support",
        "status": status,
        "affected_customers": len({row[1] for row in late}),
        "late_events": len(late),
        "missing_availability": missing,
        "examples": [dict(zip(("event_id", "customer_id", "prediction_date", "event_date",
                               "available_date"), row)) for row in late[:3]],
    }


def support_evidence_sql(corrected):
    availability = "AND e.available_date <= s.cutoff" if corrected else ""
    return f"""
        SELECT e.event_id, s.customer_id, s.cutoff, e.event_date, e.available_date
        FROM snapshots s JOIN events e ON s.customer_id = e.customer_id
            AND e.event_date >= s.window_start AND e.event_date < s.cutoff
            AND e.event_type = 'support' {availability}
        ORDER BY e.event_id
    """


def fit_and_score(rows):
    # Require training outcomes to mature before the first evaluation prediction.
    train = [row for row in rows if row[2] < HOLDOUT_START]
    holdout = [row for row in rows if row[1] >= HOLDOUT_START]
    model = LogisticRegression(max_iter=500)
    model.fit([row[4:6] for row in train], [row[3] for row in train])
    predictions = model.predict_proba([row[4:6] for row in holdout])[:, 1]
    return {
        "train_customers": len(train),
        "holdout_customers": len(holdout),
        "holdout_churn_rate": sum(row[3] for row in holdout) / len(holdout),
        "roc_auc": float(roc_auc_score([row[3] for row in holdout], predictions)),
    }


def run(query):
    flawed, corrected = query(feature_sql(False)), query(feature_sql(True))
    assert [tuple(row[:4]) for row in flawed] == [tuple(row[:4]) for row in corrected]
    assert all(row[6] == 0 for row in corrected)
    flawed_audit = audit_evidence(query(support_evidence_sql(False)))
    corrected_audit = audit_evidence(query(support_evidence_sql(True)))
    missing_audit = audit_evidence([(0, 0, "2025-02-01", "2025-01-30", None)])
    assert [item["status"] for item in (flawed_audit, corrected_audit, missing_audit)] == [
        "violation", "clear", "inconclusive"
    ]
    flawed_score, corrected_score = fit_and_score(flawed), fit_and_score(corrected)
    return {
        "seed": SEED,
        "customers": SIZE,
        "holdout_start": HOLDOUT_START,
        "flawed": {**flawed_score, "audit": flawed_audit},
        "corrected": {**corrected_score, "audit": corrected_audit},
        "missing_evidence_control": missing_audit,
        "auc_inflation": flawed_score["roc_auc"] - corrected_score["roc_auc"],
    }


if __name__ == "__main__":
    snapshots, events = generate_fixture()
    with sqlite3.connect(":memory:") as db:
        db.execute("CREATE TABLE snapshots (customer_id, cutoff, window_start, label_end, churn)")
        db.execute("CREATE TABLE events (event_id, customer_id, event_date, available_date, event_type)")
        db.executemany("INSERT INTO snapshots VALUES (?, ?, ?, ?, ?)", snapshots)
        db.executemany("INSERT INTO events VALUES (?, ?, ?, ?, ?)", events)
        result = run(lambda sql: db.execute(sql).fetchall())
    print(json.dumps(result, indent=2))
