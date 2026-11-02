"""Writes fraud.json. Edit the panels here, not in the Grafana UI (UI edits are disabled)."""

import json
from pathlib import Path

DS = {"type": "grafana-clickhouse-datasource", "uid": "clickhouse"}
TIMESERIES, TABLE = 0, 1


def panel(pid, title, kind, sql, x, y, w, h, fmt=TIMESERIES, unit=None, extra=None):
    p = {
        "id": pid,
        "title": title,
        "type": kind,
        "datasource": DS,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [
            {
                "refId": "A",
                "datasource": DS,
                "editorType": "sql",
                "format": fmt,
                "queryType": "timeseries" if fmt == TIMESERIES else "table",
                "rawSql": sql,
            }
        ],
        "fieldConfig": {"defaults": {"unit": unit} if unit else {}, "overrides": []},
        "options": {},
    }
    p.update(extra or {})
    return p


panels = [
    panel(
        1,
        "Totals (unique ids; replays of the same rows count once)",
        "stat",
        """
SELECT
  (SELECT uniqExact(transaction_id) FROM fraud.transactions) AS transactions,
  (SELECT count() FROM fraud.decisions FINAL) AS decisions,
  (SELECT count() FROM fraud.alerts FINAL) AS alerts,
  (SELECT count() FROM fraud.labels FINAL) AS labels,
  (SELECT count() FROM fraud.dlq) AS dlq""",
        0,
        0,
        24,
        4,
        fmt=TABLE,
        extra={
            "options": {
                "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                "colorMode": "value",
                "graphMode": "none",
                "textMode": "value_and_name",
            }
        },
    ),
    panel(
        2,
        "Events/s into ClickHouse",
        "timeseries",
        """
SELECT toStartOfSecond(ingested_at) AS time, count() AS transactions
FROM fraud.transactions WHERE $__timeFilter_ms(ingested_at)
GROUP BY time ORDER BY time""",
        0,
        4,
        12,
        8,
        unit="short",
    ),
    panel(
        3,
        "Decisions by type",
        "timeseries",
        """
SELECT toStartOfSecond(ingested_at) AS time,
  countIf(decision = 'approve') AS approve,
  countIf(decision = 'review') AS review,
  countIf(decision = 'decline') AS decline
FROM fraud.decisions WHERE $__timeFilter_ms(ingested_at)
GROUP BY time ORDER BY time""",
        12,
        4,
        12,
        8,
        unit="short",
        extra={
            "fieldConfig": {
                "defaults": {
                    "custom": {"drawStyle": "bars", "stacking": {"mode": "normal"}, "fillOpacity": 80}
                },
                "overrides": [],
            }
        },
    ),
    panel(
        4,
        "Decision latency (produced_at to decided_at)",
        "timeseries",
        """
SELECT toStartOfInterval(decided_at, INTERVAL 5 SECOND) AS time,
  quantile(0.50)(latency_ms) AS p50,
  quantile(0.95)(latency_ms) AS p95,
  quantile(0.99)(latency_ms) AS p99
FROM fraud.decision_latency WHERE $__timeFilter_ms(decided_at)
GROUP BY time ORDER BY time""",
        0,
        12,
        12,
        8,
        unit="ms",
    ),
    panel(
        5,
        "Visibility latency (produced_at to queryable)",
        "timeseries",
        """
SELECT toStartOfInterval(ingested_at, INTERVAL 5 SECOND) AS time,
  quantile(0.50)(latency_ms) AS p50,
  quantile(0.95)(latency_ms) AS p95
FROM fraud.visibility_latency WHERE $__timeFilter_ms(ingested_at)
GROUP BY time ORDER BY time""",
        12,
        12,
        12,
        8,
        unit="ms",
    ),
    panel(
        6,
        "Latest 20 alerts",
        "table",
        """
SELECT created_at, rule, transaction_id, substring(card_id, 1, 12) AS card, details
FROM fraud.alerts FINAL ORDER BY created_at DESC LIMIT 20""",
        0,
        20,
        24,
        8,
        fmt=TABLE,
    ),
]

dashboard = {
    "uid": "fraud-pipeline",
    "title": "Fraud pipeline",
    "editable": False,
    "refresh": "2s",
    "time": {"from": "now-5m", "to": "now"},
    "timepicker": {"refresh_intervals": ["1s", "5s", "10s", "30s", "1m"]},
    "schemaVersion": 39,
    "panels": panels,
}

Path(__file__).with_name("fraud.json").write_text(json.dumps(dashboard, indent=2) + "\n")
