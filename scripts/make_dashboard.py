"""Generate the Grafana dashboard JSON (monitoring/grafana/dashboards/crm-pipeline.json).

Run: uv run python scripts/make_dashboard.py
"""

import json
from pathlib import Path
from typing import Any

DS = {"type": "prometheus", "uid": "prometheus"}
panels: list[dict[str, Any]] = []
_id = [0]


def nid() -> int:
    _id[0] += 1
    return _id[0]


def target(
    expr: str, legend: str = "", instant: bool = False, fmt: str = "time_series", ref: str = "A"
) -> dict[str, Any]:
    return {
        "datasource": DS,
        "expr": expr,
        "legendFormat": legend,
        "instant": instant,
        "range": not instant,
        "format": fmt,
        "refId": ref,
    }


def thresholds(*steps: Any) -> dict[str, Any]:
    out = [{"color": steps[0], "value": None}]
    for i in range(1, len(steps), 2):
        out.append({"color": steps[i + 1], "value": steps[i]})
    return {"mode": "absolute", "steps": out}


def stat(
    title: str,
    expr: str,
    x: int,
    y: int,
    w: int = 4,
    h: int = 4,
    unit: str = "none",
    th: dict | None = None,
    desc: str = "",
    mappings: list | None = None,
    legend: str = "",
) -> None:
    panels.append(
        {
            "id": nid(),
            "type": "stat",
            "title": title,
            "description": desc,
            "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "targets": [target(expr, legend=legend, instant=True)],
            "fieldConfig": {
                "defaults": {
                    "unit": unit,
                    "thresholds": th or thresholds("green"),
                    "color": {"mode": "thresholds"},
                    "mappings": mappings or [],
                    "noValue": "no data",
                },
                "overrides": [],
            },
            "options": {
                "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                "colorMode": "background",
                "graphMode": "none",
                "textMode": "auto",
                "justifyMode": "center",
                "orientation": "auto",
            },
        }
    )


def series(
    title: str,
    targets: list[dict[str, Any]],
    x: int,
    y: int,
    w: int = 12,
    h: int = 8,
    unit: str = "none",
    desc: str = "",
    th: dict | None = None,
) -> None:
    panels.append(
        {
            "id": nid(),
            "type": "timeseries",
            "title": title,
            "description": desc,
            "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "targets": targets,
            "fieldConfig": {
                "defaults": {
                    "unit": unit,
                    "custom": {
                        "drawStyle": "line",
                        "lineInterpolation": "stepAfter",
                        "lineWidth": 2,
                        "fillOpacity": 0,
                        "showPoints": "never",
                        "thresholdsStyle": {"mode": "line" if th else "off"},
                    },
                    "thresholds": th or thresholds("green"),
                    "color": {"mode": "palette-classic"},
                },
                "overrides": [],
            },
            "options": {
                "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                "tooltip": {"mode": "multi", "sort": "none"},
            },
        }
    )


LAG = "crm:data_lag_seconds"
WM_LAG = "crm:watermark_lag_seconds"

# --- row 1: the numbers you look at first
stat(
    "Data freshness lag",
    LAG,
    0,
    0,
    unit="s",
    th=thresholds("green", 3600, "yellow", 7200, "red"),
    desc="Source clock minus the newest record in core. Alert: > 2 h (CrmDataFreshnessLagHigh).",
)
stat(
    "Since last successful run",
    "time() - max(crm_last_success_timestamp_seconds)",
    4,
    0,
    unit="s",
    th=thresholds("green", 3900, "yellow", 7200, "red"),
    desc="Wall-clock time since a DAG run last finished with all checks passing.",
)
stat("Last run duration", "max(crm_run_duration_seconds)", 8, 0, unit="s")
stat(
    "Empty runs in a row",
    "max(crm_consecutive_empty_runs)",
    12,
    0,
    th=thresholds("green", 1, "yellow", 2, "red"),
    desc="Most recent hours that loaded zero rows. Alert: >= 2 (CrmZeroRowsTwoRuns).",
)
stat(
    "Quarantine rate (latest run)",
    "max(crm_run_quarantine_ratio)",
    16,
    0,
    unit="percentunit",
    th=thresholds("green", 0.01, "red"),
    desc="Share of records that failed the schema contract. Alert: > 1%.",
)
stat(
    "Alerts firing",
    'count(ALERTS{alertstate="firing"}) or vector(0)',
    20,
    0,
    th=thresholds("green", 1, "red"),
)

# --- row 2: which alerts
panels.append(
    {
        "id": nid(),
        "type": "table",
        "title": "Alerts (firing and pending), from Prometheus rules",
        "datasource": DS,
        "gridPos": {"x": 0, "y": 4, "w": 24, "h": 6},
        "targets": [target('ALERTS{alertstate=~"firing|pending"}', instant=True, fmt="table")],
        "transformations": [
            {
                "id": "organize",
                "options": {
                    "excludeByName": {
                        "Time": True,
                        "Value": True,
                        "__name__": True,
                        "instance": True,
                        "job": True,
                        "kind": True,
                    },
                    "indexByName": {"alertname": 0, "alertstate": 1, "severity": 2},
                },
            }
        ],
        "fieldConfig": {
            "defaults": {"custom": {"align": "auto", "cellOptions": {"type": "auto"}}},
            "overrides": [
                {
                    "matcher": {"id": "byName", "options": "alertstate"},
                    "properties": [
                        {"id": "custom.cellOptions", "value": {"type": "color-background"}},
                        {
                            "id": "mappings",
                            "value": [
                                {
                                    "type": "value",
                                    "options": {
                                        "firing": {"color": "red", "index": 0},
                                        "pending": {"color": "orange", "index": 1},
                                    },
                                }
                            ],
                        },
                    ],
                }
            ],
        },
        "options": {"showHeader": True, "footer": {"show": False}},
    }
)

# --- row 3: over time
series(
    "Rows per hourly run",
    [
        target("max(crm_run_rows_extracted)", "extracted", ref="A"),
        target("max(crm_run_rows_valid)", "valid", ref="B"),
        target("max(crm_run_rows_inserted)", "inserted", ref="C"),
        target("max(crm_run_rows_updated)", "updated", ref="D"),
        target("max(crm_run_rows_quarantined)", "quarantined", ref="E"),
    ],
    0,
    10,
    desc="Gauges for the latest run; each step is a new run.",
)
series(
    "Freshness: data lag vs watermark lag",
    [
        target(LAG, "data lag (newest record)", ref="A"),
        target(WM_LAG, "watermark lag (pipeline's claim)", ref="B"),
    ],
    12,
    10,
    unit="s",
    th=thresholds("green", 7200, "red"),
)

# --- row 4: source health + checks
series(
    "CRM API responses per second, by outcome",
    [target("sum by (outcome) (rate(crm_api_responses_total[5m]))", "{{outcome}}")],
    0,
    18,
    unit="reqps",
    desc="Scraped from the mock CRM's /metrics. 429 = rate limited, 500 = injected failure, "
    "empty_200 = the silent-failure trap.",
)
stat(
    "API errors (latest run)",
    "max(crm_run_api_errors)",
    12,
    18,
    w=4,
    h=8,
    th=thresholds("green", 1, "yellow", 50, "red"),
    desc="Non-200 responses the latest extract saw (retried by the client).",
)
stat(
    "Data-quality checks (latest run)",
    "max by (check) (crm_dq_check_passed)",
    16,
    18,
    w=8,
    h=8,
    legend="{{check}}",
    th=thresholds("red", 1, "green"),
    mappings=[
        {
            "type": "value",
            "options": {"0": {"text": "FAIL", "index": 0}, "1": {"text": "pass", "index": 1}},
        }
    ],
)

dashboard = {
    "uid": "crm-pipeline",
    "title": "CRM pipeline (synthetic data)",
    "description": "Freshness, volume, quality and alerts for crm_customers_hourly.",
    "tags": ["crm", "synthetic"],
    "timezone": "utc",
    "editable": True,
    "refresh": "30s",
    "time": {"from": "now-6h", "to": "now"},
    "schemaVersion": 39,
    "version": 1,
    "panels": panels,
    "templating": {"list": []},
    "annotations": {"list": []},
}
out = Path(__file__).resolve().parents[1] / "monitoring/grafana/dashboards/crm-pipeline.json"
out.write_text(json.dumps(dashboard, indent=2) + "\n")
print(out, len(panels), "panels")
