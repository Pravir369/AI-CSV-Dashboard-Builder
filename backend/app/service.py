import json
import math
import random
import secrets
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

import requests
from sqlalchemy.orm import Session

from .models import PipelineMetric, PipelineJobRun, DataIncident, DataIncidentActionLog, DataIncidentApproval


METRIC_NAMES = ["sessions", "revenue", "conversion_rate"]
DIMENSIONS = ["global", "country=US", "country=IN", "source=organic", "source=paid"]
JOB_NAMES = ["ingest_raw", "transform_clean", "aggregate_daily"]

OLLAMA_BASE_URL = "http://localhost:11434"
OLLAMA_MODEL = "qwen2.5:3b"
OLLAMA_TIMEOUT_SECONDS = 90
SUPPRESSION_WINDOW_HOURS = 24

METRIC_RULES: Dict[str, Dict[str, float]] = {
    "sessions": {"z_threshold": 2.4, "rel_threshold": 0.18},
    "revenue": {"z_threshold": 2.6, "rel_threshold": 0.22},
    "conversion_rate": {"z_threshold": 2.0, "rel_threshold": 0.12},
}

VALID_ACTION_TYPES = {"rerun_job", "backfill_date", "alert_human"}
ROLE_RANK = {"viewer": 0, "operator": 1, "admin": 2}

PIPELINE_NODES = [
    {"id": "ingest_raw", "label": "Ingest Raw Events", "kind": "job"},
    {"id": "transform_clean", "label": "Transform & Clean", "kind": "job"},
    {"id": "aggregate_daily", "label": "Aggregate Daily Models", "kind": "job"},
    {"id": "semantic_metrics", "label": "Semantic Metrics Layer", "kind": "dataset"},
    {"id": "bi_dashboard", "label": "BI Dashboards", "kind": "consumer"},
]
PIPELINE_EDGES = [
    ("ingest_raw", "transform_clean"),
    ("transform_clean", "aggregate_daily"),
    ("aggregate_daily", "semantic_metrics"),
    ("semantic_metrics", "bi_dashboard"),
]
BLAST_RADIUS_MAP = {
    "sessions": ["ingest_raw", "transform_clean", "aggregate_daily", "semantic_metrics", "bi_dashboard"],
    "revenue": ["transform_clean", "aggregate_daily", "semantic_metrics", "bi_dashboard"],
    "conversion_rate": ["aggregate_daily", "semantic_metrics", "bi_dashboard"],
}


def call_ollama(prompt: str) -> str:
    url = f"{OLLAMA_BASE_URL}/api/generate"
    payload = {
        "model": OLLAMA_MODEL,
        "prompt": prompt,
        "stream": False,
        "options": {"temperature": 0.4, "num_predict": 500},
    }
    r = requests.post(url, json=payload, timeout=OLLAMA_TIMEOUT_SECONDS)
    r.raise_for_status()
    return r.json().get("response", "").strip()


def bootstrap_synthetic_data(db: Session, days: int = 90, seed: int = 7) -> Dict[str, Any]:
    random.seed(seed)
    db.query(DataIncidentApproval).delete()
    db.query(DataIncidentActionLog).delete()
    db.query(DataIncident).delete()
    db.query(PipelineJobRun).delete()
    db.query(PipelineMetric).delete()
    db.commit()

    start_dt = date.today() - timedelta(days=max(14, days - 1))
    metric_count = 0
    run_count = 0

    for offset in range(days):
        day = start_dt + timedelta(days=offset)
        weekday = day.weekday()
        day_factor = 1.2 if weekday in (1, 2, 3) else 0.86 if weekday in (5, 6) else 1.0
        growth_factor = 1.0 + (offset / max(1, days)) * 0.2

        for dim in DIMENSIONS:
            dim_factor = 1.0
            if dim == "country=US":
                dim_factor = 1.33
            elif dim == "country=IN":
                dim_factor = 0.93
            elif dim == "source=organic":
                dim_factor = 1.12
            elif dim == "source=paid":
                dim_factor = 0.95

            sessions = int(max(30, 1550 * day_factor * growth_factor * dim_factor + random.gauss(0, 145)))
            conv = max(1.0, min(12.0, 3.7 + random.gauss(0, 0.5) + (0.35 if dim == "source=paid" else 0.0)))
            revenue = int(max(120, sessions * conv * (4.0 + random.gauss(0, 0.4))))

            for metric_name, value in (
                ("sessions", sessions),
                ("revenue", revenue),
                ("conversion_rate", int(conv * 100)),
            ):
                db.add(
                    PipelineMetric(
                        metric_date=day.isoformat(),
                        metric_name=metric_name,
                        dimension_key=dim,
                        metric_value=value,
                    )
                )
                metric_count += 1

        for job_name in JOB_NAMES:
            status = "success"
            err = None
            duration = random.randint(13000, 165000)
            if random.random() < 0.04:
                status = "failed"
                err = f"{job_name} transient failure: timeout on shard-{random.randint(1,5)}"
                duration = random.randint(3000, 22000)
            db.add(
                PipelineJobRun(
                    job_name=job_name,
                    run_date=day.isoformat(),
                    status=status,
                    duration_ms=duration,
                    error_message=err,
                    details_json=json.dumps({"owner": "data-platform", "retryable": status == "failed"}),
                )
            )
            run_count += 1

    latest_day = date.today().isoformat()
    drop_target = (
        db.query(PipelineMetric)
        .filter(
            PipelineMetric.metric_date == latest_day,
            PipelineMetric.metric_name == "sessions",
            PipelineMetric.dimension_key == "source=paid",
        )
        .first()
    )
    if drop_target:
        drop_target.metric_value = max(80, int(drop_target.metric_value * 0.34))

    db.commit()
    return {
        "ok": True,
        "days_seeded": days,
        "metrics_inserted": metric_count,
        "job_runs_inserted": run_count,
        "anomaly_injected": {"date": latest_day, "metric": "sessions", "dimension": "source=paid"},
    }


def _series_for(db: Session, metric_name: str, dimension_key: str) -> List[Tuple[str, int]]:
    rows = (
        db.query(PipelineMetric)
        .filter(PipelineMetric.metric_name == metric_name, PipelineMetric.dimension_key == dimension_key)
        .order_by(PipelineMetric.metric_date.asc())
        .all()
    )
    return [(r.metric_date, r.metric_value) for r in rows]


def _mean(values: List[float]) -> float:
    if not values:
        return 0.0
    return sum(values) / len(values)


def _sample_std(values: List[float], mean_value: float) -> float:
    if len(values) < 2:
        return 1.0
    var = sum((x - mean_value) ** 2 for x in values) / max(1, len(values) - 1)
    return math.sqrt(var) if var > 1e-9 else 1.0


def _parse_day(day_text: str) -> date:
    return datetime.strptime(day_text, "%Y-%m-%d").date()


def _seasonal_baseline(series: List[Tuple[str, int]]) -> List[float]:
    latest_date = _parse_day(series[-1][0])
    out: List[float] = []
    # Look back up to five weeks for same-weekday behavior.
    for day_text, value in series[:-1]:
        current = _parse_day(day_text)
        gap = (latest_date - current).days
        if 7 <= gap <= 35 and current.weekday() == latest_date.weekday():
            out.append(float(value))
    return out[-5:]


def _build_diagnostics(
    metric_name: str,
    dimension_key: str,
    series: List[Tuple[str, int]],
) -> Dict[str, Any] | None:
    if len(series) < 21:
        return None

    dates, values = zip(*series)
    latest = float(values[-1])
    short_baseline = [float(v) for v in values[-8:-1]]
    seasonal = _seasonal_baseline(series)
    short_mean = _mean(short_baseline)
    seasonal_mean = _mean(seasonal) if seasonal else short_mean
    blended_mean = short_mean * 0.55 + seasonal_mean * 0.45

    baseline_pool = short_baseline + seasonal
    baseline_std = _sample_std(baseline_pool, _mean(baseline_pool))
    z = (latest - blended_mean) / baseline_std
    rel = (latest - blended_mean) / max(1.0, abs(blended_mean))

    rules = METRIC_RULES.get(metric_name, {"z_threshold": 2.5, "rel_threshold": 0.2})
    if abs(z) < rules["z_threshold"] and abs(rel) < rules["rel_threshold"]:
        return None

    direction = "drop" if rel < 0 else "spike"
    severity = "high" if abs(z) >= (rules["z_threshold"] + 1.1) else "medium" if abs(z) >= (rules["z_threshold"] + 0.5) else "low"

    evidence = [
        f"Latest value: {latest:.2f}",
        f"Blended baseline: {blended_mean:.2f}",
        f"Deviation: {rel * 100:.1f}%",
        f"Z-score: {z:.2f}",
        f"Seasonal baseline points: {len(seasonal)}",
    ]
    return {
        "metric_name": metric_name,
        "dimension_key": dimension_key,
        "incident_date": dates[-1],
        "title": f"{metric_name} {direction} detected ({dimension_key})",
        "severity": severity,
        "latest_value": latest,
        "baseline_mean": blended_mean,
        "baseline_short_mean": short_mean,
        "baseline_seasonal_mean": seasonal_mean,
        "baseline_std": baseline_std,
        "z_score": z,
        "relative_change": rel,
        "detection_method": "seasonal_weighted_zscore",
        "why_flagged": (
            f"{metric_name} for {dimension_key} moved {rel * 100:.1f}% from weighted baseline with z={z:.2f}, "
            f"exceeding thresholds z>={rules['z_threshold']:.1f} or rel>={rules['rel_threshold'] * 100:.1f}%."
        ),
        "evidence_snippets": evidence,
    }


def _extract_json_object(raw: str) -> Dict[str, Any] | None:
    s = raw.find("{")
    e = raw.rfind("}")
    if s == -1 or e == -1 or e <= s:
        return None
    try:
        parsed = json.loads(raw[s : e + 1])
        return parsed if isinstance(parsed, dict) else None
    except Exception:
        return None


def _validated_actions(actions_raw: Any, incident_date: str) -> List[Dict[str, Any]]:
    if not isinstance(actions_raw, list):
        actions_raw = []
    allowed_types = {"rerun_job", "backfill_date", "alert_human"}
    out: List[Dict[str, Any]] = []
    for item in actions_raw:
        if not isinstance(item, dict):
            continue
        action_type = str(item.get("type", "")).strip()
        if action_type not in allowed_types:
            continue
        out.append(
            {
                "type": action_type,
                "target": str(item.get("target") or ("aggregate_daily" if action_type == "rerun_job" else incident_date)),
                "reason": str(item.get("reason") or "No reason provided by analyzer."),
                "priority": str(item.get("priority") or "medium").lower(),
                "risk_level": str(item.get("risk_level") or "medium").lower(),
                "expected_impact": str(item.get("expected_impact") or "Stabilize incident trajectory."),
                "why": str(item.get("why") or "Recommended based on anomaly diagnostics and job state."),
            }
        )
    if out:
        return out
    return [
        {
            "type": "rerun_job",
            "target": "aggregate_daily",
            "reason": "Recompute downstream aggregates after anomaly.",
            "priority": "high",
            "risk_level": "low",
            "expected_impact": "Restore metric consistency for impacted day.",
            "why": "Reruns are low-risk and directly address stale aggregate artifacts.",
        },
        {
            "type": "backfill_date",
            "target": incident_date,
            "reason": "Repair potential partition/data freshness gaps.",
            "priority": "medium",
            "risk_level": "medium",
            "expected_impact": "Repair incomplete records in historical partition.",
            "why": "Backfill is appropriate when ingestion or transform lag is suspected.",
        },
        {
            "type": "alert_human",
            "target": "data-oncall",
            "reason": "Escalate if anomaly persists after first remediation pass.",
            "priority": "medium",
            "risk_level": "low",
            "expected_impact": "Shortens time-to-resolution for stubborn incidents.",
            "why": "Human review is required if automated steps do not normalize trends.",
        },
    ]


def _analyze_with_ollama(anomaly: Dict[str, Any], jobs: List[Dict[str, Any]], correlation_signals: List[str]) -> Dict[str, Any]:
    prompt = (
        "You are a senior data reliability engineer for analytics pipelines.\n"
        "Respond with STRICT JSON only using this schema:\n"
        "{\n"
        '  "summary": "string",\n'
        '  "confidence": 0.0,\n'
        '  "likely_causes": [{"cause":"string","confidence":0.0,"evidence":"string"}],\n'
        '  "evidence_snippets": ["string"],\n'
        '  "actions": [{"type":"rerun_job|backfill_date|alert_human","target":"string","reason":"string","priority":"low|medium|high","risk_level":"low|medium|high","expected_impact":"string","why":"string"}]\n'
        "}\n"
        "Rules:\n"
        "- Confidence values must be 0.0 to 1.0.\n"
        "- Use only allowed action types.\n"
        "- Evidence must tie directly to anomaly stats or recent job outcomes.\n\n"
        f"Incident:\n{json.dumps(anomaly, indent=2)}\n\n"
        f"Recent Jobs:\n{json.dumps(jobs, indent=2)}\n"
        f"Correlation Signals:\n{json.dumps(correlation_signals, indent=2)}\n"
    )
    try:
        raw = call_ollama(prompt)
    except Exception:
        raw = "{}"

    parsed = _extract_json_object(raw) or {}
    summary = str(parsed.get("summary") or "Significant metric deviation detected and requires operator attention.")
    confidence_raw = parsed.get("confidence", 0.58)
    try:
        confidence = min(1.0, max(0.0, float(confidence_raw)))
    except Exception:
        confidence = 0.58

    likely_causes_raw = parsed.get("likely_causes", [])
    likely_causes: List[Dict[str, Any]] = []
    if isinstance(likely_causes_raw, list):
        for item in likely_causes_raw[:5]:
            if not isinstance(item, dict):
                continue
            try:
                c_score = min(1.0, max(0.0, float(item.get("confidence", 0.45))))
            except Exception:
                c_score = 0.45
            likely_causes.append(
                {
                    "cause": str(item.get("cause") or "Potential upstream data quality or delay issue."),
                    "confidence": c_score,
                    "evidence": str(item.get("evidence") or "Derived from anomaly diagnostics and job status patterns."),
                }
            )
    if not likely_causes:
        likely_causes = [
            {
                "cause": "Potential ingestion or upstream freshness disruption.",
                "confidence": 0.62,
                "evidence": "Incident exhibits a significant drop relative to weighted baseline.",
            },
            {
                "cause": "Downstream aggregation instability.",
                "confidence": 0.48,
                "evidence": "Common remediation path is rerun + partition repair.",
            },
        ]

    evidence_snippets = parsed.get("evidence_snippets", [])
    if not isinstance(evidence_snippets, list):
        evidence_snippets = []
    normalized_evidence = [str(x) for x in evidence_snippets if str(x).strip()][:6]
    if not normalized_evidence:
        normalized_evidence = list(anomaly.get("evidence_snippets", []))[:5]
    normalized_evidence.extend(correlation_signals[:2])

    actions = _validated_actions(parsed.get("actions"), anomaly["incident_date"])
    structured = {
        "summary": summary,
        "confidence": confidence,
        "likely_causes": likely_causes,
        "evidence_snippets": normalized_evidence,
        "actions": actions,
    }
    return {"analysis": raw, "structured": structured}


def _correlation_signals(
    db: Session,
    dimension: str,
) -> List[str]:
    signals: List[str] = []
    series_map: Dict[str, List[Tuple[str, int]]] = {
        metric: _series_for(db, metric, dimension) for metric in METRIC_NAMES
    }
    if not all(len(series_map[m]) >= 21 for m in METRIC_NAMES):
        return signals

    diagnostics = {metric: _build_diagnostics(metric, dimension, series_map[metric]) for metric in METRIC_NAMES}
    s = diagnostics.get("sessions")
    r = diagnostics.get("revenue")
    c = diagnostics.get("conversion_rate")
    if not s or not r or not c:
        return signals

    s_rel = float(s["relative_change"])
    r_rel = float(r["relative_change"])
    c_rel = float(c["relative_change"])

    if s_rel < -0.2 and c_rel > -0.04:
        signals.append(
            "Sessions dropped materially while conversion remained stable; this may indicate tracking/sessionization disruption rather than demand collapse."
        )
    if r_rel > 0.18 and s_rel < 0.02:
        signals.append(
            "Revenue rose without corresponding session growth; investigate pricing/order-value outliers or duplicated revenue events."
        )
    if abs(s_rel) > 0.18 and abs(r_rel) < 0.06:
        signals.append(
            "Sessions and revenue decoupled; check funnel event integrity and attribution joins."
        )
    return signals


def run_monitor_cycle(db: Session) -> Dict[str, Any]:
    anomalies: List[Dict[str, Any]] = []
    scanned = 0
    for metric in METRIC_NAMES:
        for dim in DIMENSIONS:
            scanned += 1
            out = _build_diagnostics(metric, dim, _series_for(db, metric, dim))
            if out:
                anomalies.append(out)

    anomalies.sort(key=lambda x: abs(x["z_score"]), reverse=True)
    recent_jobs = db.query(PipelineJobRun).order_by(PipelineJobRun.created_at.desc()).limit(12).all()
    recent_payload = [
        {"job_name": j.job_name, "run_date": j.run_date, "status": j.status, "error_message": j.error_message}
        for j in recent_jobs
    ]

    created = 0
    for anomaly in anomalies[:10]:
        exists = (
            db.query(DataIncident)
            .filter(
                DataIncident.metric_name == anomaly["metric_name"],
                DataIncident.dimension_key == anomaly["dimension_key"],
                DataIncident.status != "resolved",
                DataIncident.created_at >= datetime.utcnow() - timedelta(hours=SUPPRESSION_WINDOW_HOURS),
            )
            .first()
        )
        if exists:
            continue
        correlation = _correlation_signals(db, anomaly["dimension_key"])
        llm = _analyze_with_ollama(anomaly, recent_payload, correlation)
        diagnosis = {
            **anomaly,
            "correlation_signals": correlation,
            "analysis_confidence": llm["structured"]["confidence"],
            "likely_causes": llm["structured"]["likely_causes"],
            "evidence_snippets": llm["structured"]["evidence_snippets"],
        }
        incident = DataIncident(
            status="open",
            severity=anomaly["severity"],
            metric_name=anomaly["metric_name"],
            dimension_key=anomaly["dimension_key"],
            incident_date=anomaly["incident_date"],
            title=anomaly["title"],
            summary=(
                f"{anomaly['metric_name']} changed by {anomaly['relative_change'] * 100:.1f}% vs baseline "
                f"(z={anomaly['z_score']:.2f}) for {anomaly['dimension_key']}."
            ),
            diagnosis_json=json.dumps(diagnosis),
            llm_analysis=llm["structured"]["summary"],
            llm_actions_json=json.dumps({"actions": llm["structured"]["actions"]}),
        )
        db.add(incident)
        created += 1
    db.commit()
    return {"ok": True, "scanned_series": scanned, "candidate_anomalies": len(anomalies), "incidents_created": created}


def dashboard_snapshot(db: Session) -> Dict[str, Any]:
    days = sorted({d[0] for d in db.query(PipelineMetric.metric_date).all()})[-14:]
    chart = []
    for day in days:
        row = {"date": day}
        for metric in METRIC_NAMES:
            m = (
                db.query(PipelineMetric)
                .filter(
                    PipelineMetric.metric_date == day,
                    PipelineMetric.metric_name == metric,
                    PipelineMetric.dimension_key == "global",
                )
                .first()
            )
            row[metric] = m.metric_value if m else 0
        chart.append(row)

    incidents = db.query(DataIncident).filter(DataIncident.status != "resolved").order_by(DataIncident.created_at.desc()).limit(20).all()
    jobs = db.query(PipelineJobRun).order_by(PipelineJobRun.created_at.desc()).limit(20).all()

    success_jobs = sum(1 for j in jobs if j.status == "success")
    failed_jobs = sum(1 for j in jobs if j.status == "failed")

    return {
        "metrics_chart": chart,
        "summary": {
            "open_incidents": len(incidents),
            "recent_job_success": success_jobs,
            "recent_job_failed": failed_jobs,
            "last_monitor_run_at": datetime.utcnow().isoformat(),
        },
        "open_incidents": [
            {
                "incident_id": i.incident_id,
                "created_at": i.created_at.isoformat() if i.created_at else None,
                "status": i.status,
                "severity": i.severity,
                "metric_name": i.metric_name,
                "dimension_key": i.dimension_key,
                "incident_date": i.incident_date,
                "title": i.title,
                "summary": i.summary,
                "analysis_confidence": (
                    (json.loads(i.diagnosis_json) if i.diagnosis_json else {}).get("analysis_confidence")
                ),
                "recommended_actions": (json.loads(i.llm_actions_json).get("actions", []) if i.llm_actions_json else []),
            }
            for i in incidents
        ],
        "recent_jobs": [
            {
                "run_id": j.run_id,
                "job_name": j.job_name,
                "run_date": j.run_date,
                "status": j.status,
                "duration_ms": j.duration_ms,
                "error_message": j.error_message,
            }
            for j in jobs
        ],
    }


def incident_detail(db: Session, incident_id: str) -> Dict[str, Any] | None:
    i = db.query(DataIncident).filter(DataIncident.incident_id == incident_id).first()
    if not i:
        return None
    logs = (
        db.query(DataIncidentActionLog)
        .filter(DataIncidentActionLog.incident_id == incident_id)
        .order_by(DataIncidentActionLog.created_at.desc())
        .all()
    )
    approvals = (
        db.query(DataIncidentApproval)
        .filter(DataIncidentApproval.incident_id == incident_id)
        .order_by(DataIncidentApproval.created_at.desc())
        .all()
    )
    diagnosis = json.loads(i.diagnosis_json) if i.diagnosis_json else {}
    return {
        "incident_id": i.incident_id,
        "created_at": i.created_at.isoformat() if i.created_at else None,
        "updated_at": i.updated_at.isoformat() if i.updated_at else None,
        "status": i.status,
        "severity": i.severity,
        "metric_name": i.metric_name,
        "dimension_key": i.dimension_key,
        "incident_date": i.incident_date,
        "title": i.title,
        "summary": i.summary,
        "diagnosis": diagnosis,
        "analysis": i.llm_analysis,
        "analysis_confidence": diagnosis.get("analysis_confidence"),
        "likely_causes": diagnosis.get("likely_causes", []),
        "evidence_snippets": diagnosis.get("evidence_snippets", []),
        "why_flagged": diagnosis.get("why_flagged"),
        "correlation_signals": diagnosis.get("correlation_signals", []),
        "recommended_actions": json.loads(i.llm_actions_json).get("actions", []) if i.llm_actions_json else [],
        "action_logs": [
            {
                "action_id": l.action_id,
                "action_type": l.action_type,
                "payload": json.loads(l.action_payload_json) if l.action_payload_json else {},
                "result": l.result,
                "notes": l.notes,
                "created_at": l.created_at.isoformat() if l.created_at else None,
            }
            for l in logs
        ],
        "approvals": [
            {
                "approval_id": a.approval_id,
                "action_type": a.action_type,
                "payload": json.loads(a.action_payload_json) if a.action_payload_json else {},
                "requested_by_role": a.requested_by_role,
                "approved_by_role": a.approved_by_role,
                "status": a.status,
                "approval_token": a.approval_token if a.status == "approved" else None,
                "notes": a.notes,
                "created_at": a.created_at.isoformat() if a.created_at else None,
                "updated_at": a.updated_at.isoformat() if a.updated_at else None,
            }
            for a in approvals
        ],
    }


def _run_action(db: Session, incident: DataIncident, action_type: str, payload: Dict[str, Any], mode: str) -> Dict[str, Any]:
    if action_type not in VALID_ACTION_TYPES:
        return {"ok": False, "error": f"Unsupported action type: {action_type}"}

    note_prefix = "Executed" if mode == "executed" else "Simulated"
    note = {
        "rerun_job": f"{note_prefix} rerun queued.",
        "backfill_date": f"{note_prefix} backfill started.",
        "alert_human": f"{note_prefix} on-call alert sent.",
    }.get(action_type, f"{note_prefix} action completed.")

    db.add(
        DataIncidentActionLog(
            incident_id=incident.incident_id,
            action_type=action_type,
            action_payload_json=json.dumps(payload or {}),
            result=mode,
            notes=note,
        )
    )
    if action_type in ("rerun_job", "backfill_date"):
        incident.status = "acknowledged"
    if payload.get("resolve"):
        incident.status = "resolved"
    db.commit()
    return {
        "ok": True,
        "incident_id": incident.incident_id,
        "status": incident.status,
        "simulated_action": {"type": action_type, "payload": payload, "notes": note, "mode": mode},
    }


def simulate_action(db: Session, incident_id: str, action_type: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    i = db.query(DataIncident).filter(DataIncident.incident_id == incident_id).first()
    if not i:
        return {"ok": False, "error": "Incident not found"}
    return _run_action(db, i, action_type, payload, mode="simulated")


def create_approval_request(
    db: Session, incident_id: str, action_type: str, payload: Dict[str, Any], requested_by_role: str, notes: str = ""
) -> Dict[str, Any]:
    if action_type not in VALID_ACTION_TYPES:
        return {"ok": False, "error": "Invalid action_type"}
    incident = db.query(DataIncident).filter(DataIncident.incident_id == incident_id).first()
    if not incident:
        return {"ok": False, "error": "Incident not found"}

    existing = (
        db.query(DataIncidentApproval)
        .filter(
            DataIncidentApproval.incident_id == incident_id,
            DataIncidentApproval.action_type == action_type,
            DataIncidentApproval.status == "pending",
        )
        .first()
    )
    if existing:
        return {"ok": False, "error": "Pending approval already exists for this action"}

    approval = DataIncidentApproval(
        incident_id=incident_id,
        action_type=action_type,
        action_payload_json=json.dumps(payload or {}),
        requested_by_role=requested_by_role,
        status="pending",
        approval_token=secrets.token_hex(16),
        notes=notes,
    )
    db.add(approval)
    db.commit()
    return {"ok": True, "approval_id": approval.approval_id, "status": approval.status}


def decide_approval(
    db: Session, incident_id: str, approval_id: str, approve: bool, approver_role: str, notes: str = ""
) -> Dict[str, Any]:
    approval = (
        db.query(DataIncidentApproval)
        .filter(DataIncidentApproval.incident_id == incident_id, DataIncidentApproval.approval_id == approval_id)
        .first()
    )
    if not approval:
        return {"ok": False, "error": "Approval not found"}
    if approval.status not in ("pending", "approved"):
        return {"ok": False, "error": f"Approval already finalized with status={approval.status}"}
    approval.status = "approved" if approve else "rejected"
    approval.approved_by_role = approver_role
    approval.notes = notes or approval.notes
    db.commit()
    return {"ok": True, "approval_id": approval.approval_id, "status": approval.status}


def execute_approved_action(db: Session, incident_id: str, approval_id: str, approval_token: str) -> Dict[str, Any]:
    incident = db.query(DataIncident).filter(DataIncident.incident_id == incident_id).first()
    if not incident:
        return {"ok": False, "error": "Incident not found"}

    approval = (
        db.query(DataIncidentApproval)
        .filter(DataIncidentApproval.incident_id == incident_id, DataIncidentApproval.approval_id == approval_id)
        .first()
    )
    if not approval:
        return {"ok": False, "error": "Approval not found"}
    if approval.status != "approved":
        return {"ok": False, "error": "Approval is not in approved state"}
    if approval.approval_token != approval_token:
        return {"ok": False, "error": "Invalid approval token"}

    payload = json.loads(approval.action_payload_json) if approval.action_payload_json else {}
    out = _run_action(db, incident, approval.action_type, payload, mode="executed")
    if out.get("ok"):
        approval.status = "executed"
        db.commit()
    return out


def topology_snapshot(db: Session, focus_incident_id: Optional[str] = None) -> Dict[str, Any]:
    latest_jobs = db.query(PipelineJobRun).order_by(PipelineJobRun.created_at.desc()).limit(50).all()
    latest_for_job: Dict[str, PipelineJobRun] = {}
    for run in latest_jobs:
        if run.job_name not in latest_for_job:
            latest_for_job[run.job_name] = run

    node_status: Dict[str, str] = {}
    for node in PIPELINE_NODES:
        node_id = node["id"]
        if node_id in JOB_NAMES:
            latest = latest_for_job.get(node_id)
            if not latest:
                node_status[node_id] = "unknown"
            else:
                node_status[node_id] = "healthy" if latest.status == "success" else "degraded"
        else:
            node_status[node_id] = "healthy"

    if focus_incident_id:
        incidents = db.query(DataIncident).filter(DataIncident.incident_id == focus_incident_id).all()
    else:
        incidents = db.query(DataIncident).filter(DataIncident.status != "resolved").all()

    blast_nodes: List[str] = []
    blast_reasons: List[str] = []
    for incident in incidents:
        impacted = BLAST_RADIUS_MAP.get(incident.metric_name, ["aggregate_daily", "semantic_metrics", "bi_dashboard"])
        blast_nodes.extend(impacted)
        blast_reasons.append(f"{incident.metric_name} anomaly ({incident.dimension_key}) may impact {', '.join(impacted[-2:])}.")

    blast_unique = sorted(set(blast_nodes))
    for node_id in blast_unique:
        if node_status.get(node_id) == "healthy":
            node_status[node_id] = "at_risk"

    return {
        "nodes": [{**node, "status": node_status.get(node["id"], "unknown"), "in_blast_radius": node["id"] in blast_unique} for node in PIPELINE_NODES],
        "edges": [{"source": s, "target": t} for s, t in PIPELINE_EDGES],
        "blast_radius": {"impacted_nodes": blast_unique, "reasons": blast_reasons[:8], "focus_incident_id": focus_incident_id},
    }


def incident_report_markdown(db: Session, incident_id: str) -> Optional[str]:
    detail = incident_detail(db, incident_id)
    if not detail:
        return None

    lines: List[str] = []
    lines.append(f"# Incident Report - {detail['incident_id']}")
    lines.append("")
    lines.append("## Summary")
    lines.append(f"- **Title:** {detail['title']}")
    lines.append(f"- **Status:** {detail['status']}")
    lines.append(f"- **Severity:** {detail['severity']}")
    lines.append(f"- **Metric:** {detail['metric_name']} ({detail['dimension_key']})")
    lines.append(f"- **Incident Date:** {detail['incident_date']}")
    lines.append(f"- **Created:** {detail.get('created_at')}")
    lines.append(f"- **Updated:** {detail.get('updated_at')}")
    lines.append(f"- **AI Confidence:** {((detail.get('analysis_confidence') or 0) * 100):.0f}%")
    lines.append("")
    lines.append("## Why Flagged")
    lines.append(detail.get("why_flagged") or "No diagnostic reasoning available.")
    lines.append("")
    lines.append("## Evidence")
    for evidence in detail.get("evidence_snippets", []):
        lines.append(f"- {evidence}")
    if not detail.get("evidence_snippets"):
        lines.append("- No evidence snippets recorded.")
    lines.append("")
    lines.append("## Likely Causes")
    for cause in detail.get("likely_causes", []):
        lines.append(f"- **{cause.get('cause')}** ({float(cause.get('confidence', 0)) * 100:.0f}%): {cause.get('evidence')}")
    if not detail.get("likely_causes"):
        lines.append("- No likely causes available.")
    lines.append("")
    lines.append("## Recommended Actions")
    for action in detail.get("recommended_actions", []):
        lines.append(
            f"- `{action.get('type')}` target=`{action.get('target')}` priority={action.get('priority')} risk={action.get('risk_level')} - {action.get('reason')}"
        )
    if not detail.get("recommended_actions"):
        lines.append("- No recommended actions available.")
    lines.append("")
    lines.append("## Approval History")
    for approval in detail.get("approvals", []):
        lines.append(
            f"- {approval.get('created_at')} - {approval.get('action_type')} - status={approval.get('status')} requested_by={approval.get('requested_by_role')} approved_by={approval.get('approved_by_role') or 'n/a'}"
        )
    if not detail.get("approvals"):
        lines.append("- No approvals recorded.")
    lines.append("")
    lines.append("## Action Timeline")
    lines.append(f"- {detail.get('created_at')} - Incident created with status `{detail.get('status')}`.")
    for log in sorted(detail.get("action_logs", []), key=lambda x: x.get("created_at") or ""):
        lines.append(
            f"- {log.get('created_at')} - `{log.get('result')}` `{log.get('action_type')}` - {log.get('notes') or ''}"
        )
    lines.append("")
    lines.append("## Outcome")
    lines.append(
        "Final status is `{}`. Recommended follow-up: validate metric recovery over the next 2 monitor cycles.".format(
            detail.get("status")
        )
    )
    lines.append("")
    return "\n".join(lines)
