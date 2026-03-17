from typing import Any, Dict, List, Optional
from pydantic import BaseModel, Field


class BootstrapResponse(BaseModel):
    ok: bool
    days_seeded: int
    metrics_inserted: int
    job_runs_inserted: int
    anomaly_injected: Dict[str, Any]


class MonitorResponse(BaseModel):
    ok: bool
    scanned_series: int
    candidate_anomalies: int
    incidents_created: int


class SimulateActionRequest(BaseModel):
    action_type: str
    payload: Dict[str, Any] = Field(default_factory=dict)


class SimulateActionResponse(BaseModel):
    ok: bool
    incident_id: str
    status: str
    simulated_action: Dict[str, Any]


class ApprovalRequest(BaseModel):
    action_type: str
    payload: Dict[str, Any] = Field(default_factory=dict)
    notes: Optional[str] = ""


class ApprovalDecisionRequest(BaseModel):
    approve: bool
    notes: Optional[str] = ""


class ExecuteActionRequest(BaseModel):
    approval_id: str
    approval_token: str
