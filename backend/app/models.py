import uuid
from datetime import datetime
from sqlalchemy import Column, String, Integer, DateTime, Text, ForeignKey
from sqlalchemy.dialects.sqlite import CHAR
from .db import Base


def gen_uuid() -> str:
    return str(uuid.uuid4())


class PipelineMetric(Base):
    __tablename__ = "pipeline_metrics"
    metric_id = Column(CHAR(36), primary_key=True, default=gen_uuid)
    metric_date = Column(String(10), nullable=False)
    metric_name = Column(String(64), nullable=False)
    dimension_key = Column(String(256), nullable=False, default="global")
    metric_value = Column(Integer, nullable=False, default=0)
    created_at = Column(DateTime, default=datetime.utcnow)


class PipelineJobRun(Base):
    __tablename__ = "pipeline_job_runs"
    run_id = Column(CHAR(36), primary_key=True, default=gen_uuid)
    job_name = Column(String(64), nullable=False)
    run_date = Column(String(10), nullable=False)
    status = Column(String(16), nullable=False, default="success")
    duration_ms = Column(Integer, nullable=True)
    error_message = Column(Text, nullable=True)
    details_json = Column(Text, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)


class DataIncident(Base):
    __tablename__ = "data_incidents"
    incident_id = Column(CHAR(36), primary_key=True, default=gen_uuid)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    status = Column(String(16), nullable=False, default="open")
    severity = Column(String(16), nullable=False, default="medium")
    metric_name = Column(String(64), nullable=False)
    dimension_key = Column(String(256), nullable=False, default="global")
    incident_date = Column(String(10), nullable=False)
    title = Column(String(256), nullable=False, default="")
    summary = Column(Text, nullable=True)
    diagnosis_json = Column(Text, nullable=True)
    llm_analysis = Column(Text, nullable=True)
    llm_actions_json = Column(Text, nullable=True)


class DataIncidentActionLog(Base):
    __tablename__ = "data_incident_action_logs"
    action_id = Column(CHAR(36), primary_key=True, default=gen_uuid)
    incident_id = Column(CHAR(36), ForeignKey("data_incidents.incident_id"), nullable=False)
    action_type = Column(String(64), nullable=False)
    action_payload_json = Column(Text, nullable=True)
    result = Column(String(32), nullable=False, default="simulated")
    notes = Column(Text, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)


class DataIncidentApproval(Base):
    __tablename__ = "data_incident_approvals"
    approval_id = Column(CHAR(36), primary_key=True, default=gen_uuid)
    incident_id = Column(CHAR(36), ForeignKey("data_incidents.incident_id"), nullable=False)
    action_type = Column(String(64), nullable=False)
    action_payload_json = Column(Text, nullable=True)
    requested_by_role = Column(String(32), nullable=False, default="operator")
    approved_by_role = Column(String(32), nullable=True)
    status = Column(String(32), nullable=False, default="pending")
    approval_token = Column(String(80), nullable=False, default=gen_uuid)
    notes = Column(Text, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
