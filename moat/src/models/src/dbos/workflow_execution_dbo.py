from datetime import datetime

from database import BaseModel, DateTimeUTC
from sqlalchemy import Column, ForeignKey, Integer, String
from sqlalchemy.orm import Mapped


class WorkflowExecutionDbo(BaseModel):
    __tablename__ = "workflow_executions"

    id: Mapped[int] = Column(Integer, primary_key=True, autoincrement=True)
    workflow_name: Mapped[str] = Column(String(255), index=True)
    trigger_type: Mapped[str] = Column(String(64))
    # the run whose success or event queued this one; folded triggers keep the first
    triggered_by_execution_id: Mapped[int] = Column(
        Integer, ForeignKey("workflow_executions.id"), index=True
    )
    status: Mapped[str] = Column(String(50), default="queued")  # queued, running, success, skipped, failure
    error: Mapped[str] = Column(String(4096))
    created_at: Mapped[datetime] = Column(DateTimeUTC(timezone=True))
    started_at: Mapped[datetime] = Column(DateTimeUTC(timezone=True))
    completed_at: Mapped[datetime] = Column(DateTimeUTC(timezone=True))


class WorkflowStepExecutionDbo(BaseModel):
    __tablename__ = "workflow_step_executions"

    id: Mapped[int] = Column(Integer, primary_key=True, autoincrement=True)
    workflow_execution_id: Mapped[int] = Column(
        Integer, ForeignKey("workflow_executions.id"), index=True
    )
    step_index: Mapped[int] = Column(Integer)
    action: Mapped[str] = Column(String(100))
    status: Mapped[str] = Column(String(50), default="running")  # running, success, skipped, failure
    error: Mapped[str] = Column(String(4096))
    result: Mapped[str] = Column(String(1024))  # what the step did, e.g. which bundle it built or evaluated
    started_at: Mapped[datetime] = Column(DateTimeUTC(timezone=True))
    completed_at: Mapped[datetime] = Column(DateTimeUTC(timezone=True))
