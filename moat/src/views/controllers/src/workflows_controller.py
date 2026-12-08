from sqlalchemy import desc, func, or_, select

from models import WorkflowExecutionDbo, WorkflowStepExecutionDbo
from workflow.src.workflow_config import WorkflowConfig


class WorkflowsController:
    @staticmethod
    def _describe_trigger(trigger: dict) -> str:
        detail: str | None = trigger.get("cron") or trigger.get("workflow")
        if trigger.get("interval_s"):
            detail = f"every {trigger['interval_s']}s"
        return f"{trigger['type']} ({detail})" if detail else trigger["type"]

    @staticmethod
    def get_definitions(session) -> list[dict]:
        """The configured workflows, each with its latest execution."""
        workflows: dict = WorkflowConfig().load().workflows or {}
        latest_ids = (
            select(func.max(WorkflowExecutionDbo.id))
            .where(WorkflowExecutionDbo.workflow_name.in_(list(workflows)))
            .group_by(WorkflowExecutionDbo.workflow_name)
        )
        latest: dict[str, WorkflowExecutionDbo] = {
            execution.workflow_name: execution
            for execution in session.scalars(
                select(WorkflowExecutionDbo).where(WorkflowExecutionDbo.id.in_(latest_ids))
            )
        }
        return [
            {
                "name": name,
                "trigger": WorkflowsController._describe_trigger(workflow["trigger"]),
                "trigger_config": workflow["trigger"],
                "steps": [step["action"] for step in workflow["steps"]],
                "latest": latest.get(name),
            }
            for name, workflow in workflows.items()
        ]

    @staticmethod
    def get_executions_paginated(
        session, page_number: int, page_size: int, search_term: str
    ) -> tuple[int, list[dict]]:
        query = select(WorkflowExecutionDbo)
        for term in search_term.split():
            wildcard: str = f"%{term}%"
            query = query.where(
                or_(
                    WorkflowExecutionDbo.workflow_name.ilike(wildcard),
                    WorkflowExecutionDbo.status.ilike(wildcard),
                    WorkflowExecutionDbo.trigger_type.ilike(wildcard),
                )
            )
        total_count: int = session.scalar(select(func.count()).select_from(query.subquery()))
        executions: list[WorkflowExecutionDbo] = session.scalars(
            query.order_by(desc(WorkflowExecutionDbo.id))
            .offset(page_number * page_size)
            .limit(page_size)
        ).all()

        steps_by_execution: dict[int, list[WorkflowStepExecutionDbo]] = {}
        for step in session.scalars(
            select(WorkflowStepExecutionDbo)
            .where(WorkflowStepExecutionDbo.workflow_execution_id.in_([e.id for e in executions]))
            .order_by(WorkflowStepExecutionDbo.step_index)
        ):
            steps_by_execution.setdefault(step.workflow_execution_id, []).append(step)

        return total_count, [
            {
                "execution": execution,
                "steps": steps_by_execution.get(execution.id, []),
                "duration_s": (
                    (execution.completed_at - execution.started_at).total_seconds()
                    if execution.completed_at and execution.started_at
                    else None
                ),
            }
            for execution in executions
        ]
