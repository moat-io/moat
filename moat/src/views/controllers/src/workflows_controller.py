from app_logger import Logger, get_logger
from models import WorkflowExecutionDbo, WorkflowStepExecutionDbo
from repositories import WorkflowExecutionRepository
from workflow.src.workflow_config import WorkflowConfig

logger: Logger = get_logger("views.controllers.workflows")


class WorkflowsController:
    @staticmethod
    def _describe_trigger(trigger: dict) -> str:
        trigger_type: str = trigger.get("type", "unknown")
        detail: str | None = trigger.get("cron") or trigger.get("workflow")
        if trigger.get("interval_s"):
            detail = f"every {trigger['interval_s']}s"
        return f"{trigger_type} ({detail})" if detail else trigger_type

    @staticmethod
    def get_definitions(session) -> list[dict]:
        """The configured workflows, each with its latest execution."""
        raw_workflows = WorkflowConfig().load().workflows or {}
        workflows: dict = raw_workflows if isinstance(raw_workflows, dict) else {}
        latest: dict[str, WorkflowExecutionDbo] = (
            WorkflowExecutionRepository.get_latest_by_workflow_names(
                session=session, workflow_names=list(workflows)
            )
        )
        logger.debug(f"Loaded {len(workflows)} workflow definitions")
        definitions: list[dict] = []
        for name, raw_workflow in workflows.items():
            workflow: dict = raw_workflow if isinstance(raw_workflow, dict) else {}
            raw_trigger = workflow.get("trigger")
            trigger: dict = raw_trigger if isinstance(raw_trigger, dict) else {}
            raw_steps = workflow.get("steps")
            step_dicts: list[dict] = [
                step for step in (raw_steps if isinstance(raw_steps, list) else [])
                if isinstance(step, dict) and step.get("action")
            ]
            definitions.append(
                {
                    "name": name,
                    "trigger": WorkflowsController._describe_trigger(trigger),
                    "trigger_config": trigger,
                    "actions": [str(step["action"]) for step in step_dicts],
                    "steps": [
                        f"{step['action']} if {step['when']}"
                        if step.get("when")
                        else str(step["action"])
                        for step in step_dicts
                    ],
                    "latest": latest.get(name),
                }
            )
        return definitions

    @staticmethod
    def get_executions_paginated(
        session, page_number: int, page_size: int, search_term: str
    ) -> tuple[int, list[dict]]:
        total_count, executions = WorkflowExecutionRepository.get_executions_paginated(
            session=session,
            page_number=page_number,
            page_size=page_size,
            search_term=search_term,
        )
        return total_count, [
            {
                "execution": execution,
                "duration_s": WorkflowsController._duration_s(execution),
            }
            for execution in executions
        ]

    @staticmethod
    def get_steps(session, execution_id: int) -> list[dict]:
        steps: list[WorkflowStepExecutionDbo] = (
            WorkflowExecutionRepository.get_steps_for_execution(
                session=session, execution_id=execution_id
            )
        )
        return [
            {"step": step, "duration_s": WorkflowsController._duration_s(step)}
            for step in steps
        ]

    @staticmethod
    def _duration_s(run) -> float | None:
        if run.completed_at and run.started_at:
            return (run.completed_at - run.started_at).total_seconds()
        return None
