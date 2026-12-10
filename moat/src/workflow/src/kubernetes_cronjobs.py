import hashlib
import re

import yaml
from app_logger import Logger, get_logger

logger: Logger = get_logger("workflow.kubernetes_cronjobs")

# Kubernetes CronJob names must be <= 52 DNS-1123 label chars because Job names append an 11-char suffix.
MAX_CRONJOB_NAME_LENGTH: int = 52


def _cronjob_name(workflow_name: str) -> str:
    slug: str = re.sub(r"[^a-z0-9-]+", "-", workflow_name.lower()).strip("-") or "job"
    candidate: str = f"moat-workflow-{slug}"
    if len(candidate) <= MAX_CRONJOB_NAME_LENGTH:
        return candidate
    digest: str = hashlib.sha256(workflow_name.encode()).hexdigest()[:8]
    prefix: str = candidate[: MAX_CRONJOB_NAME_LENGTH - len(digest) - 1].rstrip("-")
    return f"{prefix}-{digest}"


def render_cronjobs(
    workflows: dict,
    image: str,
    namespace: str,
    config_map: str,
    secret: str,
    enqueue: bool = False,
) -> str:
    """CronJob manifests for cron-triggered workflows, each running `run-workflow --name`."""
    manifests: list[dict] = []
    for name, workflow in (workflows or {}).items():
        if not isinstance(workflow, dict):
            continue
        trigger: dict = workflow.get("trigger") or {}
        if trigger.get("type") != "cron":
            continue
        job_name: str = _cronjob_name(name)
        args: list[str] = ["run-workflow", "--name", name]
        if enqueue:
            args.append("--enqueue")
        manifests.append(
            {
                "apiVersion": "batch/v1",
                "kind": "CronJob",
                "metadata": {"name": job_name, "namespace": namespace},
                "spec": {
                    "schedule": trigger["cron"],
                    # a slow run must not overlap the next one
                    "concurrencyPolicy": "Forbid",
                    "jobTemplate": {
                        "metadata": {"name": job_name},
                        "spec": {
                            "template": {
                                "spec": {
                                    "restartPolicy": "Never",
                                    "containers": [
                                        {
                                            "name": "base",
                                            "image": image,
                                            "args": args,
                                            "imagePullPolicy": "IfNotPresent",
                                            "envFrom": [{"secretRef": {"name": secret}}],
                                            "env": [
                                                {
                                                    "name": "CONFIG_FILE_PATH",
                                                    "value": "/opt/moat/config.yaml",
                                                }
                                            ],
                                            # Mount only config.yaml via subPath so /opt/moat/bundles remains writable.
                                            "volumeMounts": [
                                                {
                                                    "name": config_map,
                                                    "mountPath": "/opt/moat/config.yaml",
                                                    "subPath": "config.yaml",
                                                    "readOnly": True,
                                                }
                                            ],
                                        }
                                    ],
                                    "volumes": [
                                        {"name": config_map, "configMap": {"name": config_map}}
                                    ],
                                }
                            }
                        },
                    },
                },
            }
        )
    logger.info(
        f"Rendered {len(manifests)} Kubernetes CronJob manifest(s) for namespace {namespace!r} (enqueue={enqueue})"
    )
    return yaml.safe_dump_all(manifests, sort_keys=False)
