import hashlib
import re
from collections import Counter

import yaml
from app_logger import Logger, get_logger

from .celery_app import to_crontab

logger: Logger = get_logger("workflow.kubernetes_cronjobs")

# Kubernetes CronJob names must be <= 52 DNS-1123 label chars because Job names append an 11-char suffix.
MAX_CRONJOB_NAME_LENGTH: int = 52
MAX_DNS_LABEL_LENGTH: int = 63
_DNS_LABEL_RE = re.compile(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")


def _cronjob_name(workflow_name: str, force_hash: bool = False) -> str:
    slug: str = re.sub(r"[^a-z0-9-]+", "-", workflow_name.lower()).strip("-") or "job"
    candidate: str = f"moat-workflow-{slug}"
    if len(candidate) <= MAX_CRONJOB_NAME_LENGTH and not force_hash:
        return candidate
    digest: str = hashlib.sha256(workflow_name.encode()).hexdigest()[:8]
    prefix: str = candidate[: MAX_CRONJOB_NAME_LENGTH - len(digest) - 1].rstrip("-")
    return f"{prefix}-{digest}"


def _volume_name(resource_name: str) -> str:
    """Pod volume names must be DNS-1123 labels (<=63 chars, no dots), unlike ConfigMap subdomain names."""
    if len(resource_name) <= MAX_DNS_LABEL_LENGTH and _DNS_LABEL_RE.match(resource_name):
        return resource_name
    slug: str = re.sub(r"[^a-z0-9-]+", "-", resource_name.lower()).strip("-") or "config"
    if len(slug) <= MAX_DNS_LABEL_LENGTH:
        return slug
    digest: str = hashlib.sha256(resource_name.encode()).hexdigest()[:8]
    prefix: str = slug[: MAX_DNS_LABEL_LENGTH - len(digest) - 1].rstrip("-")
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
    cron_workflows: list[tuple[str, str]] = []
    for name, workflow in (workflows or {}).items():
        if not isinstance(workflow, dict):
            continue
        trigger = workflow.get("trigger") or {}
        if not isinstance(trigger, dict):
            raise ValueError(f"Workflow {name!r}: trigger must be a mapping")
        if trigger.get("type") != "cron":
            continue
        cron_expr = trigger.get("cron", "")
        try:
            to_crontab(cron_expr)
        except ValueError as e:
            raise ValueError(
                f"Workflow {name!r}: invalid cron {cron_expr!r}: {e}"
            ) from e
        cron_workflows.append((name, cron_expr))

    # Disambiguate distinct workflow names that slugify to the same CronJob name (e.g. "a_b" and "a-b").
    candidate_counts = Counter(_cronjob_name(name) for name, _ in cron_workflows)
    volume_name: str = _volume_name(config_map)

    manifests: list[dict] = []
    for name, cron_expr in cron_workflows:
        job_name: str = _cronjob_name(
            name, force_hash=candidate_counts[_cronjob_name(name)] > 1
        )
        args: list[str] = [
            "run-workflow",
            "--name",
            name,
            "--trigger-type",
            "cron",
        ]
        if enqueue:
            args.append("--enqueue")
        manifests.append(
            {
                "apiVersion": "batch/v1",
                "kind": "CronJob",
                "metadata": {"name": job_name, "namespace": namespace},
                "spec": {
                    "schedule": cron_expr,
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
                                                    "name": volume_name,
                                                    "mountPath": "/opt/moat/config.yaml",
                                                    "subPath": "config.yaml",
                                                    "readOnly": True,
                                                }
                                            ],
                                        }
                                    ],
                                    "volumes": [
                                        {
                                            "name": volume_name,
                                            "configMap": {"name": config_map},
                                        }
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
