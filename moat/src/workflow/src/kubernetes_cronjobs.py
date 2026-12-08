import yaml


def render_cronjobs(
    workflows: dict, image: str, namespace: str, config_map: str, secret: str
) -> str:
    """CronJob manifests for cron-triggered workflows, each running `run-workflow --name`."""
    manifests: list[dict] = []
    for name, workflow in workflows.items():
        if workflow["trigger"]["type"] != "cron":
            continue
        job_name: str = f"moat-workflow-{name.lower().replace('_', '-')}"
        manifests.append(
            {
                "apiVersion": "batch/v1",
                "kind": "CronJob",
                "metadata": {"name": job_name, "namespace": namespace},
                "spec": {
                    "schedule": workflow["trigger"]["cron"],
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
                                            "args": ["run-workflow", "--name", name],
                                            "imagePullPolicy": "IfNotPresent",
                                            "envFrom": [{"secretRef": {"name": secret}}],
                                            "env": [
                                                {
                                                    "name": "CONFIG_FILE_PATH",
                                                    "value": "/opt/moat/config.yaml",
                                                }
                                            ],
                                            "volumeMounts": [
                                                {"name": config_map, "mountPath": "/opt/moat"}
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
    return yaml.safe_dump_all(manifests, sort_keys=False)
