# Deployment
It is recommended to deploy `moat` in a containerised environment (e.g Kubernetes). A moat deployment consists of
an api server, a Celery workflow worker and scheduler, Redis and a number of `cronjobs`.

# TODO
* update k8s manifests

## Database
Moat supports both `postgres` and `mysql` as backend databases. The database user supplied to moat should not be the 
root user, as this is not recommended. The database and user therefore should be created in advance of deploying the app.

### Postgres
The database should be created and populated with the following commands:
```sql
CREATE USER moat_user WITH PASSWORD '<password>>';
CREATE DATABASE moat;
GRANT ALL PRIVILEGES ON DATABASE moat TO moat_user;
\c moat;
GRANT ALL PRIVILEGES ON SCHEMA public TO moat_user;
```

### MySQL
The database should be created and populated with the following commands:
```sql
CREATE USER moat_user@localhost IDENTIFIED BY '<password>';
CREATE DATABASE moat;
GRANT ALL PRIVILEGES ON moat.* TO moat_user@localhost;
FLUSH PRIVILEGES;
```

## Web Server
The Web server should be deployed using a k8s `kind: Deployment` with optional replication. The API service is not required to be
highly-available so a single replica is fine for most purposes.

It is highly recommended that moat be deployed behind an SSL enabled load balancer or reverse proxy

### Starting the API server
The api server runs under `uwsgi` it can be started with the following command

```bash
./entrypoint.sh start-server
```

## Workflows (Celery worker and beat)
Background work runs as workflows (see [Workflows](../workflow.md)): a Celery worker runs them and
Celery beat starts the scheduled ones. By default `refresh_bundle` runs every minute and `clean_up_bundles`
hourly. Both need Redis (`workflow.broker_url`).

The worker builds the bundles that the API container serves, so they need the same filesystem. In a
kubernetes deployment, run the worker in the same pod as the API with a shared `emptyDir` volume.
Run exactly one beat instance, or scheduled workflows start twice.

```bash
./entrypoint.sh start-workflow-worker
./entrypoint.sh start-workflow-scheduler
```

The worker runs the policy evaluator, which starts its own OPA, so the worker image needs `opa` (the moat
image has it).

## Ingestion Cronjobs
Data in moat is ingested and maintained by periodic ingestion jobs. These can be implemented in many ways however k8s `kind: CronJob`
are the recommended pattern. Any scheduler (crontab, airflow, CICD etc) can be used to execute the ingestion jobs via the CLI or container.

In general, four ingestion jobs are required, and can run at different frequencies. The individual jobs ingest:
* Principals (e.g users from a LDAP source)
* Principal attributes (e.g user tags from IdentityNow or other IDP)
* Resources (e.g tables or collections from a database)
* Resource attributes (e.g table tags from a database or data catalog)

## OPA and Trino
The OPA instance should be deployed as "close" as possible to the Trino coordinator. The API between Trino and OPA is heavily
used, so eliminating network hops is cruical for performance. Ideally the OPA container should be in the same pod, or at least
on the name node as the coordinator

## Deploying `moat` in Kubernetes

The repository includes example Kubernetes manifests that can be used as a starting point for deploying `moat` in a Kubernetes environment. 
**These templates are examples only** and should be customized to fit your specific requirements and environment.

### Example Kubernetes Manifests

The following Kubernetes manifest templates are provided in the `/kubernetes` directory:

- **`namespace.yaml`**: Creates the `moat` namespace for deploying all Moat resources.

- **`deployment.yaml`**: Main application deployment with:
  - Init container that runs database migrations (`alembic upgrade head`)
  - Server container running the API server (`start-server`)
  - Celery workflow worker (`start-workflow-worker`) and scheduler (`start-workflow-scheduler`) containers
  - Shared `bundle-storage` emptyDir volume mounted at `/opt/moat/bundles` for OPA bundle sharing
  - ConfigMap mounts for application config and Trino policy files

- **`redis.yaml`**: Redis, the Celery broker for workflows. An example only; prefer a managed Redis.

- **`service.yaml`**: ClusterIP Service exposing the API server on port 8000 within the cluster.

- **`secret.yaml`**: Contains sensitive environment variables including database credentials and secret keys. **Update with actual values before deployment.**

- **`configmap.yaml`**: Application configuration file mount (`moat-api-config`). **Populate with actual configuration from `moat/config/config.docker.yaml`.**

- **`trino-policy-configmap.yaml`**: ConfigMap for Trino-specific OPA policy files (`moat-config-trino-policy`). Add your Rego policy documents here.

- **`principal-ingestion-cronjob.yaml`**: CronJob that runs hourly to ingest principals (users/groups) from identity providers using the HTTP connector.

- **`resource-ingestion-cronjob.yaml`**: CronJob that runs hourly to ingest resources (databases/tables/columns) from Trino using the DBAPI connector.

- **`redis.yaml`**: Redis deployment and service (`moat-redis`) used as the Celery workflow broker.



### Deployment Steps

1. Customize the configuration files:
   - Update `secret.yaml` with your database credentials and secret keys
   - Populate `configmap.yaml` with your actual configuration (use `moat/config/config.docker.yaml` as a template)
   - Update the Rego policies in `trino-policy-configmap.yaml` with your actual authorization policies
   - Update image versions to your desired version

2. Deploy using Kustomize (recommended):
```bash
kubectl apply -k kubernetes/
```

   Or apply the manifests individually:
```bash
kubectl apply -f kubernetes/namespace.yaml
kubectl apply -f kubernetes/secret.yaml
kubectl apply -f kubernetes/configmap.yaml
kubectl apply -f kubernetes/trino-policy-configmap.yaml
kubectl apply -f kubernetes/redis.yaml
kubectl apply -f kubernetes/deployment.yaml
kubectl apply -f kubernetes/service.yaml
kubectl apply -f kubernetes/principal-ingestion-cronjob.yaml
kubectl apply -f kubernetes/resource-ingestion-cronjob.yaml
```

3. Verify the deployment:
```bash
kubectl get pods -n moat
```

### Important Considerations

- **Resource Requirements**: Adjust CPU and memory requests/limits based on your workload
- **Scaling**: Consider setting up horizontal pod autoscaling for the API server
- **Persistence**: Configure appropriate persistent storage for any stateful components
- **Security**: Review and enhance the security settings, especially for production deployments
- **Monitoring**: Set up monitoring and alerting for the deployed components

Remember that these templates are starting points and should be adapted to your specific infrastructure, security requirements, and operational practices.
