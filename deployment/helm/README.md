# Helm Charts — Local Setup (Minikube)

## Prerequisites

- Docker
- Minikube
- kubectl
- Helm 3

## Step-by-step

### 1. Start Minikube

```bash
minikube start --driver=docker --container-runtime=containerd -n 1 --interactive=false --memory=max --cpus=2 --profile rule-engine --kubernetes-version=v1.30.0
minikube profile rule-engine
```

Verify it's running:

```bash
minikube status -p rule-engine
```

### 2. Set kubectl context

```bash
kubectl config use-context rule-engine
```

### 3. Create secrets (in default namespace)

```bash
kubectl create secret generic minio-secret --from-literal=username=miniouser --from-literal=password=$(openssl rand -base64 20)
kubectl create secret generic mongo-secret --from-literal=username=mongouser --from-literal=password=$(openssl rand -hex 30)
kubectl create secret generic vault-secret --from-literal=token=$(openssl rand -base64 30)
kubectl create secret generic valkey-secret --from-literal=password=$(openssl rand -hex 30)
kubectl create secret generic rule-engine-secret --from-literal=system-password=$(openssl rand -base64 30)
```

### 4. Install rule-engine

From the repository root:

```bash
./deployment/helm/rule-engine/local-install.sh
```

Or from the chart directory:

```bash
cd deployment/helm/rule-engine
./local-install.sh
```

The script will: build the image, load it into Minikube (profile `rule-engine`), update Helm dependencies, and install/upgrade the release.

### 5. Verify

```bash
kubectl get pods
```

All pods (rule-engine, celerybeat, celeryworker, event-sources-consumer, vault, minio, mongo, valkey) should reach `Running` status.

### API response headers

The `rule-engine` chart sets the following API response headers through
values. Pass them with `--set` or a values file during `helm install` or
`helm upgrade`.

| Value | Environment variable | Default | Description |
|---|---|---|---|
| `corsAllowedOrigins` | `SRE_CORS_ALLOWED_ORIGINS` | `''` | Comma-separated list of origins allowed to call the API from a browser, e.g. `https://ui.example.com,https://other.example.com`. Empty means that no `Access-Control-Allow-Origin` header is returned |
| `hstsHeader` | `SRE_HSTS_HEADER` | `max-age=31536000; includeSubDomains` | Value of the `Strict-Transport-Security` header. Set to `''` to disable the header |
| `userPasswordExpirationDays` | `SRE_USER_PASSWORD_EXPIRATION_DAYS` | `90` | Number of days a password is valid after the user sets it. `0` disables password expiration |
| `userTempPasswordExpirationDays` | `SRE_USER_TEMP_PASSWORD_EXPIRATION_DAYS` | `5` | Number of days a password set by an admin for another user is valid |

Since 5.23.0, the API no longer returns `Access-Control-Allow-Origin: *`, so
browser applications served from another origin must be listed in
`corsAllowedOrigins`:

```bash
helm upgrade rule-engine ./deployment/helm/rule-engine --reuse-values --set corsAllowedOrigins='https://ui.example.com'
```

The Valkey 8.x release provides the Celery broker/result backend and the
event-deduplication cache. Celery/Kombu connection strings intentionally use
the Redis-compatible `redis://` protocol scheme while connecting to Valkey.

For a new installation, create `valkey-secret` as shown above. During an
upgrade from the Redis-based release, the chart also accepts the existing
`redis-secret` as a temporary fallback when `valkey-secret` is absent. The
rule-engine pods and the Valkey pod use the same precedence: `valkey-secret`
first, then `redis-secret`. Create the new secret and remove the old one after
the upgrade has been verified.
