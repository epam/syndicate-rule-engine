## Starting compose locally

From the repository root (recommended via Makefile):

```bash
# Pull published images (defaults from deployment/compose/compose.yaml)
make compose-up

# Build rule-engine services from local Dockerfile
make compose-up BUILD=1

# Override any image version defined in compose.yaml
make compose-up RULE_ENGINE_VERSION=5.23.0 MODULAR_SERVICE_VERSION=local

# Custom profiles / env file
make compose-up COMPOSE_PROFILES="rule-engine modular-api" COMPOSE_ENV_FILE=deployment/compose/.env
```

Equivalent docker-compose:

```bash
cd deployment/compose
docker compose --profile modular-service --profile rule-engine --profile modular-api up -d
# with build:
docker compose --profile rule-engine --profile modular-api --profile modular-service up -d --build
```

Optionally generate random envs:

```bash
python generate_random_envs.py --rule-engine >> .env
```

### SRE application log files

SRE emits application logs to container stdout. It also writes
size-rotated files to `SRE_LOGS_DIRECTORY` (default `/var/log/sre`) under
UTC `YYYY/MM/DD` directories. Filenames start with the Compose service identity
and include the container identity to distinguish replicas, for example
`rule-engine-<pod-id>.log`. Each file is limited to 5 MiB with two backups;
`SRE_LOGS_RETENTION_DAYS` defaults to 7 and can be set to `0` to disable
age-based cleanup. A dedicated `rule-engine-logs` named volume is mounted there
by each SRE service, so these files survive container recreation as long as
that volume is retained. Removing volumes (for example, with
`docker compose down -v`) also removes the logs.

### Where to find system passwords

All "system" credentials (`SRE_SYSTEM_USER_PASSWORD`, `MODULAR_API_INIT_PASSWORD`,
`MODULAR_SERVICE_SYSTEM_USER_PASSWORD`, mongo/minio/redis/vault credentials) are plain
environment variables with hardcoded fallback values baked into `compose.yaml`
(`${SRE_SYSTEM_USER_PASSWORD:-systempassword}` and similar). There is no password
printed to container logs on first start — the value is whatever the variable
resolves to:

- **You did not generate random envs** — every system password is the literal
  default from `compose.yaml`, e.g. `SRE_SYSTEM_USER_PASSWORD` /
  `MODULAR_SERVICE_SYSTEM_USER_PASSWORD` / `MODULAR_API_INIT_PASSWORD` all default
  to `systempassword`. You can log in right away with that password (see
  "Log in as system users" below).
- **You ran `generate_random_envs.py --rule-engine >> .env`** — random values were
  written to your `.env` file before `up`. Read them back with:

  ```bash
  grep -E "SRE_SYSTEM_USER_PASSWORD|MODULAR_SERVICE_SYSTEM_USER_PASSWORD|MODULAR_API_INIT_PASSWORD" .env
  ```

  and export them (or source the file) before running the `sre login` / `ms login`
  commands further down.

If all profiles are included those API will be available:
- vault: [http://127.0.0.1:8200](http://127.0.0.1:8200)
- mongo: [http://127.0.0.1:27017](http://127.0.0.1:27017)
- minio console: [http://127.0.0.1:9001](http://127.0.0.1:9001)
- rule-engine: [http://127.0.0.1:8000/caas/doc](http://127.0.0.1:8000/caas/doc)
- modular-service: [http://127.0.0.1:8040/api/doc](http://127.0.0.1:8040/api/doc)
- modular-api: [http://127.0.0.1:8085](http://127.0.0.1:8085)

Default image tags live only in `compose.yaml` (`*_VERSION` / optional `*_IMAGE`). Examples:

| Variable | Affects |
|---|---|
| `RULE_ENGINE_VERSION` / `RULE_ENGINE_IMAGE` | rule-engine, celeryworker, celerybeat, event-sources-consumer |
| `MODULAR_API_VERSION` / `MODULAR_API_IMAGE` | modular-api |
| `MODULAR_SERVICE_VERSION` / `MODULAR_SERVICE_IMAGE` | modular-service |
| `MONGO_VERSION` / `MONGO_IMAGE` | mongo |
| `MINIO_VERSION` / `MINIO_IMAGE` | minio |
| `VALKEY_VERSION` / `VALKEY_IMAGE` | valkey |
| `VAULT_VERSION` / `VAULT_IMAGE` | vault |

### Develop with a local image (e.g. modular-service)

1. Build and tag so the tag matches compose interpolation:

```bash
# from modular-service repo
docker build -t public.ecr.aws/x4s4z8e1/syndicate/modular-service:local .
```

2. Start compose with that version (defaults stay in compose.yaml; only override what you need):

```bash
make compose-up MODULAR_SERVICE_VERSION=local
# or full image override:
make compose-up MODULAR_SERVICE_IMAGE=public.ecr.aws/x4s4z8e1/syndicate/modular-service:local
```

Same pattern for rule-engine (or use `BUILD=1` to build from this repo's Dockerfile).

The rule-engine Compose stack runs Valkey 8.x for the Celery broker/result
backend and event-deduplication cache. Celery/Kombu currently uses the
Redis-compatible `redis://` URL scheme for Valkey; this does not require a
Redis server or Redis-specific deployment variables.

`VALKEY_PASSWORD` defaults to `valkeypassword`; set it to an empty value to
run Valkey without authentication. `VALKEY_DOMAIN` and `VALKEY_PORT` control
the address used by the rule-engine containers. The old `REDIS_PASSWORD`,
`REDIS_DOMAIN`, `REDIS_PORT`, and `VALKEY_HOST` names are accepted as
transitional fallbacks when their corresponding `VALKEY_*` value is unset.
The `redis-data` volume name is retained so existing Compose installations
keep their data during the Redis-to-Valkey service migration.

### Install modular-cli (syndicate)

```bash
# from PyPI (default entrypoint: syndicate)
make install-modular-cli

# from GitHub
make install-modular-cli MODULAR_CLI_SOURCE=git MODULAR_CLI_GIT_REF=main

# from local checkout
make install-modular-cli MODULAR_CLI_SOURCE=path MODULAR_CLI_PATH=./modular-cli

# custom CLI name
make install-modular-cli MODULAR_CLI_ENTRY_POINT=syndicate
source .m3venv/bin/activate
syndicate setup --api_path http://127.0.0.1:8085 --username admin --password systempassword
syndicate re configure --api_link http://rule-engine:8000/caas
```

## Starting defect dojo

Both defect dojo and rule engine must be started in the save docker network. So, be aware that `dojo-compose.yaml` 
expected an external network called `rule-engine` to exist

Move to the folder containing `dojo-compose.yaml`

```bash
cd deployment/compose
```

Optionally generate random envs for dojo:

```bash
python generate_random_envs.py --dojo >> .env
```

Start dojo docker compose.

```bash
docker compose --file dojo-compose.yaml --env-file .env up -d
```

Wait for a while because dojo takes some time to initialize. Dojo will print its system password to stdout of 
initializer container logs. You can fetch the password using this command:

```bash
docker compose -f dojo-compose.yaml logs initializer | grep -oP "Admin password: \K\w+"
```

**Note:** if the command outputs nothing it probably means that dojo is still initializing and you should wait


Defect dojo ui should become available on [http://127.0.0.1:8080](http://127.0.0.1:8080)


## Quickstart


There are two APIs: rule engine API and modular-service api. The first allows to manage rules, rulesets, jobs and reports.
The second one allows to manage admin entities. You can use provided CLIs to interact with entities.

### Log in as system users

```bash
sre --version
modular-service --version
```

Use bash alias for convenience:
```bash
alias ms="modular-service"
```

Configure api links:

```bash
sre configure --api_link http://0.0.0.0:8000/caas
```

```bash
ms configure --api_link http://0.0.0.0:8040/dev
```

Login as system users (see "Where to find system passwords" above — defaults to
`systempassword` for both if you didn't generate random envs):
```bash
sre login --username system_user --password "${SRE_SYSTEM_USER_PASSWORD:-systempassword}"
```

```bash
ms login --username system_user --password "${MODULAR_SERVICE_SYSTEM_USER_PASSWORD:-systempassword}"
```


### Activate license, part 1
To activate license such information must be provided to you:

- license activation key in `uuid4` format - `$LICENSE_ACTIVATION_KEY`
- License Manager API link - `$LM_API_LINK`
- License Manager private key id - `$LM_PRIVATE_KEY_ID`
- base64-encoded License Manager private key - `$LM_PRIVATE_KEY`
- Customer Name `$CUSTOMER_NAME`


Configure LM api link
```bash
sre setting lm config add --host "$LM_API_LINK" --json
```

Configure LM private key
```bash
sre setting lm client add --key_id "$LM_PRIVATE_KEY_ID" --private_key "$LM_PRIVATE_KEY" --b64encoded --json
```

Other license configuration steps will be performed from a customer user.

### Log in as customer users

Register new user for modular-service
```bash
export MODULAR_SERVICE_USERNAME=admin
export MODULAR_SERVICE_PASSWORD="$(python generate_random_envs.py)"
ms signup --username $MODULAR_SERVICE_USERNAME --password $MODULAR_SERVICE_PASSWORD --customer_name $CUSTOMER_NAME --customer_display_name "$CUSTOMER_NAME" --customer_admin admin@example.com --json
```

From system user create role and policy and admin user for rule engine:
```bash
export RULE_ENGINE_USERNAME=admin
export RULE_ENGINE_PASSWORD="$(python generate_random_envs.py)"
sre policy add --name admin_policy --permissions_admin --effect allow --tenant '*' --description "Full admin access policy for customer" --customer_id "$CUSTOMER_NAME" --json
sre role add --name admin_role --policies admin_policy --description "Admin customer role" --customer_id "$CUSTOMER_NAME" --json
sre users create --username "$RULE_ENGINE_USERNAME" --password "$RULE_ENGINE_PASSWORD" --role_name admin_role --customer_id "$CUSTOMER_NAME" --json
```

Login as admin users into modular service and rule engine
```bash
sre login --username "$RULE_ENGINE_USERNAME" --password "$RULE_ENGINE_PASSWORD"
```

```bash
ms login --username "$MODULAR_SERVICE_USERNAME" --password "$MODULAR_SERVICE_PASSWORD"
```

### Activate license, part 2

Add license
```bash
sre license add --tenant_license_key "$LICENSE_ACTIVATION_KEY" --json
```

Make sure license and new rulesets exist:

```bash
sre license describe
```

```bash
sre ruleset describe
```


### Activate tenant

Activate a tenant that will represent your cloud account:

```bash
export TENANT_NAME='AWS-DEV-ACCOUNT'
export ACCOUNT_ID='123456789012'
ms tenant create --name "$TENANT_NAME" --display_name "Tenant $ACCOUNT_ID" --cloud AWS --account_id $ACCOUNT_ID --primary_contacts admin@example.com --secondary_contacts admin@example.com --tenant_manager_contacts admin@example.com --default_owner admin@example.com --json
```

Activate tenant regions
```bash
ms tenant regions activate -tn $TENANT_NAME -rn eu-west-1  # or some other region
```


### Link defect dojo
Link defect dojo installation if you have one. First get dojo api token using the command or via UI:

```bash
export DOJO_TOKEN=$(curl -X POST -H 'content-type: application/json' "http://127.0.0.1:8080/api/v2/api-token-auth/" -d "{\"username\":\"admin\",\"password\":\"$DOJO_SYSTEM_PASSWORD\"}" | jq -r ".token")
```

Add dojo installation:

```bash
sre integrations dojo add --url http://nginx:8080/api/v2 --api_key $DOJO_TOKEN --description "Main dojo installation"
```
**Note:** `nginx` is used as host because the services are inside docker compose

Activate dojo installation:

```bash
sre integrations dojo activate -id "here put id of integration from the previous command" --all_tenants --send_after_job
```


### Adding your own rulesets (optional)

Add some rule-source

```bash
sre rulesource add -gpid epam/ecc-aws-rulepack -t GITHUB_RELEASE -d "Main open source aws rule source" -gprefix policies/
```

Pull rules

```bash
sre rulesource sync -rsid "ID from the previous command"
```

Wait some time till the rule are pulled. You can use `sre rulesource describe` to see the syncing status
Create ruleset with pulled rules

```bash
sre ruleset add --name FULL_AWS --cloud AWS
```

### Submitting jobs
Execute AWS scan with the created ruleset. Provide cloud credentials to the corresponding command or ec2 instance provide credentials will be used by default


```bash
sre job scan aws --tenant_name $TENANT_NAME
```

You can see job's status by describing it:

```bash
sre job describe -id "id from previous command"
```

Also, visit DefectDojo UI to see findings when the job is finished. For questions or further usage contact support
