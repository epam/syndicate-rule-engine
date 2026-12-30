
## Creating AMI

**Start EC2 instance and log in**

Instance must have `Debian 12` OS and `ARM` architecture, though `x64` should work as well as long as 
corresponding docker images are built. Select at least 16Gb for storage (depends on your further workload). Other settings
don't matter here

The bootstrap systemd service runs as the regular `admin` account. Ensure that
`admin` has passwordless `sudo` access for system package and service setup.
SRE user data, Minikube, and user-installed CLIs run as the resolved regular
`FIRST_USER` account. The scripts use Python's standard library to resolve
account homes, Linux architecture, and executable/interpreter paths; package
manager and systemd operations remain Debian-specific.


**Create entrypoint script**

Create `sre-run.sh` (name does not matter) script by some path, say `/usr/local/bin/` and put the content of [deployment/aws-ami/debian-minikube/sre-run.sh](./sre-run.sh) there:

```bash
cat <<EOF | sudo tee /usr/local/bin/sre-run.sh > /dev/null
#!/bin/bash

...

EOF
```

**Allow the regular AMI user to execute the bootstrap script:**

```bash
sudo chown root:admin /usr/local/bin/sre-run.sh
sudo chmod 750 /usr/local/bin/sre-run.sh
```

**Create systemd service**

The service will execute the script above when the instance is starting

```bash
cat <<EOF | sudo tee /etc/systemd/system/sre-run.service > /dev/null
[Unit]
Description=sre-run script running at bootstrap
 
[Service]
User=admin
ExecStart=/usr/local/bin/sre-run.sh
 
[Install]
WantedBy=multi-user.target
EOF
```

**Enable the created service:**

```bash
sudo systemctl enable sre-run.service
```

**Remove your key from authorized keys:**

```bash
> ~/.ssh/authorized_keys
printf "" | sudo tee /root/.ssh/authorized_keys
```

**Create AMI from the instance**

Log out and create AWS AMI image from the instance. Terminate the instance when AMI becomes `Available`.


## AMI Envs


### Initialization

The listed envs can be specified via ec2 user data and will impact the way ami is initialized. Make sure to export envs 
inside user data:

**Right:**
```bash
export DO_NOT_ACTIVATE_LICENSE=y
export TENANT_NAME=EXAMPLE
```

**Wrong:**
```bash
DO_NOT_ACTIVATE_LICENSE=y
TENANT_NAME=EXAMPLE
```

**Installation preferences**
- `SYNDICATE_HELM_REPOSITORY` - (default `https://charts-repository.s3.eu-west-1.amazonaws.com/syndicate/`)
- `DOCKER_VERSION` - (default `5:29.5.3-1~<OS id>.<OS version>~<OS codename>`, for example `5:29.5.3-1~debian.12~bookworm`)
- `MINIKUBE_VERSION` - (default `v1.33.1`)
- `KUBERNETES_VERSION` - (default `v1.30.0`)
- `KUBECTL_VERSION` - (default `v1.30.3`)
- `HELM_VERSION` - (default `3.15.4-1`)
- `MODULAR_SDK_ROLE_ARN` - can be specified to configure modular-sdk to use tables from DynamoDB
- `MODULAR_SDK_REGION` - region where DynamoDB tables are located
- `MODULAR_SDK_MONGO_URI_SSM_PARAMETER_NAME` - name of an SSM parameter where mongo URI to use for modular tables
- `MODULAR_SDK_MONGO_DB_NAME` - name of Mongo database instead of the default 
- `SRE_RECOMMENDATIONS_BUCKET_NAME` - name of Recommendations bucket where to put reports
- `CF_STACK_NAME` - name of Cloud Formation stack to send SUCCESS or FAILURE signal to. By default, it's not specified and 
  signals won't be sent
- `SRE_PYTHON_BIN` - Python interpreter (name or path, e.g. `/usr/local/bin/python3.14`) used to install SRE CLI applications
- `SRE_PYTHON_COMPAT_MODE` - what to do when the installed Python does not satisfy the requirement of a release (see `sre-init --help`)

**Configuration preferences**
- `LM_API_LINK` - link to license manager (default `https://lm.syndicate.team`)
- `MODULAR_SERVICE_USERNAME` - username for admin user that will be created for modular-service (default `admin`)
- `RULE_ENGINE_USERNAME` - username for admin user that will be created for rule-engine (default `admin`)
- `CUSTOMER_NAME` - customer name to activate in case `DO_NOT_ACTIVATE_LICENSE` is set. Otherwise, `CUSTOMER_NAME` will be inherited from the license. If `DO_NOT_ACTIVATE_LICENSE` is set and `CUSTOMER_NAME` is not set then the name will be `CUSTOMER_1`
- `TENANT_NAME` - tenant name for the one created automatically. Default value is the AWS Account Alias if it is set. If AWS Account Alias is not set the name will be `TENANT_1`
- `TENANT_AWS_REGIONS` - aws regions to activate for the automatically created tenant (default `<all regions>`). Specify regions split by space. Example: `eu-central-1 eu-west-1`
- `ADMIN_EMAILS` - customer admin emails split by space (default ``). Example: `admin1@yourcorp.com admin2@yourcorp.com`
- `TENANT_PRIMARY_CONTACTS` - tenant primary emails split by space (default ``). Example: `primary_contact1@yourcorp.com primary_contact2@yourcorp.com`
- `TENANT_SECONDARY_CONTACTS` - tenant secondary emails split by space (default ``). Example: `secondry_contact1@yourcorp.com secondary_contact2@yourcorp.com`
- `TENANT_MANAGER_CONTACTS` - tenant manager contacts split by space (default ``). Example: `tenant_manager1@yourcorp.com tenant_manager2@yourcorp.com`
- `TENANT_OWNER_EMAIL` - one tenant owner email (default ``). Example: `tenant_owner@yourcorp.com`
- `DO_NOT_ACTIVATE_LICENSE` - specify any value to skip license activation step
- `DO_NOT_ACTIVATE_TENANT` - specify any value to disable tenant creation

**Developer preferences**

These are environment variables that affect the installation and configuration process and can break some AMI features. 
They are intended for development purposes so do not touch them.

- `SRE_LOCAL_PATH` - directory where to collect all artifacts (default `/usr/local/sre`)
- `FIRST_USER` - regular Linux username to install Rule Engine for (default: the account with UID 1000, normally `admin`). The bootstrap service runs as `admin`; `admin` must have passwordless `sudo` for OS-wide package, service, and configuration steps. `FIRST_USER` also needs passwordless `sudo` for `sre-init --system` (by default it is the same account). SRE user-owned setup and Minikube operations run as `FIRST_USER`, not root.
- `HELM_RELEASE_NAME` - name of helm release for Rule Engine application (default `rule-engine`)
- `DEFECTDOJO_HELM_RELEASE_NAME` - name of helm release for DefectDojo application (default `defectdojo`)
- `GITHUB_REPO` - Rule Engine GitHub repository (default `epam/syndicate-rule-engine`)
- `LOG_PATH` - path to file where to write logs (default `/var/log/sre-init.log`)
- `ERROR_LOG_PATH` - path to file where to write errors logs (default `/var/log/sre-init.log`)
- `RULE_ENGINE_RELEASE` - version of public release to install
