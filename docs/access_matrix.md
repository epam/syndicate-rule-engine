# Access Matrix

Syndicate Rule Engine (S.RE) implements a role-based access model (RBAC) with tenant-level scoping in order to grant
granular access to required resources and actions, sticking to the 'least privilege' practice.
Access is defined by *policies* (a set of permissions with an `allow`/`deny` effect, optionally limited to specific
tenants), which are attached to *roles*, which are in turn assigned to *users*.

Once the installation is deployed (`python main.py init`), the 'System Administrator', also known as 'root' or the
system user, is available to configure the installation. This user is also able to create Customers - the logically
separated workspaces for clients. Once a Customer entity is created, the 'Customer Admin' is created to configure it
as required, as well as manage its Identities and Access (users, roles, policies). It is bound by the Customer
workspace and cannot access other Customers' data.

To perform a successful request to a specific endpoint three conditions must be satisfied:

1) A user must provide an authentication token
2) The user's role must contain a permission that is required by this endpoint (permissions are not checked for the
   system user)
3) The endpoint must not be a system one. Those are only for the system administrator. They are always unavailable
   for standard users

> **Note:** a system-only permission cannot be assigned to a policy. Setting the environment variable
> `SRE_ALLOW_DISABLED_PERMISSIONS_FOR_STANDARD_USERS` lifts condition 3, but it is not recommended.

## Sign-in Protection

`POST /signin` does not require an authentication token, but it is protected against brute-force attempts.
Failed attempts are counted independently by username and resolved client IP. Five failures for either
identifier within 15 minutes trigger a 15-minute cooldown; requests during the cooldown return HTTP `429`
with a `Retry-After` header. A successful sign-in clears the username counter.

When S.RE is behind a reverse proxy, configure `SRE_TRUSTED_PROXY_CIDRS` with the proxy's CIDRs so the
client-IP counter can use the forwarded client address. S.RE honors `X-Forwarded-For` only when the
immediate peer is in a configured trusted network.

## User Types

![Users Types](./assets/access_matrix_users.png)

## Password Expiration

API user passwords expire according to the configured password lifetime:

- A password set by the user is valid for `SRE_USER_PASSWORD_EXPIRATION_DAYS`
  days (default `90`). Set this variable to `0` to disable expiration.
- A password set by an administrator for another user, including the initial
  password when creating a user, is temporary. It is valid for
  `SRE_USER_TEMP_PASSWORD_EXPIRATION_DAYS` days (default `5`). The CLI warns
  after user creation; the user should change the password with
  `sre users change_password` before it expires.
- Existing users receive an expiration date on their next sign-in.
  `system_user` is exempt.
- After expiration, the user cannot sign in or refresh their token. An
  administrator can reset the password with `PATCH /users/{username}`
  (`users:update`); this sets another temporary password. Users can change
  their own password with `POST /users/reset-password`
  (`users:reset_password`) without providing the old password. The new
  password must differ from the current one.
- Password changes revoke refresh tokens. An already-issued access token
  remains usable until its normal expiration.

## Permissions List

Here is a list of all permissions available in Syndicate Rule Engine. The grantable list is the same as the one printed
by `python main.py show-permissions`.

### Installation Management Actions (System Administrator only)

17 permissions:

```commandline
"system:update_metrics",
"system:update_metadata",
"license:sync",
"settings:describe_mail",
"settings:create_mail",
"settings:delete_mail",
"settings:change_send_reports",
"settings:create_lm_config",
"settings:update_lm_config",
"settings:delete_lm_config",
"settings:create_lm_client",
"settings:update_lm_client",
"settings:delete_lm_client",
"mcp_auth:describe",
"mcp_auth:create",
"mcp_auth:update",
"mcp_auth:delete"
```

### Customer Management Actions (Customer Admin and any user whose role grants them)

```commandline
"report:push_report_to_dojo",
"report:push_to_dojo_batch",
"report:push_report_to_chronicle",
"report:push_report_to_chronicle_tenant",
"report:post_operational",
"report:post_project",
"report:post_department",
"report:post_clevel",
"report:get_diagnostic",
"report:get_status",
"report:get_digest",
"report:get_digest_batch",
"report:get_details",
"report:get_details_batch",
"report:get_findings",
"report:get_findings_batch",
"report:get_job_compliance",
"report:get_tenant_compliance",
"report:get_job_questionnaire",
"report:get_tenant_questionnaire",
"report:list_questionnaire_standards",
"report:get_job_errors",
"report:get_job_rules",
"report:get_tenant_rules",
"report:get_tenant_latest_resources",
"report:get_k8s_platform_latest_resources",
"report:get_k8s_platform_latest_rbac",
"report:get_k8s_platform_job_rbac",
"report:get_k8s_platform_latest_workloads",
"report:get_k8s_platform_job_workloads",
"report:get_job_resources",
"report:get_job_resources_batch",
"report:get_top_violations_report",
"report:get_top_violations_compare_report",
"report:get_tenant_latest_raw_report",
"report:get_dashboard",
"job:query",
"job:get",
"job:post_for_tenant",
"job:post_for_k8s_platform",
"job:terminate",
"job:resume",
"customer:describe",
"customer:set_excluded_rules",
"customer:get_excluded_rules",
"tenant:query",
"tenant:get",
"tenant:get_active_licenses",
"tenant:set_excluded_rules",
"tenant:get_excluded_rules",
"iam:describe_policy",
"iam:create_policy",
"iam:update_policy",
"iam:remove_policy",
"iam:describe_role",
"iam:create_role",
"iam:update_role",
"iam:remove_role",
"rule:describe",
"rule:delete",
"system:update_meta",
"service_operations:status",
"ruleset:describe",
"ruleset:create",
"ruleset:update",
"ruleset:delete",
"ruleset:release",
"rule_source:describe",
"rule_source:create",
"rule_source:update",
"rule_source:delete",
"rule_source:sync",
"event:post",
"license:add_license",
"license:query",
"license:get",
"license:delete_license",
"license:activate",
"license:get_activation",
"license:delete_activation",
"license:update_activation",
"scheduled-job:get",
"scheduled-job:query",
"scheduled-job:register",
"scheduled-job:deregister",
"scheduled-job:update",
"settings:describe_lm_config",
"settings:describe_lm_client",
"rabbitmq:describe",
"rabbitmq:create",
"rabbitmq:delete",
"event_sources:describe",
"event_sources:create",
"event_sources:update",
"event_sources:delete",
"batch_results:get",
"batch_results:query",
"platform:get_k8s",
"platform:query_k8",
"platform:create_k8s",
"platform:update_k8s",
"platform:delete_k8s",
"self_integration:create",
"self_integration:update",
"self_integration:describe",
"self_integration:delete",
"dojo_integration:create",
"dojo_integration:describe",
"dojo_integration:delete",
"dojo_integration:activate",
"dojo_integration:get_activation",
"dojo_integration:delete_activation",
"chronicle_integration:create",
"chronicle_integration:describe",
"chronicle_integration:delete",
"chronicle_integration:activate",
"chronicle_integration:get_activation",
"chronicle_integration:delete_activation",
"credentials:describe",
"credentials:bind",
"credentials:unbind",
"credentials:get_binding",
"users:describe",
"users:create",
"users:update",
"users:delete",
"users:get_caller",
"users:reset_password",
"resources:get",
"platform_resources:get",
"resources_exceptions:get",
"resources_exceptions:create",
"resources_exceptions:update",
"resources_exceptions:delete",
"resources_criticality_rules:get",
"resources_criticality_rules:create",
"resources_criticality_rules:update",
"resources_criticality_rules:delete"
```

The following permissions can be allowed for one tenant and forbidden for another within the same customer
(i.e. they can be limited by the `tenants` attribute of a policy); all the others apply to the whole customer:

```commandline
"report:push_report_to_dojo",
"report:push_report_to_chronicle",
"report:push_report_to_chronicle_tenant",
"report:post_operational",
"report:get_digest",
"report:get_digest_batch",
"report:get_details",
"report:get_details_batch",
"report:get_findings",
"report:get_findings_batch",
"report:get_job_compliance",
"report:get_tenant_compliance",
"report:get_job_questionnaire",
"report:get_tenant_questionnaire",
"report:list_questionnaire_standards",
"report:get_job_errors",
"report:get_job_rules",
"report:get_tenant_rules",
"report:get_tenant_latest_resources",
"report:get_k8s_platform_latest_resources",
"report:get_k8s_platform_latest_rbac",
"report:get_k8s_platform_job_rbac",
"report:get_k8s_platform_latest_workloads",
"report:get_k8s_platform_job_workloads",
"report:get_job_resources",
"report:get_job_resources_batch",
"report:get_top_violations_report",
"report:get_top_violations_compare_report",
"report:get_tenant_latest_raw_report",
"report:get_dashboard",
"job:query",
"job:get",
"job:post_for_tenant",
"job:post_for_k8s_platform",
"job:terminate",
"job:resume",
"tenant:query",
"tenant:get",
"tenant:get_active_licenses",
"tenant:set_excluded_rules",
"tenant:get_excluded_rules",
"scheduled-job:register",
"batch_results:get",
"platform:get_k8s",
"platform:query_k8",
"platform:create_k8s",
"platform:update_k8s",
"platform:delete_k8s",
"platform_resources:get"
```

The mapping between endpoints and permissions is described in Annex 2 of the [User Guide](./sre_user_guide.md).
