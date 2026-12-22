import inspect
import json
from abc import ABC, abstractmethod
from http import HTTPStatus
from typing import TYPE_CHECKING, MutableMapping, TypedDict, cast

import msgspec
from modular_sdk.commons.exception import ModularException
from modular_sdk.services.customer_service import CustomerService
from pynamodb.exceptions import PynamoDBConnectionError
from typing_extensions import Self

from helpers import RequestContext, deep_get
from helpers.constants import (
    Endpoint,
    HTTPMethod,
    MCP_JWT_KEY_SSM_NAME,
    MCP_USER_CONTEXT_HEADER,
    Permission,
)
from helpers.lambda_response import (
    LambdaOutput,
    MetricsUpdateException,
    ResponseFactory,
    SREException,
)
from helpers.log_helper import get_logger, hide_secret_values
from helpers.system_customer import SystemCustomer
from services import SP
from services import cache as cache_service
from services.clients.cognito import BaseAuthClient, UserWrapper
from services.clients.ssm import AbstractSSMClient, SecretValue
from services.environment_service import EnvironmentService
from services.job_service import JobService
from services.license_service import LicenseService
from services.platform_service import PlatformService
from services.rabbitmq_service import RabbitMQService, UserPositionMapping
from services.rbac_service import (
    PolicyService,
    PolicyStruct,
    RoleService,
    TenantAccess,
    TenantsAccessPayload,
    MCPUserContext,
)
from services.setting_service import SettingsService
from validators.sanitization import (
    ALL_RULES,
    MAX_INPUT_VIOLATIONS,
    ValidationMode,
    Violation,
    escape_for_log,
    find_violations,
    get_mode,
)


if TYPE_CHECKING:
    from modular_sdk.modular import ModularServiceProvider

    from handlers import Mapping

_LOG = get_logger(__name__)

_MCP_JWT_CACHE_KEY = 'mcp_jwt_auth'


def _extract_ssm_string(value: SecretValue | None) -> str | None:
    if isinstance(value, dict):
        value = value.get('value')
    return value if isinstance(value, str) else None


class AbstractEventProcessor(ABC):
    __slots__ = ()

    @abstractmethod
    def __call__(self, event: dict, context: RequestContext
                 ) -> tuple[dict, RequestContext]:
        """
        Returns somehow changed dict
        """


class ProcessedEvent(TypedDict):
    """
    This is a processed event that contains all kinds of useful information.
    By default, each handler receives only body (query if GET) as a single
    kwargs and all the path params as other kwargs.
    """
    method: HTTPMethod
    resource: Endpoint | None  # our resource if it can be matched: /jobs/{id}
    path: str  # real path without stage: /jobs/123 or /jobs/123/
    fullpath: str  # full real path with stage /dev/jobs/123
    client_ip: str | None
    cognito_username: str | None
    cognito_customer: str | None
    cognito_user_id: str | None
    cognito_user_role: str | None
    permission: Permission | None  # permissions for this endpoint
    is_system: bool
    body: dict  # maybe better str in order not to bind to json
    query: dict
    path_params: dict
    tenant_access_payload: TenantsAccessPayload
    additional_kwargs: dict  # additional kwargs to path to a handler
    headers: dict


class ExpandEnvironmentEventProcessor(AbstractEventProcessor):
    __slots__ = '_env',

    def __init__(self, environment_service: EnvironmentService):
        self._env = environment_service

    @classmethod
    def build(cls) -> 'ExpandEnvironmentEventProcessor':
        return cls(
            environment_service=SP.environment_service
        )

    @staticmethod
    def _resolve_stage(event: dict) -> str | None:
        # nginx reverse proxy gives this header. It also can contain query
        original = event.get('headers', {}).get('X-Original-Uri')
        path = event.get('path')
        if original and path:  # nginx reverse proxy gives this header
            # event['path'] here contains full path without stage
            try:
                return original[:original.index(path)].strip('/')
            except ValueError:
                pass
        # we could've got stage from requestContext.stage, but it always points
        # to api gw stage. That value if wrong for us in case we use a domain
        # name with prefix. So we should resolve stage as difference between
        # requestContext.path and requestContext.resourcePath
        path = deep_get(event, ('requestContext', 'path'))
        resource = deep_get(event, ('requestContext', 'resourcePath'))
        if path and resource:
            return path[:-len(resource)].strip('/')

    @staticmethod
    def _get_header_value(
        event: dict,
        header_name: str,
    ) -> str | None:
        headers = event.get('headers') or {}
        if not isinstance(headers, dict):
            return
        for name, value in headers.items():
            if (
                isinstance(name, str)
                and isinstance(value, str)
                and name.lower() == header_name.lower()
            ):
                return value

    def __call__(self, event: dict, context: RequestContext
                 ) -> tuple[dict, RequestContext]:
        """
        Adds some useful data to internal environment variables
        """

        tls = SP.tls

        tls.aws_request_id = context.aws_request_id
        tls.origin = None
        if host := self._get_header_value(event, 'Host'):
            _LOG.debug(f'Resolved host from header: {host}')
            tls.host = host
        if origin := self._get_header_value(event, 'Origin'):
            tls.origin = origin

        stage = self._resolve_stage(event)
        if stage:
            _LOG.debug(f'Resolved stage: {stage}')
            tls.stage = stage

        if context.invoked_function_arn:
            tls.account_id = RequestContext.extract_account_id(context.invoked_function_arn)

        return event, context


class ApiGatewayEventProcessor(AbstractEventProcessor):
    __slots__ = '_mapping',
    _decoder = msgspec.json.Decoder(type=dict)

    def __init__(self, mapping: dict[tuple[Endpoint, HTTPMethod], Permission | None]):
        """
        :param mapping: permissions mapping. Currently, we have one inside
        validators.registry
        """
        self._mapping = mapping

    @staticmethod
    def _is_from_step_function(event: dict) -> bool:
        """
        Standard api gateway event does not contain `execution_job_id`.
        Historically we can have a situation when the lambda is invoked by
        step function with an event which mocks api gateway's event but still
        is a bit different.
        :param event:
        :return:
        """
        return 'execution_job_id' in event

    @staticmethod
    def _prepare_step_function_event(event: dict):
        """
        Such an event has `execution_job_id` and `attempt` in his root. Also,
        its body is already an object, not a string. It does not have `path`
        :param event:
        :return:
        """
        assert isinstance(event.get('body'), dict), 'A bug found'
        event['body']['execution_job_id'] = event.pop('execution_job_id', None)
        event['body']['attempt'] = event.pop('attempt', 0)
        p = event['requestContext']['path']
        # removes stage
        event['path'] = '/' + p.strip('/').split('/', maxsplit=1)[-1]

    def __call__(self, event: dict, context: RequestContext
                 ) -> tuple[ProcessedEvent, RequestContext]:
        """
        Accepts API GW lambda proxy integration event
        """
        if self._is_from_step_function(event):
            _LOG.debug('Event came from step function. Preprocessing')
            self._prepare_step_function_event(event)

        body = event.get('body') or '{}'
        if isinstance(body, str):
            try:
                body = self._decoder.decode(body)
            except msgspec.ValidationError as e:
                _LOG.warning('Invalid body type came. Returning 400')
                raise ResponseFactory(HTTPStatus.BAD_REQUEST).message(
                    str(e)
                ).exc()
            except msgspec.DecodeError as e:
                _LOG.warning('Invalid incoming json. Returning 400')
                raise ResponseFactory(HTTPStatus.BAD_REQUEST).message(
                    str(e)
                ).exc()
        rc = event.get('requestContext') or {}
        return {
            'method': (method := HTTPMethod(event['httpMethod'])),
            'resource': (res := Endpoint.match(rc['resourcePath'])),
            'path': event['path'],  # todo may be wrong if we use custom domain
            'fullpath': rc['path'],
            'client_ip': deep_get(rc, ('identity', 'sourceIp')),
            'cognito_username': deep_get(rc, ('authorizer', 'claims',
                                              'cognito:username')),
            'cognito_customer': (cst := deep_get(rc, ('authorizer', 'claims',
                                                      'custom:customer'))),
            'cognito_user_id': deep_get(rc, ('authorizer', 'claims', 'sub')),
            'cognito_user_role': deep_get(rc, ('authorizer', 'claims',
                                               'custom:role')),
            'permission': self._mapping.get((res, method)),
            'is_system': cst == SystemCustomer.get_name(),
            'body': body,
            'query': dict(event.get('queryStringParameters') or {}),
            'path_params': dict(event.get('pathParameters') or {}),
            'tenant_access_payload': TenantsAccessPayload.build_denying_all(),
            'additional_kwargs': dict(),
            'headers': event['headers']
        }, context


class InputSanitizationEventProcessor(AbstractEventProcessor):
    """
    Centralized check of special characters, Mongo operator keys and size
    limits for body, query and path parameters of each API request. Must
    follow ApiGatewayEventProcessor. Behaviour depends on
    SRE_INPUT_VALIDATION_MODE: "report" logs violations, "enforce" returns
    400, "off" disables the check
    """
    __slots__ = '_exemptions',

    def __init__(
        self,
        exemptions: dict[tuple[Endpoint, HTTPMethod], frozenset] | None = None,
    ):
        self._exemptions = exemptions or {}

    def __call__(self, event: ProcessedEvent, context: RequestContext
                 ) -> tuple[ProcessedEvent, RequestContext]:
        mode = get_mode()
        if mode == ValidationMode.OFF:
            return event, context
        rules = ALL_RULES - self._exemptions.get(
            (event['resource'], event['method']), frozenset()
        )
        violations: list[Violation] = []
        for part in ('path_params', 'query', 'body'):
            remaining = MAX_INPUT_VIOLATIONS + 1 - len(violations)
            if remaining <= 0:
                break
            violations.extend(
                find_violations(
                    event.get(part) or {},
                    (part,),
                    rules,
                    max_violations=remaining,
                )
            )
        if not violations:
            return event, context
        truncated = len(violations) > MAX_INPUT_VIOLATIONS
        violation_count = (
            f'{MAX_INPUT_VIOLATIONS}+' if truncated else str(len(violations))
        )
        samples = '; '.join(
            f'{v.rule} at {escape_for_log(v.location)}' for v in violations[:5]
        )
        _LOG.warning(
            f'Input validation ({mode}): {violation_count} violation(s) '
            f'for {event["method"]} {escape_for_log(event["path"])}'
            f'{" (details truncated)" if truncated else ""}; '
            f'samples: {samples}'
        )
        if mode == ValidationMode.ENFORCE:
            # same location format as request model validation errors
            errors = [
                {
                    'location': list(v.location[1:]),
                    'description': v.description,
                }
                for v in violations[:MAX_INPUT_VIOLATIONS]
            ]
            if truncated:
                errors = errors[: MAX_INPUT_VIOLATIONS - 1]
                errors.append(
                    {
                        'location': [],
                        'description': (
                            'Additional violations omitted; showing the first '
                            f'{MAX_INPUT_VIOLATIONS - 1} details.'
                        ),
                    }
                )
            raise ResponseFactory(HTTPStatus.BAD_REQUEST).errors(errors).exc()
        return event, context


class RestrictCustomerEventProcessor(AbstractEventProcessor):
    """
    Each user has its own customer but a system user should be able to
    perform actions on behalf of any customer. Every request model has
    customer_id attribute that is used by handlers to manage entities of
    that customer. This processor inserts user's customer to each event body.
    Allows to provide customer_id only for system users
    """
    __slots__ = '_cs',

    # TODO organize this collection somehow else
    can_work_without_customer_id = {
        (Endpoint.CUSTOMERS, HTTPMethod.GET),

        (Endpoint.METRICS_UPDATE, HTTPMethod.POST),
        (Endpoint.METADATA_UPDATE, HTTPMethod.POST),

        (Endpoint.RULESETS, HTTPMethod.GET),
        (Endpoint.RULESETS, HTTPMethod.POST),
        (Endpoint.RULESETS, HTTPMethod.PATCH),
        (Endpoint.RULESETS, HTTPMethod.DELETE),
        (Endpoint.RULESETS_RELEASE, HTTPMethod.POST),

        (Endpoint.RULE_SOURCES_ID, HTTPMethod.GET),
        (Endpoint.RULE_SOURCES, HTTPMethod.GET),
        (Endpoint.RULE_SOURCES, HTTPMethod.POST),
        (Endpoint.RULE_SOURCES_ID, HTTPMethod.DELETE),
        (Endpoint.RULE_SOURCES_ID, HTTPMethod.PATCH),
        (Endpoint.RULE_SOURCES_ID_SYNC, HTTPMethod.POST),

        (Endpoint.RULES, HTTPMethod.GET),
        (Endpoint.RULES, HTTPMethod.DELETE),
        (Endpoint.RULE_META_UPDATER, HTTPMethod.POST),

        (Endpoint.LICENSES_LICENSE_KEY_SYNC, HTTPMethod.POST),

        (Endpoint.SETTINGS_MAIL, HTTPMethod.GET),
        (Endpoint.SETTINGS_MAIL, HTTPMethod.POST),
        (Endpoint.SETTINGS_MAIL, HTTPMethod.DELETE),
        (Endpoint.SETTINGS_SEND_REPORTS, HTTPMethod.POST),
        (Endpoint.SETTINGS_LICENSE_MANAGER_CLIENT, HTTPMethod.POST),
        (Endpoint.SETTINGS_LICENSE_MANAGER_CLIENT, HTTPMethod.GET),
        (Endpoint.SETTINGS_LICENSE_MANAGER_CLIENT, HTTPMethod.DELETE),
        (Endpoint.SETTINGS_LICENSE_MANAGER_CONFIG, HTTPMethod.POST),
        (Endpoint.SETTINGS_LICENSE_MANAGER_CONFIG, HTTPMethod.GET),
        (Endpoint.SETTINGS_LICENSE_MANAGER_CONFIG, HTTPMethod.DELETE),

        (Endpoint.INTEGRATIONS_MCP_AUTH, HTTPMethod.GET),
        (Endpoint.INTEGRATIONS_MCP_AUTH, HTTPMethod.POST),
        (Endpoint.INTEGRATIONS_MCP_AUTH, HTTPMethod.PATCH),
        (Endpoint.INTEGRATIONS_MCP_AUTH, HTTPMethod.DELETE),

        (Endpoint.EVENT, HTTPMethod.POST),

        (Endpoint.USERS_WHOAMI, HTTPMethod.GET),
        (Endpoint.USERS_RESET_PASSWORD, HTTPMethod.POST),
        (Endpoint.USERS, HTTPMethod.GET),
        (Endpoint.USERS_USERNAME, HTTPMethod.PATCH),
        (Endpoint.USERS_USERNAME, HTTPMethod.DELETE),
        (Endpoint.USERS_USERNAME, HTTPMethod.GET),

        (Endpoint.SCHEDULED_JOB, HTTPMethod.GET),
        (Endpoint.SCHEDULED_JOB_NAME, HTTPMethod.GET),

        (Endpoint.SERVICE_OPERATIONS_STATUS, HTTPMethod.GET),
    }

    def __init__(self, customer_service: CustomerService):
        self._cs = customer_service

    @classmethod
    def build(cls) -> 'RestrictCustomerEventProcessor':
        return cls(
            customer_service=SP.modular_client.customer_service()
        )

    @staticmethod
    def _get_cid(event: ProcessedEvent) -> str | None:
        one = event['query'].get('customer_id')
        two = event['query'].get('customer')
        three = event['body'].get('customer_id')
        four = event['body'].get('customer')
        return one or two or three or four

    def __call__(self, event: ProcessedEvent, context: RequestContext
                 ) -> tuple[ProcessedEvent, RequestContext]:
        if not event['cognito_username']:
            _LOG.info('Event does not contain username. No auth')
            # endpoint without auth
            return event, context
        if event['is_system']:
            # if system user is making a request he should provide customer_id
            # as a parameter to make a request on that customer's behalf.
            cid = self._get_cid(event)
            if cid and cid != SystemCustomer.get_name() and not self._cs.get(cid):
                raise ResponseFactory(HTTPStatus.BAD_REQUEST).message(
                    f'Customer {cid} does not exist. You cannot make a request'
                    f' on his behalf'
                ).exc()
            event['tenant_access_payload'] = TenantsAccessPayload.build_allowing_all()

            if (event['resource'], event['method']) in self.can_work_without_customer_id:  # noqa
                _LOG.info('System is making request that can be done without '
                          'customer_id')
                return event, context
            if not cid:
                raise ResponseFactory(HTTPStatus.BAD_REQUEST).message(
                    'Please, provide customer_id param to make a request on '
                    'his behalf'
                ).exc()
            _LOG.info(f'System is making request on behalf of {cid}')
            return event, context
        # override customer attribute for standard users with their customer
        cust = event['cognito_customer']
        match event['method']:
            case HTTPMethod.GET:
                event['query']['customer_id'] = cust
            case _:
                event['body']['customer_id'] = cust
        return event, context


class CheckPermissionEventProcessor(AbstractEventProcessor):
    """
    Processor that restricts rbac permission
    """
    __slots__ = (
        '_cache', '_env', '_modular_client', '_ps', '_rabbitmq',
        '_rs', '_settings', '_ssm', '_uc',
    )

    def __init__(
        self,
        role_service: RoleService,
        policy_service: PolicyService,
        environment_service: EnvironmentService,
        user_client: BaseAuthClient,
        ssm_client: AbstractSSMClient,
        modular_client: 'ModularServiceProvider',
        rabbitmq_service: RabbitMQService,
        settings_service: SettingsService,
    ) -> None:
        self._rs = role_service
        self._ps = policy_service
        self._env = environment_service
        self._uc = user_client
        self._ssm = ssm_client
        self._modular_client = modular_client
        self._rabbitmq = rabbitmq_service
        self._settings = settings_service
        # caches the resolved (key, algorithm) tuple under _MCP_JWT_CACHE_KEY
        self._cache = cache_service.factory(maxsize=1)

    @classmethod
    def build(cls) -> 'CheckPermissionEventProcessor':
        return cls(
            role_service=SP.role_service,
            policy_service=SP.policy_service,
            environment_service=SP.environment_service,
            user_client=SP.users_client,
            ssm_client=SP.ssm,
            modular_client=SP.modular_client,
            rabbitmq_service=SP.rabbitmq_service,
            settings_service=SP.settings_service,
        )

    @staticmethod
    def _not_allowed_message(permission: Permission) -> str:
        if permission.depends_on_tenant:
            return (f'Permission \'{permission.value}\' is not allowed '
                    f'for any tenant by your user role')
        else:
            return (f'Permission \'{permission.value}\' is not allowed '
                    f'by your user role')

    def _check_permission(self, customer: str, role_name: str,
                          permission: Permission) -> TenantsAccessPayload:
        """
        Checks users role in order to make immediate 403 in case the permission
        is not allowed. This method raises 403 in case the permission is not
        allowed.
        :param customer:
        :param role_name:
        :param permission:
        :return: TenantAccessPayload
        """
        _LOG.info(f'Checking permission: {permission}')
        factory = ResponseFactory(HTTPStatus.FORBIDDEN).message
        # todo cache role and policies?
        role = self._rs.get_nullable(customer, role_name)
        if not role:
            raise factory('Your user role was removed').exc()
        if role.is_expired():
            raise factory('Your user role has expired').exc()

        it = map(PolicyStruct.from_model, self._ps.iter_role_policies(role))
        ta = TenantAccess()
        is_allowed = False
        for policy in it:
            _LOG.info(f'Checking permission for policy: {policy.name}')
            if policy.forbids(permission):
                _LOG.debug('Policy explicitly forbids')
                raise factory(self._not_allowed_message(permission)).exc()
            is_allowed |= policy.allows(permission)
            ta.add(policy)
        if not is_allowed:
            raise factory(self._not_allowed_message(permission)).exc()
        return ta.resolve_payload(permission)

    def _load_mcp_jwt_key_and_algorithm(self) -> tuple[str | None, str]:
        configuration = self._settings.get_mcp_jwt_auth_configuration(
            value=True
        )
        if not isinstance(configuration, dict) or not configuration:
            _LOG.warning('MCP JWT Setting is not configured')
            return None, 'RS256'

        algorithm = configuration.get('algorithm') or 'RS256'
        key = _extract_ssm_string(
            self._ssm.get_secret_value(MCP_JWT_KEY_SSM_NAME)
        )
        return key, algorithm

    def _resolve_mcp_jwt_key_and_algorithm(self) -> tuple[str | None, str]:
        cached = self._cache.get(_MCP_JWT_CACHE_KEY)
        if cached is not None:
            return cached

        resolved = self._load_mcp_jwt_key_and_algorithm()
        if resolved[0]:
            self._cache[_MCP_JWT_CACHE_KEY] = resolved
        return resolved

    def _validate_mcp_context_token(self, token: str) -> dict:
        factory = ResponseFactory(HTTPStatus.FORBIDDEN).message
        if not token:
            raise factory('MCP user context token is missing').exc()
        key, algorithm = self._resolve_mcp_jwt_key_and_algorithm()
        if not key:
            _LOG.warning(
                'MCP JWT key is not configured, cannot validate MCP user '
                'context tokens'
            )
            raise factory('MCP user context token is invalid').exc()
        is_asymmetric = bool(algorithm) and algorithm.upper().startswith(
            ('RS', 'ES', 'PS')
        )
        service = self._modular_client.jwt_token_service(
            secret_key=key,
            algorithm=algorithm,
            public_key=key if is_asymmetric else None,
        )
        try:
            claims: dict = service.decode(token, verify_exp=True)
        except service.jwt.ExpiredSignatureError:
            _LOG.warning('MCP user context token has expired')
            raise factory('MCP user context token is invalid').exc()
        except (service.jwt.DecodeError, service.jwt.InvalidTokenError) as e:
            _LOG.warning(f'MCP user context token is invalid: {e}')
            raise factory('MCP user context token is invalid').exc()
        if not claims.get('customer_id'):
            _LOG.warning('MCP user context token does not contain customer')
            raise factory('MCP user context token is invalid').exc()
        return claims

    def _resolve_local_mcp_user(self, claims: dict) -> UserWrapper | None:
        """
        MCP user context claims carry an email. If a local SRE user with
        that email (username) exists, we should act on his behalf (under
        his role) instead of restricting scope via Maestro positions.
        """
        email = claims.get('email')
        if not email:
            return None
        user = self._uc.get_user_by_username(email)
        if not user or not user.customer or not user.role:
            return None
        customer_id = claims.get('customer_id')
        if customer_id and user.customer != customer_id:
            _LOG.warning(
                f'Local SRE user {email!r} belongs to customer '
                f'{user.customer!r} which differs from MCP token customer '
                f'{customer_id!r}. Ignoring local user'
            )
            return None
        return user

    def __call__(self, event: ProcessedEvent, context: RequestContext
                 ) -> tuple[ProcessedEvent, RequestContext]:
        if event['is_system']:  # do not check any permissions for system
            return event, context
        username = event['cognito_username']
        if not username:
            # no username -> means no auth on endpoint. No permission to check
            return event, context
        if not event['resource']:
            # will be aborted with 404
            _LOG.warning('A request for not known resource')
            return event, context
        permission = event['permission']
        if not permission:
            _LOG.info('No permission exist for endpoint, allowing')
            return event, context
        if not self._env.allow_disabled_permissions() and permission.is_disabled:
            raise ResponseFactory(HTTPStatus.FORBIDDEN).message(
                'Action is allowed only for system user'
            ).exc()

        headers = event.get('headers') or {}
        mcp_context_token = next(
            (v for k, v in headers.items()
             if k.lower() == MCP_USER_CONTEXT_HEADER.lower()),
            None
        )
        claims: dict | None = None
        if mcp_context_token:
            claims = self._validate_mcp_context_token(mcp_context_token)
            local_user = self._resolve_local_mcp_user(claims)
            if local_user:
                _LOG.info(
                    f'MCP user context maps to local SRE user '
                    f'{local_user.username!r}. Checking permission under '
                    f'his role instead of the service account'
                )
                event['tenant_access_payload'] = self._check_permission(
                    customer=cast(str, local_user.customer),
                    role_name=cast(str, local_user.role),
                    permission=permission
                )
                _LOG.debug(f'Resolved tenant access payload: '
                           f'{event["tenant_access_payload"]}')
                return event, context
            _LOG.info(
                'MCP user context does not map to any local SRE user. '
                'Proceeding as usual with the service account permissions'
            )

        # if cognito_username exists, cognito_customer & cognito_user_role
        # exist as well
        event['tenant_access_payload'] = self._check_permission(
            customer=cast(str, event['cognito_customer']),
            role_name=cast(str, event['cognito_user_role']),
            permission=permission
        )

        if claims is not None:
            customer = cast(str, event['cognito_customer'])
            _LOG.info(
                f'MCP user context token is valid for customer {customer!r}.'
                f' Fetching live scope from Maestro'
            )
            positions = self._rabbitmq.get_user_positions(customer, claims)
            if positions:
                tenant_names = tuple(
                    m['tenant']
                    for m in positions
                    if isinstance(m, dict) and m.get('tenant')
                )
                event['tenant_access_payload'].allow_tenants(tenant_names)

        _LOG.debug(f'Resolved tenant access payload: '
                   f'{event["tenant_access_payload"]}')
        return event, context

class RestrictTenantEventProcessor(AbstractEventProcessor):
    """
    Restricting endpoints based on tenant permissions is kind of a
    difficult task. In general, it would mean that we should adjust each
    single endpoint so that it could do its logic taking allowed tenants
    into consideration. We can do that but that is a lot of work and repeating.
    This processor will intercept some common cases like endpoints with
    {tenant_name} or {job_id} in path and will check tenant permissions
    immediately. Additionally, it will insert some data into
    event['additional_kwargs']. I know it all seems quite confusing.
    Behold example:
    imagine we have and an endpoint `GET /jobs/{job_id}`. It describes a
    job by the given job_id. Each job belongs to a specific tenant so if I
    make say this request: `GET /jobs/1` and the job with id `1` belongs to
    the tenant I have no rights to access - I should receive 403. More or less
    the same logic can be applied to a lot of other endpoints ({tenant_name},
    {platform_id}, etc.).
    So, this method will catch such endpoints, will query the request item
    (job for the example above) if necessary and perform restriction here.
    Then it will add this item to
    additional_kwargs so that it could be used in the actual handler
    without querying again.
    Although it will cover the majority of cases we still need to implement
    custom restriction for some specific endpoints. For example `GET /jobs`
    should query jobs that belong to tenants a user have access to
    """
    __slots__ = '_js', '_brs', '_ps', '_ls'

    def __init__(
        self,
        job_service: JobService,
        platform_service: PlatformService,
        license_service: LicenseService,
    ) -> None:
        self._js = job_service
        self._ps = platform_service
        self._ls = license_service

    def __call__(
        self,
        event: ProcessedEvent,
        context: RequestContext,
    ) -> tuple[ProcessedEvent, RequestContext]:
        res = event['resource']
        perm = event['permission']
        
        if not res or not perm or not perm.depends_on_tenant:
            return event, context

        if '{tenant_name}' in res:
            return self._restrict_tenant_name(event, context)
        if '{job_id}' in res:
            return self._restrict_job_id(event, context)
        if '{platform_id}' in res:
            return self._restrict_platform_id(event, context)
        if '{license_key}' in res:
            return self._restrict_license_key(event, context)
        return event, context

    @classmethod
    def build(cls) -> Self:
        return cls(
            job_service=SP.job_service,
            platform_service=SP.platform_service,
            license_service=SP.license_service
        )

    def _restrict_tenant_name(self, event: ProcessedEvent,
                              context: RequestContext
                              ) -> tuple[ProcessedEvent, RequestContext]:
        tenant_name = cast(str, event['path_params'].get('tenant_name'))
        if not event['tenant_access_payload'].is_allowed_for(tenant_name):
            raise ResponseFactory(HTTPStatus.FORBIDDEN).message(
                f'The request tenant \'{tenant_name}\' is not found'
            ).exc()
        return event, context

    def _restrict_job_id(self, event: ProcessedEvent, context: RequestContext
                         ) -> tuple[ProcessedEvent, RequestContext]:
        job_id = cast(str, event['path_params'].get('job_id'))
        job = self._js.get_nullable(hash_key=job_id)
        if not job or not event['tenant_access_payload'].is_allowed_for(job.tenant_name):
            raise ResponseFactory(HTTPStatus.NOT_FOUND).message(
                self._js.not_found_message(job_id)
            ).exc()
        event['additional_kwargs']['job_obj'] = job
        return event, context

    def _restrict_platform_id(self, event: ProcessedEvent,
                              context: RequestContext
                              ) -> tuple[ProcessedEvent, RequestContext]:
        platform_id = cast(str, event['path_params'].get('platform_id'))
        platform = self._ps.get_nullable(hash_key=platform_id)
        if not platform or not event['tenant_access_payload'].is_allowed_for(platform.tenant_name):
            raise ResponseFactory(HTTPStatus.NOT_FOUND).message(
                self._ps.not_found_message(platform_id)
            ).exc()
        event['additional_kwargs']['platform_obj'] = platform
        return event, context

    def _restrict_license_key(self, event: ProcessedEvent,
                              context: RequestContext
                              ) -> tuple[ProcessedEvent, RequestContext]:
        # todo check if license is applicable at least for one allowed tenant
        return event, context


class AbstractLambdaHandler(ABC):
    @abstractmethod
    def handle_request(self, event: MutableMapping, context: RequestContext
                       ) -> LambdaOutput:
        """
        Should be implemented. May raise TelegramBotException or any
        other kind of exception
        """

    @abstractmethod
    def lambda_handler(self, event: dict, context: RequestContext
                       ) -> LambdaOutput:
        """
        Main lambda's method that is executed
        """


class EventProcessorLambdaHandler(AbstractLambdaHandler):
    processors: tuple[AbstractEventProcessor, ...] = ()

    def _process_event(self, event: dict, context: RequestContext
                       ) -> tuple[dict, RequestContext]:
        for processor in self.processors:
            _LOG.debug(f'Processing event: {processor.__class__.__name__}')
            event, context = processor(event, context)
        return event, context

    @abstractmethod
    def handle_request(self, event: MutableMapping,
                       context: RequestContext) -> LambdaOutput:
        ...

    def lambda_handler(self, event: dict, context: RequestContext
                       ) -> LambdaOutput:
        _LOG.info(f'Starting request: {context.aws_request_id}')
        # This is the only place where we print the event. Do not print it
        # somewhere else
        _LOG.debug('Incoming event')
        _LOG.debug(json.dumps(hide_secret_values(event)))
        try:
            processed, context = self._process_event(event, context)
            return self.handle_request(event=processed, context=context)
        except MetricsUpdateException as e:
            # todo 5.0.0 refactor metrics-updater lambda to remove this except
            #  from here
            _LOG.warning('Metrics update exception occurred', exc_info=True)
            raise e  # needed for ModularJobs to track failed jobs
        except SREException as e:
            _LOG.warning(f'Application exception occurred: {e}')
            return e.build()
        except ModularException as e:
            _LOG.warning('Modular exception occurred', exc_info=True)
            return ResponseFactory(int(e.code)).message(e.content).build()
        except PynamoDBConnectionError as e:
            if e.cause_response_code not in (
                    'ProvisionedThroughputExceededException',
                    'ThrottlingException'):
                _LOG.exception('Unexpected pynamodb exception occurred')
                return ResponseFactory(
                    HTTPStatus.INTERNAL_SERVER_ERROR
                ).default().build()
            _LOG.exception(f'{e.cause_response_code} occurred. Returning 429')
            return ResponseFactory(
                HTTPStatus.TOO_MANY_REQUESTS
            ).default().build()
        except Exception:  # noqa
            _LOG.exception('Unexpected exception occurred')
            return ResponseFactory(
                HTTPStatus.INTERNAL_SERVER_ERROR
            ).default().build()


class ApiEventProcessorLambdaHandler(EventProcessorLambdaHandler):
    mapping: 'Mapping'

    def handle_request(self, event: ProcessedEvent,
                       context: RequestContext) -> LambdaOutput:
        """
        It resolves handler from the mapping using method and resource. It
        always passes query or body inside `event` kwargs (depending on
        method). Also, if a handler has some specific reserved kwargs this
        method will add additional values. Also, all `additional_kwargs` from
        event will be passes to handlers if those have that kwargs
        :param event:
        :param context:
        :return:
        """
        handler = self.mapping.get(event['resource'], {}).get(event['method'])
        if not handler:
            raise ResponseFactory(HTTPStatus.NOT_FOUND).default().exc()
        match event['method']:
            case HTTPMethod.GET:
                body = event['query']
            case _:
                body = event['body']
        # EVENT is not a good name for this param (use 'body', 'model' instead)
        #  params = dict(body=body, **event['path_params'])
        params = dict(event=body, **event['path_params'])
        parameters = inspect.signature(handler).parameters
        if '_pe' in parameters:
            # pe - Processed Event: in case we need to access some raw data
            # inside a handler.
            _LOG.debug('Expanding handler payload with raw event')
            params['_pe'] = event
        if '_tap' in parameters:
            # _tap - in case we need to know what tenants are allowed
            # inside a specific handler
            _LOG.debug('Expanding handler payload with tenant access data')
            params['_tap'] = event['tenant_access_payload']
        additional = event['additional_kwargs']
        for p in parameters:
            if p in additional:
                _LOG.debug(f'Expanding handler payload with {p}')
                params[p] = additional[p]
        return handler(**params)
