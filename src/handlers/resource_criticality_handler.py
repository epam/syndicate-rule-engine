from collections.abc import Iterable
from http import HTTPStatus

from modular_sdk.models.tenant import Tenant
from modular_sdk.modular import ModularServiceProvider

from handlers import AbstractHandler, Mapping
from helpers import NextToken
from helpers.constants import Cloud, Endpoint, HTTPMethod
from helpers.lambda_response import ResponseFactory, build_response
from helpers.log_helper import get_logger
from models.resource_criticality_rule import ResourceCriticalityRule
from services import SP
from services.resource_criticality_service import ResourceCriticalityService
from services.resources_service import ResourcesService
from validators.swagger_request_models import (
    BaseModel,
    ResourceCriticalityRulePostModel,
    ResourceCriticalityRulePutModel,
    ResourceCriticalityRulesGetModel,
)
from validators.utils import validate_kwargs

_LOG = get_logger(__name__)


class ResourceCriticalityHandler(AbstractHandler):
    def __init__(
        self,
        modular_service: ModularServiceProvider,
        resources_service: ResourcesService,
        resource_criticality_service: ResourceCriticalityService,
    ):
        self._ms = modular_service
        self._rs = resources_service
        self._rcs = resource_criticality_service

    @classmethod
    def build(cls):
        return cls(
            modular_service=SP.modular_client,
            resources_service=SP.resources_service,
            resource_criticality_service=SP.resource_criticality_service,
        )

    @property
    def mapping(self) -> Mapping:
        return {
            Endpoint.RESOURCES_CRITICALITY_RULES: {
                HTTPMethod.GET: self.list_rules,
                HTTPMethod.POST: self.create_rule,
            },
            Endpoint.RESOURCES_CRITICALITY_RULES_ID: {
                HTTPMethod.GET: self.get_rule,
                HTTPMethod.PUT: self.update_rule,
                HTTPMethod.DELETE: self.delete_rule,
            },
        }

    def _get_tenant(self, tenant_name: str, customer: str | None) -> Tenant:
        tenant = self._ms.tenant_service().get(tenant_name)
        if (
            not tenant
            or not tenant.is_active
            or (customer and tenant.customer_name != customer)
        ):
            raise (
                ResponseFactory(HTTPStatus.NOT_FOUND)
                .message(f'Active tenant {tenant_name} not found')
                .exc()
            )
        return tenant

    def _get_rule(
        self, rule_id: str, customer: str | None
    ) -> ResourceCriticalityRule:
        rule = self._rcs.get_nullable(rule_id)
        if not rule or (customer and rule.customer_name != customer):
            raise (
                ResponseFactory(HTTPStatus.NOT_FOUND)
                .message(self._rcs.not_found_message(rule_id))
                .exc()
            )
        return rule

    def _normalize_resource_types(
        self, resource_types: Iterable[str], tenant: Tenant
    ) -> set[str]:
        """
        Adds the tenant cloud prefix to resource types without it and makes
        sure that the types are supported. Besides tenant's cloud,
        KUBERNETES types are allowed because K8S platforms belong to tenants
        """
        tenant_cloud = Cloud.parse(tenant.cloud)
        allowed = {Cloud.K8S}
        if tenant_cloud:
            allowed.add(tenant_cloud)
        result = set()
        for rt in resource_types:
            prefix, sep, rest = rt.partition('.')
            if sep:
                cloud = Cloud.parse(prefix)
                if cloud in allowed:
                    rt = f'{self._rs.cloud_to_prefix(cloud)}.{rest}'
            else:
                cloud = tenant_cloud
                if cloud:
                    rt = f'{self._rs.cloud_to_prefix(cloud)}.{rt}'
            if cloud not in allowed:
                raise (
                    ResponseFactory(HTTPStatus.UNPROCESSABLE_ENTITY)
                    .message(
                        f'Resource type {rt} cannot be used for tenant of '
                        f'cloud {tenant.cloud}'
                    )
                    .exc()
                )
            if rt not in self._rs.get_resource_types_by_cloud(cloud):
                raise (
                    ResponseFactory(HTTPStatus.UNPROCESSABLE_ENTITY)
                    .message(
                        f'Resource type {rt} is not supported for cloud '
                        f'{cloud.value}'
                    )
                    .exc()
                )
            result.add(rt)
        return result

    def _ensure_unique(
        self,
        tenant: Tenant,
        resource_types: set[str],
        name_patterns: set[str],
        tags: set[str],
        exclude_id: str | None = None,
    ) -> None:
        duplicate = self._rcs.find_duplicate(
            customer_name=tenant.customer_name,
            tenant_name=tenant.name,
            resource_types=resource_types,
            name_patterns=name_patterns,
            tags=tags,
            exclude_id=exclude_id,
        )
        if duplicate:
            raise (
                ResponseFactory(HTTPStatus.CONFLICT)
                .message(
                    'Criticality rule with the same matchers already '
                    f'exists for tenant {tenant.name}. ID: {duplicate.id!r}'
                )
                .exc()
            )

    @validate_kwargs
    def list_rules(self, event: ResourceCriticalityRulesGetModel):
        if event.tenant_name:
            self._get_tenant(event.tenant_name, event.customer_id)
        it = self._rcs.query(
            customer_name=event.customer_id,
            tenant_name=event.tenant_name,
            criticality=event.criticality,
            limit=event.limit,
            last_evaluated_key=NextToken.deserialize(event.next_token).value,
        )
        items = [self._rcs.dto(rule) for rule in it]
        return (
            ResponseFactory()
            .items(it=items, next_token=NextToken(it.last_evaluated_key))
            .build()
        )

    @validate_kwargs
    def get_rule(self, event: BaseModel, id: str):
        rule = self._get_rule(id, event.customer_id)
        return ResponseFactory().data(self._rcs.dto(rule)).build()

    @validate_kwargs
    def create_rule(self, event: ResourceCriticalityRulePostModel):
        tenant = self._get_tenant(event.tenant_name, event.customer_id)
        resource_types = self._normalize_resource_types(
            event.resource_types or (), tenant
        )
        name_patterns = event.name_patterns or set()
        tags = event.tags or set()
        self._ensure_unique(tenant, resource_types, name_patterns, tags)

        rule = self._rcs.create(
            customer_name=tenant.customer_name,
            tenant_name=tenant.name,
            criticality=event.criticality,
            resource_types=resource_types,
            name_patterns=name_patterns,
            tags=tags,
            description=event.description,
        )
        self._rcs.save(rule)
        _LOG.info(f'Resource criticality rule {rule.id} was created')
        return (
            ResponseFactory(HTTPStatus.CREATED)
            .data(self._rcs.dto(rule))
            .build()
        )

    @validate_kwargs
    def update_rule(self, event: ResourceCriticalityRulePutModel, id: str):
        rule = self._get_rule(id, event.customer_id)
        tenant = self._get_tenant(rule.tenant_name, rule.customer_name)
        resource_types = self._normalize_resource_types(
            event.resource_types
            if event.resource_types is not None
            else (rule.resource_types or ()),
            tenant,
        )
        name_patterns = (
            event.name_patterns
            if event.name_patterns is not None
            else set(rule.name_patterns or ())
        )
        tags = event.tags if event.tags is not None else set(rule.tags or ())
        if not (resource_types or name_patterns or tags):
            raise (
                ResponseFactory(HTTPStatus.UNPROCESSABLE_ENTITY)
                .message(
                    'At least one of resource_types, name_patterns or tags '
                    'must remain specified'
                )
                .exc()
            )
        self._ensure_unique(
            tenant, resource_types, name_patterns, tags, exclude_id=rule.id
        )

        self._rcs.update(
            rule=rule,
            criticality=event.criticality or rule.criticality,
            resource_types=resource_types,
            name_patterns=name_patterns,
            tags=tags,
            description=(
                event.description
                if 'description' in event.model_fields_set
                else rule.description
            ),
        )
        self._rcs.save(rule)
        return ResponseFactory().data(self._rcs.dto(rule)).build()

    @validate_kwargs
    def delete_rule(self, event: BaseModel, id: str):
        rule = self._get_rule(id, event.customer_id)
        self._rcs.delete(rule)
        _LOG.info(f'Resource criticality rule {id} was deleted')
        return build_response(code=HTTPStatus.NO_CONTENT)
