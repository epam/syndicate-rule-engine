from collections.abc import Callable
from datetime import datetime
from functools import partial
from http import HTTPStatus

from modular_sdk.models.tenant import Tenant
from modular_sdk.modular import ModularServiceProvider
from pynamodb.pagination import ResultIterator

from handlers import AbstractHandler, Mapping
from helpers import NextToken
from helpers.constants import Cloud, Endpoint, HTTPMethod
from helpers.lambda_response import ResponseFactory
from helpers.log_helper import get_logger
from helpers.regions import (
    AllRegionsWithGlobal,
    get_region_by_cloud_with_global,
)
from models.resource import Resource
from services import SP
from services.platform_service import Platform, PlatformService
from services.resource_criticality_service import (
    CriticalityResult,
    ResourceCriticalityService,
)
from services.resources_service import ResourcesService
from validators.swagger_request_models import (
    PlatformK8sResourcesGetModel,
    ResourcesArnGetModel,
    ResourcesGetModel,
)
from validators.utils import validate_kwargs

_LOG = get_logger(__name__)

# max number of resources examined by one request filtered by criticality
CRITICALITY_FILTER_SCAN_BUDGET = 5000


class ResourceHandler(AbstractHandler):
    def __init__(
        self,
        modular_service: ModularServiceProvider,
        resources_service: ResourcesService,
        platform_service: PlatformService,
        resource_criticality_service: ResourceCriticalityService,
    ):
        self._ms = modular_service
        self._rs = resources_service
        self._ps = platform_service
        self._rcs = resource_criticality_service

    @classmethod
    def build(cls):
        return cls(
            modular_service=SP.modular_client,
            resources_service=SP.resources_service,
            platform_service=SP.platform_service,
            resource_criticality_service=SP.resource_criticality_service,
        )

    @property
    def mapping(self) -> Mapping:
        return {
            Endpoint.RESOURCES: {HTTPMethod.GET: self.get_resources},
            Endpoint.RESOURCES_ARN: {HTTPMethod.GET: self.get_resource_by_arn},
            Endpoint.PLATFORMS_K8S_ID_RESOURCES: {
                HTTPMethod.GET: self.get_platform_resources
            },
        }

    def _validate_tenant(
        self, tenant_name: str | None, customer: str | None = None
    ) -> Tenant | None:
        if not tenant_name:
            return None

        tenant = self._ms.tenant_service().get(tenant_name)
        if not tenant or not tenant.is_active:
            raise ValueError(f'Tenant {tenant_name} does not exist')

        if customer and tenant.customer_name != customer:
            raise ValueError(
                f'Tenant {tenant_name} does not belong to customer {customer}'
            )

        return tenant

    def _validate_resource_type(
        self, resource_type: str | None, tenant: Tenant | None = None
    ) -> tuple[str, Cloud] | None:
        if not resource_type:
            return None

        resource_cloud = None
        if '.' in resource_type:
            resource_cloud = resource_type.split('.')[0].upper()
        tenant_cloud = tenant.cloud.upper() if tenant else None
        if resource_cloud and tenant_cloud and resource_cloud != tenant_cloud:
            raise ValueError(
                f'Resource type {resource_type} does not match tenant cloud {tenant_cloud}'
            )

        if resource_cloud:
            cloud = Cloud.parse(resource_cloud, safe=False)
        elif tenant_cloud:
            cloud = Cloud.parse(tenant_cloud, safe=False)
        else:
            cloud = Cloud.AWS

        if not resource_cloud:
            resource_type = (
                f'{self._rs.cloud_to_prefix(cloud)}.{resource_type}'
            )

        resources_types = self._rs.get_resource_types_by_cloud(cloud)

        if resource_type not in resources_types:
            raise ValueError(
                f'Resource type {resource_type} is not supported for cloud {cloud.value}'
            )

        return resource_type, cloud

    def _validate_location(
        self, location: str | None, cloud: Cloud | None = None
    ):
        if not location:
            return None

        if cloud:
            locations = get_region_by_cloud_with_global(cloud)
        else:
            locations = AllRegionsWithGlobal

        if location not in locations:
            raise ValueError(
                f'Location {location} is not supported for cloud {cloud.value}'
            )

    def _validate_event(self, event: ResourcesGetModel):
        """
        Validate the event's parameters. Tries to add cloud provider prefix
        to resource_type if it is not specified.
        """
        try:
            tenant = self._validate_tenant(
                event.tenant_name, event.customer_id
            )

            pair = self._validate_resource_type(
                event.resource_type, tenant=tenant
            )

            event.resource_type = pair[0] if pair else None
            cloud = (pair[1] if pair else None) or (
                Cloud.parse(tenant.cloud, safe=False) if tenant else None
            )

            self._validate_location(event.location, cloud=cloud)
        except ValueError as e:
            raise (
                ResponseFactory(HTTPStatus.UNPROCESSABLE_ENTITY)
                .message(str(e))
                .exc()
            )

    def _get_platform(self, platform_id: str, customer: str | None) -> Platform:
        """
        Resolves the platform and makes sure the caller is allowed to see it
        """
        platform = self._ps.get_nullable(hash_key=platform_id)
        if not platform or (customer and platform.customer != customer):
            raise (
                ResponseFactory(HTTPStatus.NOT_FOUND)
                .message(f'Platform {platform_id} not found')
                .exc()
            )
        return platform

    def _validate_k8s_resource_type(
        self, resource_type: str | None
    ) -> str | None:
        """
        Normalizes a k8s resource type adding the "k8s." prefix if needed
        """
        if not resource_type:
            return None
        try:
            prefix = self._rs.cloud_to_prefix(Cloud.K8S)
            if '.' not in resource_type:
                resource_type = f'{prefix}.{resource_type}'
            elif not resource_type.startswith(f'{prefix}.'):
                raise ValueError(
                    f'Resource type {resource_type} is not a KUBERNETES '
                    f'resource type'
                )

            if resource_type not in self._rs.get_resource_types_by_cloud(
                Cloud.K8S
            ):
                raise ValueError(
                    f'Resource type {resource_type} is not supported for '
                    f'cloud {Cloud.KUBERNETES.value}'
                )
        except ValueError as e:
            raise (
                ResponseFactory(HTTPStatus.UNPROCESSABLE_ENTITY)
                .message(str(e))
                .exc()
            )
        return resource_type

    def _build_resource_dto(
        self, resource, criticality: CriticalityResult
    ) -> dict:
        dto = {
            'id': resource.id,
            'name': resource.name,
            'location': resource.location,
            'resource_type': resource.resource_type,
            'tenant_name': resource.tenant_name,
            'customer_name': resource.customer_name,
            'data': resource.data,
            'sync_date': datetime.fromtimestamp(resource.sync_date),
            'criticality': criticality.to_dict(),
        }
        if resource.arn:
            dto['arn'] = resource.arn
        if resource.platform_id:
            dto['platform_id'] = resource.platform_id
        if resource.namespace:
            dto['namespace'] = resource.namespace

        return dto

    def _paginate(
        self,
        query: Callable[..., ResultIterator[Resource]],
        event: ResourcesGetModel | PlatformK8sResourcesGetModel,
    ) -> tuple[list[dict], int | None]:
        """
        Resolves criticality of each queried resource. Criticality is not
        persisted, so when filtering by it the resources are filtered after
        querying: the query is continued until the page is filled or the
        scan budget is exhausted. Next token is the number of resources
        examined so far, so pagination stays consistent
        """
        resolver = self._rcs.resolver()
        lek = NextToken.deserialize(event.next_token).value
        if not event.criticality:
            it = query(limit=event.limit, last_evaluated_key=lek)
            dtos = [
                self._build_resource_dto(r, resolver.resolve(r)) for r in it
            ]
            return dtos, it.last_evaluated_key

        it = query(limit=None, last_evaluated_key=lek)
        dtos = []
        for examined, resource in enumerate(it, start=1):
            criticality = resolver.resolve(resource)
            if criticality.value in event.criticality:
                dtos.append(self._build_resource_dto(resource, criticality))
                if len(dtos) >= event.limit:
                    break
            if examined >= CRITICALITY_FILTER_SCAN_BUDGET:
                break
        return dtos, it.last_evaluated_key

    @validate_kwargs
    def get_resources(self, event: ResourcesGetModel):
        """
        Get resources with optional filtering and pagination.
        """
        _LOG.debug('Getting resources')

        self._validate_event(event)

        dtos, lek = self._paginate(
            partial(
                self._rs.get_resources,
                id=event.id,
                name=event.name,
                location=event.location,
                resource_type=event.resource_type,
                tenant_name=event.tenant_name,
                customer_name=event.customer_id,
            ),
            event,
        )

        return (
            ResponseFactory()
            .items(it=dtos, next_token=NextToken(lek))
            .build()
        )

    @validate_kwargs
    def get_platform_resources(
        self,
        event: PlatformK8sResourcesGetModel,
        platform_id: str,
        platform_obj: Platform | None = None,
    ):
        """
        Get the collected inventory of a specific K8S platform.
        """
        _LOG.debug(f'Getting resources of platform {platform_id}')

        # platform_obj is resolved by the tenant-access restriction processor
        platform = platform_obj or self._get_platform(
            platform_id, event.customer_id
        )
        if event.customer_id and platform.customer != event.customer_id:
            raise (
                ResponseFactory(HTTPStatus.NOT_FOUND)
                .message(f'Platform {platform_id} not found')
                .exc()
            )
        resource_type = self._validate_k8s_resource_type(event.resource_type)

        dtos, lek = self._paginate(
            partial(
                self._rs.get_resources,
                id=event.id,
                name=event.name,
                resource_type=resource_type,
                platform_id=platform.id,
                namespace=event.namespace,
                customer_name=platform.customer,
            ),
            event,
        )

        return (
            ResponseFactory()
            .items(it=dtos, next_token=NextToken(lek))
            .build()
        )

    @validate_kwargs
    def get_resource_by_arn(self, event: ResourcesArnGetModel):
        """
        Get a resource by its ARN.
        """
        _LOG.debug(f'Getting resource by ARN: {event.arn}')

        resource = self._rs.get_resource_by_arn(event.arn)
        if not resource or resource.customer_name != event.customer_id:
            raise (
                ResponseFactory(HTTPStatus.NOT_FOUND)
                .message(f'Resource with ARN {event.arn} not found')
                .exc()
            )

        return (
            ResponseFactory()
            .data(
                data=self._build_resource_dto(
                    resource, self._rcs.resolver().resolve(resource)
                )
            )
            .build()
        )
