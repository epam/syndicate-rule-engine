import fnmatch
import re
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from time import time
from uuid import uuid4

from pynamodb.pagination import ResultIterator

from helpers.constants import ResourceCriticality
from helpers.log_helper import get_logger
from helpers.time_helper import utc_iso
from models.resource import Resource
from models.resource_criticality_rule import ResourceCriticalityRule
from services.base_data_service import BaseDataService

_LOG = get_logger(__name__)

TAG_SEPARATOR = '='


@dataclass(frozen=True, slots=True)
class CriticalityResult:
    value: ResourceCriticality
    rule_id: str | None = None

    def to_dict(self) -> dict:
        return {'value': self.value.value, 'rule_id': self.rule_id}


UNKNOWN_CRITICALITY = CriticalityResult(ResourceCriticality.UNKNOWN)


class _CompiledRule:
    __slots__ = ('_name_re', '_tags', '_types', 'criticality', 'id')

    def __init__(self, rule: ResourceCriticalityRule):
        self.id = rule.id
        self.criticality = rule.criticality
        self._types = frozenset(rule.resource_types or ())
        self._name_re = None
        if rule.name_patterns:
            self._name_re = re.compile(
                '|'.join(
                    f'(?:{fnmatch.translate(p.lower())})'
                    for p in rule.name_patterns
                )
            )
        # tag key -> accepted values; None means any value
        self._tags: dict[str, set[str] | None] = {}
        for tag in rule.tags or ():
            key, sep, value = tag.partition(TAG_SEPARATOR)
            if not sep:
                self._tags[key] = None
            elif self._tags.get(key, set()) is not None:
                self._tags.setdefault(key, set()).add(value)

    def _match_tags(self, tags: dict[str, str]) -> bool:
        for key, values in self._tags.items():
            if key not in tags:
                continue
            if values is None or tags[key] in values:
                return True
        return False

    def matches(
        self, resource_type: str, name: str, tags: dict[str, str]
    ) -> bool:
        if self._types and resource_type not in self._types:
            return False
        if self._name_re and not self._name_re.fullmatch(name.lower()):
            return False
        return not self._tags or self._match_tags(tags)


def resource_tags(resource: Resource) -> dict[str, str]:
    """
    Cloud-specific tags (AWS, AZURE) or labels (GOOGLE, KUBERNETES)
    of a resource
    """
    try:
        tags = resource.to_cloud_resource().tags
        if not tags and isinstance(
            metadata := resource.data.get('metadata'), dict
        ):
            # raw KUBERNETES objects keep labels inside metadata
            tags = metadata.get('labels')
    except Exception:  # noqa: BLE001 malformed tags in resource data
        _LOG.debug(f'Cannot extract tags of {resource!r}')
        return {}
    if not isinstance(tags, dict):
        return {}
    return {str(k): str(v) for k, v in tags.items()}


class CriticalityRuleSet:
    """
    Resolves criticality of resources by a set of rules. The highest matched
    criticality wins, ties are resolved in favour of the oldest rule
    """

    __slots__ = ('_rules',)

    def __init__(self, rules: Iterable[ResourceCriticalityRule]):
        ordered = sorted(
            rules,
            key=lambda r: (-r.criticality.rank, r.created_at, r.id),
        )
        self._rules = tuple(_CompiledRule(rule) for rule in ordered)

    def __bool__(self) -> bool:
        return bool(self._rules)

    def resolve(
        self, resource_type: str, name: str, tags: dict[str, str]
    ) -> CriticalityResult:
        for rule in self._rules:
            if rule.matches(resource_type, name, tags):
                return CriticalityResult(rule.criticality, rule.id)
        return UNKNOWN_CRITICALITY

    def resolve_resource(self, resource: Resource) -> CriticalityResult:
        if not self._rules:
            return UNKNOWN_CRITICALITY
        return self.resolve(
            resource_type=resource.resource_type,
            name=resource.name or resource.id,
            tags=resource_tags(resource),
        )


class CriticalityResolver:
    """
    Lazily loads and caches tenants' rule sets. Must be short-lived
    (one per request) so that rules changes are visible immediately
    """

    __slots__ = ('_cache', '_service')

    def __init__(self, service: ResourceCriticalityService):
        self._service = service
        self._cache: dict[tuple[str, str], CriticalityRuleSet] = {}

    def rule_set(self, customer: str, tenant: str) -> CriticalityRuleSet:
        key = (customer, tenant)
        if key not in self._cache:
            self._cache[key] = CriticalityRuleSet(
                self._service.query(customer_name=customer, tenant_name=tenant)
            )
        return self._cache[key]

    def resolve(self, resource: Resource) -> CriticalityResult:
        return self.rule_set(
            resource.customer_name, resource.tenant_name
        ).resolve_resource(resource)


class ResourceCriticalityService(BaseDataService[ResourceCriticalityRule]):
    def create(
        self,
        customer_name: str,
        tenant_name: str,
        criticality: ResourceCriticality,
        resource_types: Iterable[str] | None = None,
        name_patterns: Iterable[str] | None = None,
        tags: Iterable[str] | None = None,
        description: str | None = None,
    ) -> ResourceCriticalityRule:
        now = time()
        return ResourceCriticalityRule(
            id=str(uuid4()),
            customer_name=customer_name,
            tenant_name=tenant_name,
            _criticality=ResourceCriticality(criticality).value,
            resource_types=sorted(resource_types) if resource_types else None,
            name_patterns=sorted(name_patterns) if name_patterns else None,
            tags=sorted(tags) if tags else None,
            description=description,
            created_at=now,
            updated_at=now,
        )

    def update(
        self,
        rule: ResourceCriticalityRule,
        criticality: ResourceCriticality,
        resource_types: Iterable[str] | None = None,
        name_patterns: Iterable[str] | None = None,
        tags: Iterable[str] | None = None,
        description: str | None = None,
    ) -> ResourceCriticalityRule:
        rule.criticality = criticality
        rule.resource_types = (
            sorted(resource_types) if resource_types else None
        )
        rule.name_patterns = sorted(name_patterns) if name_patterns else None
        rule.tags = sorted(tags) if tags else None
        rule.description = description
        rule.updated_at = time()
        return rule

    def query(
        self,
        customer_name: str | None = None,
        tenant_name: str | None = None,
        criticality: ResourceCriticality | None = None,
        limit: int | None = None,
        last_evaluated_key: dict | int | None = None,
    ) -> ResultIterator[ResourceCriticalityRule]:
        condition = None
        if customer_name:
            condition &= ResourceCriticalityRule.customer_name == customer_name
        if tenant_name:
            condition &= ResourceCriticalityRule.tenant_name == tenant_name
        if criticality:
            condition &= ResourceCriticalityRule._criticality == (
                ResourceCriticality(criticality).value
            )
        kwargs = {}
        if limit is not None:
            kwargs['limit'] = limit
        if last_evaluated_key:
            kwargs['last_evaluated_key'] = last_evaluated_key
        # NOTE: it's not actual scan, "cn_1_tn_1" index is used in mongo
        if condition is None:
            return ResourceCriticalityRule.scan(**kwargs)
        return ResourceCriticalityRule.scan(condition, **kwargs)

    def find_duplicate(
        self,
        customer_name: str,
        tenant_name: str,
        resource_types: Iterable[str] | None = None,
        name_patterns: Iterable[str] | None = None,
        tags: Iterable[str] | None = None,
        exclude_id: str | None = None,
    ) -> ResourceCriticalityRule | None:
        """
        Returns a rule of the tenant with exactly the same matchers
        """
        target = (
            sorted(resource_types or ()),
            sorted(name_patterns or ()),
            sorted(tags or ()),
        )
        for rule in self.query(
            customer_name=customer_name, tenant_name=tenant_name
        ):
            if rule.id == exclude_id:
                continue
            if (
                sorted(rule.resource_types or ()),
                sorted(rule.name_patterns or ()),
                sorted(rule.tags or ()),
            ) == target:
                return rule
        return None

    def resolver(self) -> CriticalityResolver:
        return CriticalityResolver(self)

    def dto(self, item: ResourceCriticalityRule) -> dict:
        dto = {
            'id': item.id,
            'customer_name': item.customer_name,
            'tenant_name': item.tenant_name,
            'criticality': item.criticality.value,
            'created_at': utc_iso(
                datetime.fromtimestamp(item.created_at, tz=UTC)
            ),
            'updated_at': utc_iso(
                datetime.fromtimestamp(item.updated_at, tz=UTC)
            ),
        }
        if item.resource_types:
            dto['resource_types'] = list(item.resource_types)
        if item.name_patterns:
            dto['name_patterns'] = list(item.name_patterns)
        if item.tags:
            dto['tags'] = list(item.tags)
        if item.description:
            dto['description'] = item.description
        return dto
