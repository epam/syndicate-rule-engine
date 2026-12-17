from pymongo.database import Database
from pynamodb.attributes import (
    ListAttribute,
    NumberAttribute,
    UnicodeAttribute,
)

from helpers.constants import Env, ResourceCriticality
from helpers.log_helper import get_logger
from models import BaseModel

_LOG = get_logger(__name__)


def create_resource_criticality_rules_indexes(
    db: Database,
) -> tuple[str, ...]:
    collection = db.get_collection(ResourceCriticalityRule.Meta.table_name)
    indexes = collection.index_information()

    name = 'cn_1_tn_1'
    if name not in indexes:
        _LOG.info(f'Index {name} does not exist yet')
        collection.create_index([('cn', 1), ('tn', 1)], name=name)
    return (name,)


class ResourceCriticalityRule(BaseModel):
    """
    Customer-set criticality for tenant resources that match the rule.
    Values within one matcher list are OR-ed, non-empty lists are AND-ed
    """

    class Meta:
        table_name = 'SREResourceCriticalityRules'
        region = Env.AWS_REGION.get()

    id = UnicodeAttribute(hash_key=True, attr_name='i')
    customer_name = UnicodeAttribute(attr_name='cn')
    tenant_name = UnicodeAttribute(attr_name='tn')
    _criticality = UnicodeAttribute(attr_name='c')

    # prefixed Cloud Custodian resource types, e.g. aws.ec2
    resource_types = ListAttribute(
        attr_name='rt', of=UnicodeAttribute, null=True
    )
    # case-insensitive glob patterns for resource name, e.g. prod-*
    name_patterns = ListAttribute(
        attr_name='np', of=UnicodeAttribute, null=True
    )
    # "key=value" or just "key" if any value is acceptable
    tags = ListAttribute(attr_name='tg', of=UnicodeAttribute, null=True)

    description = UnicodeAttribute(attr_name='d', null=True)
    created_at = NumberAttribute(attr_name='ca')
    updated_at = NumberAttribute(attr_name='ua')

    @property
    def criticality(self) -> ResourceCriticality:
        return ResourceCriticality(self._criticality)

    @criticality.setter
    def criticality(self, value: ResourceCriticality):
        self._criticality = ResourceCriticality(value).value
