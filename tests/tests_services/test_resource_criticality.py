from unittest.mock import Mock

import pytest

from helpers.constants import ResourceCriticality
from models.resource_criticality_rule import ResourceCriticalityRule
from services.resource_criticality_service import (
    UNKNOWN_CRITICALITY,
    CriticalityRuleSet,
    resource_tags,
)


def _rule(
    criticality,
    rule_id='r1',
    created_at=1.0,
    resource_types=None,
    name_patterns=None,
    tags=None,
):
    return ResourceCriticalityRule(
        id=rule_id,
        customer_name='C',
        tenant_name='T',
        _criticality=criticality.value,
        resource_types=resource_types,
        name_patterns=name_patterns,
        tags=tags,
        created_at=created_at,
        updated_at=created_at,
    )


@pytest.mark.parametrize(
    'raw,expected',
    [
        ('very_high', ResourceCriticality.VERY_HIGH),
        ('Very High', ResourceCriticality.VERY_HIGH),
        ('LOW', ResourceCriticality.LOW),
        ('', ResourceCriticality.UNKNOWN),
    ],
)
def test_parse_criticality(raw, expected):
    assert ResourceCriticality.parse(raw) is expected


def test_parse_criticality_invalid():
    with pytest.raises(ValueError):
        ResourceCriticality.parse('extreme')


def test_empty_rule_set_is_unknown():
    assert (
        CriticalityRuleSet([]).resolve('aws.ec2', 'name', {})
        == UNKNOWN_CRITICALITY
    )


@pytest.mark.parametrize(
    'kwargs,resource,matches',
    [
        ({'resource_types': ['aws.ec2']}, ('aws.ec2', 'x', {}), True),
        ({'resource_types': ['aws.ec2']}, ('aws.s3', 'x', {}), False),
        (
            {'resource_types': ['aws.ec2', 'aws.s3']},
            ('aws.s3', 'x', {}),
            True,
        ),
        ({'name_patterns': ['prod-*']}, ('aws.ec2', 'PROD-db', {}), True),
        ({'name_patterns': ['prod-*']}, ('aws.ec2', 'dev-prod-db', {}), False),
        (
            {'name_patterns': ['prod-*', '*-db']},
            ('aws.ec2', 'dev-db', {}),
            True,
        ),
        ({'tags': ['env=prod']}, ('aws.ec2', 'x', {'env': 'prod'}), True),
        ({'tags': ['env=prod']}, ('aws.ec2', 'x', {'env': 'dev'}), False),
        ({'tags': ['critical']}, ('aws.ec2', 'x', {'critical': ''}), True),
        ({'tags': ['critical']}, ('aws.ec2', 'x', {'other': '1'}), False),
        (
            {'tags': ['env=prod', 'env=stage']},
            ('aws.ec2', 'x', {'env': 'stage'}),
            True,
        ),
        (
            {'resource_types': ['aws.ec2'], 'tags': ['env=prod']},
            ('aws.ec2', 'x', {'env': 'dev'}),
            False,
        ),
        (
            {'resource_types': ['aws.ec2'], 'name_patterns': ['db?']},
            ('aws.ec2', 'db1', {}),
            True,
        ),
    ],
)
def test_rule_matching(kwargs, resource, matches):
    rule_set = CriticalityRuleSet([_rule(ResourceCriticality.HIGH, **kwargs)])
    result = rule_set.resolve(*resource)
    if matches:
        assert result.value is ResourceCriticality.HIGH
        assert result.rule_id == 'r1'
    else:
        assert result == UNKNOWN_CRITICALITY


def test_highest_criticality_wins():
    rule_set = CriticalityRuleSet(
        [
            _rule(ResourceCriticality.LOW, 'low', resource_types=['aws.ec2']),
            _rule(ResourceCriticality.VERY_HIGH, 'vh', tags=['env=prod']),
            _rule(ResourceCriticality.MEDIUM, 'm', name_patterns=['*']),
        ]
    )
    assert rule_set.resolve('aws.ec2', 'a', {'env': 'prod'}).rule_id == 'vh'
    assert rule_set.resolve('aws.ec2', 'a', {}).rule_id == 'm'


def test_tie_resolved_by_oldest_rule():
    rule_set = CriticalityRuleSet(
        [
            _rule(ResourceCriticality.HIGH, 'new', 2.0, name_patterns=['*']),
            _rule(ResourceCriticality.HIGH, 'old', 1.0, name_patterns=['*']),
        ]
    )
    assert rule_set.resolve('aws.ec2', 'a', {}).rule_id == 'old'


def _resource(resource_type, data, name=None, rid='rid'):
    resource = Mock()
    resource.resource_type = resource_type
    resource.name = name
    resource.id = rid
    resource.data = data
    resource.to_cloud_resource.return_value.tags = None
    return resource


def test_resolve_resource_falls_back_to_id():
    rule_set = CriticalityRuleSet(
        [_rule(ResourceCriticality.LOW, name_patterns=['i-123*'])]
    )
    resource = _resource('aws.ec2', {}, name=None, rid='i-12345')
    assert rule_set.resolve_resource(resource).value is ResourceCriticality.LOW


def test_resource_tags_k8s_metadata_labels():
    resource = _resource(
        'k8s.pod', {'metadata': {'labels': {'app': 'api'}}}, name='pod'
    )
    assert resource_tags(resource) == {'app': 'api'}


def test_resource_tags_malformed():
    resource = _resource('aws.ec2', {})
    resource.to_cloud_resource.side_effect = ValueError
    assert resource_tags(resource) == {}
