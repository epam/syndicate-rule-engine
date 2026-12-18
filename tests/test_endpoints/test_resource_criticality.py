from time import time

import pytest

from helpers.constants import ResourcesCollectorType
from services.resources_service import ResourcesService

RULES = '/resources/criticality-rules'


@pytest.fixture
def create_rule(sre_client, system_user_token, main_customer, aws_tenant):
    def _create(**data):
        payload = {
            'customer_id': main_customer.name,
            'tenant_name': aws_tenant.name,
            'description': 'test rule',
            **data,
        }
        return sre_client.request(
            RULES, 'POST', auth=system_user_token, data=payload
        )

    return _create


@pytest.fixture
def aws_resources(main_customer, aws_tenant):
    svc = ResourcesService()
    items = []
    for rid, name, tags in (
        ('i-1', 'prod-api', [{'Key': 'env', 'Value': 'prod'}]),
        ('i-2', 'dev-api', [{'Key': 'env', 'Value': 'dev'}]),
        ('i-3', 'prod-db', []),
    ):
        resource = svc.create(
            account_id=aws_tenant.project,
            location='us-east-1',
            resource_type='aws.ec2',
            id=rid,
            name=name,
            arn=f'arn:aws:ec2:us-east-1:{aws_tenant.project}:instance/{rid}',
            data={'InstanceId': rid, 'Tags': tags},
            sync_date=time(),
            collector_type=ResourcesCollectorType.FOCUS,
            tenant_name=aws_tenant.name,
            customer_name=main_customer.name,
        )
        svc.save(resource)
        items.append(resource)
    return items


def test_rule_crud(sre_client, system_user_token, main_customer, create_rule):
    resp = create_rule(
        criticality='very high',
        resource_types=['ec2'],
        name_patterns=['prod-*'],
        tags=['env=prod'],
        description='prod instances',
    )
    assert resp.status_int == 201, resp.json
    data = resp.json['data']
    assert data['criticality'] == 'Very High'
    assert data['resource_types'] == ['aws.ec2']
    assert data['name_patterns'] == ['prod-*']
    assert data['tags'] == ['env=prod']
    assert data['customer_name'] == main_customer.name
    rule_id = data['id']
    params = {'customer_id': main_customer.name}

    resp = sre_client.request(
        f'{RULES}/{rule_id}', auth=system_user_token, data=params
    )
    assert resp.status_int == 200
    assert resp.json['data']['id'] == rule_id

    resp = sre_client.request(RULES, auth=system_user_token, data=params)
    assert resp.status_int == 200
    assert [i['id'] for i in resp.json['items']] == [rule_id]

    resp = sre_client.request(
        f'{RULES}/{rule_id}',
        'PUT',
        auth=system_user_token,
        data={**params, 'criticality': 'LOW', 'name_patterns': ['*']},
    )
    assert resp.status_int == 200, resp.json
    data = resp.json['data']
    assert data['criticality'] == 'Low'
    assert data['name_patterns'] == ['*']
    assert data['resource_types'] == ['aws.ec2']
    assert data['tags'] == ['env=prod']

    resp = sre_client.request(
        f'{RULES}/{rule_id}',
        'PUT',
        auth=system_user_token,
        data={**params, 'name_patterns': ['prod-*']},
    )
    assert resp.status_int == 200, resp.json
    assert resp.json['data']['criticality'] == 'Low'
    assert resp.json['data']['resource_types'] == ['aws.ec2']
    assert resp.json['data']['tags'] == ['env=prod']

    resp = sre_client.request(
        f'{RULES}/{rule_id}',
        'PUT',
        auth=system_user_token,
        data={**params, 'description': 'updated description'},
    )
    assert resp.status_int == 200, resp.json
    assert resp.json['data']['description'] == 'updated description'
    assert resp.json['data']['criticality'] == 'Low'
    assert resp.json['data']['resource_types'] == ['aws.ec2']
    assert resp.json['data']['name_patterns'] == ['prod-*']
    assert resp.json['data']['tags'] == ['env=prod']

    resp = sre_client.request(
        f'{RULES}/{rule_id}',
        'PUT',
        auth=system_user_token,
        data={**params, 'resource_types': [], 'name_patterns': [], 'tags': []},
    )
    assert resp.status_int == 422, resp.json

    resp = sre_client.request(
        f'{RULES}/{rule_id}', 'DELETE', auth=system_user_token, data=params
    )
    assert resp.status_int == 204
    resp = sre_client.request(
        f'{RULES}/{rule_id}', auth=system_user_token, data=params
    )
    assert resp.status_int == 404


def test_list_rules_filter_by_criticality(
    sre_client, system_user_token, main_customer, create_rule
):
    assert create_rule(criticality='HIGH', tags=['a']).status_int == 201
    assert create_rule(criticality='LOW', tags=['b']).status_int == 201
    resp = sre_client.request(
        RULES,
        auth=system_user_token,
        data={'customer_id': main_customer.name, 'criticality': 'low'},
    )
    assert resp.status_int == 200
    assert [i['criticality'] for i in resp.json['items']] == ['Low']


@pytest.mark.parametrize(
    ('path', 'criticality'),
    [
        (RULES, ''),
        (RULES, ' '),
        (RULES, 'unknown'),
        ('/resources', ''),
        ('/resources', ['HIGH', '']),
    ],
)
def test_criticality_filter_invalid(
    sre_client, system_user_token, main_customer, path, criticality
):
    resp = sre_client.request(
        path,
        auth=system_user_token,
        data={'customer_id': main_customer.name, 'criticality': criticality},
    )
    assert resp.status_int == 400, resp.json


@pytest.mark.parametrize('rt', ['AWS.ec2', 'Aws.ec2', 'ec2'])
def test_create_rule_normalizes_resource_type_prefix(create_rule, rt):
    resp = create_rule(criticality='HIGH', resource_types=[rt])
    assert resp.status_int == 201, resp.json
    assert resp.json['data']['resource_types'] == ['aws.ec2']


def test_create_rule_normalizes_k8s_alias_prefix(create_rule):
    resp = create_rule(criticality='HIGH', resource_types=['kubernetes.pod'])
    assert resp.status_int == 201, resp.json
    assert resp.json['data']['resource_types'] == ['k8s.pod']


def test_create_duplicate_rule(create_rule):
    assert create_rule(criticality='HIGH', tags=['env=prod']).status_int == 201
    resp = create_rule(criticality='LOW', tags=['env=prod'])
    assert resp.status_int == 409


@pytest.mark.parametrize(
    'data',
    [
        {'tenant_name': None, 'criticality': 'HIGH', 'tags': ['a']},
        {'tags': ['a']},
        {'criticality': 'HIGH'},
        {'criticality': 'UNKNOWN', 'tags': ['a']},
        {'criticality': 'EXTREME', 'tags': ['a']},
        {'criticality': 'HIGH', 'resource_types': ['aws.not_exists']},
        {'criticality': 'HIGH', 'resource_types': ['azure.vm']},
        {'criticality': 'HIGH', 'tags': ['=value']},
    ],
)
def test_create_rule_invalid(create_rule, data):
    assert create_rule(**data).status_int in (400, 422)


def test_update_rule_requires_at_least_one_parameter(
    sre_client, system_user_token, main_customer, create_rule
):
    rule_id = create_rule(criticality='HIGH', tags=['app=api']).json['data'][
        'id'
    ]
    resp = sre_client.request(
        f'{RULES}/{rule_id}',
        'PUT',
        auth=system_user_token,
        data={'customer_id': main_customer.name},
    )
    assert resp.status_int in (400, 422)


def test_create_rule_unknown_tenant(create_rule):
    resp = create_rule(
        tenant_name='NOT_EXISTING', criticality='HIGH', tags=['a']
    )
    assert resp.status_int == 404


def test_rule_of_other_customer_not_found(
    sre_client, system_user_token, create_rule
):
    from modular_sdk.models.customer import Customer

    Customer(
        name='OTHER_CUSTOMER', display_name='other', admins=[], is_active=True
    ).save()
    rule_id = create_rule(criticality='HIGH', tags=['a']).json['data']['id']
    resp = sre_client.request(
        f'{RULES}/{rule_id}',
        auth=system_user_token,
        data={'customer_id': 'OTHER_CUSTOMER'},
    )
    assert resp.status_int == 404


def test_resources_have_criticality(
    sre_client, system_user_token, main_customer, aws_resources, create_rule
):
    high = create_rule(criticality='HIGH', name_patterns=['prod-*'])
    very_high = create_rule(criticality='VERY_HIGH', tags=['env=prod'])
    high_id = high.json['data']['id']
    very_high_id = very_high.json['data']['id']

    resp = sre_client.request(
        '/resources',
        auth=system_user_token,
        data={'customer_id': main_customer.name},
    )
    assert resp.status_int == 200, resp.json
    by_id = {i['id']: i['criticality'] for i in resp.json['items']}
    assert by_id == {
        'i-1': {'value': 'Very High', 'rule_id': very_high_id},
        'i-2': {'value': 'Unknown', 'rule_id': None},
        'i-3': {'value': 'High', 'rule_id': high_id},
    }

    resp = sre_client.request(
        '/resources/arn',
        auth=system_user_token,
        data={
            'customer_id': main_customer.name,
            'arn': aws_resources[2].arn,
        },
    )
    assert resp.status_int == 200, resp.json
    assert resp.json['data']['criticality']['value'] == 'High'


def test_resources_filter_by_criticality(
    sre_client, system_user_token, main_customer, aws_resources, create_rule
):
    create_rule(criticality='HIGH', name_patterns=['prod-*'])
    params = {'customer_id': main_customer.name}

    resp = sre_client.request(
        '/resources',
        auth=system_user_token,
        data={**params, 'criticality': ['HIGH', 'unknown']},
    )
    assert resp.status_int == 200, resp.json
    assert len(resp.json['items']) == 3

    resp = sre_client.request(
        '/resources',
        auth=system_user_token,
        data={**params, 'criticality': 'high', 'limit': 1},
    )
    assert resp.status_int == 200, resp.json
    assert len(resp.json['items']) == 1
    first = resp.json['items'][0]['id']
    token = resp.json.get('next_token')
    assert token

    resp = sre_client.request(
        '/resources',
        auth=system_user_token,
        data={
            **params,
            'criticality': 'high',
            'limit': 1,
            'next_token': token,
        },
    )
    assert resp.status_int == 200, resp.json
    ids = [i['id'] for i in resp.json['items']]
    assert len(ids) == 1 and ids[0] != first
    assert {first, ids[0]} == {'i-1', 'i-3'}

    resp = sre_client.request(
        '/resources',
        auth=system_user_token,
        data={**params, 'criticality': 'LOW'},
    )
    assert resp.status_int == 200
    assert resp.json['items'] == []
    assert not resp.json.get('next_token')
