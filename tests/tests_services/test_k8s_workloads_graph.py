import pytest

from helpers.constants import K8sWorkloadsGraphKind as Kind
from services.k8s_rbac import POD, REPLICA_SET
from services.k8s_rbac_graph import EDGE_RUNS_AS, render_dot
from services.k8s_workloads_graph import (
    EDGE_OWNS,
    WorkloadsIndex,
    build_workloads_subgraph,
)


def _meta(name, namespace='team', owner=None):
    meta = {'name': name, 'namespace': namespace}
    if owner:
        meta['owner_references'] = [
            {'kind': owner[0], 'name': owner[1], 'controller': True}
        ]
    return meta


@pytest.fixture()
def index():
    return WorkloadsIndex.build(
        {
            POD: [
                {
                    'metadata': _meta('web-1', owner=('ReplicaSet', 'web-x')),
                    'spec': {'service_account_name': 'web'},
                },
                {
                    'metadata': _meta('web-2', owner=('ReplicaSet', 'web-x')),
                    'spec': {'service_account_name': 'web'},
                },
                {'metadata': _meta('db-0', owner=('StatefulSet', 'db'))},
                {
                    'metadata': _meta('web-1', namespace='other'),
                    'spec': {'service_account_name': 'web'},
                },
            ],
            REPLICA_SET: [
                {'metadata': _meta('web-x', owner=('Deployment', 'web'))},
                {'metadata': _meta('web-old', owner=('Deployment', 'web'))},
            ],
        }
    )


def rows(sg):
    return [r.dto() for r in sg.sorted_rows()]


def edges(sg):
    return {(e.source, e.target): e.label for e in sg.edges.values()}


def test_pod(index):
    sg = build_workloads_subgraph(index, Kind.POD, 'web-1', 'team')
    assert rows(sg) == [
        {
            'namespace': 'team',
            'pod': 'web-1',
            'service_account': 'web',
            'workload': 'Deployment/web',
            'owners': ['ReplicaSet/web-x', 'Deployment/web'],
        }
    ]
    assert edges(sg) == {
        ('Deployment:team/web', 'ReplicaSet:team/web-x'): EDGE_OWNS,
        ('ReplicaSet:team/web-x', 'Pod:team/web-1'): EDGE_OWNS,
        ('Pod:team/web-1', 'ServiceAccount:team/web'): EDGE_RUNS_AS,
    }


@pytest.mark.parametrize(
    'kind,name',
    (
        (Kind.DEPLOYMENT, 'web'),
        (Kind.REPLICA_SET, 'web-x'),
        (Kind.SERVICE_ACCOUNT, 'web'),
    ),
)
def test_pods_of_owner_or_service_account(index, kind, name):
    sg = build_workloads_subgraph(index, kind, name, 'team')
    assert [r['pod'] for r in rows(sg)] == ['web-1', 'web-2']
    assert sg.root.id == f'{kind.value}:team/{name}'


def test_default_service_account_and_no_owner_chain(index):
    sg = build_workloads_subgraph(index, Kind.STATEFUL_SET, 'db', 'team')
    assert rows(sg) == [
        {
            'namespace': 'team',
            'pod': 'db-0',
            'service_account': 'default',
            'workload': 'StatefulSet/db',
            'owners': ['StatefulSet/db'],
        }
    ]


def test_owner_without_pods_keeps_owner_edges(index):
    sg = build_workloads_subgraph(index, Kind.REPLICA_SET, 'web-old', 'team')
    assert sg.rows == []
    assert edges(sg) == {
        ('Deployment:team/web', 'ReplicaSet:team/web-old'): EDGE_OWNS,
    }


def test_deployment_shows_all_replica_sets(index):
    sg = build_workloads_subgraph(index, Kind.DEPLOYMENT, 'web', 'team')
    assert edges(sg)[('Deployment:team/web', 'ReplicaSet:team/web-old')] == (
        EDGE_OWNS
    )
    assert [r['pod'] for r in rows(sg)] == ['web-1', 'web-2']


def test_deployment_scaled_to_zero():
    index = WorkloadsIndex.build(
        {
            REPLICA_SET: [
                {'metadata': _meta('api-x', owner=('Deployment', 'api'))}
            ]
        }
    )
    sg = build_workloads_subgraph(index, Kind.DEPLOYMENT, 'api', 'team')
    assert sg.rows == []
    assert edges(sg) == {
        ('Deployment:team/api', 'ReplicaSet:team/api-x'): EDGE_OWNS,
    }


@pytest.mark.parametrize(
    'kind,name,namespace',
    (
        (Kind.POD, 'missing', 'team'),
        (Kind.POD, 'web-2', 'other'),
        (Kind.DEPLOYMENT, 'missing', 'team'),
        (Kind.SERVICE_ACCOUNT, 'missing', 'team'),
        (Kind.JOB, 'web', 'team'),
    ),
)
def test_not_found(index, kind, name, namespace):
    assert build_workloads_subgraph(index, kind, name, namespace) is None


def test_render_dot(index):
    sg = build_workloads_subgraph(index, Kind.POD, 'web-1', 'team')
    dot = render_dot(sg, 'workloads')
    assert dot.startswith('digraph workloads {')
    assert '"ReplicaSet:team/web-x" -> "Pod:team/web-1"' in dot
