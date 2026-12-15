import subprocess

import pytest

from helpers.constants import K8sRbacGraphKind as Kind
from services import k8s_rbac_graph
from services.k8s_rbac import CLUSTER_WIDE
from services.k8s_rbac_graph import (
    EDGE_AGGREGATES,
    EDGE_RUNS_AS,
    Node,
    RbacGraphRenderError,
    RbacSubgraph,
    build_subgraph,
    render_dot,
    render_svg,
)
from tests.tests_services.test_k8s_rbac import (  # noqa: F401
    graph,
    inventory,
)


def rows(sg):
    return [r.dto() for r in sg.sorted_rows()]


def edge_labels(sg):
    return {(e.source, e.target): e.label for e in sg.edges.values()}


class TestBuildSubgraph:
    def test_cluster_role(self, graph):  # noqa: F811
        sg = build_subgraph(graph, Kind.CLUSTER_ROLE, 'secret-reader')
        assert rows(sg) == [
            {
                'subject': 'Group:ops',
                'binding': 'ClusterRoleBinding:crb-agg',
                'role': 'ClusterRole:secret-reader',
                'scope': CLUSTER_WIDE,
                'aggregated_via': 'aggregator',
                'workloads': [],
            },
            {
                'subject': 'ServiceAccount:team/app',
                'binding': 'RoleBinding:team/rb-team',
                'role': 'ClusterRole:secret-reader',
                'scope': 'team',
                'aggregated_via': None,
                'workloads': ['Deployment/app', 'DaemonSet/ds'],
            },
        ]
        edges = edge_labels(sg)
        assert (
            edges[('ClusterRole:aggregator', 'ClusterRole:secret-reader')]
            == EDGE_AGGREGATES
        )
        assert (
            edges[('Deployment:team/app', 'ServiceAccount:team/app')]
            == EDGE_RUNS_AS
        )
        assert sg.nodes['Rule:ClusterRole:secret-reader#0'].name == (
            'get,list: secrets'
        )

    def test_aggregating_cluster_role(self, graph):  # noqa: F811
        sg = build_subgraph(graph, Kind.CLUSTER_ROLE, 'aggregator')
        assert (
            edge_labels(sg)[
                ('ClusterRole:aggregator', 'ClusterRole:secret-reader')
            ]
            == EDGE_AGGREGATES
        )

    def test_user(self, graph):  # noqa: F811
        sg = build_subgraph(graph, Kind.USER, 'alice', 'ignored')
        assert sg.root.id == 'User:alice'
        assert [r['role'] for r in rows(sg)] == ['Role:team/ns-reader']

    def test_cluster_role_binding(self, graph):  # noqa: F811
        sg = build_subgraph(graph, Kind.CLUSTER_ROLE_BINDING, 'crb-super')
        assert [r['subject'] for r in rows(sg)] == [
            'ServiceAccount:kube-system/admin'
        ]
        assert 'Rule:ClusterRole:super#0' in sg.nodes

    def test_workload(self, graph):  # noqa: F811
        sg = build_subgraph(graph, Kind.DEPLOYMENT, 'app', 'team')
        assert edge_labels(sg)[
            ('Deployment:team/app', 'ServiceAccount:team/app')
        ] == (EDGE_RUNS_AS)
        # other workloads of the same service account are not shown
        assert 'DaemonSet:team/ds' not in sg.nodes
        assert [r['binding'] for r in rows(sg)] == ['RoleBinding:team/rb-team']

    def test_pod_without_bindings(self, graph):  # noqa: F811
        sg = build_subgraph(graph, Kind.POD, 'other', 'team')
        assert set(sg.nodes) == {
            'Pod:team/other',
            'ServiceAccount:team/default',
        }
        assert sg.rows == []

    def test_role_binding(self, graph):  # noqa: F811
        sg = build_subgraph(graph, Kind.ROLE_BINDING, 'rb-team', 'team')
        assert edge_labels(sg) == {
            ('RoleBinding:team/rb-team', 'ClusterRole:secret-reader'): 'binds',
            (
                'ClusterRole:secret-reader',
                'Rule:ClusterRole:secret-reader#0',
            ): 'grants',
            ('ServiceAccount:team/app', 'RoleBinding:team/rb-team'): (
                'subject of'
            ),
            ('DaemonSet:team/ds', 'ServiceAccount:team/app'): EDGE_RUNS_AS,
            ('Deployment:team/app', 'ServiceAccount:team/app'): EDGE_RUNS_AS,
        }

    @pytest.mark.parametrize(
        'kind,name,namespace',
        [
            (Kind.CLUSTER_ROLE, 'missing', None),
            (Kind.ROLE, 'ns-reader', 'other'),
            (Kind.ROLE_BINDING, 'rb-team', 'other'),
            (Kind.SERVICE_ACCOUNT, 'app', 'other'),
            (Kind.GROUP, 'nobody', None),
            (Kind.DEPLOYMENT, 'app', 'other'),
        ],
    )
    def test_not_found(self, graph, kind, name, namespace):  # noqa: F811
        assert build_subgraph(graph, kind, name, namespace) is None


class TestRenderers:
    def test_dot(self, graph):  # noqa: F811
        sg = build_subgraph(graph, Kind.USER, 'alice')
        dot = render_dot(sg)
        assert dot.startswith('digraph rbac {')
        assert '"User:alice" [label="User\\nalice"' in dot
        assert 'penwidth=2.5' in dot
        assert (
            '"RoleBinding:team/rb-role" -> "Role:team/ns-reader" '
            '[label="binds"];' in dot
        )

    def test_dot_escaping(self):
        sg = RbacSubgraph(Node('x"y', 'User', 'a"b\\c'))
        assert '"x\\"y" [label="User\\na\\"b\\\\c"' in render_dot(sg)

    def test_svg_without_graphviz(self, monkeypatch):
        monkeypatch.setattr(k8s_rbac_graph.shutil, 'which', lambda _: None)
        with pytest.raises(RbacGraphRenderError):
            render_svg('digraph {}')

    def test_svg(self, monkeypatch):
        calls = []

        def run(args, **kwargs):
            calls.append((args, kwargs['input']))
            return subprocess.CompletedProcess(args, 0, stdout=b'<svg/>')

        monkeypatch.setattr(k8s_rbac_graph.shutil, 'which', lambda _: 'dot')
        monkeypatch.setattr(k8s_rbac_graph.subprocess, 'run', run)
        assert render_svg('digraph {}') == b'<svg/>'
        assert calls == [(['dot', '-Tsvg'], b'digraph {}')]

    def test_svg_failure_hides_stderr(self, monkeypatch):
        def run(args, **kwargs):
            raise subprocess.CalledProcessError(
                1, args, stderr=b'Error: /srv/secret/path syntax error'
            )

        monkeypatch.setattr(k8s_rbac_graph.shutil, 'which', lambda _: 'dot')
        monkeypatch.setattr(k8s_rbac_graph.subprocess, 'run', run)
        with pytest.raises(RbacGraphRenderError) as e:
            render_svg('digraph {}')
        assert '/srv/secret/path' not in str(e.value)
