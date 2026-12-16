"""
Relations graph of one Kubernetes RBAC object.

Builds a subgraph around a single root object (role, binding, subject or
workload) from :class:`services.k8s_rbac.RbacGraph` and renders it as
Graphviz DOT or SVG. Edges always point from the actor to the permission:
workload -> service account -> binding -> role -> rule.

The module is pure except for :func:`render_svg`, which runs the Graphviz
``dot`` binary.
"""

import shutil
import subprocess
from collections.abc import Iterable
from dataclasses import dataclass, field

from helpers.constants import K8sRbacGraphKind
from helpers.log_helper import get_logger
from services.k8s_rbac import (
    KIND_CLUSTER_ROLE,
    KIND_ROLE,
    KIND_SERVICE_ACCOUNT,
    Binding,
    Grant,
    RbacGraph,
    RoleRef,
    RoleRule,
    Subject,
    role_rules,
)

_LOG = get_logger(__name__)

KIND_RULE = 'Rule'

EDGE_RUNS_AS = 'runs as'
EDGE_SUBJECT_OF = 'subject of'
EDGE_BINDS = 'binds'
EDGE_AGGREGATES = 'aggregates'
EDGE_GRANTS = 'grants'

SUBJECT_KINDS = frozenset(
    (
        K8sRbacGraphKind.SERVICE_ACCOUNT,
        K8sRbacGraphKind.USER,
        K8sRbacGraphKind.GROUP,
    )
)
WORKLOAD_KINDS = frozenset(
    (
        K8sRbacGraphKind.POD,
        K8sRbacGraphKind.DEPLOYMENT,
        K8sRbacGraphKind.STATEFUL_SET,
        K8sRbacGraphKind.DAEMON_SET,
        K8sRbacGraphKind.JOB,
    )
)

SVG_RENDER_TIMEOUT = 30


class RbacGraphRenderError(Exception):
    pass


@dataclass(frozen=True)
class Node:
    id: str
    kind: str
    name: str
    namespace: str | None = None

    @property
    def title(self) -> str:
        if self.namespace:
            return f'{self.kind} {self.namespace}/{self.name}'
        return f'{self.kind} {self.name}'

    @property
    def ref(self) -> str:
        """
        Short reference used in table rows
        """
        return self.title.replace(' ', ':', 1)


def make_node(kind: str, name: str, namespace: str | None = None) -> Node:
    key = f'{namespace}/{name}' if namespace else name
    return Node(id=f'{kind}:{key}', kind=kind, name=name, namespace=namespace)


def _role_node(ref: RoleRef) -> Node:
    return make_node(ref.kind, ref.name, ref.namespace)


def _binding_node(binding: Binding) -> Node:
    return make_node(binding.kind, binding.name, binding.namespace)


def _subject_node(subject: Subject) -> Node:
    namespace = (
        subject.namespace if subject.kind == KIND_SERVICE_ACCOUNT else None
    )
    return make_node(subject.kind, subject.name, namespace)


def _workload_node(workload: str, namespace: str | None) -> Node:
    kind, _, name = workload.partition('/')
    return make_node(kind, name, namespace)


def rule_title(rule: RoleRule) -> str:
    verbs = ','.join(rule.verbs) or '-'
    resources = ','.join(rule.resource_types()) or '-'
    title = f'{verbs}: {resources}'
    if rule.resource_names:
        title += f' [{",".join(rule.resource_names)}]'
    return title


@dataclass(frozen=True)
class Edge:
    source: str
    target: str
    label: str


@dataclass(frozen=True)
class GrantRow:
    """
    One subject -> binding -> role path of the graph
    """

    subject: str
    binding: str
    role: str
    scope: str
    aggregated_via: str | None
    workloads: tuple[str, ...]

    def dto(self) -> dict:
        return {
            'subject': self.subject,
            'binding': self.binding,
            'role': self.role,
            'scope': self.scope,
            'aggregated_via': self.aggregated_via,
            'workloads': list(self.workloads),
        }


@dataclass
class Subgraph:
    """
    Nodes and edges around one root object. Rendered by :func:`render_dot`
    """

    root: Node
    nodes: dict[str, Node] = field(default_factory=dict)
    edges: dict[tuple[str, str], Edge] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.nodes[self.root.id] = self.root

    def add_edge(self, source: Node, target: Node, label: str) -> None:
        self.nodes.setdefault(source.id, source)
        self.nodes.setdefault(target.id, target)
        self.edges.setdefault(
            (source.id, target.id), Edge(source.id, target.id, label)
        )


@dataclass
class RbacSubgraph(Subgraph):
    rows: list[GrantRow] = field(default_factory=list)

    def sorted_rows(self) -> list[GrantRow]:
        return sorted(
            set(self.rows),
            key=lambda r: (r.subject, r.binding, r.role, r.scope),
        )


class _Builder:
    def __init__(self, graph: RbacGraph, root: Node) -> None:
        self._graph = graph
        self.sg = RbacSubgraph(root)

    def add_rules(self, ref: RoleRef) -> None:
        role = _role_node(ref)
        for i, rule in enumerate(role_rules(self._graph.role(ref))):
            rule_node = Node(
                id=f'{KIND_RULE}:{role.id}#{i}',
                kind=KIND_RULE,
                name=rule_title(rule),
            )
            self.sg.add_edge(role, rule_node, EDGE_GRANTS)
        if ref.kind == KIND_CLUSTER_ROLE:
            for child in self._graph.aggregates(ref.name):
                self.sg.add_edge(
                    role,
                    _role_node(RoleRef(KIND_CLUSTER_ROLE, child)),
                    EDGE_AGGREGATES,
                )

    def add_subject(self, subject: Subject, workloads: bool = True) -> Node:
        node = _subject_node(subject)
        self.sg.nodes.setdefault(node.id, node)
        if workloads:
            for workload in self._graph.workloads(subject).workloads:
                self.sg.add_edge(
                    _workload_node(workload, subject.namespace),
                    node,
                    EDGE_RUNS_AS,
                )
        return node

    def add_grant(
        self,
        grant: Grant,
        ref: RoleRef,
        subjects: Iterable[Subject] | None = None,
        workloads: bool = True,
    ) -> None:
        binding = grant.binding
        binding_node = _binding_node(binding)
        role_node = _role_node(ref)
        if grant.aggregated_via:
            aggregator = _role_node(
                RoleRef(KIND_CLUSTER_ROLE, grant.aggregated_via)
            )
            self.sg.add_edge(binding_node, aggregator, EDGE_BINDS)
            self.sg.add_edge(aggregator, role_node, EDGE_AGGREGATES)
        else:
            self.sg.add_edge(binding_node, role_node, EDGE_BINDS)
        if subjects is None:
            subjects = binding.subjects
        for subject in subjects:
            subject_node = self.add_subject(subject, workloads)
            self.sg.add_edge(subject_node, binding_node, EDGE_SUBJECT_OF)
            self.sg.rows.append(
                GrantRow(
                    subject=subject_node.ref,
                    binding=binding_node.ref,
                    role=role_node.ref,
                    scope=binding.effective_namespace,
                    aggregated_via=grant.aggregated_via,
                    workloads=self._graph.workloads(subject).workloads,
                )
            )

    def add_subject_grants(
        self, subject: Subject, workloads: bool = True
    ) -> None:
        """
        Adds all bindings of the subject with their roles and rules
        """
        for binding in self._graph.bindings.values():
            if subject not in binding.subjects:
                continue
            self.add_grant(
                Grant(binding), binding.role_ref, (subject,), workloads
            )
            self.add_rules(binding.role_ref)


def _subject_exists(graph: RbacGraph, subject: Subject) -> bool:
    if any(subject in b.subjects for b in graph.bindings.values()):
        return True
    if subject.kind != KIND_SERVICE_ACCOUNT:
        return False
    return any(
        ns == subject.namespace and sa == subject.name
        for ns, sa, _, _ in graph.iter_pods()
    )


def build_subgraph(
    graph: RbacGraph,
    kind: K8sRbacGraphKind,
    name: str,
    namespace: str | None = None,
) -> RbacSubgraph | None:
    """
    Returns the relations subgraph of the given object or None if the
    object is not found in the RBAC inventory
    """
    if not kind.is_namespaced:
        namespace = None
    root = make_node(kind.value, name, namespace)
    builder = _Builder(graph, root)

    if kind in (K8sRbacGraphKind.ROLE, K8sRbacGraphKind.CLUSTER_ROLE):
        ref = RoleRef(kind.value, name, namespace)
        if graph.role(ref) is None:
            return None
        for grant in graph.iter_grants(ref):
            builder.add_grant(grant, ref)
        builder.add_rules(ref)
    elif kind in (
        K8sRbacGraphKind.ROLE_BINDING,
        K8sRbacGraphKind.CLUSTER_ROLE_BINDING,
    ):
        binding = graph.bindings.get((kind.value, namespace, name))
        if binding is None:
            return None
        builder.add_grant(Grant(binding), binding.role_ref)
        builder.add_rules(binding.role_ref)
    elif kind in SUBJECT_KINDS:
        subject = Subject(kind.value, name, namespace)
        if not _subject_exists(graph, subject):
            return None
        builder.add_subject(subject)
        builder.add_subject_grants(subject)
    else:  # workloads
        accounts = sorted(
            {
                sa
                for ns, sa, pod, workload in graph.iter_pods()
                if ns == namespace
                and (
                    workload == f'{kind.value}/{name}'
                    or (kind == K8sRbacGraphKind.POD and pod == name)
                )
            }
        )
        if not accounts:
            return None
        for sa in accounts:
            subject = Subject(KIND_SERVICE_ACCOUNT, sa, namespace)
            node = builder.add_subject(subject, workloads=False)
            builder.sg.add_edge(root, node, EDGE_RUNS_AS)
            builder.add_subject_grants(subject, workloads=False)
    return builder.sg


# renderers


_DOT_STYLES = {
    KIND_SERVICE_ACCOUNT: 'shape=ellipse fillcolor="#dbeafe"',
    'User': 'shape=ellipse fillcolor="#dbeafe"',
    'Group': 'shape=ellipse fillcolor="#dbeafe"',
    'RoleBinding': 'shape=hexagon fillcolor="#fef3c7"',
    'ClusterRoleBinding': 'shape=hexagon fillcolor="#fef3c7"',
    KIND_ROLE: 'shape=box fillcolor="#dcfce7"',
    KIND_CLUSTER_ROLE: 'shape=box fillcolor="#dcfce7"',
    KIND_RULE: 'shape=note fillcolor="#f3f4f6"',
}
_DOT_WORKLOAD_STYLE = 'shape=component fillcolor="#ede9fe"'


def _dot_quote(value: str) -> str:
    escaped = (
        value.replace('\\', '\\\\').replace('"', '\\"').replace('\n', '\\n')
    )
    return f'"{escaped}"'


def render_dot(sg: Subgraph, name: str = 'rbac') -> str:
    lines = [
        f'digraph {name} {{',
        '  rankdir=LR;',
        '  node [style=filled fontname="Helvetica" fontsize=10];',
        '  edge [fontname="Helvetica" fontsize=9];',
    ]
    for node in sorted(sg.nodes.values(), key=lambda n: n.id):
        if node.kind == KIND_RULE:
            label = node.name
        elif node.namespace:
            label = f'{node.kind}\n{node.namespace}/{node.name}'
        else:
            label = f'{node.kind}\n{node.name}'
        style = _DOT_STYLES.get(node.kind, _DOT_WORKLOAD_STYLE)
        if node.id == sg.root.id:
            style += ' penwidth=2.5 color="#dc2626"'
        lines.append(
            f'  {_dot_quote(node.id)} [label={_dot_quote(label)} {style}];'
        )
    for edge in sorted(sg.edges.values(), key=lambda e: (e.source, e.target)):
        lines.append(
            f'  {_dot_quote(edge.source)} -> {_dot_quote(edge.target)} '
            f'[label={_dot_quote(edge.label)}];'
        )
    lines.append('}')
    return '\n'.join(lines)


def render_svg(dot: str, timeout: int = SVG_RENDER_TIMEOUT) -> bytes:
    """
    Renders DOT source to SVG with the Graphviz ``dot`` binary
    """
    binary = shutil.which('dot')
    if not binary:
        raise RbacGraphRenderError(
            'Graphviz is not installed on the server, SVG cannot be '
            'rendered. Use the dot format and render it locally'
        )
    try:
        result = subprocess.run(
            [binary, '-Tsvg'],
            input=dot.encode(),
            capture_output=True,
            timeout=timeout,
            check=True,
        )
    except subprocess.TimeoutExpired as e:
        raise RbacGraphRenderError('SVG rendering timed out') from e
    except subprocess.CalledProcessError as e:
        _LOG.error(
            f'Graphviz exited with code {e.returncode}: '
            f'{(e.stderr or b"").decode(errors="replace")}'
        )
        raise RbacGraphRenderError(
            'SVG rendering failed. Use the dot format and render it locally'
        ) from e
    return result.stdout
