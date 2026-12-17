"""
Workloads graph of one Kubernetes object.

Builds a subgraph of pods with their owners (``metadata.ownerReferences``)
and service accounts around a single root object (pod, owner or service
account) from the pods and replica sets of the RBAC inventory snapshot.
Edges point from the owner to the owned object and from the pod to its
service account: Deployment -> ReplicaSet -> Pod -> ServiceAccount.

Rendered by :func:`services.k8s_rbac_graph.render_dot`.
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field

from helpers.constants import K8sWorkloadsGraphKind
from services.k8s_rbac import (
    KIND_SERVICE_ACCOUNT,
    POD,
    REPLICA_SET,
    _metadata,
    _owner,
    _pod_service_account,
)
from services.k8s_rbac_graph import EDGE_RUNS_AS, Subgraph, make_node

KIND_POD = 'Pod'
KIND_REPLICA_SET = 'ReplicaSet'

EDGE_OWNS = 'owns'

# owners are resolved by kind and name within the namespace of the pod
_Object = tuple[str, str]  # (kind, name)


@dataclass(frozen=True)
class PodRow:
    namespace: str
    pod: str
    service_account: str
    owners: tuple[str, ...]  # Kind/name, from the closest one

    @property
    def workload(self) -> str | None:
        return self.owners[-1] if self.owners else None

    def dto(self) -> dict:
        return {
            'namespace': self.namespace,
            'pod': self.pod,
            'service_account': self.service_account,
            'workload': self.workload,
            'owners': list(self.owners),
        }


@dataclass
class WorkloadsSubgraph(Subgraph):
    rows: list[PodRow] = field(default_factory=list)

    def sorted_rows(self) -> list[PodRow]:
        return sorted(self.rows, key=lambda r: (r.namespace, r.pod))


class WorkloadsIndex:
    """
    In-memory index of pods and their owners of one platform
    """

    def __init__(self) -> None:
        # (namespace, pod name) -> (service account, owner)
        self.pods: dict[tuple[str, str], tuple[str, _Object | None]] = {}
        # (namespace, kind, name) -> owner, for owners of owners
        self.owners: dict[tuple[str, str, str], _Object] = {}
        self.replica_sets: set[tuple[str, str]] = set()

    @classmethod
    def build(
        cls, resources: Mapping[str, Iterable[Mapping]]
    ) -> WorkloadsIndex:
        """
        :param resources: {resource type: iterable of resource dicts}
        """
        index = cls()
        for item in resources.get(POD, ()):
            meta = _metadata(item)
            key = (meta.get('namespace') or '', meta.get('name') or '')
            index.pods[key] = (_pod_service_account(item), _owner(item))
        for item in resources.get(REPLICA_SET, ()):
            meta = _metadata(item)
            namespace = meta.get('namespace') or ''
            name = meta.get('name') or ''
            index.replica_sets.add((namespace, name))
            owner = _owner(item)
            if owner:
                index.owners[(namespace, KIND_REPLICA_SET, name)] = owner
        return index

    def owner_chain(self, namespace: str, pod: str) -> list[_Object]:
        """
        Owners of the pod from the closest one to the top-level workload
        """
        _, owner = self.pods[(namespace, pod)]
        return self._chain(namespace, owner)

    def owners_of(self, namespace: str, obj: _Object) -> list[_Object]:
        """
        Owners of a non-pod object from the closest one to the top
        """
        return self._chain(namespace, self.owners.get((namespace, *obj)))

    def _chain(self, namespace: str, owner: _Object | None) -> list[_Object]:
        chain: list[_Object] = []
        while owner and owner not in chain:
            chain.append(owner)
            owner = self.owners.get((namespace, *owner))
        return chain

    def replica_sets_of(self, deployment: str, namespace: str) -> list[str]:
        """
        All replica sets of the deployment, including ones without pods
        """
        target = ('Deployment', deployment)
        return sorted(
            name
            for (ns, kind, name), owner in self.owners.items()
            if ns == namespace and kind == KIND_REPLICA_SET and owner == target
        )

    def pods_of(
        self, kind: K8sWorkloadsGraphKind, name: str, namespace: str
    ) -> list[str]:
        pods = [pn for ns, pn in self.pods if ns == namespace]
        if kind is K8sWorkloadsGraphKind.POD:
            return [name] if name in pods else []
        if kind is K8sWorkloadsGraphKind.SERVICE_ACCOUNT:
            return [
                pod for pod in pods if self.pods[(namespace, pod)][0] == name
            ]
        target = (kind.value, name)
        return [
            pod for pod in pods if target in self.owner_chain(namespace, pod)
        ]

    def exists(
        self, kind: K8sWorkloadsGraphKind, name: str, namespace: str
    ) -> bool:
        if kind is K8sWorkloadsGraphKind.REPLICA_SET:
            return (namespace, name) in self.replica_sets
        return any(
            owner == (kind.value, name)
            for (ns, *_), owner in self.owners.items()
            if ns == namespace
        )


def build_workloads_subgraph(
    index: WorkloadsIndex,
    kind: K8sWorkloadsGraphKind,
    name: str,
    namespace: str,
) -> WorkloadsSubgraph | None:
    """
    Pods of the root object with their owner chains and service accounts,
    plus the owners of the root and, for a deployment, all its replica sets,
    so roots without pods (old revisions, scaled to 0) keep their owner
    edges. Rows contain pods only. None if the root object is not found
    """
    root = make_node(kind.value, name, namespace)
    sg = WorkloadsSubgraph(root=root)
    pods = index.pods_of(kind, name, namespace)
    if not pods and not index.exists(kind, name, namespace):
        return None
    for pod in pods:
        sa, _ = index.pods[(namespace, pod)]
        chain = index.owner_chain(namespace, pod)
        child = make_node(KIND_POD, pod, namespace)
        sg.add_edge(
            child, make_node(KIND_SERVICE_ACCOUNT, sa, namespace), EDGE_RUNS_AS
        )
        for owner_kind, owner_name in chain:
            owner = make_node(owner_kind, owner_name, namespace)
            sg.add_edge(owner, child, EDGE_OWNS)
            child = owner
        sg.rows.append(
            PodRow(
                namespace=namespace,
                pod=pod,
                service_account=sa,
                owners=tuple(f'{k}/{n}' for k, n in chain),
            )
        )
    child = root
    for owner_kind, owner_name in index.owners_of(
        namespace, (kind.value, name)
    ):
        owner = make_node(owner_kind, owner_name, namespace)
        sg.add_edge(owner, child, EDGE_OWNS)
        child = owner
    if kind is K8sWorkloadsGraphKind.DEPLOYMENT:
        for rs in index.replica_sets_of(name, namespace):
            sg.add_edge(
                root, make_node(KIND_REPLICA_SET, rs, namespace), EDGE_OWNS
            )
    return sg
