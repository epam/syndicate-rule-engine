from handlers import Mapping
from handlers.reports.rbac_report_handler import RbacReportHandler
from helpers.constants import (
    K8S_RBAC_OPTIONAL_RESOURCE_TYPES,
    Endpoint,
    HTTPMethod,
)
from models.job import Job
from services.k8s_workloads_graph import (
    WorkloadsIndex,
    build_workloads_subgraph,
)
from services.platform_service import Platform
from validators.swagger_request_models import (
    PlatformK8sWorkloadsGraphGetModel,
)
from validators.utils import validate_kwargs

WARNING_NO_PODS = (
    'The RBAC inventory snapshot for this scan has no {}. Pods and their '
    'owners may be missing.'
)


class WorkloadsGraphHandler(RbacReportHandler):
    """
    Workloads graph: pods with their owners and service accounts. Built
    from the pods and replica sets of the RBAC inventory snapshot, so it
    reuses the snapshot lookup of the RBAC reports
    """

    @property
    def mapping(self) -> Mapping:
        return {
            Endpoint.REPORTS_WORKLOADS_GRAPH_LATEST: {
                HTTPMethod.GET: self.get_workloads_graph_latest
            },
            Endpoint.REPORTS_WORKLOADS_GRAPH_JOB: {
                HTTPMethod.GET: self.get_workloads_graph_job
            },
        }

    @validate_kwargs
    def get_workloads_graph_latest(
        self, event: PlatformK8sWorkloadsGraphGetModel, platform_id: str
    ):
        platform, job = self._latest_job(event, platform_id)
        return self._build_workloads_graph(
            event=event, platform=platform, job=job, latest=True
        )

    @validate_kwargs
    def get_workloads_graph_job(
        self, event: PlatformK8sWorkloadsGraphGetModel, job_id: str
    ):
        platform, job = self._platform_job(event, job_id)
        return self._build_workloads_graph(
            event=event, platform=platform, job=job
        )

    def _build_workloads_graph(
        self,
        *,
        event: PlatformK8sWorkloadsGraphGetModel,
        platform: Platform,
        job: Job,
        latest: bool = False,
    ):
        inventory = self._inventory(platform, job)
        sg = build_workloads_subgraph(
            WorkloadsIndex.build(inventory),
            event.kind,
            event.name,
            event.namespace,
        )
        if sg is None:
            if event.kind.value == 'ServiceAccount':
                message = (
                    f'No Pods in the RBAC inventory snapshot of scan job '
                    f'{job.id} were found using ServiceAccount '
                    f'{event.namespace}/{event.name}'
                )
            else:
                message = (
                    f'{event.kind.value} {event.namespace}/{event.name} not '
                    f'found in the RBAC inventory snapshot of scan job '
                    f'{job.id}'
                )
            raise self._not_found(message)
        missing = [
            rt
            for rt in K8S_RBAC_OPTIONAL_RESOURCE_TYPES
            if rt not in inventory
        ]
        warnings = (
            [WARNING_NO_PODS.format(', '.join(missing))] if missing else []
        )
        return self._graph_response(
            sg,
            fmt=event.format,
            platform=platform,
            job=job,
            filename=f'workloads-graph-platform-{platform.id}',
            latest=latest,
            items=[row.dto() for row in sg.sorted_rows()],
            warnings=warnings,
            graph_name='workloads',
        )
