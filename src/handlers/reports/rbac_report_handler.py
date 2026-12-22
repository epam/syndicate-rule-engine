import io
import tempfile
from http import HTTPStatus
from typing import BinaryIO, cast

from xlsxwriter import Workbook

from handlers import AbstractHandler, Mapping
from helpers.constants import (
    K8S_RBAC_OPTIONAL_RESOURCE_TYPES,
    Cloud,
    Endpoint,
    HTTPMethod,
    K8sRbacGraphFormat,
    ReportFormat,
)
from helpers.lambda_response import (
    ResponseFactory,
    SREException,
    build_response,
)
from helpers.log_helper import get_logger
from helpers.output_encoding import xlsx_options
from models.job import Job
from services import SP
from services.job_service import JobService
from services.k8s_rbac import (
    FINDING_TYPES,
    RbacFinding,
    RbacGraph,
    build_summary_rows,
    build_tables,
)
from services.k8s_rbac_graph import (
    RbacGraphRenderError,
    Subgraph,
    build_subgraph,
    render_dot,
    render_svg,
)
from services.k8s_rbac_xlsx import RbacXlsxWriter
from services.license_service import LicenseService
from services.platform_service import Platform, PlatformService
from services.report_service import ReportResponse, ReportService
from services.resources import K8SResource, iter_rule_resource
from services.sharding import ShardsCollection
from validators.swagger_request_models import (
    BaseModel,
    PlatformK8sRbacGraphGetModel,
    PlatformK8sRbacReportGetModel,
)
from validators.utils import validate_kwargs

_LOG = get_logger(__name__)

WARNING_EMPTY_INVENTORY = (
    'The RBAC inventory snapshot for this scan is empty. Subjects, pods and '
    'aggregation cannot be resolved.'
)
WARNING_NO_BINDINGS = (
    'No role bindings were found in this scan inventory snapshot. Subjects '
    'cannot be resolved.'
)
WARNING_NO_WORKLOADS = (
    'The RBAC inventory snapshot for this scan has no {}. Pods and workloads '
    'of service accounts may be missing.'
)


class RbacReportHandler(AbstractHandler):
    def __init__(
        self,
        report_service: ReportService,
        job_service: JobService,
        platform_service: PlatformService,
        license_service: LicenseService,
    ):
        self._report_service = report_service
        self._job_service = job_service
        self._platform_service = platform_service
        self._ls = license_service

    @classmethod
    def build(cls) -> RbacReportHandler:
        return cls(
            report_service=SP.report_service,
            job_service=SP.job_service,
            platform_service=SP.platform_service,
            license_service=SP.license_service,
        )

    @property
    def mapping(self) -> Mapping:
        return {
            Endpoint.REPORTS_RBAC_DETAILED_LATEST: {
                HTTPMethod.GET: self.get_detailed_latest
            },
            Endpoint.REPORTS_RBAC_DETAILED_JOB: {
                HTTPMethod.GET: self.get_detailed_job
            },
            Endpoint.REPORTS_RBAC_SUMMARY_LATEST: {
                HTTPMethod.GET: self.get_single_pane_latest
            },
            Endpoint.REPORTS_RBAC_SUMMARY_JOB: {
                HTTPMethod.GET: self.get_single_pane_job
            },
            Endpoint.REPORTS_RBAC_GRAPH_LATEST: {
                HTTPMethod.GET: self.get_graph_latest
            },
            Endpoint.REPORTS_RBAC_GRAPH_JOB: {
                HTTPMethod.GET: self.get_graph_job
            },
        }

    @staticmethod
    def _iter_findings(
        collection: ShardsCollection, metadata
    ) -> list[RbacFinding]:
        findings = []
        it = iter_rule_resource(
            collection=collection,
            cloud=Cloud.KUBERNETES,
            metadata=metadata,
            resource_types=tuple(FINDING_TYPES),
        )
        for rule, res in it:
            assert isinstance(res, K8SResource)
            findings.append(
                RbacFinding(
                    rule=rule,
                    resource_type=res.resource_type,
                    name=res.name,
                    namespace=res.namespace,
                    data=res.data,
                )
            )
        return findings

    @staticmethod
    def _not_found(message: str) -> SREException:
        return ResponseFactory(HTTPStatus.NOT_FOUND).message(message).exc()

    def _latest_job(
        self, event: BaseModel, platform_id: str
    ) -> tuple[Platform, Job]:
        """
        Platform and its latest scan job that has an RBAC snapshot
        """
        platform = self._platform_service.get_nullable(hash_key=platform_id)
        if not platform or (
            event.customer and platform.customer != event.customer
        ):
            raise self._not_found('Platform not found')
        job_id = self._report_service.platform_latest_rbac_job_id(platform)
        if not job_id:
            raise self._not_found('No complete RBAC scan snapshot found')
        job = self._job_service.get_nullable(job_id)
        if not job or job.platform_id != platform.id:
            raise self._not_found('RBAC scan job not found')
        return platform, job

    def _platform_job(
        self, event: BaseModel, job_id: str
    ) -> tuple[Platform, Job]:
        job = self._job_service.get_nullable(job_id)
        if not job or not job.is_platform_job:
            raise self._not_found('Platform scan job not found')
        platform = self._platform_service.get_nullable(
            hash_key=job.platform_id
        )
        if not platform or (
            event.customer and platform.customer != event.customer
        ):
            raise self._not_found('Platform scan job not found')
        if job.is_ed_job:
            raise self._not_found(
                'RBAC report is not available for event-driven scans'
            )
        return platform, job

    def _inventory(self, platform: Platform, job: Job) -> dict[str, list]:
        inventory = self._report_service.platform_rbac_snapshot_inventory(
            platform, job
        )
        if inventory is None:
            raise self._not_found(
                'Complete RBAC inventory snapshot not found for scan job'
            )
        return inventory

    @validate_kwargs
    def get_detailed_latest(
        self, event: PlatformK8sRbacReportGetModel, platform_id: str
    ):
        platform, job = self._latest_job(event, platform_id)
        return self._build_report(
            event=event,
            platform=platform,
            job=job,
            filename=f'rbac-detailed-platform-{platform.id}-latest.xlsx',
        )

    @validate_kwargs
    def get_detailed_job(
        self,
        event: PlatformK8sRbacReportGetModel,
        job_id: str,
    ):
        platform, job = self._platform_job(event, job_id)
        return self._build_report(
            event=event,
            platform=platform,
            job=job,
            filename=(
                f'rbac-detailed-platform-{platform.id}-job-{job.id}.xlsx'
            ),
        )

    @validate_kwargs
    def get_single_pane_latest(
        self, event: PlatformK8sRbacReportGetModel, platform_id: str
    ):
        platform, job = self._latest_job(event, platform_id)
        return self._build_single_pane_report(
            platform=platform,
            job=job,
            filename=f'rbac-single-pane-platform-{platform.id}-latest.xlsx',
        )

    @validate_kwargs
    def get_single_pane_job(
        self,
        event: PlatformK8sRbacReportGetModel,
        job_id: str,
    ):
        platform, job = self._platform_job(event, job_id)
        return self._build_single_pane_report(
            platform=platform,
            job=job,
            filename=(
                f'rbac-single-pane-platform-{platform.id}-job-{job.id}.xlsx'
            ),
        )

    @validate_kwargs
    def get_graph_latest(
        self, event: PlatformK8sRbacGraphGetModel, platform_id: str
    ):
        platform, job = self._latest_job(event, platform_id)
        return self._build_graph(
            event=event, platform=platform, job=job, latest=True
        )

    @validate_kwargs
    def get_graph_job(self, event: PlatformK8sRbacGraphGetModel, job_id: str):
        platform, job = self._platform_job(event, job_id)
        return self._build_graph(event=event, platform=platform, job=job)

    @staticmethod
    def _snapshot_warnings(
        inventory: dict[str, list[dict]],
        graph: RbacGraph,
        *,
        include_workloads: bool,
    ) -> list[str]:
        warnings = []
        if not any(inventory.values()):
            warnings.append(WARNING_EMPTY_INVENTORY)
        elif not graph.has_bindings:
            warnings.append(WARNING_NO_BINDINGS)
        if include_workloads:
            missing = [
                rt
                for rt in K8S_RBAC_OPTIONAL_RESOURCE_TYPES
                if rt not in inventory
            ]
            if missing:
                warnings.append(
                    WARNING_NO_WORKLOADS.format(', '.join(missing))
                )
        return warnings

    def _build_report(
        self,
        *,
        event: PlatformK8sRbacReportGetModel,
        platform: Platform,
        job: Job,
        filename: str,
    ):
        inventory = self._inventory(platform, job)

        collection = self._report_service.platform_job_collection(
            platform, job
        )
        collection.meta = self._report_service.fetch_meta(platform)
        collection.fetch_all()
        metadata = self._ls.get_customer_metadata(event.customer_id)
        findings = self._iter_findings(collection, metadata)
        graph = RbacGraph.build(inventory)

        warnings = self._snapshot_warnings(
            inventory, graph, include_workloads=True
        )

        descriptions = {
            rule: meta.get('description') or ''
            for rule, meta in collection.meta.items()
        }
        tables = build_tables(graph, findings, metadata, descriptions)
        _LOG.debug(f'Built {len(tables)} RBAC tables for job {job.id}')

        with tempfile.TemporaryFile() as buffer:
            # rows are written strictly in order, so they can be flushed
            # to disk instead of being kept in memory
            with Workbook(buffer, xlsx_options(constant_memory=True)) as wb:
                RbacXlsxWriter(wb).write_tables(tables)
            buffer.seek(0)
            url = self._report_service.one_time_url(
                cast(BinaryIO, buffer),
                filename,
            )
        content = ReportResponse(platform, url, fmt=ReportFormat.XLSX).dict()
        content['job_id'] = job.id
        if warnings:
            content['warnings'] = warnings
        return build_response(content=content)

    def _build_graph(
        self,
        *,
        event: PlatformK8sRbacGraphGetModel,
        platform: Platform,
        job: Job,
        latest: bool = False,
    ):
        inventory = self._inventory(platform, job)
        graph = RbacGraph.build(inventory)
        sg = build_subgraph(graph, event.kind, event.name, event.namespace)
        if sg is None:
            ref = event.name
            if event.kind.is_namespaced:
                ref = f'{event.namespace}/{event.name}'
            raise self._not_found(
                f'{event.kind.value} {ref} not found in the RBAC '
                f'inventory snapshot of scan job {job.id}'
            )
        return self._graph_response(
            sg,
            fmt=event.format,
            platform=platform,
            job=job,
            filename=f'rbac-graph-platform-{platform.id}',
            latest=latest,
            items=[row.dto() for row in sg.sorted_rows()],
            warnings=self._snapshot_warnings(
                inventory, graph, include_workloads=True
            ),
        )

    def _graph_response(
        self,
        sg: Subgraph,
        *,
        fmt: K8sRbacGraphFormat,
        platform: Platform,
        job: Job,
        filename: str,
        latest: bool,
        items: list[dict],
        warnings: list[str],
        graph_name: str = 'rbac',
    ):
        """
        Renders the graph, uploads it and returns its download URL
        """
        dot = render_dot(sg, graph_name)
        body = dot.encode()
        if fmt is K8sRbacGraphFormat.SVG:
            try:
                body = render_svg(dot)
            except RbacGraphRenderError as e:
                _LOG.warning(f'Cannot render graph: {e}')
                raise (
                    ResponseFactory(HTTPStatus.SERVICE_UNAVAILABLE)
                    .message(str(e))
                    .exc()
                )
        report_id = 'latest' if latest else f'job-{job.id}'
        url = self._report_service.one_time_url(
            io.BytesIO(body), f'{filename}-{report_id}.{fmt.value}'
        )
        content = ReportResponse(platform, url).dict()
        content['format'] = fmt.value
        content['job_id'] = job.id
        content['items'] = items
        if warnings:
            content['warnings'] = warnings
        return build_response(content=content)

    def _build_single_pane_report(
        self,
        *,
        platform: Platform,
        job: Job,
        filename: str,
    ):
        inventory = self._inventory(platform, job)

        graph = RbacGraph.build(inventory)
        rows = build_summary_rows(graph)
        warnings = self._snapshot_warnings(
            inventory, graph, include_workloads=False
        )
        with tempfile.TemporaryFile() as buffer:
            with Workbook(buffer, xlsx_options(constant_memory=True)) as wb:
                RbacXlsxWriter(wb).write_summary(rows)
            buffer.seek(0)
            url = self._report_service.one_time_url(
                cast(BinaryIO, buffer),
                filename,
            )
        content = ReportResponse(platform, url, fmt=ReportFormat.XLSX).dict()
        content['job_id'] = job.id
        if warnings:
            content['warnings'] = warnings
        return build_response(content=content)
