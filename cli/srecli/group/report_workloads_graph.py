import click

from srecli.group import (
    ContextObj,
    SREResponse,
    ViewCommand,
    build_job_id_option,
    cli_response,
)
from srecli.group.report_rbac_graph import graph_options, graph_view
from srecli.service.presigned_hints_pack import presigned_url_hints_pack

KINDS = (
    'Pod',
    'ReplicaSet',
    'Deployment',
    'StatefulSet',
    'DaemonSet',
    'Job',
    'ServiceAccount',
)
ATTRIBUTES_ORDER = (
    'namespace',
    'pod',
    'service_account',
    'workload',
    'owners',
)


@click.group(name='graph')
def graph():
    """
    Describes Kubernetes workloads graphs: pods with their owners and
    service accounts
    """


@graph.command(cls=ViewCommand, name='jobs')
@build_job_id_option(required=True)
@graph_options(KINDS, namespace_required=True)
@cli_response(attributes_order=ATTRIBUTES_ORDER)
@graph_view
@presigned_url_hints_pack
def jobs(
    ctx: ContextObj,
    job_id: str,
    kind: str,
    name: str,
    namespace: str,
    graph_format: str,
    customer_id,
) -> SREResponse:
    """
    Show the workloads graph of a Kubernetes object for a scan job
    """
    return ctx['api_client'].report_workloads_graph_job(
        job_id=job_id,
        kind=kind,
        name=name,
        namespace=namespace,
        format=graph_format,
        customer_id=customer_id,
    )


@graph.command(cls=ViewCommand, name='latest')
@click.option(
    '--platform_id', '-pid', type=str, required=True, help='Platform id'
)
@graph_options(KINDS, namespace_required=True)
@cli_response(attributes_order=ATTRIBUTES_ORDER)
@graph_view
@presigned_url_hints_pack
def latest(
    ctx: ContextObj,
    platform_id: str,
    kind: str,
    name: str,
    namespace: str,
    graph_format: str,
    customer_id,
) -> SREResponse:
    """
    Show the workloads graph of a Kubernetes object for the latest scan job
    """
    return ctx['api_client'].platform_report_workloads_graph_latest(
        platform_id=platform_id,
        kind=kind,
        name=name,
        namespace=namespace,
        format=graph_format,
        customer_id=customer_id,
    )
