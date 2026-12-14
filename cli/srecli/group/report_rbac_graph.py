import click

from srecli.group import (
    ContextObj,
    SREResponse,
    ViewCommand,
    build_job_id_option,
    cli_response,
)
from srecli.service.presigned_hints_pack import presigned_url_hints_pack

KINDS = (
    'Role',
    'ClusterRole',
    'RoleBinding',
    'ClusterRoleBinding',
    'ServiceAccount',
    'User',
    'Group',
    'Pod',
    'Deployment',
    'StatefulSet',
    'DaemonSet',
    'Job',
)
ATTRIBUTES_ORDER = (
    'subject',
    'binding',
    'role',
    'scope',
    'aggregated_via',
    'workloads',
)


def _graph_options(func):
    options = (
        click.option(
            '--kind',
            '-k',
            type=click.Choice(KINDS),
            required=True,
            help='Kind of the root Kubernetes object',
        ),
        click.option(
            '--name',
            '-n',
            type=str,
            required=True,
            help='Name of the root Kubernetes object',
        ),
        click.option(
            '--namespace',
            '-ns',
            type=str,
            help='Namespace of the root object. Required for namespaced '
            'kinds, not allowed for ClusterRole, ClusterRoleBinding, '
            'User and Group',
        ),
        click.option(
            '--format',
            '-f',
            'graph_format',
            type=click.Choice(('svg', 'dot')),
            default='svg',
            show_default=True,
            help='Graph format: rendered image or Graphviz source. The graph '
            'is returned as a download link',
        ),
    )
    for option in reversed(options):
        func = option(func)
    return func


@click.group(name='graph')
def graph():
    """Describes Kubernetes RBAC relations graphs of a single object"""


def _unwrap(resp: SREResponse) -> SREResponse:
    """
    Moves the graph attributes out of the data envelope so that the grants
    items are printed as a table and the graph url as a download hint
    """
    if resp.ok and isinstance(data := (resp.data or {}).get('data'), dict):
        resp.data = data
    return resp


@graph.command(cls=ViewCommand, name='jobs')
@build_job_id_option(required=True)
@_graph_options
@cli_response(attributes_order=ATTRIBUTES_ORDER)
@presigned_url_hints_pack
def jobs(
    ctx: ContextObj,
    job_id: str,
    kind: str,
    name: str,
    namespace: str | None,
    graph_format: str,
    customer_id,
) -> SREResponse:
    """
    Show the RBAC relations graph of a Kubernetes object for a scan job
    """
    return _unwrap(
        ctx['api_client'].report_rbac_graph_job(
            job_id=job_id,
            kind=kind,
            name=name,
            namespace=namespace,
            format=graph_format,
            customer_id=customer_id,
        )
    )


@graph.command(cls=ViewCommand, name='latest')
@click.option(
    '--platform_id', '-pid', type=str, required=True, help='Platform id'
)
@_graph_options
@cli_response(attributes_order=ATTRIBUTES_ORDER)
@presigned_url_hints_pack
def latest(
    ctx: ContextObj,
    platform_id: str,
    kind: str,
    name: str,
    namespace: str | None,
    graph_format: str,
    customer_id,
) -> SREResponse:
    """
    Show the RBAC relations graph of a Kubernetes object for the latest scan
    job
    """
    return _unwrap(
        ctx['api_client'].platform_report_rbac_graph_latest(
            platform_id=platform_id,
            kind=kind,
            name=name,
            namespace=namespace,
            format=graph_format,
            customer_id=customer_id,
        )
    )
