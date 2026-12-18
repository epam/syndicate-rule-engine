import click

from srecli.group import (
    ContextObj, ViewCommand, cli_response, next_option, build_tenant_option,
    build_limit_option,
)
from srecli.group.resource_criticality import (
    criticality as criticality_group, criticality_filter_option,
)
from srecli.group.resource_exception import exception
from srecli.service.adapter_client import SREResponse


@click.group(name='resource')
def resource():
    """Manages resources"""


@resource.command(cls=ViewCommand, name='describe')
@click.option('--arn', type=str,
              help='Amazon Resource Name (ARN) of a specific AWS resource. '
                   'If provided, other filters are ignored')
@build_tenant_option()
@click.option('--resource_type', '-rt', type=str,
              help='Resource type to filter the results '
                   '(e.g., aws.ec2, azure.vm)')
@click.option('--location', '-loc', type=str, required=False,
              help='Location/region to filter the results')
@click.option('--resource_id', '-resid', type=str,
              help='Resource ID to filter the results')
@click.option('--name', '-n', type=str,
              help='Resource name to filter the results')
@criticality_filter_option
@build_limit_option()
@next_option
@cli_response()
def describe(
    ctx: ContextObj,
    arn: str | None = None,
    tenant_name: str | None = None,
    resource_type: str | None = None,
    location: str | None = None,
    resource_id: str | None = None,
    name: str | None = None,
    criticality: tuple[str, ...] = (),
    limit: int | None = None,
    next_token: str | None = None,
    customer_id: str | None = None,
) -> SREResponse:
    """
    Retrieves cloud resource(s) with optional filtering and pagination.

    Can retrieve either:
    - A specific AWS resource by ARN (when --arn is provided)
    - A filtered list of resources (when using other filter options)

    Use `sre resource describe_platform` to browse the collected inventory
    of one specific K8S platform.
    """
    if arn:
        return ctx['api_client'].resources_by_arn_get(
            arn=arn,
            customer_id=customer_id,
        )

    return ctx['api_client'].resources_get(
        tenant_name=tenant_name,
        resource_type=resource_type,
        location=location,
        id=resource_id,
        name=name,
        criticality=list(criticality),
        limit=limit,
        next_token=next_token,
        customer_id=customer_id,
    )


@resource.command(cls=ViewCommand, name='describe_platform')
@click.option('--platform_id', '-pid', type=str, required=True,
              help='K8S platform id to get the collected inventory of')
@click.option('--resource_type', '-rt', type=str,
              help='K8S resource type to filter the results, with or without '
                   'the cloud prefix (e.g., k8s.pod, pod)')
@click.option('--resource_id', '-resid', type=str,
              help='Resource ID to filter the results')
@click.option('--name', '-n', type=str,
              help='Resource name to filter the results')
@click.option('--namespace', '-ns', type=str,
              help='K8S namespace to filter the results')
@criticality_filter_option
@build_limit_option()
@next_option
@cli_response()
def describe_platform(
    ctx: ContextObj,
    platform_id: str,
    resource_type: str | None = None,
    resource_id: str | None = None,
    name: str | None = None,
    namespace: str | None = None,
    criticality: tuple[str, ...] = (),
    limit: int | None = None,
    next_token: str | None = None,
    customer_id: str | None = None,
) -> SREResponse:
    """
    Retrieves the collected inventory of one K8S platform.

    Only KUBERNETES resources are returned. They have no location because
    Kubernetes has no regions, but they do have a namespace.
    """
    return ctx['api_client'].platform_k8s_resources_get(
        platform_id=platform_id,
        resource_type=resource_type,
        id=resource_id,
        name=name,
        namespace=namespace,
        criticality=list(criticality),
        limit=limit,
        next_token=next_token,
        customer_id=customer_id,
    )


resource.add_command(exception)
resource.add_command(criticality_group)
