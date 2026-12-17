import click

from srecli.group import (
    ContextObj,
    ViewCommand,
    build_limit_option,
    build_tenant_option,
    cli_response,
    next_option,
)
from srecli.service.adapter_client import SREResponse

CRITICALITY_CHOICES = ('VERY_HIGH', 'HIGH', 'MEDIUM', 'LOW', 'VERY_LOW')

criticality_option = click.option(
    '--criticality',
    '-c',
    required=True,
    type=click.Choice(CRITICALITY_CHOICES, case_sensitive=False),
    help='Criticality to assign to all the resources matched by the rule',
)
resource_types_option = click.option(
    '--resource_type',
    '-rt',
    'resource_types',
    type=str,
    multiple=True,
    help='Resource type to match, with or without the cloud prefix '
    '(e.g., aws.ec2, ec2). Can be specified multiple times',
)
name_patterns_option = click.option(
    '--name_pattern',
    '-np',
    'name_patterns',
    type=str,
    multiple=True,
    help='Case-insensitive glob pattern to match resource name '
    '(e.g., prod-*). Can be specified multiple times',
)
tags_option = click.option(
    '--tag',
    '-t',
    'tags',
    type=str,
    multiple=True,
    help='Tag (label) to match in format key=value, or just key to match '
    'any value. Can be specified multiple times',
)
description_option = click.option(
    '--description', '-d', type=str, help='Description of the rule'
)
required_description_option = click.option(
    '--description', '-d', type=str, required=True,
    help='Description of the rule',
)
criticality_filter_option = click.option(
    '--criticality',
    '-c',
    multiple=True,
    type=click.Choice(
        CRITICALITY_CHOICES + ('UNKNOWN',), case_sensitive=False
    ),
    help='Criticality to filter the results by. UNKNOWN means resources '
    'not matched by any rule. Can be specified multiple times',
)


@click.group(name='criticality')
def criticality():
    """
    Manages resource criticality rules. A rule assigns criticality to all
    the tenant's resources that match it. Values of one matcher are OR-ed,
    different matchers are AND-ed. If several rules match a resource, the
    highest criticality wins
    """


@criticality.command(cls=ViewCommand, name='describe')
@click.option(
    '--rule_id',
    '-rid',
    type=str,
    help='Criticality rule ID. If provided, other filters are ignored',
)
@build_tenant_option()
@click.option(
    '--criticality',
    '-c',
    type=click.Choice(CRITICALITY_CHOICES, case_sensitive=False),
    help='Criticality to filter the rules',
)
@build_limit_option()
@next_option
@cli_response()
def describe(
    ctx: ContextObj,
    rule_id: str | None = None,
    tenant_name: str | None = None,
    criticality: str | None = None,
    limit: int | None = None,
    next_token: str | None = None,
    customer_id: str | None = None,
) -> SREResponse:
    """
    Retrieves resource criticality rule(s)
    """
    if rule_id:
        return ctx['api_client'].resource_criticality_rule_get_by_id(
            rule_id=rule_id,
            customer_id=customer_id,
        )
    return ctx['api_client'].resource_criticality_rule_get(
        tenant_name=tenant_name,
        criticality=criticality,
        limit=limit,
        next_token=next_token,
        customer_id=customer_id,
    )


@criticality.command(cls=ViewCommand, name='add')
@build_tenant_option(required=True)
@criticality_option
@resource_types_option
@name_patterns_option
@tags_option
@required_description_option
@cli_response()
def add(
    ctx: ContextObj,
    tenant_name: str,
    criticality: str,
    resource_types: tuple[str, ...],
    name_patterns: tuple[str, ...],
    tags: tuple[str, ...],
    description: str,
    customer_id: str | None = None,
) -> SREResponse:
    """
    Creates a resource criticality rule for a tenant

    Resource type, name-pattern and tag filters are AND-combined. Multiple
    values within each filter group are OR-combined.
    """
    if not (resource_types or name_patterns or tags):
        raise click.UsageError(
            'Specify at least one of `--resource_type`, `--name_pattern`, '
            '`--tag`'
        )
    return ctx['api_client'].resource_criticality_rule_add(
        customer_id=customer_id,
        tenant_name=tenant_name,
        criticality=criticality,
        description=description,
        resource_types=resource_types,
        name_patterns=name_patterns,
        tags=tags,
    )


@criticality.command(cls=ViewCommand, name='update')
@click.option(
    '--rule_id',
    '-rid',
    type=str,
    required=True,
    help='Criticality rule ID to update',
)
@click.option(
    '--criticality',
    '-c',
    type=click.Choice(CRITICALITY_CHOICES, case_sensitive=False),
    help='Criticality to assign to all the resources matched by the rule',
)
@resource_types_option
@name_patterns_option
@tags_option
@description_option
@cli_response()
def update(
    ctx: ContextObj,
    rule_id: str,
    resource_types: tuple[str, ...],
    name_patterns: tuple[str, ...],
    tags: tuple[str, ...],
    criticality: str | None = None,
    description: str | None = None,
    customer_id: str | None = None,
) -> SREResponse:
    """
    Updates supplied fields. Specify at least one field in addition to
    ``--rule_id``. Matcher fields not supplied retain their existing values.
    """
    if not (
        criticality or resource_types or name_patterns or tags or description
    ):
        raise click.UsageError(
            'Specify at least one update parameter besides `--rule_id`'
        )
    return ctx['api_client'].resource_criticality_rule_update(
        rule_id=rule_id,
        customer_id=customer_id,
        criticality=criticality,
        description=description,
        resource_types=resource_types,
        name_patterns=name_patterns,
        tags=tags,
    )


@criticality.command(cls=ViewCommand, name='delete')
@click.option(
    '--rule_id',
    '-rid',
    type=str,
    required=True,
    help='Criticality rule ID to delete',
)
@click.option('--confirm', is_flag=True, help='Confirms the action')
@cli_response()
def delete(
    ctx: ContextObj,
    rule_id: str,
    confirm: bool,
    customer_id: str | None = None,
) -> SREResponse:
    """
    Deletes a resource criticality rule by its ID
    """
    if not confirm:
        raise click.UsageError('Please, specify `--confirm` flag')
    return ctx['api_client'].resource_criticality_rule_delete(
        rule_id=rule_id,
        customer_id=customer_id,
    )
