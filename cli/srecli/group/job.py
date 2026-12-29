import click

from srecli.group import (
    DYNAMIC_DATE_ONLY_EXAMPLE,
    DYNAMIC_DATE_ONLY_PAST_EXAMPLE,
    ContextObj,
    ViewCommand,
    cli_response,
    limit_option,
    next_option,
    tenant_option,
)
from srecli.group.job_scan import scan
from srecli.group.job_scheduled import scheduled
from srecli.service.constants import Env, JobState

attributes_order = 'id', 'tenant_name', 'status', 'submitted_at',


@click.group(name='job')
def job():
    """Manages jobs"""


@job.command(cls=ViewCommand, name='describe')
@click.option('--job_id', '-id', type=str, required=False,
              help='Job id to describe')
@tenant_option
@click.option('--status', '-s', type=click.Choice(tuple(JobState.iter())),
              required=False, help='Status to query jobs by')
@click.option('--from_date', '-from', type=str,
              help='Query jobs from this date. Accepts date ISO string. '
                   f'Example: {DYNAMIC_DATE_ONLY_PAST_EXAMPLE}')
@click.option('--to_date', '-to', type=str,
              help='Query jobs till this date. Accepts date ISO string. '
                   f'Example: {DYNAMIC_DATE_ONLY_EXAMPLE}')
@limit_option
@next_option
@cli_response(attributes_order=attributes_order)
def describe(ctx: ContextObj, job_id: str, tenant_name: str, customer_id: str,
             limit: int, next_token: str, status: str, from_date: str,
             to_date: str):
    """
    Describes Scans
    """

    if job_id and tenant_name:
        raise click.ClickException(
            'You do not have to specify account of tenant name '
            'if job id is specified.'
        )
    if job_id:
        return ctx['api_client'].job_get(job_id, customer_id=customer_id)
    dct = {
        'tenant_name': tenant_name,
        'customer_id': customer_id,
        'limit': limit,
        'next_token': next_token,
        'status': status,
        'from': from_date,
        'to': to_date
    }
    return ctx['api_client'].job_list(**dct)


@job.command(cls=ViewCommand, name='resume')
@click.option('--job_id', '-id', type=str, required=True,
              help='Job id to resume (checkpoint required; INTERRUPTED, FAILED, or stale RUNNING)')
@cli_response(attributes_order=attributes_order)
def resume(ctx: ContextObj, job_id: str, customer_id: str | None):
    """
    Resubmits a standard scan job that has partial progress stored in S3/DynamoDB
    """
    return ctx['api_client'].job_resume(job_id, customer_id=customer_id)


@job.command(cls=ViewCommand, name='terminate')
@click.option('--job_id', '-id', type=str, required=True,
              help='Job id to terminate')
@cli_response()
def terminate(ctx: ContextObj, job_id: str, customer_id):
    """
    Terminates Scan
    """
    return ctx['api_client'].job_delete(job_id=job_id, customer_id=customer_id)


job.add_command(scheduled)
job.add_command(scan)

if Env.DEVELOPER_MODE.get():
    from srecli.group.job_event import event

    job.add_command(event)
