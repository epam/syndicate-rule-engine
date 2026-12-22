import click

from srecli.group import (
    ContextObj,
    ViewCommand,
    cli_response,
    limit_option,
    next_option,
)
from srecli.service.adapter_client import SREResponse


@click.group(name='users')
def users():
    """Manages Rule Engine users. Only for system customer"""


def _add_temporary_password_warning(resp: SREResponse) -> SREResponse:
    if not resp.ok or not isinstance(resp.data, dict):
        return resp
    user = resp.data.get('data')
    if not isinstance(user, dict):
        return resp
    expiration = user.get('password_expiration_date')
    if not expiration:
        return resp
    hints = resp.hints or []
    resp.hints = [
        *hints,
        {
            'index': len(hints),
            'title': 'Temporary password',
            'description': (
                'Ask the user to change this temporary password before '
                f'{expiration}.'
            ),
        },
    ]
    return resp


@users.command(cls=ViewCommand, name='describe')
@click.option('--username', required=False, type=str,
              help='Username to describe a specific user')
@limit_option
@next_option
@cli_response()
def describe(ctx: ContextObj, username, limit, next_token, customer_id):
    """
    Describes users
    """
    if username:
        return ctx['api_client'].get_user(username)
    return ctx['api_client'].query_user(
        customer_id=customer_id,
        limit=limit,
        next_token=next_token
    )


@users.command(cls=ViewCommand, name='create')
@click.option('--username', required=True, type=str,
              help='Username to create user')
@click.option('--password', '-p', type=str,
              required=True, hide_input=True, prompt=True,
              help='Temporary password; the user should change it before it expires')
@click.option('--role_name', '-rn', type=str, required=True,
              help='Role to assign to this user. It should exist inside the '
                   'customer')
@cli_response()
def create(ctx: ContextObj, username, password, role_name, customer_id):
    """
    Creates a new user with a temporary password. The user should change it
    before it expires.
    """
    resp = ctx['api_client'].create_user(
        username=username,
        password=password,
        customer_id=customer_id,
        role_name=role_name,
    )
    return _add_temporary_password_warning(resp)


@users.command(cls=ViewCommand, name='update')
@click.option('--username', required=True, type=str,
              help='Username to update user')
@click.option('--password', '-p', type=str, help='New user password')
@click.option('--role_name', '-rn', type=str,
              help='Role to assign to this user. '
                   'It should exist inside the customer')
@cli_response()
def update(
    ctx: ContextObj,
    username: str,
    customer_id: str,
    password: str | None,
    role_name: str | None,
):
    """
    Updates some user's attributes
    """
    return ctx['api_client'].update_user(
        username=username,
        customer_id=customer_id,
        password=password,
        role_name=role_name,
    )


@users.command(cls=ViewCommand, name='delete')
@click.option('--username', required=True, type=str,
              help='Username to delete user')
@click.option('--confirm', is_flag=True, help='Confirms the action')
@cli_response()
def delete(ctx: ContextObj, username, confirm: bool, customer_id):
    """
    Removes an existing user
    """
    if not confirm:
        raise click.UsageError('Please, specify `--confirm` flag')
    return ctx['api_client'].delete_user(
        username=username,
        customer_id=customer_id
    )


@users.command(cls=ViewCommand, name='change_password')
@click.option('--password', '-p', type=str,
              required=True, hide_input=True, prompt=True,
              help='New password for your user')
@cli_response()
def change_password(ctx: ContextObj, password, customer_id):
    """
    Changes password for your user. The new password must differ from the
    current one. You must log in again after the change
    """
    return ctx['api_client'].reset_password(
        new_password=password,
        customer_id=customer_id
    )
