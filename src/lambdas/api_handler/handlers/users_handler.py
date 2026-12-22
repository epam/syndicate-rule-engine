from http import HTTPStatus
from typing import cast

from botocore.exceptions import ClientError
from modular_sdk.models.customer import Customer
from modular_sdk.services.customer_service import CustomerService

from handlers import AbstractHandler, Mapping
from helpers import NextToken
from helpers.constants import Endpoint, HTTPMethod, Permission, PolicyEffect
from helpers.lambda_response import (
    JsonLambdaResponse,
    ResponseFactory,
    build_response,
)
from helpers.log_helper import get_logger
from helpers.time_helper import utc_datetime
from services import SP
from services.abs_lambda import ProcessedEvent
from services.clients.cognito import (
    AuthenticationResult,
    BaseAuthClient,
    UserWrapper,
)
from services.login_attempt_service import LoginAttemptService
from services.rbac_service import PolicyService, RoleService
from validators.swagger_request_models import (
    BaseModel,
    BasePaginationModel,
    RefreshPostModel,
    SignInPostModel,
    SignUpModel,
    UserPatchModel,
    UserPostModel,
    UserResetPasswordModel,
)
from validators.utils import validate_kwargs

_LOG = get_logger(__name__)


class UsersHandler(AbstractHandler):
    def __init__(self, user_client: BaseAuthClient,
                 customer_service: CustomerService,
                 role_service: RoleService, policy_service: PolicyService,
                 login_attempt_service: LoginAttemptService):
        self._user_client = user_client
        self._cs = customer_service
        self._rs = role_service
        self._ps = policy_service
        self._login_attempt_service = login_attempt_service

    @classmethod
    def build(cls) -> 'UsersHandler':
        return cls(
            user_client=SP.users_client,
            customer_service=SP.modular_client.customer_service(),
            role_service=SP.role_service,
            policy_service=SP.policy_service,
            login_attempt_service=SP.login_attempt_service,
        )

    @property
    def mapping(self) -> Mapping:
        return {
            Endpoint.USERS_RESET_PASSWORD: {
                HTTPMethod.POST: self.reset_password
            },
            Endpoint.USERS_WHOAMI: {
                HTTPMethod.GET: self.whoami
            },
            Endpoint.USERS: {
                HTTPMethod.GET: self.query,
                HTTPMethod.POST: self.post
            },
            Endpoint.USERS_USERNAME: {
                HTTPMethod.GET: self.get,
                HTTPMethod.PATCH: self.patch,
                HTTPMethod.DELETE: self.delete
            },
            Endpoint.SIGNUP: {
                HTTPMethod.POST: self.signup
            },
            Endpoint.SIGNIN: {
                HTTPMethod.POST: self.signin
            },
            Endpoint.REFRESH: {
                HTTPMethod.POST: self.refresh,
            },
        }

    @validate_kwargs
    def query(self, event: BasePaginationModel):
        cursor = self._user_client.query_users(
            customer=event.customer,
            limit=event.limit,
            next_token=NextToken.deserialize(event.next_token).value
        )
        items = list(cursor)
        return ResponseFactory().items(
            it=(i.get_dto() for i in items),
            next_token=NextToken(cursor.next_token)
        ).build()

    @validate_kwargs
    def get(self, event: BaseModel, username: str):
        item = self._user_client.get_user_by_username(
            username
        )
        if not item or event.customer and item.customer != event.customer:
            raise ResponseFactory(HTTPStatus.NOT_FOUND).message(
                'User not found'
            ).exc()
        return build_response(item.get_dto())

    @validate_kwargs
    def post(self, event: UserPostModel):
        if self._user_client.does_user_exist(event.username):
            raise ResponseFactory(HTTPStatus.CONFLICT).message(
                f'User with such username already exists'
            ).exc()
        if not self._rs.get_nullable(event.customer_id, event.role_name):
            raise ResponseFactory(HTTPStatus.BAD_REQUEST).message(
                f'Role {event.role_name} not found in customer '
                f'{event.customer_id}'
            ).exc()

        # the password is set by an admin, so it is temporary. The user
        # must change it before it expires
        user = self._user_client.signup_user(
            username=event.username,
            password=event.password,
            customer=event.customer_id,
            role=event.role_name,
            temporary=True,
        )
        return build_response(user.get_dto())

    @validate_kwargs
    def patch(self, event: UserPatchModel, username: str,
              _pe: ProcessedEvent):
        item = self._user_client.get_user_by_username(username)
        if not item or event.customer_id and item.customer != event.customer_id:
            raise ResponseFactory(HTTPStatus.NOT_FOUND).message(
                'User not found'
            ).exc()
        params = dict()
        if event.role_name:
            params['role'] = event.role_name
            item.role = event.role_name
        to_update = UserWrapper(
            username=username,
            **params
        )
        self._user_client.update_user_attributes(to_update)
        if event.password:
            _LOG.info('Password was provided. Updating user password')
            # password set for another user is temporary
            temporary = username != _pe['cognito_username']
            self._user_client.set_user_password(
                username, event.password, temporary=temporary
            )
            item = self._user_client.get_user_by_username(username) or item

        return build_response(item.get_dto())

    @validate_kwargs
    def delete(self, event: BaseModel, username: str):
        user = self._user_client.get_user_by_username(username)
        if not user or event.customer_id and user.customer != event.customer_id:
            return build_response(code=HTTPStatus.NO_CONTENT)
        # users exists and it belongs to this customer
        self._user_client.delete_user(username)
        return build_response(code=HTTPStatus.NO_CONTENT)

    @validate_kwargs
    def whoami(self, event: BaseModel, _pe: ProcessedEvent):
        username = cast(str, _pe['cognito_username'])
        _LOG.debug(f'Getting user by username {username}')
        item = self._user_client.get_user_by_username(username)
        assert item, 'Something strange happening, probably a bug'
        return build_response(item.get_dto())

    @validate_kwargs
    def signin(self, event: SignInPostModel, _pe: ProcessedEvent):
        username = event.username
        password = event.password
        client_ip = _pe['client_ip']
        if not client_ip:
            _LOG.error('Cannot determine client IP for sign-in request')
            raise ResponseFactory(HTTPStatus.SERVICE_UNAVAILABLE).message(
                'Sign-in protection is unavailable'
            ).exc()

        if retry_after := self._login_attempt_service.retry_after(
            username, client_ip
        ):
            raise JsonLambdaResponse(
                code=HTTPStatus.TOO_MANY_REQUESTS,
                content={
                    'message': 'Too many sign-in attempts. Try again later.'
                },
                headers={'Retry-After': str(retry_after)},
            ).exc()

        _LOG.info('Going to initiate the authentication flow')
        auth_result = self._user_client.authenticate_user(
            username=username,
            password=password
        )
        if not auth_result:
            self._login_attempt_service.record_failure(username, client_ip)
            raise ResponseFactory(HTTPStatus.UNAUTHORIZED).message(
                'Incorrect username and/or password'
            ).exc()
        self._login_attempt_service.clear_username(username)
        self._user_client.update_user_attributes(UserWrapper(
            username=event.username,
            latest_login=utc_datetime()
        ))

        return ResponseFactory().raw(self._auth_response(auth_result)).build()

    @staticmethod
    def _auth_response(auth_result: AuthenticationResult) -> dict:
        resp = {
            'access_token': auth_result['id_token'],
            'refresh_token': auth_result['refresh_token'],
            'expires_in': auth_result['expires_in'],
        }
        if expiration := auth_result.get('password_expiration_date'):
            resp['password_expiration_date'] = expiration
        return resp

    @validate_kwargs
    def signup(self, event: SignUpModel):
        if self._cs.get(event.customer_name):
            raise ResponseFactory(HTTPStatus.CONFLICT).message(
                f'Customer {event.customer_name} already exists'
            ).exc()
        if self._user_client.does_user_exist(event.username):
            raise ResponseFactory(HTTPStatus.CONFLICT).message(
                f'User {event.username} already exists'
            ).exc()
        customer = Customer(
            name=event.customer_name,
            display_name=event.customer_display_name,
            admins=list(event.customer_admins),
            is_active=True
        )
        policy = self._ps.create(
            customer=event.customer_name,
            name='admin_policy',
            permissions=sorted([i.value for i in Permission.iter_enabled()]),
            description='Auto-created policy for newly signed up user',
            effect=PolicyEffect.ALLOW,
            tenants=('*', )
        )
        role = self._rs.create(
            customer=event.customer_name,
            name='admin_role',
            expiration=None,
            policies=('admin_policy', ),
            description='Auto-created role for newly signed up user'
        )
        try:
            customer.save()
        except ClientError:
            _LOG.warning('Cannot save customer. Probably no permissions.',
                         exc_info=True)
            raise ResponseFactory(HTTPStatus.FORBIDDEN).message(
                'Cannot create a new user. Please, contact support'
            ).exc()
        self._rs.save(role)
        self._ps.save(policy)
        self._user_client.signup_user(
            username=event.username,
            password=event.password,
            role='admin_role',
            customer=event.customer_name
        )
        _LOG.debug(f'Saving user: {event.username}')
        return build_response(
            code=HTTPStatus.CREATED,
            content=f'The user {event.username} was created'
        )

    @validate_kwargs
    def refresh(self, event: RefreshPostModel):
        auth_result = self._user_client.refresh_token(event.refresh_token)
        if not auth_result:
            raise ResponseFactory(HTTPStatus.UNAUTHORIZED).default().exc()
        return ResponseFactory().raw(self._auth_response(auth_result)).build()

    @validate_kwargs
    def reset_password(self, event: UserResetPasswordModel,
                       _pe: ProcessedEvent):
        username = cast(str, _pe['cognito_username'])
        if self._user_client.verify_password(username, event.new_password):
            raise ResponseFactory(HTTPStatus.BAD_REQUEST).message(
                'New password must differ from the current one'
            ).exc()
        self._user_client.set_user_password(username, event.new_password)
        return build_response(code=HTTPStatus.NO_CONTENT)
