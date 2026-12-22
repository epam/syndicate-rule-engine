import json
import secrets
from datetime import timedelta
from http import HTTPStatus

import bcrypt
from jwcrypto import jwt
from pynamodb.pagination import ResultIterator

from helpers.constants import (
    COGNITO_SUB,
    COGNITO_USERNAME,
    CUSTOM_CUSTOMER_ATTR,
    CUSTOM_LATEST_LOGIN_ATTR,
    CUSTOM_ROLE_ATTR,
    CUSTOM_TENANTS_ATTR,
    PRIVATE_KEY_SECRET_NAME,
    SYSTEM_USER,
    Env,
)
from helpers.lambda_response import ResponseFactory
from helpers.log_helper import get_logger
from helpers.time_helper import utc_datetime, utc_iso
from models import MongoClientSingleton
from models.user import User
from services.clients.cognito import (
    AuthenticationResult,
    BaseAuthClient,
    UsersIterator,
    UserWrapper,
)
from services.clients.jwt_management_client import JWTManagementClient
from services.clients.ssm import AbstractSSMClient

_LOG = get_logger(__name__)

EXPIRATION_IN_MINUTES = 60

TOKEN_EXPIRED_MESSAGE = 'The incoming token has expired'
UNAUTHORIZED_MESSAGE = 'Unauthorized'
PASSWORD_EXPIRED_MESSAGE = (
    'Password has expired. Ask your administrator to reset it'
)


def _expiration_days(env: Env) -> int:
    """
    Returns the number of days from the given env. Falls back to the env's
    default if the value is invalid. Value <= 0 means "never expires"
    """
    try:
        return env.as_int()
    except RuntimeError:
        _LOG.warning(
            f'Invalid value of {env.value}. Using default: {env.default}'
        )
        return int(env.default)


def is_password_expiration_enabled() -> bool:
    return _expiration_days(Env.USER_PASSWORD_EXPIRATION_DAYS) > 0


def is_password_expired(user: User) -> bool:
    if not is_password_expiration_enabled() or user.user_id == SYSTEM_USER:
        return False
    if not user.password_expiration_date:
        return False
    return utc_datetime(user.password_expiration_date) <= utc_datetime()


class MongoAndSSMUsersIterator(UsersIterator):
    __slots__ = ('_it',)

    def __init__(self, it: ResultIterator[User]):
        self._it = it

    @property
    def next_token(self):
        return self._it.last_evaluated_key

    def __next__(self) -> UserWrapper:
        return UserWrapper.from_user_model(self._it.__next__())


class MongoAndSSMAuthClient(BaseAuthClient):
    __slots__ = '_ssm', '_jwt_client', '_refresh_col'

    def __init__(self, ssm_client: AbstractSSMClient):
        self._ssm = ssm_client
        self._jwt_client = None
        self._refresh_col = None

    @property
    def refresh_col(self):
        if self._refresh_col is None:
            self._refresh_col = MongoClientSingleton.get_instance().get_database(
                Env.MONGO_DATABASE.get()
            ).get_collection('SRERefreshTokenChains')
        return self._refresh_col

    @property
    def jwt_client(self) -> JWTManagementClient:
        if self._jwt_client:
            return self._jwt_client
        jwk_pem = self._ssm.get_secret_value(PRIVATE_KEY_SECRET_NAME)
        unavailable = ResponseFactory(HTTPStatus.SERVICE_UNAVAILABLE).default()

        if not jwk_pem or not isinstance(jwk_pem, str):
            _LOG.error('Can not find jwt-secret')
            raise unavailable.exc()
        try:
            cl = JWTManagementClient.from_b64_pem(jwk_pem)
            self._jwt_client = cl
            return cl
        except ValueError:
            raise unavailable.exc()

    def get_user_by_username(self, username: str) -> UserWrapper | None:
        item = User.get_nullable(hash_key=username)
        if not item:
            return
        return UserWrapper.from_user_model(item)

    def query_users(
        self,
        customer: str | None = None,
        limit: int | None = None,
        next_token: str | dict | None = None,
    ) -> UsersIterator:
        fc = None
        if customer:
            fc = User.customer == customer
        it = User.scan(
            limit=limit, last_evaluated_key=next_token, filter_condition=fc
        )
        return MongoAndSSMUsersIterator(it)

    @staticmethod
    def _password_expiration_date(
        username: str, temporary: bool = False
    ) -> str | None:
        """
        Returns ISO date when a password that is being set now expires.
        None means that the password never expires
        """
        if not is_password_expiration_enabled() or username == SYSTEM_USER:
            return None
        if temporary:
            days = _expiration_days(Env.USER_TEMP_PASSWORD_EXPIRATION_DAYS)
            if days <= 0:
                days = _expiration_days(Env.USER_PASSWORD_EXPIRATION_DAYS)
        else:
            days = _expiration_days(Env.USER_PASSWORD_EXPIRATION_DAYS)
        return utc_iso(utc_datetime() + timedelta(days=days))

    def set_user_password(
        self, username: str, password: str, temporary: bool = False
    ) -> bool:
        expiration = self._password_expiration_date(username, temporary)
        if expiration:
            exp_action = User.password_expiration_date.set(expiration)
        else:
            exp_action = User.password_expiration_date.remove()
        User(user_id=username).update(
            actions=[
                User.password.set(
                    bcrypt.hashpw(password.encode(), bcrypt.gensalt())
                ),
                exp_action,
            ]
        )
        # revoke the existing sessions, the user must log in again
        self.refresh_col.delete_one({'_id': username})
        return True

    def verify_password(self, username: str, password: str) -> bool:
        user = User.get_nullable(hash_key=username)
        if not user or not user.password:
            return False
        return bcrypt.checkpw(
            password=password.encode(), hashed_password=user.password
        )

    @staticmethod
    def _update_password_attr(user: User, password: str):
        user.password = bcrypt.hashpw(password.encode(), bcrypt.gensalt())

    def update_user_attributes(self, user: UserWrapper):
        actions = []
        if user.customer:
            actions.append(User.customer.set(user.customer))
        if user.role:
            actions.append(User.role.set(user.role))
        if user.latest_login:
            actions.append(User.latest_login.set(utc_iso(user.latest_login)))
        if actions:
            User(user_id=user.username).update(actions=actions)

    def delete_user(self, username: str) -> None:
        User(user_id=username).delete()

    @staticmethod
    def _gen_refresh_token_version() -> str:
        return secrets.token_hex()

    def _gen_refresh_token(self, username: str, version: str) -> str:
        t = self.jwt_client.sign({'username': username, 'version': version})
        return self.jwt_client.encrypt(t)

    def _decrypt_refresh_token(self, token: str) -> tuple[str, str] | None:
        t = self.jwt_client.decrypt(token)
        if not t:
            return
        try:
            t = self.jwt_client.verify(t.claims)
        except Exception:
            return
        dct = json.loads(t.claims)
        return dct['username'], dct['version']

    def _gen_access_token(self, user: User) -> str:
        claims = {
            COGNITO_USERNAME: user.user_id,
            COGNITO_SUB: str(user.__mongo_id__),
            CUSTOM_CUSTOMER_ATTR: user.customer,
            CUSTOM_TENANTS_ATTR: user.tenants or '',
            CUSTOM_ROLE_ATTR: user.role,
            CUSTOM_LATEST_LOGIN_ATTR: user.latest_login,
        }
        return self.jwt_client.sign(
            claims={
                key: value
                for key, value in claims.items()
                if value is not None
            },
            exp=timedelta(minutes=EXPIRATION_IN_MINUTES),
        )

    def authenticate_user(
        self, username: str, password: str
    ) -> AuthenticationResult | None:
        user_item = User.get_nullable(hash_key=username)
        if not user_item:
            return
        check = bcrypt.checkpw(
            password=password.encode(), hashed_password=user_item.password
        )
        if not check:
            _LOG.info('Invalid password provided by user')
            return
        if is_password_expired(user_item):
            _LOG.warning(f'Password of user {username} has expired')
            self.refresh_col.delete_one({'_id': username})
            raise (
                ResponseFactory(HTTPStatus.UNAUTHORIZED)
                .message(PASSWORD_EXPIRED_MESSAGE)
                .exc()
            )
        if not user_item.password_expiration_date:
            # users created before password expiration was introduced
            expiration = self._password_expiration_date(username)
            if expiration:
                _LOG.info(f'Setting password expiration for {username}')
                user_item.update(
                    actions=[User.password_expiration_date.set(expiration)]
                )
                user_item.password_expiration_date = expiration
        token = self._gen_access_token(user_item)

        rt_version = self._gen_refresh_token_version()
        refresh_token = self._gen_refresh_token(username, rt_version)
        self.refresh_col.replace_one(
            {'_id': username},
            {
                'v': rt_version  # latest version for user
            },
            upsert=True,
        )

        # that id_token is actually used as access_token. But because Api Gw
        # required cognito id_token to be passed, we keep here the similar
        # interface to the client inside ./cognito.py
        return {
            'id_token': token,
            'refresh_token': refresh_token,
            'expires_in': EXPIRATION_IN_MINUTES * 60,
            'password_expiration_date': self._expiration_to_show(user_item),
        }

    @staticmethod
    def _expiration_to_show(user: User) -> str | None:
        if not is_password_expiration_enabled() or user.user_id == SYSTEM_USER:
            return None
        return user.password_expiration_date

    def refresh_token(self, refresh_token: str) -> AuthenticationResult | None:
        _LOG.info('Starting on-prem refresh token flow')
        tpl = self._decrypt_refresh_token(refresh_token)
        if not tpl:
            _LOG.info('Invalid refresh token provided. Cannot refresh')
            return
        username, rt_version = tpl
        latest = self.refresh_col.find_one({'_id': username})
        if not latest or not latest.get('v'):
            _LOG.warning(
                'Latest version of token not found in DB '
                'but valid token was received. Cannot refresh'
            )
            return
        correct_version = latest['v']
        if rt_version != correct_version:
            _LOG.warning(
                'Valid token received but its version and one from '
                'DB do not match. Stolen refresh token or user '
                'reused one. Invalidating existing version'
            )
            self.refresh_col.delete_one({'_id': username})
            return
        user_item = User.get_nullable(hash_key=username)
        if not user_item:
            _LOG.warning('User does not exist anymore. Cannot refresh')
            self.refresh_col.delete_one({'_id': username})
            return
        if is_password_expired(user_item):
            _LOG.warning(f'Password of user {username} has expired')
            self.refresh_col.delete_one({'_id': username})
            return
        rt_version = self._gen_refresh_token_version()
        self.refresh_col.replace_one(
            {'_id': username},
            {
                'v': rt_version  # latest version for user
            },
            upsert=True,
        )

        return {
            'id_token': self._gen_access_token(user_item),
            'refresh_token': self._gen_refresh_token(username, rt_version),
            'expires_in': EXPIRATION_IN_MINUTES * 60,
            'password_expiration_date': self._expiration_to_show(user_item),
        }

    def signup_user(
        self,
        username: str,
        password: str,
        customer: str | None = None,
        role: str | None = None,
        temporary: bool = False,
    ) -> UserWrapper:
        created_at = utc_datetime()
        expiration = self._password_expiration_date(username, temporary)
        user = User(
            user_id=username,
            customer=customer,
            role=role,
            created_at=utc_iso(created_at),
            password_expiration_date=expiration,
        )
        self._update_password_attr(user, password)
        user.save()
        return UserWrapper(
            username=username,
            customer=customer,
            role=role,
            created_at=created_at,
            password_expiration_date=utc_datetime(expiration)
            if expiration
            else None,
        )

    def decode_token(self, token: str) -> dict:
        try:
            verified = self.jwt_client.verify(token)
        except jwt.JWTExpired:
            _LOG.warning('Access token has expired')
            raise (
                ResponseFactory(HTTPStatus.UNAUTHORIZED)
                .message(TOKEN_EXPIRED_MESSAGE)
                .exc()
            )
        except (jwt.JWException, ValueError, Exception) as e:
            _LOG.warning(f'Could not decode token: {e}')
            raise (
                ResponseFactory(HTTPStatus.UNAUTHORIZED)
                .message(UNAUTHORIZED_MESSAGE)
                .exc()
            )
        return json.loads(verified.claims)
