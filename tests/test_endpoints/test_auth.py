from datetime import timedelta

import pytest

from models.login_attempt import (
    ATTEMPTS,
    BLOCKED_UNTIL,
    EXPIRES_AT,
    TTL_INDEX_NAME,
    WINDOW_STARTED_AT,
    LoginAttempt,
    create_login_attempts_indexes,
)
from services import SP
from services.login_attempt_service import (
    ATTEMPT_WINDOW,
    LOCKOUT_DURATION,
    MAX_FAILED_ATTEMPTS,
)
from helpers.constants import SYSTEM_USER, Env
from helpers.time_helper import utc_datetime, utc_iso

from ..commons import valid_isoformat

NEW_PASSWORD = 'Qwerty12345='


def _set_expiration(username: str, value: str | None) -> None:
    from models.user import User
    if value is None:
        action = User.password_expiration_date.remove()
    else:
        action = User.password_expiration_date.set(value)
    User(user_id=username).update(actions=[action])


def _get_expiration(username: str) -> str | None:
    from models.user import User
    return User.get_nullable(hash_key=username).password_expiration_date


def _signin(sre_client, username: str, password: str):
    return sre_client.request('/signin', 'POST', data={
        'username': username,
        'password': password
    })


def test_signup(sre_client):
    resp = sre_client.request('/signup', 'POST', data={
        'username': 'example',
        'password': 'Qwerty12345=',
        'customer_name': 'example',
        'customer_display_name': 'example customer',
        'customer_admins': ['example@gmail.com']
    })
    assert resp.status_code == 201
    assert resp.content_type == 'application/json'
    assert 'message' in resp.json

    resp = sre_client.request('/signup', 'POST', data={
        'username': 'example',
        'password': 'Qwerty12345=',
        'customer_name': 'example',
        'customer_display_name': 'example customer',
        'customer_admins': ['example@gmail.com']
    })
    assert resp.status_code == 409
    assert 'message' in resp.json


def test_signup_invalid_password(sre_client):
    resp = sre_client.request('/signup', 'POST', data={
        'username': 'example',
        'password': '12345',
        'customer_name': 'example',
        'customer_display_name': 'example customer',
        'customer_admins': ['example@gmail.com']
    })
    assert resp.status_code == 400
    assert resp.json == {'errors': [{
        'description': 'Value error, must have uppercase characters, must have lowercase characters, must have at least one symbol, valid min length for password: 8',
        'location': ['password']
    }]}


def test_signin(system_user: str, sre_client):
    resp = sre_client.request('/signin', 'POST', data={
        'username': system_user[0],
        'password': system_user[1]
    })
    assert resp.status_code == 200
    assert resp.json['access_token']
    assert resp.json['refresh_token']
    assert resp.json['expires_in']

    resp = sre_client.request('/signin', 'POST', data={
        'username': system_user[0],
        'password': 'invalid password'
    })
    assert resp.status_code == 401
    assert resp.json == {'message': 'Incorrect username and/or password'}

    resp = sre_client.request('/signin', 'POST', data={
        'username': 'invalid username',
        'password': system_user[1]
    })
    assert resp.status_code == 401
    assert resp.json == {'message': 'Incorrect username and/or password'}


def test_signin_throttles_username_across_client_ips(
    system_user: str, sre_client
):
    for _ in range(MAX_FAILED_ATTEMPTS):
        resp = sre_client.request(
            '/signin',
            'POST',
            data={'username': system_user[0], 'password': 'invalid password'},
            extra_environ={'REMOTE_ADDR': '192.0.2.1'},
        )
        assert resp.status_code == 401

    username_bucket = SP.login_attempt_service._bucket_id(
        'username', system_user[0]
    )
    attempts = LoginAttempt.get_nullable(hash_key=username_bucket)
    assert attempts
    assert attempts.attempts == MAX_FAILED_ATTEMPTS
    assert attempts.blocked_until

    resp = sre_client.request(
        '/signin',
        'POST',
        data={'username': system_user[0], 'password': system_user[1]},
        extra_environ={'REMOTE_ADDR': '192.0.2.2'},
    )
    assert resp.status_code == 429
    assert resp.json == {
        'message': 'Too many sign-in attempts. Try again later.'
    }
    assert (
        1
        <= int(resp.headers['Retry-After'])
        <= int(LOCKOUT_DURATION.total_seconds())
    )


def test_signin_throttles_client_ip_across_usernames(
    system_user: str, sre_client
):
    for attempt in range(MAX_FAILED_ATTEMPTS):
        resp = sre_client.request(
            '/signin',
            'POST',
            data={
                'username': f'unknown-{attempt}',
                'password': 'invalid password',
            },
            extra_environ={'REMOTE_ADDR': '192.0.2.3'},
        )
        assert resp.status_code == 401

    resp = sre_client.request(
        '/signin',
        'POST',
        data={'username': system_user[0], 'password': system_user[1]},
        extra_environ={'REMOTE_ADDR': '192.0.2.3'},
    )
    assert resp.status_code == 429


def test_successful_signin_resets_username_failures(
    system_user: str, sre_client
):
    for attempt in range(MAX_FAILED_ATTEMPTS - 1):
        resp = sre_client.request(
            '/signin',
            'POST',
            data={'username': system_user[0], 'password': 'invalid password'},
            extra_environ={'REMOTE_ADDR': f'192.0.2.{10 + attempt}'},
        )
        assert resp.status_code == 401

    success = sre_client.request(
        '/signin',
        'POST',
        data={'username': system_user[0], 'password': system_user[1]},
        extra_environ={'REMOTE_ADDR': '192.0.2.20'},
    )
    assert success.status_code == 200

    retry = sre_client.request(
        '/signin',
        'POST',
        data={'username': system_user[0], 'password': 'invalid password'},
        extra_environ={'REMOTE_ADDR': '192.0.2.21'},
    )
    assert retry.status_code == 401


def test_expired_login_attempt_window_is_restarted(monkeypatch):
    current_time = [utc_datetime()]
    monkeypatch.setattr(
        'services.login_attempt_service.utc_datetime',
        lambda: current_time[0],
    )
    service = SP.login_attempt_service

    for _ in range(MAX_FAILED_ATTEMPTS):
        service.record_failure('window-user', '192.0.2.30')
    assert service.retry_after('window-user', '192.0.2.30') is not None

    current_time[0] += ATTEMPT_WINDOW + LOCKOUT_DURATION
    assert service.retry_after('window-user', '192.0.2.30') is None
    service.record_failure('window-user', '192.0.2.30')
    username_bucket = service._bucket_id('username', 'window-user')
    collection = LoginAttempt.mongo_adapter().get_collection(LoginAttempt)
    assert collection.find_one({'_id': username_bucket})[ATTEMPTS] == 1


def test_login_attempt_index_migrates_existing_storage_fields():
    service = SP.login_attempt_service
    assert service.model_class is LoginAttempt
    collection = LoginAttempt.mongo_adapter().get_collection(LoginAttempt)
    collection.create_index(
        'expires_at',
        expireAfterSeconds=0,
        name=TTL_INDEX_NAME,
    )
    collection.insert_one(
        {
            '_id': 'username:legacy',
            'window_started_at': utc_datetime(),
            'attempts': 1,
            'blocked_until': None,
            'expires_at': utc_datetime() + ATTEMPT_WINDOW,
        }
    )

    create_login_attempts_indexes(collection.database)

    doc = collection.find_one({'_id': 'username:legacy'})
    assert doc[WINDOW_STARTED_AT]
    assert doc[ATTEMPTS] == 1
    assert BLOCKED_UNTIL not in doc
    assert doc[EXPIRES_AT]
    assert 'window_started_at' not in doc
    assert 'attempts' not in doc
    assert 'blocked_until' not in doc
    assert 'expires_at' not in doc
    assert collection.index_information()[TTL_INDEX_NAME]['key'] == [
        (EXPIRES_AT, 1)
    ]


def test_system_whoami(system_user: str, sre_client):
    resp = sre_client.request('/users/whoami', 'GET')
    assert resp.status_code == 401
    assert resp.json == {'message': 'Unauthorized'}

    resp = sre_client.request('/signin', 'POST', data={
        'username': system_user[0],
        'password': system_user[1]
    })
    assert resp.status_code == 200
    token = resp.json['access_token']

    resp = sre_client.request('/users/whoami', 'GET', auth=token)
    assert resp.status_code == 200
    data = resp.json
    assert valid_isoformat(data['data']['created_at'])
    assert valid_isoformat(data['data']['latest_login'])
    assert data['data']['customer'] == Env.SYSTEM_CUSTOMER_NAME.get()
    assert data['data']['role'] == 'system'
    assert data['data']['username'] == 'system'


def test_refresh_token(system_user: str, sre_client):
    resp = sre_client.request('/signin', 'POST', data={
        'username': system_user[0],
        'password': system_user[1]
    })
    assert resp.status_code == 200
    at = resp.json['access_token']
    rt = resp.json['refresh_token']
    expires_in = resp.json['expires_in']
    assert expires_in <= 3600, 'Too high expiration for access token'

    assert sre_client.request('/users/whoami', 'GET', auth=at).status_code == 200

    assert sre_client.request('/refresh', 'POST', data={'refresh_token': 'junk'}).status_code == 401

    resp = sre_client.request('/refresh', 'POST', data={'refresh_token': rt})
    assert resp.status_code == 200

    new_at = resp.json['access_token']
    assert resp.json['refresh_token']
    assert resp.json['expires_in']

    assert sre_client.request('/users/whoami', 'GET', auth=new_at).status_code == 200

    assert sre_client.request('/refresh', 'POST', data={'refresh_token': rt}).status_code == 401


def test_reset_password(system_user: str, sre_client):
    resp = _signin(sre_client, *system_user)
    at = resp.json['access_token']
    rt = resp.json['refresh_token']

    resp = sre_client.request('/users/reset-password', 'POST', auth=at, data={
        'new_password': '12345'
    })
    assert resp.status_code == 400

    resp = sre_client.request('/users/reset-password', 'POST', auth=at, data={
        'new_password': NEW_PASSWORD
    })
    assert resp.status_code == 204

    # refresh chain is revoked after the password change
    assert sre_client.request(
        '/refresh', 'POST', data={'refresh_token': rt}
    ).status_code == 401

    assert _signin(sre_client, *system_user).status_code == 401
    resp = _signin(sre_client, system_user[0], NEW_PASSWORD)
    assert resp.status_code == 200
    at = resp.json['access_token']

    resp = sre_client.request('/users/reset-password', 'POST', auth=at, data={
        'new_password': NEW_PASSWORD
    })
    assert resp.status_code == 400
    assert resp.json == {
        'message': 'New password must differ from the current one'
    }


def test_reset_password_sets_expiration(system_user: str, sre_client):
    at = _signin(sre_client, *system_user).json['access_token']
    _set_expiration(system_user[0], utc_iso(utc_datetime() + timedelta(1)))
    resp = sre_client.request('/users/reset-password', 'POST', auth=at, data={
        'new_password': NEW_PASSWORD
    })
    assert resp.status_code == 204
    expiration = utc_datetime(_get_expiration(system_user[0]))
    assert expiration > utc_datetime() + timedelta(days=89)


def test_signin_sets_password_expiration(system_user: str, sre_client):
    assert _get_expiration(system_user[0]) is None

    resp = _signin(sre_client, *system_user)
    assert resp.status_code == 200
    expiration = resp.json['password_expiration_date']
    assert valid_isoformat(expiration)
    assert expiration == _get_expiration(system_user[0])
    assert utc_datetime(expiration) > utc_datetime() + timedelta(days=89)

    resp = sre_client.request(
        '/users/whoami', 'GET', auth=resp.json['access_token']
    )
    assert resp.json['data']['password_expiration_date'] == expiration


def test_signin_expired_password(system_user: str, sre_client):
    resp = _signin(sre_client, *system_user)
    assert resp.status_code == 200
    rt = resp.json['refresh_token']

    _set_expiration(system_user[0], utc_iso(utc_datetime() - timedelta(1)))

    resp = _signin(sre_client, *system_user)
    assert resp.status_code == 401
    assert resp.json == {
        'message': 'Password has expired. Ask your administrator to reset it'
    }
    assert sre_client.request(
        '/refresh', 'POST', data={'refresh_token': rt}
    ).status_code == 401

    # wrong password does not reveal that the password has expired
    resp = _signin(sre_client, system_user[0], 'Invalid12345=')
    assert resp.json == {'message': 'Incorrect username and/or password'}


def test_refresh_expired_password(system_user: str, sre_client):
    rt = _signin(sre_client, *system_user).json['refresh_token']
    _set_expiration(system_user[0], utc_iso(utc_datetime() - timedelta(1)))
    assert sre_client.request(
        '/refresh', 'POST', data={'refresh_token': rt}
    ).status_code == 401


def test_system_user_password_never_expires(system_user: str, sre_client,
                                            mocked_mongo_client):
    from models.user import User
    col = mocked_mongo_client[Env.MONGO_DATABASE.get()][User.Meta.table_name]
    item = col.find_one({'user_id': system_user[0]}, {'_id': 0})
    item['user_id'] = SYSTEM_USER
    item['password_expiration_date'] = utc_iso(
        utc_datetime() - timedelta(1)
    )
    col.insert_one(item)

    resp = _signin(sre_client, SYSTEM_USER, system_user[1])
    assert resp.status_code == 200
    assert 'password_expiration_date' not in resp.json


@pytest.fixture
def expiration_disabled():
    Env.USER_PASSWORD_EXPIRATION_DAYS.set('0')
    yield
    Env.USER_PASSWORD_EXPIRATION_DAYS.discard()


def test_password_expiration_disabled(system_user: str, sre_client,
                                      expiration_disabled):
    _set_expiration(system_user[0], utc_iso(utc_datetime() - timedelta(1)))
    resp = _signin(sre_client, *system_user)
    assert resp.status_code == 200
    assert 'password_expiration_date' not in resp.json

    resp = sre_client.request('/users/reset-password', 'POST',
                              auth=resp.json['access_token'], data={
        'new_password': NEW_PASSWORD
    })
    assert resp.status_code == 204
    assert _get_expiration(system_user[0]) is None


def test_admin_sets_temporary_password(system_user: str, sre_client):
    from services import SP
    SP.role_service.save(SP.role_service.create(
        customer=Env.SYSTEM_CUSTOMER_NAME.get(),
        name='system',
        expiration=None,
        policies=['system'],
        description='system role',
    ))
    at = _signin(sre_client, *system_user).json['access_token']
    resp = sre_client.request('/users', 'POST', auth=at, data={
        'username': 'user1',
        'role_name': 'system',
        'password': NEW_PASSWORD,
        'customer_id': Env.SYSTEM_CUSTOMER_NAME.get()
    })
    assert resp.status_code == 200, resp.json
    expiration = utc_datetime(resp.json['data']['password_expiration_date'])
    assert utc_datetime() + timedelta(days=4) < expiration
    assert expiration < utc_datetime() + timedelta(days=6)

    # the user changes the temporary password and gets the regular period
    user_at = _signin(sre_client, 'user1', NEW_PASSWORD).json['access_token']
    resp = sre_client.request('/users/reset-password', 'POST', auth=user_at,
                              data={
        'new_password': 'Qwerty123456='
    })
    assert resp.status_code == 204
    assert utc_datetime(_get_expiration('user1')) > (
        utc_datetime() + timedelta(days=89)
    )

    # admin resets the expired password of another user
    _set_expiration('user1', utc_iso(utc_datetime() - timedelta(1)))
    assert _signin(sre_client, 'user1', 'Qwerty123456=').status_code == 401
    resp = sre_client.request('/users/user1', 'PATCH', auth=at, data={
        'password': 'Qwerty1234567=',
        'customer_id': Env.SYSTEM_CUSTOMER_NAME.get()
    })
    assert resp.status_code == 200, resp.json
    expiration = utc_datetime(resp.json['data']['password_expiration_date'])
    assert expiration < utc_datetime() + timedelta(days=6)
    assert _signin(sre_client, 'user1', 'Qwerty1234567=').status_code == 200

    # admin changes his own password via PATCH, it is not temporary
    resp = sre_client.request(f'/users/{system_user[0]}', 'PATCH', auth=at,
                              data={
        'password': NEW_PASSWORD,
        'customer_id': Env.SYSTEM_CUSTOMER_NAME.get()
    })
    assert resp.status_code == 200, resp.json
    expiration = utc_datetime(resp.json['data']['password_expiration_date'])
    assert expiration > utc_datetime() + timedelta(days=89)
