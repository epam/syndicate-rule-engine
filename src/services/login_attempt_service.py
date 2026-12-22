import hashlib
import math
from datetime import UTC, datetime, timedelta

from pymongo.errors import DuplicateKeyError
from pynamodb.exceptions import UpdateError

from helpers.log_helper import get_logger
from helpers.time_helper import utc_datetime
from models.login_attempt import LoginAttempt
from services.base_data_service import BaseDataService

_LOG = get_logger(__name__)
MAX_FAILED_ATTEMPTS = 5
ATTEMPT_WINDOW = timedelta(minutes=15)
LOCKOUT_DURATION = timedelta(minutes=15)


class LoginAttemptService(BaseDataService[LoginAttempt]):
    @staticmethod
    def _bucket_id(kind: str, value: str) -> str:
        digest = hashlib.sha256(value.encode()).hexdigest()
        return f'{kind}:{digest}'

    @classmethod
    def _bucket_ids(cls, username: str, client_ip: str) -> tuple[str, str]:
        return (
            cls._bucket_id('username', username),
            cls._bucket_id('ip', client_ip),
        )

    @staticmethod
    def _utc(value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)

    def retry_after(self, username: str, client_ip: str) -> int | None:
        now = utc_datetime()
        blocked_until = []
        for bucket_id in self._bucket_ids(username, client_ip):
            attempt = self.get_nullable(hash_key=bucket_id)
            if attempt and attempt.blocked_until:
                until = self._utc(attempt.blocked_until)
                if until > now:
                    _LOG.warning(
                        'Sign-in throttled by %s bucket %s',
                        bucket_id.split(':', 1)[0],
                        bucket_id,
                    )
                    blocked_until.append(until)

        if not blocked_until:
            return None
        seconds = max((until - now).total_seconds() for until in blocked_until)
        return max(1, math.ceil(seconds))

    def record_failure(self, username: str, client_ip: str) -> None:
        now = utc_datetime()
        cutoff = now - ATTEMPT_WINDOW
        expires_at = now + ATTEMPT_WINDOW + LOCKOUT_DURATION
        for bucket_id in self._bucket_ids(username, client_ip):
            self._increment_bucket(bucket_id, now, cutoff, expires_at)

    def clear_username(self, username: str) -> None:
        self.delete(LoginAttempt(id=self._bucket_id('username', username)))

    def _increment_bucket(
        self,
        bucket_id: str,
        now: datetime,
        cutoff: datetime,
        expires_at: datetime,
    ) -> None:
        available = LoginAttempt.blocked_until.does_not_exist() | (
            LoginAttempt.blocked_until <= now
        )
        for _ in range(3):
            attempt = self.get_nullable(hash_key=bucket_id)
            if (
                attempt
                and attempt.blocked_until
                and self._utc(attempt.blocked_until) > now
            ):
                return

            if attempt is None:
                attempt = LoginAttempt(
                    id=bucket_id,
                    window_started_at=now,
                    attempts=1,
                    expires_at=expires_at,
                )
                try:
                    attempt.save(condition=LoginAttempt.id.does_not_exist())
                    return
                except DuplicateKeyError:
                    continue

            window_is_active = self._utc(attempt.window_started_at) >= cutoff
            if window_is_active:
                reaches_limit = attempt.attempts >= MAX_FAILED_ATTEMPTS - 1
                attempts_condition = (
                    LoginAttempt.attempts >= MAX_FAILED_ATTEMPTS - 1
                    if reaches_limit
                    else LoginAttempt.attempts < MAX_FAILED_ATTEMPTS - 1
                )
                condition = (
                    (LoginAttempt.window_started_at >= cutoff)
                    & available
                    & attempts_condition
                )
                actions = [
                    LoginAttempt.attempts.add(1),
                    LoginAttempt.expires_at.set(expires_at),
                ]
                if reaches_limit:
                    actions.append(
                        LoginAttempt.blocked_until.set(now + LOCKOUT_DURATION)
                    )
            else:
                condition = (
                    LoginAttempt.window_started_at < cutoff
                ) & available
                actions = [
                    LoginAttempt.window_started_at.set(now),
                    LoginAttempt.attempts.set(1),
                    LoginAttempt.blocked_until.remove(),
                    LoginAttempt.expires_at.set(expires_at),
                ]

            try:
                attempt.update(actions=actions, condition=condition)
            except UpdateError:
                continue

            return

        raise RuntimeError('Could not update login-attempt counter')
