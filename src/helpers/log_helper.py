import json
import logging
import logging.config
import logging.handlers
import os
import re
import shutil
import socket
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, TypeVar

from modular_sdk.commons.constants import Env as ModularSDKEnv

from helpers.constants import Env

LOG_FORMAT = (
    '%(asctime)s %(levelname)s %(name)s.%(funcName)s:%(lineno)d %(message)s'
)
# there is no root module so just make up this ephemeral module
ROOT_MODULE = 'rule_engine'
LOG_MAX_BYTES = 5 * 1024 * 1024
LOG_BACKUP_COUNT = 2


def _safe_log_component(value: str) -> str:
    safe_value = re.sub(r'[^A-Za-z0-9_.-]+', '_', value).strip('._-')
    return safe_value or 'unknown'


class CustomFormatter(logging.Formatter):
    def formatTime(self, record, datefmt=None):
        if datefmt is not None:
            return super().formatTime(record, datefmt)
        return datetime.fromtimestamp(record.created, UTC).isoformat()

    def formatMessage(self, record):
        # Neutralize CR/LF so that user-controlled values cannot forge log
        # lines. Tracebacks are appended later by format() and stay intact
        record.message = record.message.replace('\r', '\\r').replace(
            '\n', '\\n'
        )
        return super().formatMessage(record)


class ProcessSafeRotatingFileHandler(logging.handlers.RotatingFileHandler):
    def __init__(
        self,
        logs_directory: str,
        deployment_name: str,
        pod_name: str,
        maxBytes: int,
        backupCount: int,
        retention_days: int,
        encoding: str = 'utf-8',
    ):
        if retention_days < 0:
            raise ValueError('Log retention days cannot be negative')
        self.logs_directory = Path(logs_directory)
        self.deployment_name = _safe_log_component(deployment_name)
        self.pod_name = _safe_log_component(pod_name)
        self.retention_days = retention_days
        self._last_cleanup_date: date | None = None
        filename = self._filename_for_date(datetime.now(UTC).date())
        super().__init__(
            filename,
            maxBytes=maxBytes,
            backupCount=backupCount,
            encoding=encoding,
            delay=True,
        )
        self.lock_filename = f'{filename}.lock'
        self.retention_lock_filename = str(
            self.logs_directory / '.retention.lock'
        )

    @contextmanager
    def _file_lock(self, lock_filename: str) -> Iterator[None]:
        with open(lock_filename, 'a+b') as lock_file:
            if os.name == 'nt':
                import msvcrt

                if os.fstat(lock_file.fileno()).st_size == 0:
                    lock_file.write(b'\0')
                    lock_file.flush()
                lock_file.seek(0)
                msvcrt.locking(lock_file.fileno(), msvcrt.LK_LOCK, 1)
            else:
                import fcntl

                fcntl.flock(  # type: ignore[attr-defined]
                    lock_file.fileno(),
                    fcntl.LOCK_EX,  # type: ignore[attr-defined]
                )
            try:
                yield
            finally:
                if os.name == 'nt':
                    import msvcrt

                    msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    fcntl.flock(  # type: ignore[attr-defined]
                        lock_file.fileno(),
                        fcntl.LOCK_UN,  # type: ignore[attr-defined]
                    )

    def _filename_for_date(self, log_date: date) -> str:
        pod_suffix = self.pod_name
        deployment_prefix = f'{self.deployment_name}-'
        if pod_suffix.startswith(deployment_prefix):
            pod_suffix = pod_suffix[len(deployment_prefix) :] or 'pod'
        dated_directory = log_date.strftime('%Y/%m/%d')
        filename = (
            self.logs_directory
            / dated_directory
            / f'{self.deployment_name}-{pod_suffix}.log'
        )
        return os.path.abspath(filename)

    def _cleanup_old_logs(self, current_date: date) -> None:
        if self.retention_days == 0 or self._last_cleanup_date == current_date:
            return
        if not self.logs_directory.exists():
            return
        cutoff_date = current_date - timedelta(days=self.retention_days - 1)
        with self._file_lock(self.retention_lock_filename):
            for year_directory in self.logs_directory.iterdir():
                if (
                    not year_directory.is_dir()
                    or not year_directory.name.isdigit()
                    or len(year_directory.name) != 4
                ):
                    continue
                for month_directory in year_directory.iterdir():
                    if (
                        not month_directory.is_dir()
                        or not month_directory.name.isdigit()
                        or len(month_directory.name) != 2
                    ):
                        continue
                    for day_directory in month_directory.iterdir():
                        if (
                            not day_directory.is_dir()
                            or not day_directory.name.isdigit()
                            or len(day_directory.name) != 2
                        ):
                            continue
                        try:
                            directory_date = date(
                                int(year_directory.name),
                                int(month_directory.name),
                                int(day_directory.name),
                            )
                        except ValueError:
                            continue
                        if directory_date < cutoff_date:
                            shutil.rmtree(day_directory)
                    if not any(month_directory.iterdir()):
                        month_directory.rmdir()
                if not any(year_directory.iterdir()):
                    year_directory.rmdir()
            self._last_cleanup_date = current_date

    def emit(self, record: logging.LogRecord) -> None:
        try:
            record_date = datetime.fromtimestamp(record.created, UTC).date()
            filename = self._filename_for_date(record_date)
            Path(filename).parent.mkdir(parents=True, exist_ok=True)
            self._cleanup_old_logs(record_date)
            self.lock_filename = f'{filename}.lock'
            with self._file_lock(self.lock_filename):
                try:
                    if self.stream is not None:
                        self.stream.close()
                        self.stream = None
                    self.baseFilename = filename
                    self.stream = self._open()
                    if self.shouldRollover(record):
                        self.doRollover()
                    logging.FileHandler.emit(self, record)
                finally:
                    stream, self.stream = self.stream, None
                    if stream is not None:
                        stream.close()
        except OSError:
            self.handleError(record)


def build_pod_file_handler_config(logs_directory: str) -> dict[str, Any]:
    return {
        '()': ProcessSafeRotatingFileHandler,
        'formatter': 'console_formatter',
        'logs_directory': logs_directory,
        'deployment_name': (
            Env.LOG_DEPLOYMENT_NAME.get() or 'syndicate-rule-engine'
        ),
        'pod_name': (os.environ.get('HOSTNAME') or socket.gethostname()),
        'maxBytes': LOG_MAX_BYTES,
        'backupCount': LOG_BACKUP_COUNT,
        'retention_days': Env.LOGS_RETENTION_DAYS.as_int(),
    }


def build_logging_config() -> dict[str, Any]:
    config: dict[str, Any] = {
        'version': 1,
        'disable_existing_loggers': False,
        'formatters': {
            'console_formatter': {'format': LOG_FORMAT, '()': CustomFormatter}
        },
        'handlers': {
            'console_handler': {
                'class': 'logging.StreamHandler',
                'formatter': 'console_formatter',
            }
        },
        'loggers': {
            ROOT_MODULE: {
                'level': Env.LOG_LEVEL.as_str(),
                'handlers': ['console_handler'],
                'propagate': False,
            },
            'modular_sdk': {
                'level': ModularSDKEnv.LOG_LEVEL.as_str(),
                'handlers': ['console_handler'],
                'propagate': False,
            },
            'custodian': {  # Cloud Custodian logger
                'level': Env.CC_LOG_LEVEL.as_str(),
                'handlers': ['console_handler'],
                'propagate': False,
            },
            'c7n': {
                'level': Env.CC_LOG_LEVEL.as_str(),
                'handlers': ['console_handler'],
                'propagate': False,
            },
        },
    }
    if logs_directory := Env.LOGS_DIRECTORY.get():
        config['handlers']['pod_file_handler'] = build_pod_file_handler_config(
            logs_directory
        )
        for logger_name in (ROOT_MODULE, 'modular_sdk', 'custodian', 'c7n'):
            config['loggers'][logger_name]['handlers'].append(
                'pod_file_handler'
            )
    if fn := Env.EXECUTOR_LOGS_FILENAME.get():
        Path(fn).parent.mkdir(parents=True, exist_ok=True)
        config['handlers']['executor_file_handler'] = {
            'class': 'logging.FileHandler',
            'formatter': 'console_formatter',
            'filename': fn,
        }
        config['loggers']['custodian']['handlers'].append(
            'executor_file_handler'
        )
        config['loggers']['c7n']['handlers'].append('executor_file_handler')
        config['loggers'][ROOT_MODULE]['handlers'].append(
            'executor_file_handler'
        )
        config['loggers']['modular_sdk']['handlers'].append(
            'executor_file_handler'
        )
    return config


def setup_logging():
    # Importing here to prevent modular_sdk from overriding our logging conf
    import modular_sdk.commons.log_helper  # noqa

    logging.config.dictConfig(build_logging_config())


def get_logger(name: str, level: str | None = None, /):
    log = logging.getLogger(ROOT_MODULE).getChild(name)
    if level:
        log.setLevel(level)
    return log


SECRET_KEYS = {
    'refresh_token',
    'id_token',
    'password',
    'authorization',
    'secret',
    'AWS_SECRET_ACCESS_KEY',
    'AWS_SESSION_TOKEN',
    'git_access_secret',
    'api_key',
    'AZURE_CLIENT_ID',
    'AZURE_CLIENT_SECRET',
    'GOOGLE_APPLICATION_CREDENTIALS',
    'private_key',
    'private_key_id',
    'Authorization',
    'Authentication',
    'certificate',
}

JT = TypeVar('JT')  # json type


def hide_secret_values(
    obj: JT, secret_keys: set[str] | None = None, replacement: str = '****'
) -> JT:
    if not secret_keys:
        secret_keys = SECRET_KEYS
    match obj:
        case dict():
            res = {}
            for k, v in obj.items():
                if k in secret_keys:
                    res[k] = replacement
                else:
                    res[k] = hide_secret_values(v, secret_keys, replacement)
            return res
        case list():
            return [
                hide_secret_values(v, secret_keys, replacement) for v in obj
            ]
        case str():
            try:
                return hide_secret_values(
                    json.loads(obj), secret_keys, replacement
                )
            except json.JSONDecodeError:
                return obj
        case _:
            return obj


setup_logging()
