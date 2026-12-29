import logging
import multiprocessing
from datetime import UTC, date, datetime

import pytest

from helpers.log_helper import (
    LOG_BACKUP_COUNT,
    LOG_MAX_BYTES,
    ProcessSafeRotatingFileHandler,
    build_logging_config,
)

TEST_LOG_TIME = datetime(2025, 1, 2, tzinfo=UTC)


def _write_records(
    logs_directory: str, prefix: str, log_timestamp: float
) -> None:
    handler = ProcessSafeRotatingFileHandler(
        logs_directory=logs_directory,
        deployment_name='rule-engine',
        pod_name='worker-pod',
        maxBytes=5 * 1024 * 1024,
        backupCount=2,
        retention_days=0,
    )
    handler.setFormatter(logging.Formatter('%(message)s'))
    for index in range(100):
        record = logging.LogRecord(
            'rule_engine',
            logging.INFO,
            __file__,
            1,
            f'{prefix}-{index}',
            (),
            None,
        )
        record.created = log_timestamp
        handler.emit(record)
    handler.close()


def test_build_logging_config_keeps_console_and_adds_pod_file(
    monkeypatch, tmp_path
):
    monkeypatch.setenv('SRE_LOGS_DIRECTORY', str(tmp_path))
    monkeypatch.delenv('SRE_LOGS_RETENTION_DAYS', raising=False)
    monkeypatch.setenv('SRE_LOG_DEPLOYMENT_NAME', 'rule-engine')
    monkeypatch.setenv('HOSTNAME', 'api/pod')

    config = build_logging_config()

    assert config['handlers']['pod_file_handler']['logs_directory'] == str(
        tmp_path
    )
    assert (
        config['handlers']['pod_file_handler']['deployment_name']
        == 'rule-engine'
    )
    assert config['handlers']['pod_file_handler']['pod_name'] == 'api/pod'
    assert config['handlers']['pod_file_handler']['maxBytes'] == LOG_MAX_BYTES
    assert (
        config['handlers']['pod_file_handler']['backupCount']
        == LOG_BACKUP_COUNT
    )
    assert config['handlers']['pod_file_handler']['retention_days'] == 7
    assert config['loggers']['rule_engine']['handlers'] == [
        'console_handler',
        'pod_file_handler',
    ]


def test_rotating_handler_routes_records_to_utc_date_and_deployment_file(
    tmp_path,
):
    handler = ProcessSafeRotatingFileHandler(
        logs_directory=str(tmp_path),
        deployment_name='rule-engine',
        pod_name='rule-engine-api/pod',
        maxBytes=LOG_MAX_BYTES,
        backupCount=LOG_BACKUP_COUNT,
        retention_days=0,
    )
    handler.setFormatter(logging.Formatter('%(message)s'))

    for year, month, day in ((2025, 1, 2), (2025, 1, 3)):
        record = logging.LogRecord(
            'rule_engine',
            logging.INFO,
            __file__,
            1,
            f'{day}-record',
            (),
            None,
        )
        record.created = datetime(
            year, month, day, 23, 59, tzinfo=UTC
        ).timestamp()
        handler.emit(record)

    handler.close()

    first_date_log = (
        tmp_path / '2025' / '01' / '02' / 'rule-engine-api_pod.log'
    )
    second_date_log = (
        tmp_path / '2025' / '01' / '03' / 'rule-engine-api_pod.log'
    )
    assert first_date_log.read_text(encoding='utf-8').strip() == '2-record'
    assert second_date_log.read_text(encoding='utf-8').strip() == '3-record'


def test_rotating_handler_prunes_logs_outside_retention(tmp_path):
    expired_directory = tmp_path / '2025' / '01' / '01'
    retained_directory = tmp_path / '2025' / '01' / '02'
    expired_directory.mkdir(parents=True)
    retained_directory.mkdir(parents=True)

    handler = ProcessSafeRotatingFileHandler(
        logs_directory=str(tmp_path),
        deployment_name='rule-engine',
        pod_name='worker-pod',
        maxBytes=LOG_MAX_BYTES,
        backupCount=LOG_BACKUP_COUNT,
        retention_days=2,
    )
    handler._cleanup_old_logs(date(2025, 1, 3))
    handler.close()

    assert not expired_directory.exists()
    assert retained_directory.exists()


def test_rotating_handler_removes_empty_retention_parents(tmp_path):
    expired_directory = tmp_path / '2024' / '12' / '30'
    expired_directory.mkdir(parents=True)

    handler = ProcessSafeRotatingFileHandler(
        logs_directory=str(tmp_path),
        deployment_name='rule-engine',
        pod_name='worker-pod',
        maxBytes=LOG_MAX_BYTES,
        backupCount=LOG_BACKUP_COUNT,
        retention_days=1,
    )
    handler._cleanup_old_logs(date(2025, 1, 1))
    handler.close()

    assert not (tmp_path / '2024').exists()


def test_rotating_handler_cleanup_handles_missing_logs_directory(tmp_path):
    logs_directory = tmp_path / 'missing'
    handler = ProcessSafeRotatingFileHandler(
        logs_directory=str(logs_directory),
        deployment_name='rule-engine',
        pod_name='worker-pod',
        maxBytes=LOG_MAX_BYTES,
        backupCount=LOG_BACKUP_COUNT,
        retention_days=1,
    )

    handler._cleanup_old_logs(date(2025, 1, 1))

    assert not logs_directory.exists()
    handler.close()


def test_rotating_handler_closes_stream_after_each_emit(tmp_path):
    handler = ProcessSafeRotatingFileHandler(
        logs_directory=str(tmp_path),
        deployment_name='rule-engine',
        pod_name='worker-pod',
        maxBytes=LOG_MAX_BYTES,
        backupCount=LOG_BACKUP_COUNT,
        retention_days=0,
    )
    handler.setFormatter(logging.Formatter('%(message)s'))
    record = logging.LogRecord(
        'rule_engine', logging.INFO, __file__, 1, 'record', (), None
    )
    record.created = TEST_LOG_TIME.timestamp()

    handler.emit(record)

    assert handler.stream is None
    filename = (
        tmp_path
        / TEST_LOG_TIME.strftime('%Y/%m/%d')
        / 'rule-engine-worker-pod.log'
    )
    assert filename.read_text(encoding='utf-8').strip() == 'record'
    handler.close()


def test_rotating_handler_serializes_process_writes(tmp_path):
    context = multiprocessing.get_context('spawn')
    processes = [
        context.Process(
            target=_write_records,
            args=(str(tmp_path), prefix, TEST_LOG_TIME.timestamp()),
        )
        for prefix in ('first', 'second')
    ]

    for process in processes:
        process.start()
    for process in processes:
        process.join(timeout=30)
        if process.is_alive():
            process.terminate()
            process.join()
            pytest.fail('Logging subprocess did not finish')
        assert process.exitcode == 0

    filename = (
        tmp_path
        / TEST_LOG_TIME.strftime('%Y/%m/%d')
        / 'rule-engine-worker-pod.log'
    )
    lines = filename.read_text(encoding='utf-8').splitlines()
    assert len(lines) == 200
    assert sum(line.startswith('first-') for line in lines) == 100
    assert sum(line.startswith('second-') for line in lines) == 100


def test_rotating_handler_reopens_shared_file_before_each_write(tmp_path):
    handlers = [
        ProcessSafeRotatingFileHandler(
            logs_directory=str(tmp_path),
            deployment_name='rule-engine',
            pod_name='worker-pod',
            maxBytes=90,
            backupCount=2,
            retention_days=0,
        )
        for _ in range(2)
    ]
    formatter = logging.Formatter('%(message)s')
    for handler in handlers:
        handler.setFormatter(formatter)

    for index in range(10):
        record = logging.LogRecord(
            'rule_engine',
            logging.INFO,
            __file__,
            1,
            f'record-{index}-{"x" * 24}',
            (),
            None,
        )
        record.created = TEST_LOG_TIME.timestamp()
        handlers[index % len(handlers)].emit(record)

    for handler in handlers:
        handler.close()

    filename = (
        tmp_path
        / TEST_LOG_TIME.strftime('%Y/%m/%d')
        / 'rule-engine-worker-pod.log'
    )
    log_files = [
        path
        for path in filename.parent.glob('rule-engine-worker-pod.log*')
        if path.name != 'rule-engine-worker-pod.log.lock'
    ]
    assert len(log_files) <= 3
    assert 'record-9' in filename.read_text(encoding='utf-8')
