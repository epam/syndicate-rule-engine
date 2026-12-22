import logging
from typing import cast

import pytest

from helpers.constants import Env
from helpers.log_helper import CustomFormatter
from helpers.output_encoding import neutralize_csv_cell
from services.clients.s3 import S3Client
from validators.sanitization import (
    MAX_INPUT_VIOLATIONS,
    Rule,
    ValidationMode,
    find_violations,
    get_mode,
    validate_safe_name,
    validate_safe_text,
)
from validators.swagger_request_models import ResourcesExceptionsGetModel


@pytest.fixture
def enforce(monkeypatch):
    monkeypatch.setenv(Env.INPUT_VALIDATION_MODE.value, 'enforce')


@pytest.fixture
def report(monkeypatch):
    monkeypatch.setenv(Env.INPUT_VALIDATION_MODE.value, 'report')


def test_get_mode_default_and_invalid(monkeypatch):
    monkeypatch.delenv(Env.INPUT_VALIDATION_MODE.value, raising=False)
    assert get_mode() == ValidationMode.REPORT
    monkeypatch.setenv(Env.INPUT_VALIDATION_MODE.value, 'unknown')
    assert get_mode() == ValidationMode.REPORT


@pytest.mark.parametrize(
    'value',
    [
        {'name': 'valid name\twith\ttabs\nand newlines'},
        {'metadata': {'app.kubernetes.io/name': 'nginx'}},
        {'password': 'pa\x00ss'},  # secrets are not inspected
        {'AZURE_CLIENT_ID': 'client\x00id'},  # uses log_helper.SECRET_KEYS
        ['ünïcödé', 'тест', '日本語'],
    ],
)
def test_find_violations_allows(value):
    assert find_violations(value) == []


@pytest.mark.parametrize(
    'value,rule,location',
    [
        ({'name': 'a\x00b'}, Rule.CONTROL_CHARS, ('name',)),
        ({'d': ['ok', 'x\x1b[31m']}, Rule.CONTROL_CHARS, ('d', 1)),
        ({'n': 'evil\u202etxt.exe'}, Rule.INVISIBLE_CHARS, ('n',)),
        ({'n': 'zero\u200bwidth'}, Rule.INVISIBLE_CHARS, ('n',)),
        ({'filter': {'$ne': 1}}, Rule.OPERATOR_KEYS, ('filter', '$ne')),
        ({'n': 'x' * (256 * 1024 + 1)}, Rule.LIMITS, ('n',)),
    ],
)
def test_find_violations_rejects(value, rule, location):
    violations = find_violations(value)
    assert [(v.rule, v.location) for v in violations] == [(rule, location)]


def test_find_violations_depth_limit():
    value: dict = {}
    current = value
    for _ in range(40):
        current['a'] = {}
        current = current['a']
    assert any(v.rule == Rule.LIMITS for v in find_violations(value))


def test_find_violations_respects_rules():
    value = {'n': 'evil\u202etxt'}
    assert find_violations(value, rules=frozenset({Rule.LIMITS})) == []


def test_find_violations_stops_traversing_at_limit():
    class CountingList(list[str]):
        visited = 0

        def __iter__(self):
            for value in super().__iter__():
                self.visited += 1
                yield value

    value = CountingList(['\x00\u200b'] * 10_000)
    violations = find_violations(value)

    assert len(violations) == MAX_INPUT_VIOLATIONS
    assert value.visited == MAX_INPUT_VIOLATIONS // 2


@pytest.mark.parametrize('mode', ['report', 'enforce'])
@pytest.mark.parametrize('overflow', [False, True])
def test_sanitization_processor_caps_violations_and_logs_once(
    monkeypatch, caplog, mode, overflow
):
    from helpers import RequestContext
    from helpers.lambda_response import SREException
    from services.abs_lambda import (
        InputSanitizationEventProcessor,
        ProcessedEvent,
    )

    monkeypatch.setenv(Env.INPUT_VALIDATION_MODE.value, mode)
    event = cast(
        ProcessedEvent,
        {
            'resource': None,
            'method': 'POST',
            'path': '/example',
            'path_params': {'path': ['\x00\u200b'] * 16},
            'query': {'query': ['\x00\u200b'] * 8},
            'body': {'body': ['\x00\u200b'] * (8 if overflow else 1)},
        },
    )
    context = RequestContext()
    processor = InputSanitizationEventProcessor()

    with caplog.at_level(logging.WARNING, logger='services.abs_lambda'):
        if mode == 'enforce':
            with pytest.raises(SREException) as exc_info:
                processor(event, context)
            errors = exc_info.value.response.content['errors']
            assert len(errors) == MAX_INPUT_VIOLATIONS
            if overflow:
                assert errors[-1] == {
                    'location': [],
                    'description': (
                        'Additional violations omitted; showing the first '
                        f'{MAX_INPUT_VIOLATIONS - 1} details.'
                    ),
                }
            else:
                assert not errors[-1]['description'].startswith(
                    'Additional violations omitted'
                )
        else:
            assert processor(event, context) == (event, context)

    validation_logs = [
        record
        for record in caplog.records
        if 'Input validation (' in record.getMessage()
    ]
    assert len(validation_logs) == 1
    message = validation_logs[0].getMessage()
    assert ('50+' in message) is overflow
    assert ('details truncated' in message) is overflow


@pytest.mark.parametrize('name', ['ruleset-1', 'My_Policy.v2', 'A'])
def test_safe_name_valid(enforce, name):
    assert validate_safe_name(name) == name


@pytest.mark.parametrize(
    'name', ['-leading', 'with space', 'a/b', '../x', 'x' * 65, 'a;b']
)
def test_safe_name_enforce(enforce, name):
    with pytest.raises(ValueError):
        validate_safe_name(name)


def test_safe_name_report_only_logs(report, caplog):
    with caplog.at_level(logging.WARNING):
        assert validate_safe_name('with space') == 'with space'
    assert 'report mode' in caplog.text


def test_safe_text(enforce):
    assert validate_safe_text('  Some\ndescription ') == 'Some\ndescription'
    with pytest.raises(ValueError):
        validate_safe_text('bidi \u202e text')
    with pytest.raises(ValueError):
        validate_safe_text('x' * 1025)


@pytest.mark.parametrize(
    'raw,expected',
    [
        ('Env=Prod', [{'Env=Prod'}]),
        ('["Env=Prod", "Team=A"]', [{'Env=Prod', 'Team=A'}]),
        (['Env=Prod', 'Team=A'], [{'Env=Prod', 'Team=A'}]),
    ],
)
def test_tags_filters_parsing(raw, expected):
    model = ResourcesExceptionsGetModel(tags_filters=raw)
    assert [set(i) for i in [model.tags_filters]] == expected


def test_tags_filters_rejects_non_strings():
    with pytest.raises(ValueError):
        ResourcesExceptionsGetModel(tags_filters='[1, {"a": 2}]')


@pytest.mark.parametrize(
    'key,expected',
    [
        ('a/b/c.json.gz', 'a/b/c.json.gz'),
        ('a/../../etc/passwd', 'a/-/-/etc/passwd'),
        ('a/b:c?d#e@f\\g', 'a/b-c-d-e-f-g'),
        ('a/./b', 'a/-/b'),
    ],
)
def test_s3_safe_key(key, expected):
    assert S3Client.safe_key(key) == expected


def test_attachment_disposition():
    value = S3Client.attachment_disposition('re"port\r\nX: y\\ü.xlsx')
    assert '\r' not in value and '\n' not in value
    assert value.startswith('attachment; filename="re_port__X: y__.xlsx"')
    assert "filename*=UTF-8''re%22port%0D%0AX%3A%20y%5C%C3%BC.xlsx" in value


@pytest.mark.parametrize(
    'value,expected',
    [
        ('=HYPERLINK("x")', '\'=HYPERLINK("x")'),
        ('+1', "'+1"),
        ('-1', "'-1"),
        ('@SUM(A1)', "'@SUM(A1)"),
        ('arn:aws:s3:::bucket', 'arn:aws:s3:::bucket'),
        (1, 1),
        (None, None),
    ],
)
def test_neutralize_csv_cell(value, expected):
    assert neutralize_csv_cell(value) == expected


def test_log_formatter_escapes_crlf():
    record = logging.LogRecord(
        'x', logging.INFO, __file__, 1, 'path: %s', ('/a\r\nFAKE',), None
    )
    out = CustomFormatter('%(message)s').format(record)
    assert out == 'path: /a\\r\\nFAKE'
