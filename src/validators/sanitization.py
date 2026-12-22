"""
Centralized validation of special characters in user input.

Layer 1 (``find_violations``) is applied to every API request by
``InputSanitizationEventProcessor``. Layer 2 (``SafeName``, ``SafeText``)
are annotated types for specific request model fields. Both layers obey
``SRE_INPUT_VALIDATION_MODE``: ``report`` logs violations, ``enforce``
rejects them and ``off`` disables the checks.
"""

import re
import unicodedata
from collections.abc import Iterable
from enum import StrEnum
from itertools import islice
from typing import Annotated, Any, NamedTuple

from pydantic import AfterValidator

from helpers.constants import Env
from helpers.log_helper import SECRET_KEYS, get_logger

_LOG = get_logger(__name__)


class ValidationMode(StrEnum):
    OFF = 'off'
    REPORT = 'report'
    ENFORCE = 'enforce'


class Rule(StrEnum):
    CONTROL_CHARS = 'control_chars'
    INVISIBLE_CHARS = 'invisible_chars'
    OPERATOR_KEYS = 'operator_keys'
    LIMITS = 'limits'


ALL_RULES = frozenset(Rule)

MAX_DEPTH = 32
MAX_STRING_LENGTH = 256 * 1024
MAX_COLLECTION_SIZE = 10_000
MAX_KEY_LENGTH = 256
MAX_INPUT_VIOLATIONS = 50

# C0 and C1 control characters except tab, line feed and carriage return
_CONTROL_CHARS = re.compile(r'[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f]')
# zero-width, bidirectional override/isolate and line/paragraph separators
_INVISIBLE_CHARS = re.compile(
    '[\u200b-\u200f\u2028-\u202e\u2060-\u2064\u2066-\u2069\ufeff]'
)
_SECRET_KEYS_NORMALIZED = {key.casefold() for key in SECRET_KEYS}

NAME_PATTERN = r'^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$'
_NAME = re.compile(NAME_PATTERN)
TEXT_MAX_LENGTH = 1024


class Violation(NamedTuple):
    location: tuple[str | int, ...]
    rule: Rule
    description: str


def get_mode() -> ValidationMode:
    try:
        return ValidationMode(
            str(Env.INPUT_VALIDATION_MODE.get()).strip().lower()
        )
    except ValueError:
        return ValidationMode.REPORT


def escape_for_log(value: Any, limit: int = 200) -> str:
    """
    Makes a value safe to be written to a single log line
    """
    r = repr(value)
    if len(r) > limit:
        r = r[:limit] + '...'
    return r


def is_secret_field(name: str | int) -> bool:
    return isinstance(name, str) and name.casefold() in _SECRET_KEYS_NORMALIZED


def _check_string(
    value: str, location: tuple, rules: frozenset[Rule]
) -> Iterable[Violation]:
    if Rule.LIMITS in rules and len(value) > MAX_STRING_LENGTH:
        yield Violation(
            location,
            Rule.LIMITS,
            f'Value exceeds {MAX_STRING_LENGTH} characters',
        )
    secret = bool(location) and is_secret_field(location[-1])
    if secret:
        return
    if Rule.CONTROL_CHARS in rules and _CONTROL_CHARS.search(value):
        yield Violation(
            location, Rule.CONTROL_CHARS, 'Value contains control characters'
        )
    if Rule.INVISIBLE_CHARS in rules and _INVISIBLE_CHARS.search(value):
        yield Violation(
            location,
            Rule.INVISIBLE_CHARS,
            'Value contains invisible or bidirectional Unicode characters',
        )


def _check_key(
    key: Any, location: tuple, rules: frozenset[Rule]
) -> Iterable[Violation]:
    if not isinstance(key, str):
        return
    if Rule.OPERATOR_KEYS in rules and (key.startswith('$') or '\x00' in key):
        yield Violation(
            location,
            Rule.OPERATOR_KEYS,
            'Keys must not start with "$" or contain NUL',
        )
    if Rule.LIMITS in rules and len(key) > MAX_KEY_LENGTH:
        yield Violation(
            location, Rule.LIMITS, f'Key exceeds {MAX_KEY_LENGTH} characters'
        )
    if Rule.CONTROL_CHARS in rules and _CONTROL_CHARS.search(key):
        yield Violation(
            location, Rule.CONTROL_CHARS, 'Key contains control characters'
        )
    if Rule.INVISIBLE_CHARS in rules and _INVISIBLE_CHARS.search(key):
        yield Violation(
            location,
            Rule.INVISIBLE_CHARS,
            'Key contains invisible or bidirectional Unicode characters',
        )


def _iter_violations(
    value: Any,
    location: tuple,
    rules: frozenset[Rule],
    depth: int,
) -> Iterable[Violation]:
    if depth > MAX_DEPTH:
        if Rule.LIMITS in rules:
            yield Violation(
                location,
                Rule.LIMITS,
                f'Nesting exceeds {MAX_DEPTH} levels',
            )
        return
    if isinstance(value, str):
        yield from _check_string(value, location, rules)
    elif isinstance(value, dict):
        if Rule.LIMITS in rules and len(value) > MAX_COLLECTION_SIZE:
            yield Violation(
                location,
                Rule.LIMITS,
                f'Object exceeds {MAX_COLLECTION_SIZE} keys',
            )
            return
        for k, v in value.items():
            loc = (*location, k)
            yield from _check_key(k, loc, rules)
            yield from _iter_violations(v, loc, rules, depth + 1)
    elif isinstance(value, (list, tuple, set)):
        if Rule.LIMITS in rules and len(value) > MAX_COLLECTION_SIZE:
            yield Violation(
                location,
                Rule.LIMITS,
                f'Array exceeds {MAX_COLLECTION_SIZE} items',
            )
            return
        for i, v in enumerate(value):
            yield from _iter_violations(v, (*location, i), rules, depth + 1)


def find_violations(
    value: Any,
    location: tuple = (),
    rules: frozenset[Rule] = ALL_RULES,
    _depth: int = 0,
    max_violations: int = MAX_INPUT_VIOLATIONS,
) -> list[Violation]:
    """
    Recursively walks a JSON-like value, returning at most
    ``max_violations`` findings and stopping traversal at the limit.
    """
    if max_violations <= 0:
        return []
    return list(
        islice(
            _iter_violations(value, location, rules, _depth),
            max_violations,
        )
    )


def _report_or_raise(message: str, value: str) -> None:
    if get_mode() == ValidationMode.ENFORCE:
        raise ValueError(message)
    _LOG.warning(
        f'Input validation (report mode): {message}: {escape_for_log(value)}'
    )


def validate_safe_name(value: str) -> str:
    if get_mode() == ValidationMode.OFF or value is None:
        return value
    if not _NAME.match(value):
        _report_or_raise(
            'Name must start with a letter or digit and contain only '
            'letters, digits, "_", "." or "-" (max 64 characters)',
            value,
        )
    return value


def validate_safe_text(value: str) -> str:
    if get_mode() == ValidationMode.OFF or value is None:
        return value
    value = unicodedata.normalize('NFC', value).strip()
    if len(value) > TEXT_MAX_LENGTH:
        _report_or_raise(
            f'Text must not exceed {TEXT_MAX_LENGTH} characters', value
        )
    if _CONTROL_CHARS.search(value) or _INVISIBLE_CHARS.search(value):
        _report_or_raise(
            'Text must not contain control, invisible or bidirectional '
            'characters',
            value,
        )
    return value


SafeName = Annotated[str, AfterValidator(validate_safe_name)]
SafeText = Annotated[str, AfterValidator(validate_safe_text)]
