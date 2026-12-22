"""
Output encoding helpers that prevent spreadsheet formula injection from
data that may contain user- or cloud-controlled values
"""

from typing import Any

# xlsxwriter options: write all strings as plain text and never
# auto-convert them into formulas or hyperlinks
XLSX_SAFE_OPTIONS = {'strings_to_formulas': False, 'strings_to_urls': False}

_FORMULA_PREFIXES = ('=', '+', '-', '@', '\t', '\r')


def xlsx_options(**extra: Any) -> dict:
    return {**extra, **XLSX_SAFE_OPTIONS}


def neutralize_csv_cell(value: Any) -> Any:
    """
    Prefixes string values that spreadsheet applications would interpret
    as formulas with a single quote
    """
    if isinstance(value, str) and value.startswith(_FORMULA_PREFIXES):
        return "'" + value
    return value


def force_text_cell(cell: Any) -> Any:
    """
    Makes sure an openpyxl cell holding a string is stored as text even if
    the string starts with "="
    """
    if isinstance(cell.value, str):
        cell.data_type = 's'
    return cell
