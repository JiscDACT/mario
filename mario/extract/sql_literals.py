"""
Strict rendering of Python values as SQL literals, for engines where native
parameter binding isn't available (for example Athena through awswrangler) and
for displaying a query with its parameters filled in.

This is deliberately not pypika's or SQLAlchemy's literal rendering: both emit
nan, inf and arbitrary objects straight into the SQL, pypika renders an empty
IN (), and neither substitutes %(name)s placeholders in an already built query.
"""
import datetime
import math
import numbers
import re
from decimal import Decimal

PARAMETER_PATTERN = re.compile(r'%\((?P<name>[a-zA-Z0-9_]+)\)s')


def sql_literal(value) -> str:
    """
    Converts a Python value into a SQL literal. Only a fixed set of types is
    accepted; anything else raises TypeError rather than being stringified.
    Lists and tuples become a comma-separated list of literals, for use in IN (...).
    """
    if value is None:
        return "NULL"

    if isinstance(value, bool):
        return "true" if value else "false"

    if isinstance(value, numbers.Integral):
        return str(int(value))

    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"Cannot use {value!r} as a SQL literal")
        return str(value)

    if isinstance(value, numbers.Real) and not isinstance(value, numbers.Rational):
        number = float(value)
        if not math.isfinite(number):
            raise ValueError(f"Cannot use {value!r} as a SQL literal")
        return repr(number)

    if isinstance(value, (datetime.date, datetime.time)):
        return _quote(value.isoformat())

    if isinstance(value, str):
        return _quote(value)

    if isinstance(value, (list, tuple)):
        if not value:
            raise ValueError("Cannot use an empty list as a SQL literal")
        return ", ".join(sql_literal(v) for v in value)

    raise TypeError(f"Cannot use a value of type {type(value).__name__} as a SQL literal")


def _quote(text: str) -> str:
    if "\x00" in text:
        raise ValueError("Cannot use a string containing NUL as a SQL literal")
    return "'" + text.replace("'", "''") + "'"


def quote_identifier(name: str) -> str:
    """
    Quotes a schema, view or column name, doubling any embedded double quotes.
    Names are matched exactly, including case. A name containing ':' isn't
    supported, because SQLAlchemy reads ':name' in raw SQL as a bind parameter.
    """
    if not isinstance(name, str) or not name:
        raise ValueError(f"Invalid SQL identifier: {name!r}")
    if "\x00" in name:
        raise ValueError("Cannot use a name containing NUL as a SQL identifier")
    return '"' + name.replace('"', '""') + '"'


def quote_table(schema: str, view: str) -> str:
    return f"{quote_identifier(schema)}.{quote_identifier(view)}"


def interpolate_sql(sql: str, params: dict | None) -> str:
    """
    Replaces every %(name)s placeholder with the literal for params[name]. All
    placeholders are replaced in a single pass, so a value that itself contains
    placeholder text is never substituted again.
    """
    params = params or {}

    def replace(match):
        name = match.group("name")
        if name not in params:
            raise KeyError(f"Missing SQL parameter: {name}")
        return sql_literal(params[name])

    return PARAMETER_PATTERN.sub(replace, sql)
