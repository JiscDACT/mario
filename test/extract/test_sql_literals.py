import datetime
from decimal import Decimal

import pytest

from mario.extract.sql_literals import interpolate_sql, sql_literal


@pytest.mark.parametrize("value,expected", [
    (None, "NULL"),
    (True, "true"),
    (5, "5"),
    (1.5, "1.5"),
    (Decimal("1.50"), "1.50"),
    ("o'brien", "'o''brien'"),
    ("'; DROP TABLE x; --", "'''; DROP TABLE x; --'"),
    ("back\\slash", "'back\\slash'"),
    ("ünï", "'ünï'"),
    (datetime.date(2024, 3, 4), "'2024-03-04'"),
    (["a", "b'"], "'a', 'b'''"),
])
def test_sql_literal(value, expected):
    assert sql_literal(value) == expected


@pytest.mark.parametrize("value,error", [
    (float("nan"), ValueError),
    (float("inf"), ValueError),
    (Decimal("NaN"), ValueError),
    ([], ValueError),
    ("a\x00b", ValueError),
    (object(), TypeError),
    ({"a": 1}, TypeError),
    (1 + 2j, TypeError),
])
def test_sql_literal_rejects(value, error):
    with pytest.raises(error):
        sql_literal(value)


def test_interpolate_is_single_pass():
    sql = interpolate_sql("a = %(x)s AND b = %(y)s", {"x": "%(y)s", "y": "z"})
    assert sql == "a = '%(y)s' AND b = 'z'"


def test_interpolate_missing_parameter():
    with pytest.raises(KeyError):
        interpolate_sql("a = %(x)s", {})


def test_interpolate_no_params():
    assert interpolate_sql("select 1", None) == "select 1"
