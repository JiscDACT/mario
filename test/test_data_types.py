from decimal import Decimal

import pandas as pd
import pytest

from mario.data_types import (
    DataConversionError,
    DataTypeHandler,
    LogicalDataType,
    to_bool,
)
from mario.dataset_specification import DatasetSpecification, Measure
from mario.metadata import Item
from test.helpers import create_item, create_metadata, create_type_handler


def test_parse_string():
    result = DataTypeHandler.parse_format("string")

    assert result.data_type == LogicalDataType.STRING


def test_parse_string_with_length():
    result = DataTypeHandler.parse_format("string(255)")

    assert result.data_type == LogicalDataType.STRING
    assert result.length == 255


def test_parse_decimal():
    result =  DataTypeHandler.parse_format("decimal(10,2)")

    assert result.data_type == LogicalDataType.DECIMAL
    assert result.precision == 10
    assert result.scale == 2


def test_parse_timestamp_alias():
    result = DataTypeHandler.parse_format("timestamp")

    assert result.data_type == LogicalDataType.DATETIME


def test_parse_invalid_type():
    with pytest.raises(ValueError):
        DataTypeHandler.parse_format("banana")


@pytest.mark.parametrize(
    "properties,expected",
    [
        ({"format": "INT"}, LogicalDataType.INT),
        ({"DATA_TYPE": "int"}, LogicalDataType.INT),
        ({"DATA_TYPE": "float"}, LogicalDataType.DOUBLE),
        ({"format": "bigint"}, LogicalDataType.BIGINT),
        ({"format": "varchar"}, LogicalDataType.STRING),
        ({"DATA_TYPE": "int", "format": "float"}, LogicalDataType.DOUBLE),
        ({"format": "unknown"}, LogicalDataType.STRING),
        ({}, LogicalDataType.STRING),
    ],
)
def test_get_column_type(properties, expected):
    item = create_item("col", properties)
    data_type_handler = create_type_handler([item])
    assert data_type_handler.get_type_definition(item).data_type == expected


def test_get_column_type_logs_warning_for_legacy_attribute(caplog):
    item = create_item("col", {"DATA_TYPE": "int"})
    data_type_handler = create_type_handler([item])

    with caplog.at_level("WARNING"):
        data_type_handler.get_type_definition(item)

    assert "legacy" in caplog.text


# ============================================================================
# get_column_types
# ============================================================================

def test_get_type_definitions():
    metadata = create_metadata(
        [
            create_item("id", {"format": "integer"}),
            create_item("value", {"format": "float"}),
            create_item("name", {}),
        ]
    )
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ['id', 'name']
    dataset_specification.measures = [Measure('value')]
    data_type_handler = DataTypeHandler(
        dataset_specification=dataset_specification,
        metadata=metadata,
    )

    definitions = data_type_handler.get_type_definitions()
    assert definitions["id"].data_type == LogicalDataType.INT
    assert definitions["value"].data_type == LogicalDataType.DOUBLE
    assert definitions["name"].data_type == LogicalDataType.STRING


def test_get_column_types_empty():
    assert DataTypeHandler(DatasetSpecification(), create_metadata([])).get_type_definitions() == {}


# ============================================================================
# to_bool
# ============================================================================

@pytest.mark.parametrize(
    "value,expected",
    [
        (True, True),
        (False, False),
        (1, True),
        (0, False),
        (1.0, True),
        (0.0, False),
        ("1", True),
        ("0", False),
        ("1.0", True),
        ("0.0", False),
        ("true", True),
        ("false", False),
        ("TRUE", True),
        ("FALSE", False),
        (" True ", True),
        (" False ", False),
    ],
)
def test_to_bool_valid_values(value, expected):
    assert to_bool(value) == expected


@pytest.mark.parametrize(
    "value",
    [
        None,
        pd.NA,
        float("nan"),
    ],
)
def test_to_bool_null_values(value):
    assert pd.isna(to_bool(value))


@pytest.mark.parametrize(
    "value",
    [
        2,
        -1,
        0.5,
        99,
        "yes",
        "no",
        "random",
        "1.00",
        "0.00",
        "1e0",
        "0e0",
    ],
)
def test_to_bool_invalid_values(value):
    assert pd.isna(to_bool(value))


def test_to_bool_works_with_series():
    series = pd.Series(["1", "0", "true", "false", "bad", None])

    result = series.map(to_bool)

    expected = [True, False, True, False, pd.NA, pd.NA]

    for actual, expected_value in zip(result, expected):
        if pd.isna(expected_value):
            assert pd.isna(actual)
        else:
            assert actual == expected_value


# ============================================================================
# enforce_schema
# ============================================================================

def test_enforce_schema_float():
    df = pd.DataFrame({"value": ["1.5", "2.5", "bad"]})
    item = Item()
    item.name = 'value'
    item.set_property('format', 'float')
    data_type_handler = create_type_handler([item], coerce_errors=True)
    result = data_type_handler.enforce_schema(df)

    assert data_type_handler.coerced_counts == {"value": 1}
    assert str(result["value"].dtype) == "float64"
    assert result["value"].iloc[0] == 1.5
    assert result["value"].iloc[1] == 2.5
    assert pd.isna(result["value"].iloc[2])


def test_enforce_schema_integer():
    df = pd.DataFrame({"value": ["1", "2", "bad"]})
    item = Item()
    item.name = 'value'
    item.set_property('format', 'int')
    data_type_handler = create_type_handler([item], coerce_errors=True)
    result = data_type_handler.enforce_schema(df)

    assert str(result["value"].dtype) == "Int32"
    assert result["value"].iloc[0] == 1
    assert result["value"].iloc[1] == 2
    assert pd.isna(result["value"].iloc[2])


def test_enforce_schema_boolean():
    df = pd.DataFrame({"flag": ["true", "false", "bad"]})
    item = Item()
    item.name = 'flag'
    item.set_property('format', 'boolean')
    data_type_handler = create_type_handler([item], coerce_errors=True)
    result = data_type_handler.enforce_schema(df)
    assert str(result["flag"].dtype) == "boolean"
    assert result["flag"].iloc[0] == True
    assert result["flag"].iloc[1] == False
    assert pd.isna(result["flag"].iloc[2])


def test_enforce_schema_datetime():
    df = pd.DataFrame(
        {
            "date": [
                "2024-01-01",
                "invalid",
            ]
        }
    )

    item = Item()
    item.name = 'date'
    item.set_property('format', 'datetime')
    data_type_handler = create_type_handler([item], coerce_errors=True)
    result = data_type_handler.enforce_schema(df)

    assert pd.api.types.is_datetime64_any_dtype(result["date"])
    assert result["date"].iloc[0] == pd.Timestamp("2024-01-01")
    assert pd.isna(result["date"].iloc[1])


def test_enforce_schema_string():
    df = pd.DataFrame({"name": [1, 2, None]})

    item = Item()
    item.name = 'name'
    data_type_handler = create_type_handler([item])
    result = data_type_handler.enforce_schema(df)

    assert str(result["name"].dtype) == "string"


@pytest.mark.parametrize(
    "fmt, values",
    [
        ("float", ["1.5", "bad"]),
        ("int", ["1", "bad"]),
        ("int", ["1", "1.5"]),
        ("int", ["1", "3000000000"]),
        ("boolean", ["true", "bad"]),
        ("datetime", ["2024-01-01", "invalid"]),
        ("decimal(5,2)", ["1.50", "bad"]),
        ("decimal(5,2)", ["1.505", "1.50"]),
        ("decimal(5,2)", ["12345.5", "1.50"]),
    ],
)
def test_enforce_schema_fails_on_unconvertible_values(fmt, values):
    item = Item()
    item.name = 'value'
    item.set_property('format', fmt)
    handler = create_type_handler([item])
    with pytest.raises(DataConversionError, match="value"):
        handler.enforce_schema(pd.DataFrame({"value": values}))


def test_enforce_schema_nulls_are_not_errors():
    item = Item()
    item.name = 'value'
    item.set_property('format', 'int')
    handler = create_type_handler([item])
    result = handler.enforce_schema(pd.DataFrame({"value": ["1", None]}))
    assert pd.isna(result["value"].iloc[1])
    assert handler.coerced_counts == {}


def test_enforce_schema_decimal_keeps_precision_and_scale():
    item = Item()
    item.name = 'value'
    item.set_property('format', 'decimal(20,4)')
    handler = create_type_handler([item])
    result = handler.enforce_schema(
        pd.DataFrame({"value": ["12345678901234.1234", "0.1", None]})
    )
    assert str(result["value"].dtype) == "decimal128(20, 4)[pyarrow]"
    assert result["value"].iloc[0] == Decimal("12345678901234.1234")
    assert result["value"].iloc[1] == Decimal("0.1")
    assert pd.isna(result["value"].iloc[2])
    assert LogicalDataType.infer_logical_type(result["value"].dtype) == LogicalDataType.DECIMAL


def test_enforce_schema_decimal_coerce_counts_bad_values():
    item = Item()
    item.name = 'value'
    item.set_property('format', 'decimal(5,2)')
    handler = create_type_handler([item], coerce_errors=True)
    result = handler.enforce_schema(pd.DataFrame({"value": ["1.50", "bad", "1.005"]}))
    assert handler.coerced_counts == {"value": 2}
    assert result["value"].isna().tolist() == [False, True, True]


def test_parse_date_formats():
    assert DataTypeHandler.parse_format("date").date_format is None
    assert DataTypeHandler.parse_format("datetime").date_format is None
    assert DataTypeHandler.parse_format("date (MM-DD-YYYY)").date_format == "%m-%d-%Y"
    assert DataTypeHandler.parse_format("datetime(DD/MM/YYYY HH:mm:ss)").date_format == "%d/%m/%Y %H:%M:%S"
    assert DataTypeHandler.parse_format("timestamp(YYYY-MM-DDTHH:mm)").date_format == "%Y-%m-%dT%H:%M"
    assert DataTypeHandler.parse_format("date(%d.%m.%y)").date_format == "%d.%m.%y"
    with pytest.raises(ValueError):
        DataTypeHandler.parse_format("date(banana)")


@pytest.mark.parametrize(
    "fmt, values, expected",
    [
        # default: day-first, but ISO is still year-month-day
        ("date", ["01/02/2024", "13/02/2024", "2024-03-04", "05-06-24"],
         ["2024-02-01", "2024-02-13", "2024-03-04", "2024-06-05"]),
        ("datetime", ["01/02/2024 10:30", "2024-03-04 10:30:00"],
         ["2024-02-01 10:30", "2024-03-04 10:30"]),
        # explicit format overrides the default
        ("date (MM-DD-YYYY)", ["01-02-2024", "12-31-2024"], ["2024-01-02", "2024-12-31"]),
        ("datetime(DD.MM.YYYY HH:mm)", ["01.02.2024 10:30"], ["2024-02-01 10:30"]),
    ],
)
def test_enforce_schema_date_order(fmt, values, expected):
    item = Item()
    item.name = 'value'
    item.set_property('format', fmt)
    handler = create_type_handler([item])
    result = handler.enforce_schema(pd.DataFrame({"value": values}))
    assert result["value"].tolist() == [pd.Timestamp(e) for e in expected]


def test_enforce_schema_explicit_date_format_is_strict():
    item = Item()
    item.name = 'value'
    item.set_property('format', 'date(MM-DD-YYYY)')
    handler = create_type_handler([item])
    with pytest.raises(DataConversionError):
        handler.enforce_schema(pd.DataFrame({"value": ["13-01-2024"]}))


def test_enforce_schema_mixed_timezones_raise_conversion_error():
    item = Item()
    item.name = 'value'
    item.set_property('format', 'datetime')
    handler = create_type_handler([item])
    with pytest.raises(DataConversionError, match="value"):
        handler.enforce_schema(pd.DataFrame(
            {"value": ["2024-01-01 10:00:00+01:00", "2024-01-01 10:00:00+02:00"]}
        ))


def test_default_date_rule_is_iso_then_day_first():
    item = Item()
    item.name = 'value'
    item.set_property('format', 'datetime')
    handler = create_type_handler([item])
    values = [
        "2024-03-04", "2024-03-04T10:30:00", "2024/03/04", "2024-3-4",
        "20240304", "04-03-2024", "04.03.2024", "4/3/24", "04-03-2024 10:30",
        "04 Mar 2024", "24-03-04",
    ]
    result = handler.enforce_schema(pd.DataFrame({"value": values}))["value"]
    assert result.tolist() == [
        pd.Timestamp("2024-03-04"), pd.Timestamp("2024-03-04 10:30"),
        pd.Timestamp("2024-03-04"), pd.Timestamp("2024-03-04"),
        pd.Timestamp("2024-03-04"), pd.Timestamp("2024-03-04"),
        pd.Timestamp("2024-03-04"), pd.Timestamp("2024-03-04"),
        pd.Timestamp("2024-03-04 10:30"), pd.Timestamp("2024-03-04"),
        pd.Timestamp("2004-03-24"),  # DD-MM-YY
    ]


def test_default_date_rule_rejects_month_first_values():
    item = Item()
    item.name = 'value'
    item.set_property('format', 'date')
    with pytest.raises(DataConversionError, match="04-13-2024"):
        create_type_handler([item]).enforce_schema(
            pd.DataFrame({"value": ["01-02-2024", "04-13-2024"]})
        )


def test_enforce_schema_ignores_missing_columns():
    df = pd.DataFrame({"a": [1]})
    item = Item()
    item.name = 'value'
    item.set_property('a', 'int')
    data_type_handler = create_type_handler([item])
    result = data_type_handler.enforce_schema(df)

    assert "missing" not in result.columns


@pytest.mark.parametrize(
    "series, expected",
    [
        (pd.Series(["a", "b"]), LogicalDataType.STRING),
        (pd.Series(["a", "b"], dtype="object"), LogicalDataType.STRING),
        (pd.Series(["a", "b"], dtype="string"), LogicalDataType.STRING),
        (pd.Series(["a", "b"], dtype="category"), LogicalDataType.STRING),
        (pd.Series([1, 2], dtype="Int32"), LogicalDataType.INT),
        (pd.Series([1, 2]), LogicalDataType.BIGINT),
        (pd.Series([1.5, 2.5]), LogicalDataType.DOUBLE),
        (pd.Series([True, False]), LogicalDataType.BOOLEAN),
        (pd.Series([True, False], dtype="boolean"), LogicalDataType.BOOLEAN),
        (pd.Series(pd.to_datetime(["2024-01-01"])), LogicalDataType.DATETIME),
    ],
)
def test_infer_logical_type_from_pandas_dtype(series, expected):
    assert LogicalDataType.infer_logical_type(series.dtype) == expected


@pytest.mark.parametrize(
    "dtype, expected",
    [
        ("int8", LogicalDataType.INT),
        ("int16", LogicalDataType.INT),
        ("uint16", LogicalDataType.INT),
        ("uint32", LogicalDataType.BIGINT),
        ("uint64", LogicalDataType.BIGINT),
        ("Int64", LogicalDataType.BIGINT),
        ("int32[pyarrow]", LogicalDataType.INT),
        ("int64[pyarrow]", LogicalDataType.BIGINT),
        ("float32", LogicalDataType.DOUBLE),
        ("Float64", LogicalDataType.DOUBLE),
        ("float[pyarrow]", LogicalDataType.DOUBLE),
        ("decimal128(10, 2)[pyarrow]", LogicalDataType.DECIMAL),
        ("date32[day][pyarrow]", LogicalDataType.DATE),
        ("timestamp[ns][pyarrow]", LogicalDataType.DATETIME),
        ("datetime64[ns, UTC]", LogicalDataType.DATETIME),
        ("large_string[pyarrow]", LogicalDataType.STRING),
    ],
)
def test_infer_logical_type_from_dtype_name(dtype, expected):
    assert LogicalDataType.infer_logical_type(dtype) == expected


def test_infer_logical_type_unknown():
    with pytest.raises(ValueError):
        LogicalDataType.infer_logical_type("complex128")


@pytest.mark.parametrize(
    "sql_type, expected",
    [
        ("integer", LogicalDataType.INT),
        ("smallint", LogicalDataType.INT),
        ("bigint", LogicalDataType.BIGINT),
        ("character varying", LogicalDataType.STRING),
        ("VARCHAR(255)", LogicalDataType.STRING),
        ("numeric", LogicalDataType.DECIMAL),
        ("decimal(10,2)", LogicalDataType.DECIMAL),
        ("double precision", LogicalDataType.DOUBLE),
        ("boolean", LogicalDataType.BOOLEAN),
        ("date", LogicalDataType.DATE),
        ("timestamp without time zone", LogicalDataType.DATETIME),
        ("timestamp with time zone", LogicalDataType.DATETIME),
    ],
)
def test_infer_sql_type(sql_type, expected):
    assert LogicalDataType.infer_sql_type(sql_type) == expected


def test_infer_sql_type_unknown():
    with pytest.raises(ValueError):
        LogicalDataType.infer_sql_type("geometry")


def _enforce(values, data_format, **kwargs):
    item = Item()
    item.name = 'value'
    item.set_property('format', data_format)
    handler = create_type_handler([item], **kwargs)
    return handler, handler.enforce_schema(pd.DataFrame({"value": values}))


def test_date_with_time_component_raises():
    with pytest.raises(DataConversionError, match="time component"):
        _enforce(["2024-03-04", "2024-03-05 10:30:00"], "date")


def test_date_with_time_component_coerced_to_null():
    handler, result = _enforce(["2024-03-04", "2024-03-05 10:30:00"], "date", coerce_errors=True)
    assert result["value"].iloc[0] == pd.Timestamp("2024-03-04")
    assert pd.isna(result["value"].iloc[1])
    assert handler.coerced_counts == {"value": 1}


def test_date_at_midnight_is_accepted():
    _, result = _enforce(["2024-03-04 00:00:00", "2024-03-05"], "date")
    assert list(result["value"]) == [pd.Timestamp("2024-03-04"), pd.Timestamp("2024-03-05")]


def test_datetime_keeps_time_component():
    _, result = _enforce(["2024-03-05 10:30:00"], "datetime")
    assert result["value"].iloc[0] == pd.Timestamp("2024-03-05 10:30:00")


def test_string_longer_than_declared_length_raises():
    with pytest.raises(DataConversionError, match="declared length of 3"):
        _enforce(["abc", "abcd"], "string(3)")


def test_string_longer_than_declared_length_coerced_to_null():
    handler, result = _enforce(["abc", "abcd", None], "string(3)", coerce_errors=True)
    assert result["value"].iloc[0] == "abc"
    assert pd.isna(result["value"].iloc[1])
    assert handler.coerced_counts == {"value": 1}


def test_string_within_declared_length_is_unchanged():
    _, result = _enforce(["abc", "é", ""], "string(3)")
    assert list(result["value"]) == ["abc", "é", ""]


@pytest.mark.parametrize("data_format", [
    "int", "bigint", "double", "decimal", "decimal(5,2)", "boolean", "date", "datetime",
])
def test_blank_values_are_null_for_non_string_types(data_format):
    values = {
        "int": "3", "bigint": "3", "double": "3.5", "decimal": "3.5", "decimal(5,2)": "3.50",
        "boolean": "true", "date": "2024-01-05", "datetime": "2024-01-05 10:00:00",
    }[data_format]
    handler, result = _enforce([values, " ", "", "\t"], data_format)
    assert result["value"].notna().tolist() == [True, False, False, False]
    assert handler.coerced_counts == {}


def test_blank_values_are_kept_for_string_columns():
    _, result = _enforce(["a", " ", ""], "string")
    assert list(result["value"]) == ["a", " ", ""]


def test_non_blank_invalid_values_still_raise():
    with pytest.raises(DataConversionError):
        _enforce(["3", " ", "x"], "int")


