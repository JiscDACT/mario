import os
from unittest.mock import Mock

import pandas as pd
import pytest
from openpyxl import Workbook, load_workbook

from mario.dataset_specification import dataset_specification_from_json
from mario.extract.data_extractor import Configuration, DataExtractor
from mario.extract.excel import ExcelBuilder, rotate_list
from mario.metadata import metadata_from_json

DATASET = dataset_specification_from_json(os.path.join('test', 'fixtures', 'dataset.json'))
METADATA = metadata_from_json(os.path.join('test', 'fixtures', 'metadata.json'))
ORDERS_PATH = os.path.join('test', 'fixtures', 'orders.csv')


def test_excel_builder_writes_data_page(tmp_path):
    template = tmp_path / "template.xlsx"
    Workbook().save(template)
    output = tmp_path / "output.xlsx"

    extractor = DataExtractor(
        configuration=Configuration(file_path=ORDERS_PATH),
        dataset_specification=DATASET,
        metadata=METADATA,
    )
    builder = ExcelBuilder(
        output_file_path=str(output),
        data_extractor=extractor,
        dataset_specification=DATASET,
        metadata=METADATA,
        template_path=str(template),
    )

    # The pivot page needs a template containing a pivot table, so only the data page is built here
    load_workbook(str(template)).save(str(output))
    builder.__create_data_page__()

    written = pd.read_excel(output, sheet_name="Data")
    expected = extractor.get_data_frame()
    assert len(written) == len(expected)
    assert set(written.columns) == set(expected.columns)


@pytest.fixture
def excel_builder(tmp_path):
    template = tmp_path / "template.xlsx"
    output = tmp_path / "output.xlsx"

    Workbook().save(template)

    extractor = Mock()
    extractor.get_data_frame.return_value = pd.DataFrame(
        {
            "Institution": ["A", "B", "C"],
            "Academic year": ["2022/23", "2023/24", "2024/25"],
            "Student count": [100, 200, 300],
        }
    )

    builder = ExcelBuilder(
        output_file_path=str(output),
        data_extractor=extractor,
        dataset_specification=DATASET,
        metadata=METADATA,
        template_path=str(template),
    )

    load_workbook(template).save(output)

    return builder, extractor, output


def test_rotate_list():
    assert rotate_list(["A", "B", "C"], 1) == [
        "C", "A", "B"
    ]

    assert rotate_list(["A", "B", "C"], 2) == [
        "B", "C", "A"
    ]

    assert rotate_list([], 1) == []


def test_excel_builder_column_order(excel_builder):
    builder, _extractor, output = excel_builder

    builder.__create_data_page__()

    written = pd.read_excel(output, sheet_name="Data")

    assert written.columns.tolist() == [
        "Student count",
        "Institution",
        "Academic year",
    ]


def test_excel_builder_data_values(excel_builder):
    builder, extractor, output = excel_builder

    builder.__create_data_page__()

    written = pd.read_excel(output, sheet_name="Data")

    expected = extractor.get_data_frame()[
        ["Student count", "Institution", "Academic year"]
    ]

    pd.testing.assert_frame_equal(
        written,
        expected,
        check_dtype=False,
    )


def test_excel_builder_row_and_column_counts(excel_builder):
    builder, _extractor, _output = excel_builder

    builder.__create_data_page__()

    assert builder.rows == 3
    assert builder.cols == 3


def test_excel_builder_range(excel_builder):
    builder, _extractor, _output = excel_builder

    builder.__create_data_page__()

    assert builder.__range__() == "A1:C4"


def test_excel_builder_replaces_existing_data_sheet(excel_builder):
    builder, _extractor, output = excel_builder

    workbook = load_workbook(output)
    worksheet = workbook.create_sheet("Data")
    worksheet["A1"] = "Old data"
    workbook.save(output)
    workbook.close()

    builder.__create_data_page__()

    workbook = load_workbook(output)

    assert workbook.sheetnames.count("Data") == 1
    assert workbook["Data"]["A1"].value == "Student count"
    assert workbook["Data"]["A2"].value == 100

    workbook.close()


def test_excel_builder_preserves_other_sheets(excel_builder):
    builder, _extractor, output = excel_builder

    workbook = load_workbook(output)
    worksheet = workbook.create_sheet("Information")
    worksheet["A1"] = "Important information"
    workbook.save(output)
    workbook.close()

    builder.__create_data_page__()

    workbook = load_workbook(output)

    assert "Information" in workbook.sheetnames
    assert workbook["Information"]["A1"].value == (
        "Important information"
    )

    workbook.close()


def test_excel_builder_empty_dataframe(excel_builder):
    builder, extractor, output = excel_builder

    extractor.get_data_frame.return_value = pd.DataFrame(
        columns=["Institution", "Academic year", "Student count"]
    )

    builder.__create_data_page__()

    written = pd.read_excel(output, sheet_name="Data")

    assert written.empty
    assert builder.rows == 0
    assert builder.cols == 3
    assert builder.__range__() == "A1:C1"


def test_excel_builder_validation_failure(excel_builder):
    builder, extractor, _ = excel_builder

    builder.options.validate = True
    extractor.validate_data.return_value = False

    with pytest.raises(ValueError, match="Validation error"):
        builder.__create_data_page__()

    extractor.validate_data.assert_called_once_with(
        allow_nulls=builder.options.allow_nulls
    )

    extractor.get_data_frame.assert_not_called()


def test_excel_builder_validation_success(excel_builder):
    builder, extractor, _ = excel_builder

    builder.options.validate = True
    extractor.validate_data.return_value = True

    builder.__create_data_page__()

    extractor.validate_data.assert_called_once_with(
        allow_nulls=builder.options.allow_nulls
    )

    extractor.get_data_frame.assert_called_once()


def test_excel_builder_validation_disabled(excel_builder):
    builder, extractor, _ = excel_builder

    builder.options.validate = False

    builder.__create_data_page__()

    extractor.validate_data.assert_not_called()
    extractor.get_data_frame.assert_called_once()


import pytest
from openpyxl import Workbook, load_workbook

from mario.extract.excel import (
    get_header,
    sheet_contains_column_name,
    get_worksheet_containing_field,
    get_info_sheets,
    get_unique_values_for_workbook,
    set_excel_active_sheet,
    prepend_sheet_to_workbook,
)


@pytest.fixture
def workbook_file(tmp_path):
    path = tmp_path / "test_workbook.xlsx"

    wb = Workbook()

    info = wb.active
    info.title = "Information"
    info.append(["Description", "Value"])
    info.append(["Dataset", "Students"])

    data = wb.create_sheet("Data")
    data.append(["Institution", "Academic year", "Student count"])
    data.append(["A", "2022/23", 100])
    data.append(["B", "2023/24", 200])
    data.append(["A", "2022/23", 150])

    notes = wb.create_sheet("Notes")
    notes.append(["Note"])
    notes.append(["Test workbook"])

    wb.save(path)
    wb.close()

    return path


def test_get_header(workbook_file):
    assert get_header(
        str(workbook_file), "Data"
    ) == [
        "Institution",
        "Academic year",
        "Student count",
    ]


def test_sheet_contains_column_name_found(workbook_file):
    assert sheet_contains_column_name(
        str(workbook_file),
        "Data",
        "Institution",
    )


def test_sheet_contains_column_name_not_found(workbook_file):
    assert not sheet_contains_column_name(
        str(workbook_file),
        "Information",
        "Institution",
    )


def test_get_worksheet_containing_field(workbook_file):
    wb = load_workbook(workbook_file)

    assert get_worksheet_containing_field(
        wb, "Institution"
    ) == "Data"

    assert get_worksheet_containing_field(
        wb, "Description"
    ) == "Information"

    wb.close()


def test_get_worksheet_containing_field_not_found(workbook_file):
    wb = load_workbook(workbook_file)

    assert get_worksheet_containing_field(
        wb, "Nonexistent field"
    ) is None

    wb.close()


def test_get_info_sheets(workbook_file):
    wb = load_workbook(workbook_file)

    result = get_info_sheets(wb, "Institution")

    assert result == ["Information", "Notes"]

    wb.close()


def test_get_info_sheets_all_contain_field(tmp_path):
    path = tmp_path / "all_data.xlsx"

    wb = Workbook()
    wb.active.append(["Institution"])
    wb.create_sheet("Second").append(["Institution"])
    wb.save(path)
    wb.close()

    wb = load_workbook(path)

    assert get_info_sheets(wb, "Institution") == []

    wb.close()


def test_get_unique_values_for_workbook(workbook_file):
    result = get_unique_values_for_workbook(
        str(workbook_file),
        "Institution",
    )

    assert set(result) == {"A", "B"}
    assert len(result) == 2


def test_get_unique_values_for_workbook_second_column(
    workbook_file,
):
    result = get_unique_values_for_workbook(
        str(workbook_file),
        "Academic year",
    )

    assert set(result) == {"2022/23", "2023/24"}


def test_get_unique_values_for_workbook_numeric(
    workbook_file,
):
    result = get_unique_values_for_workbook(
        str(workbook_file),
        "Student count",
    )

    assert set(result) == {100, 150, 200}


def test_get_unique_values_for_workbook_missing_field(
    workbook_file,
):
    with pytest.raises(
        ValueError,
        match="No valid worksheet containing field values",
    ):
        get_unique_values_for_workbook(
            str(workbook_file),
            "Nonexistent field",
        )


def test_set_excel_active_sheet(workbook_file):
    wb = load_workbook(workbook_file)

    for ws in wb:
        ws.views.sheetView[0].tabSelected = True

    wb.save(workbook_file)
    wb.close()

    set_excel_active_sheet(str(workbook_file))

    wb = load_workbook(workbook_file)

    assert all(
        not ws.views.sheetView[0].tabSelected
        for ws in wb
    )

    assert wb.sheetnames == [
        "Information",
        "Data",
        "Notes",
    ]

    wb.close()


def test_prepend_sheet_to_workbook(tmp_path):
    source_path = tmp_path / "source.xlsx"
    target_path = tmp_path / "target.xlsx"

    source = Workbook()
    source.active.title = "Information"
    source.active["A1"] = "Dataset information"
    source.active["A2"] = "Student data"
    source.save(source_path)
    source.close()

    target = Workbook()
    target.active.title = "Data"
    target.active["A1"] = "Institution"
    target.active["A2"] = "A"
    target.save(target_path)
    target.close()

    prepend_sheet_to_workbook(
        str(source_path),
        str(target_path),
        "Information",
    )

    result = load_workbook(target_path)

    assert result.sheetnames == [
        "Information",
        "Data",
    ]

    assert result["Information"]["A1"].value == (
        "Dataset information"
    )
    assert result["Information"]["A2"].value == (
        "Student data"
    )

    assert result["Data"]["A1"].value == "Institution"
    assert result["Data"]["A2"].value == "A"

    result.close()


def test_prepend_sheet_missing_source(tmp_path):
    source_path = tmp_path / "source.xlsx"
    target_path = tmp_path / "target.xlsx"

    Workbook().save(source_path)
    Workbook().save(target_path)

    with pytest.raises(KeyError):
        prepend_sheet_to_workbook(
            str(source_path),
            str(target_path),
            "Nonexistent",
        )