import os

import pandas as pd
from openpyxl import Workbook, load_workbook

from mario.dataset_specification import dataset_specification_from_json
from mario.extract.data_extractor import Configuration, DataExtractor
from mario.extract.excel import ExcelBuilder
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
