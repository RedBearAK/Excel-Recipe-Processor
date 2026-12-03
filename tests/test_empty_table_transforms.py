"""
Every transform accepts a table with no rows and returns no rows.

tests/test_empty_table_transforms.py

EMPTY IS A VALUE, NOT A FAILURE (2026-12-03). Each processor is run twice
with one configuration: on three real rows, and on the same frame with its
rows removed. The zero-row result must have no rows and - where the
columns do not depend on the data - exactly the columns of the real run.
pivot_table and rows_to_columns name their new columns from the data, so
their zero-row result is the index / id columns only; that is asserted
separately. A frame with no COLUMNS is still refused by every one of them.

Run: PYTHONPATH=. python3 tests/test_empty_table_transforms.py
"""

import sys
import logging
import importlib

import pandas as pd

from excel_recipe_processor.core.stage_manager import StageManager
from excel_recipe_processor.core.base_processor import StepProcessorError


logging.disable(logging.CRITICAL)


def real_rows() -> pd.DataFrame:
    return pd.DataFrame({
        'Van': ['A', 'A', 'B'], 'Product': ['p1', 'p2', 'p1'], 'Branch': ['x', 'y', 'x'],
        'Net': [10.0, 20.0, 30.0], 'Note': ['a,b', None, 'c,d'],
        'When': pd.to_datetime(['2026-01-01', '2026-01-02', None]),
    })


LOOKUP = pd.DataFrame({'Product': ['p1', 'p2'], 'Group': ['G1', 'G2']})

# processor -> configuration; the columns of a real run are data-independent for all of these
SAME_COLUMNS = {
    'rename_columns':        {'rename_type': 'mapping', 'mapping': {'Net': 'Net Weight'}},
    'fill_data':             {'columns': ['Note'], 'fill_method': 'constant', 'fill_value': '-'},
    'split_column':          {'source_column': 'Note', 'delimiter': ',', 'split_type': 'delimiter', 'new_column_names': ['n1', 'n2']},
    'slice_data':            {'slice_type': 'row_range', 'start_row': 1, 'end_row': 2},
    'copy_stage':            {},
    'group_data':            {'source_column': 'Product', 'groups': {'One': ['p1'], 'Two': ['p2']}},
    'merge_data':            {'merge_source': {'type': 'stage', 'stage_name': 'stg_lookup'}, 'left_key': 'Product', 'right_key': 'Product'},
    'add_subtotals':         {'group_by': ['Van'], 'subtotal_columns': ['Net'], 'subtotal_functions': ['sum']},
    'columns_to_rows':       {'id_columns': ['Van', 'Product']},
    'lookup_data':           {'lookup_stage': 'stg_lookup', 'match_col_in_lookup_data': 'Product', 'match_col_in_main_data': 'Product', 'lookup_columns': ['Group']},
    'aggregate_data':        {'group_by': ['Van'], 'aggregations': [{'column': 'Net', 'function': 'sum', 'output_name': 'Total'}]},
    'clean_data':            {'rules': [{'columns': ['Note'], 'action': 'strip_whitespace'}]},
    'deduplicate_data':      {'key_columns': ['Van']},
    'select_columns':        {'columns_to_keep': ['Van', 'Net']},
    'filter_data':           {'filters': [{'column': 'Van', 'condition': 'equals', 'value': 'A'}]},
    'add_calculated_column': {'new_column': 'Twice', 'calculation_type': 'expression', 'calculation': {'pandas_formula': '{{col:Net}} * 2'}},
    'sort_data':             {'columns': ['Van'], 'sort_type': 'ascending'},
    'infer_column_types':    {},
}


def build(kind: str, config: dict):
    module = importlib.import_module(f'excel_recipe_processor.processors.{kind}_processor')
    candidates = [value for name, value in vars(module).items()
                  if name.endswith('Processor') and getattr(value, '__module__', '') == module.__name__]
    full = {'step_description': f'empty-table drill: {kind}', 'processor_type': kind,
            'source_stage': 'stg_in', 'save_to_stage': 'stg_out'}
    full.update(config)
    return candidates[0](full)


def run(kind: str, config: dict, data: pd.DataFrame) -> pd.DataFrame:
    StageManager.cleanup_stages()
    StageManager.initialize_stages(max_stages=50)
    StageManager.save_stage('stg_lookup', LOOKUP.copy(), description='drill lookup')
    StageManager.save_stage('stg_in', data.copy(), description='drill input')
    return build(kind, dict(config)).execute(data)


def test_zero_rows_in_zero_rows_out_same_columns() -> bool:
    print("\nZero rows in, zero rows out, the columns of a real run...")
    passed = True
    for kind, config in SAME_COLUMNS.items():
        expected = list(run(kind, config, real_rows()).columns)
        try:
            result = run(kind, config, real_rows().iloc[0:0])
        except Exception as error:
            print(f"  ✗ {kind}: raised {type(error).__name__}: {error}")
            passed = False
            continue
        ok = len(result) == 0 and list(result.columns) == expected
        passed &= ok
        print(f"  {'✓' if ok else '✗'} {kind}: {len(result)} row(s), columns {'match' if list(result.columns) == expected else list(result.columns)}")
    return passed


def test_data_named_columns_come_back_index_only() -> bool:
    print("\npivot_table and rows_to_columns: new columns are named from the data, so none are made...")
    cases = {
        'pivot_table':           ({'index': ['Van'], 'columns': ['Branch'], 'values': ['Net'], 'aggfunc': 'sum', 'dropna': True}, ['Van']),
        'pivot_table + margins': ({'index': ['Van', 'Product'], 'columns': ['Branch'], 'values': ['Net'], 'aggfunc': 'sum', 'margins': True, 'dropna': True}, ['Van', 'Product']),
        'rows_to_columns':       ({'labels_from': 'Branch', 'values_from': 'Net', 'id_columns': ['Van', 'Product', 'Note', 'When']},
                                  ['Van', 'Product', 'Note', 'When']),
    }
    passed = True
    for label, (config, expected) in cases.items():
        kind = label.split(' ')[0]
        real = run(kind, config, real_rows())
        try:
            result = run(kind, config, real_rows().iloc[0:0])
        except Exception as error:
            print(f"  ✗ {label}: raised {type(error).__name__}: {error}")
            passed = False
            continue
        ok = len(result) == 0 and list(result.columns) == expected and len(real.columns) > len(expected)
        passed &= ok
        print(f"  {'✓' if ok else '✗'} {label}: columns {list(result.columns)} (a real run has {len(real.columns)})")
    return passed


def test_empty_summary_and_new_column_are_typed() -> bool:
    print("\nThe empty aggregate keeps real types; a group column is not text because the run had no rows...")
    config = {'group_by': ['Van'], 'aggregations': [
        {'column': 'Net', 'function': 'sum', 'output_name': 'Total'},
        {'column': 'Product', 'function': 'nunique', 'output_name': 'Products'},
        {'column': 'Net', 'function': 'mean', 'output_name': 'Average'}]}
    result = run('aggregate_data', config, real_rows().iloc[0:0])
    types = {name: str(result[name].dtype) for name in result.columns}
    ok = (types['Total'] == 'float64' and types['Products'] == 'int64' and types['Average'] == 'float64'
          and types['Van'] == str(real_rows()['Van'].dtype))
    print(f"  {'✓' if ok else '✗'} {types}")
    return ok


def test_no_columns_is_still_refused() -> bool:
    print("\nA frame with no COLUMNS is not an empty table; it is refused...")
    passed = True
    for kind in ('rename_columns', 'sort_data', 'filter_data', 'add_calculated_column', 'lookup_data', 'pivot_table'):
        config = dict(SAME_COLUMNS.get(kind) or {'index': ['Van'], 'columns': ['Branch'], 'values': ['Net']})
        try:
            run(kind, config, pd.DataFrame())
            print(f"  ✗ {kind} accepted a frame with no columns")
            passed = False
        except StepProcessorError as error:
            named = 'no columns' in str(error)
            passed &= named
            print(f"  {'✓' if named else '✗'} {kind}: {str(error)[:90]}")
    return passed


def test_slice_beyond_real_rows_is_still_an_error() -> bool:
    print("\nslice_data: a start row beyond data that HAS rows is a wrong recipe, not an empty input...")
    try:
        run('slice_data', {'slice_type': 'row_range', 'start_row': 9, 'end_row': 12}, real_rows())
        print("  ✗ accepted start_row 9 on three rows")
        return False
    except StepProcessorError as error:
        print(f"  ✓ refused: {error}")
        return True


def main() -> int:
    print("=== transforms on a table with no rows ===")
    tests = [
        test_zero_rows_in_zero_rows_out_same_columns,
        test_data_named_columns_come_back_index_only,
        test_empty_summary_and_new_column_are_typed,
        test_no_columns_is_still_refused,
        test_slice_beyond_real_rows_is_still_an_error,
    ]
    passed = 0
    for test in tests:
        if test():
            passed += 1
    StageManager.cleanup_stages()
    print(f"\n=== Results: {passed}/{len(tests)} tests passed ===")
    return 0 if passed == len(tests) else 1


if __name__ == '__main__':
    sys.exit(main())


# End of file #
