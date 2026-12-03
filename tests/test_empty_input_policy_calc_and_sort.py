"""
empty_input_policy on add_calculated_column and sort_data.

tests/test_empty_input_policy_calc_and_sort.py

A stage that is legitimately empty on some runs - the overlap of two VMS
downloads that share no vans (vms_merge_downloads.yaml, 2026-12-03) - used
to stop the recipe at the first of these steps. With
empty_input_policy: pass_through the empty frame goes on, and
add_calculated_column still adds the column(s) it names so the steps after
it find the shape they expect. The default is unchanged: an empty input is
an error.

Run: PYTHONPATH=. python3 tests/test_empty_input_policy_calc_and_sort.py
"""

import sys

import pandas as pd

from excel_recipe_processor.core.base_processor import StepProcessorError
from excel_recipe_processor.processors.sort_data_processor import SortDataProcessor
from excel_recipe_processor.processors.add_calculated_column_processor import AddCalculatedColumnProcessor


def empty_frame() -> pd.DataFrame:
    """No rows, real columns - what a filter that kept nothing hands on."""
    return pd.DataFrame({'Van Seq #': pd.Series(dtype='object'), 'Freight Invoice': pd.Series(dtype='float64')})


def calc_config(**extra) -> dict:
    config = {
        'step_description': 'Tag the rows with their source',
        'processor_type': 'add_calculated_column',
        'new_column': 'Source File',
        'calculation_type': 'expression',
        'calculation': {'pandas_formula': "'primary'"},
    }
    config.update(extra)
    return config


def sort_config(**extra) -> dict:
    config = {
        'step_description': 'Order by van',
        'processor_type': 'sort_data',
        'columns': ['Van Seq #'],
        'sort_type': 'ascending',
    }
    config.update(extra)
    return config


def test_default_still_refuses_empty_input() -> bool:
    print("\nDefault (error): an empty input still stops both processors...")
    passed = True
    for label, processor in (('add_calculated_column', AddCalculatedColumnProcessor(calc_config())),
                             ('sort_data', SortDataProcessor(sort_config()))):
        try:
            processor.execute(empty_frame())
            print(f"  ✗ {label} accepted an empty frame without the policy")
            passed = False
        except StepProcessorError as error:
            print(f"  ✓ {label} refused: {error}")
    return passed


def test_calc_pass_through_adds_the_columns_empty() -> bool:
    print("\nadd_calculated_column pass_through: 0 rows out, new_column and spill_columns present...")
    result = AddCalculatedColumnProcessor(calc_config(empty_input_policy='pass_through')).execute(empty_frame())
    one = len(result) == 0 and list(result.columns) == ['Van Seq #', 'Freight Invoice', 'Source File']
    print(f"  {'✓' if one else '✗'} single column: rows={len(result)} columns={list(result.columns)}")

    spill = AddCalculatedColumnProcessor(calc_config(
        new_column='Proj Due Date', spill_columns=['Diagnostics'], calculation_type='first_match',
        calculation={'pandas_rules': [{'when': "{{col:Van Seq #}} == 'x'", 'then': ["''", "'tag'"]}],
                     'pandas_default': ["''", "'none'"]},
        empty_input_policy='pass_through')).execute(empty_frame())
    two = len(spill) == 0 and list(spill.columns)[-2:] == ['Proj Due Date', 'Diagnostics']
    print(f"  {'✓' if two else '✗'} with a spill column: columns={list(spill.columns)}")

    present = empty_frame()
    present['Source File'] = pd.Series(dtype='object')
    kept = AddCalculatedColumnProcessor(calc_config(empty_input_policy='pass_through')).execute(present)
    three = list(kept.columns).count('Source File') == 1 and len(kept) == 0
    print(f"  {'✓' if three else '✗'} a column already present is not added twice: columns={list(kept.columns)}")
    return one and two and three


def test_sort_pass_through_and_rows_unaffected() -> bool:
    print("\nsort_data pass_through: empty frame unchanged; a frame WITH rows sorts as usual under the policy...")
    result = SortDataProcessor(sort_config(empty_input_policy='pass_through')).execute(empty_frame())
    one = len(result) == 0 and list(result.columns) == ['Van Seq #', 'Freight Invoice']
    print(f"  {'✓' if one else '✗'} empty in, empty out: columns={list(result.columns)}")

    rows = pd.DataFrame({'Van Seq #': ['2633K702', '2601C003'], 'Freight Invoice': [1.0, 2.0]})
    ordered = SortDataProcessor(sort_config(empty_input_policy='pass_through')).execute(rows)
    tagged = AddCalculatedColumnProcessor(calc_config(empty_input_policy='pass_through')).execute(rows)
    two = ordered['Van Seq #'].tolist() == ['2601C003', '2633K702'] and tagged['Source File'].tolist() == ['primary', 'primary']
    print(f"  {'✓' if two else '✗'} with rows: sorted={ordered['Van Seq #'].tolist()} tagged={tagged['Source File'].tolist()}")
    return one and two


def test_no_columns_and_bad_value_are_still_errors() -> bool:
    print("\nA frame with no COLUMNS, and an unknown policy value, are refused under pass_through...")
    passed = True
    for label, build in (('add_calculated_column', lambda **extra: AddCalculatedColumnProcessor(calc_config(**extra))),
                         ('sort_data', lambda **extra: SortDataProcessor(sort_config(**extra)))):
        try:
            build(empty_input_policy='pass_through').execute(pd.DataFrame())
            print(f"  ✗ {label} accepted a frame with no columns")
            passed = False
        except StepProcessorError:
            print(f"  ✓ {label} refused a frame with no columns")
        try:
            build(empty_input_policy='ignore').execute(empty_frame())
            print(f"  ✗ {label} accepted empty_input_policy 'ignore'")
            passed = False
        except StepProcessorError as error:
            ok = 'empty_input_policy' in str(error)
            passed &= ok
            print(f"  {'✓' if ok else '✗'} {label} refused the unknown value: {error}")
    return passed


def main() -> int:
    print("=== empty_input_policy: add_calculated_column and sort_data ===")
    tests = [
        test_default_still_refuses_empty_input,
        test_calc_pass_through_adds_the_columns_empty,
        test_sort_pass_through_and_rows_unaffected,
        test_no_columns_and_bad_value_are_still_errors,
    ]
    passed = 0
    for test in tests:
        if test():
            passed += 1
    print(f"\n=== Results: {passed}/{len(tests)} tests passed ===")
    return 0 if passed == len(tests) else 1


if __name__ == '__main__':
    sys.exit(main())


# End of file #
