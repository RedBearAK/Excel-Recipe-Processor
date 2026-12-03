"""
must_have_rows on a stage declaration, and the log line where rows become none.

tests/test_stage_must_have_rows.py

Transforms pass an empty table along (2026-12-03), so the two places a
recipe learns about emptiness are drilled here:

    settings.stages: must_have_rows: true   a stage that is never
        legitimately empty is refused when a step produces it with no
        rows, naming the stage and the step - the source, not the next
        reader. Undeclared and must_have_rows: false stages take an empty
        table. The value must be a real true/false.
    the origin line   a step given rows that returns none says so, once,
        at INFO (a filter keeping nothing is the designed result of every
        usually-empty report, so it is not a warning); empty in, empty out
        says nothing.

Run: PYTHONPATH=. python3 tests/test_stage_must_have_rows.py
"""

import sys
import logging

import pandas as pd

from excel_recipe_processor.core.stage_manager import StageManager, StageError
from excel_recipe_processor.processors.filter_data_processor import FilterDataProcessor


ROWS = pd.DataFrame({'Van': ['A', 'B'], 'Net': [1.0, 2.0]})


def declare(stages: list):
    StageManager.cleanup_stages()
    StageManager.initialize_stages(max_stages=20)
    StageManager.declare_recipe_stages({'settings': {'stages': stages}})


def stage(name: str, **extra) -> dict:
    entry = {'stage_name': name, 'description': 'drill', 'protected': False}
    entry.update(extra)
    return entry


def filter_step(value: str, save_to: str) -> FilterDataProcessor:
    return FilterDataProcessor({
        'step_description': 'Keep one van', 'processor_type': 'filter_data',
        'source_stage': 'stg_main', 'save_to_stage': save_to,
        'filters': [{'column': 'Van', 'condition': 'equals', 'value': value}],
    })


class Captured(logging.Handler):
    def __init__(self):
        super().__init__()
        self.messages = []

    def emit(self, record):
        self.messages.append((record.levelname, record.getMessage()))


def test_declared_stage_refuses_zero_rows_naming_stage_and_step() -> bool:
    print("\nA must_have_rows stage produced with no rows halts, naming the stage and the step...")
    declare([stage('stg_main'), stage('stg_kept', must_have_rows=True)])
    StageManager.save_stage('stg_main', ROWS.copy(), description='drill')
    try:
        filter_step('ZZZ', 'stg_kept').execute_stage_to_stage()
        print("  ✗ an empty table was saved to a must_have_rows stage")
        return False
    except Exception as error:
        text = str(error)
        ok = 'stg_kept' in text and 'must_have_rows' in text and 'Keep one van' in text and '0 rows' in text
        print(f"  {'✓' if ok else '✗'} {type(error).__name__}: {text[:170]}")
        return ok


def test_rows_pass_and_other_stages_take_empty() -> bool:
    print("\nRows pass a must_have_rows stage; an ordinary or must_have_rows: false stage takes an empty table...")
    declare([stage('stg_main'), stage('stg_kept', must_have_rows=True),
             stage('stg_optional'), stage('stg_explicit_false', must_have_rows=False)])
    StageManager.save_stage('stg_main', ROWS.copy(), description='drill')
    kept = filter_step('A', 'stg_kept').execute_stage_to_stage()
    optional = filter_step('ZZZ', 'stg_optional').execute_stage_to_stage()
    explicit = filter_step('ZZZ', 'stg_explicit_false').execute_stage_to_stage()
    ok = len(kept) == 1 and len(optional) == 0 and len(explicit) == 0 and list(optional.columns) == ['Van', 'Net']
    print(f"  {'✓' if ok else '✗'} kept={len(kept)} optional={len(optional)} explicit_false={len(explicit)} columns={list(optional.columns)}")
    return ok


def test_value_must_be_a_real_boolean() -> bool:
    print("\nmust_have_rows: \"false\" (text) would read as true; it is refused at declaration...")
    passed = True
    for bad in ('false', 'yes', 1):
        try:
            declare([stage('stg_main', must_have_rows=bad)])
            print(f"  ✗ accepted must_have_rows={bad!r}")
            passed = False
        except StageError as error:
            ok = 'must_have_rows' in str(error) and 'stg_main' in str(error)
            passed &= ok
            print(f"  {'✓' if ok else '✗'} {bad!r}: {error}")
    return passed


def test_origin_line_where_rows_become_none_and_only_there() -> bool:
    print("\nThe step that turns rows into none says so once, at INFO; empty in, empty out is quiet...")
    declare([stage('stg_main'), stage('stg_first'), stage('stg_second')])
    StageManager.save_stage('stg_main', ROWS.copy(), description='drill')
    handler = Captured()
    logging.getLogger().addHandler(handler)
    previous = logging.getLogger().level
    logging.getLogger().setLevel(logging.INFO)
    try:
        filter_step('ZZZ', 'stg_first').execute_stage_to_stage()
        origin = [m for level, m in handler.messages if level == 'INFO' and '0 out' in m]
        origin_warnings = [m for level, m in handler.messages if level == 'WARNING']
        handler.messages.clear()
        FilterDataProcessor({
            'step_description': 'Filter the empty stage again', 'processor_type': 'filter_data',
            'source_stage': 'stg_first', 'save_to_stage': 'stg_second',
            'filters': [{'column': 'Van', 'condition': 'equals', 'value': 'A'}],
        }).execute_stage_to_stage()
        downstream = [m for level, m in handler.messages if '0 out' in m or level == 'WARNING']
    finally:
        logging.getLogger().removeHandler(handler)
        logging.getLogger().setLevel(previous)
    ok = (len(origin) == 1 and 'Keep one van' in origin[0] and '2 row(s) in' in origin[0]
          and origin_warnings == [] and downstream == [])
    print(f"  {'✓' if ok else '✗'} origin={origin} warnings at origin={origin_warnings} downstream={downstream}")
    return ok


def main() -> int:
    print("=== stage must_have_rows and the origin warning ===")
    tests = [
        test_declared_stage_refuses_zero_rows_naming_stage_and_step,
        test_rows_pass_and_other_stages_take_empty,
        test_value_must_be_a_real_boolean,
        test_origin_line_where_rows_become_none_and_only_there,
    ]
    passed = 0
    for test in tests:
        if test():
            passed += 1
    declare([])
    print(f"\n=== Results: {passed}/{len(tests)} tests passed ===")
    return 0 if passed == len(tests) else 1


if __name__ == '__main__':
    sys.exit(main())


# End of file #
