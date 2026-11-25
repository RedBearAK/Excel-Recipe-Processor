"""
Tests for reading a workbook that has no shared-strings part.

tests/test_missing_shared_strings.py

Some exporters write every string inline and leave xl/sharedStrings.xml
out of the zip while still declaring it in the workbook relationships and
content types. The CMA-CGM invoice dashboard began doing this between
2026-11-09 and 2026-11-25 (earlier downloads carried an empty part).
calamine reads such a file; openpyxl refuses with a KeyError.

Until 2026-11-25 the sheet-name listing always went through openpyxl, so
the import halted there even on machines whose data read used calamine.
These tests build that package shape by hand and prove:

- with calamine present, sheet names list and the data reads, by sheet
  position and by sheet name, with the inline values intact;
- on the openpyxl-only path the failure says what is wrong with the file
  and what to do about it, instead of only naming a missing zip member.

Runnable with pytest, but written to run standalone and report a score.
"""

import zipfile
import tempfile

from pathlib import Path

import excel_recipe_processor.readers.excel_reader as excel_reader_module

from excel_recipe_processor.core.file_reader import FileReader, FileReaderError, CALAMINE_AVAILABLE
from excel_recipe_processor.readers.excel_reader import (
    ExcelReader, ExcelReaderError, missing_shared_strings_hint
)


CONTENT_TYPES_XML = (
    '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
    '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
    '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
    '<Default Extension="xml" ContentType="application/xml"/>'
    '<Override PartName="/xl/sharedStrings.xml" '
    'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sharedStrings+xml"/>'
    '<Override PartName="/xl/workbook.xml" '
    'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
    '<Override PartName="/xl/worksheets/sheet1.xml" '
    'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
    '</Types>'
)

ROOT_RELS_XML = (
    '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
    '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
    '<Relationship Id="rId1" '
    'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" '
    'Target="xl/workbook.xml"/>'
    '</Relationships>'
)

WORKBOOK_XML = (
    '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
    '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
    'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
    '<sheets><sheet name="Sheet0" sheetId="1" r:id="rId3"/></sheets>'
    '</workbook>'
)

# The relationship to sharedStrings.xml is declared; the part is never written.
WORKBOOK_RELS_XML = (
    '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
    '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
    '<Relationship Id="rId1" '
    'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/sharedStrings" '
    'Target="sharedStrings.xml"/>'
    '<Relationship Id="rId3" '
    'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" '
    'Target="worksheets/sheet1.xml"/>'
    '</Relationships>'
)

SAMPLE_ROWS = [
    ['Invoice Ref.', 'Shipment ref.', 'Amount'],
    ['NAEC0900002', 'NAM8812214', '8882'],
    ['NAEC0900001', '27977', '-8556'],
    ['NAEC0900003', 'NAM8705017A', '120.5'],
]


def inline_cell(reference, text):
    """One inline-string cell, the only string form the exporter writes."""
    return f'<c r="{reference}" t="inlineStr"><is><t>{text}</t></is></c>'


def make_workbook_without_shared_strings(path):
    """Hand-built xlsx: inline strings only, shared-strings part declared but absent."""
    row_xml = []
    for row_number, values in enumerate(SAMPLE_ROWS, 1):
        cells = ''.join(
            inline_cell(f'{"ABC"[column_index]}{row_number}', value)
            for column_index, value in enumerate(values)
        )
        row_xml.append(f'<row r="{row_number}">{cells}</row>')
    sheet_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        f'<sheetData>{"".join(row_xml)}</sheetData>'
        '</worksheet>'
    )
    with zipfile.ZipFile(path, 'w', zipfile.ZIP_DEFLATED) as package:
        package.writestr('[Content_Types].xml', CONTENT_TYPES_XML)
        package.writestr('_rels/.rels', ROOT_RELS_XML)
        package.writestr('xl/workbook.xml', WORKBOOK_XML)
        package.writestr('xl/_rels/workbook.xml.rels', WORKBOOK_RELS_XML)
        package.writestr('xl/worksheets/sheet1.xml', sheet_xml)


def frame_matches_sample(frame) -> bool:
    """The three data rows came through with their inline text intact."""
    if list(frame.columns) != SAMPLE_ROWS[0]:
        print(f"  ✗ columns were {list(frame.columns)}")
        return False
    # The two reference columns compare as text. Amount compares as a number:
    # pandas infers an all-numeric text column to numbers on any Excel read,
    # so '8882' arrives as 8882.0 whichever engine supplied the cell.
    expected = [[row[0], row[1], float(row[2])] for row in SAMPLE_ROWS[1:]]
    actual = [[str(row[0]), str(row[1]), float(row[2])] for row in frame.values.tolist()]
    if actual != expected:
        print(f"  ✗ rows were {actual}")
        return False
    return True


def test_package_really_lacks_the_part():
    """Guard on the fixture itself: the defect under test is actually present."""
    print("\nTesting the fixture declares but lacks xl/sharedStrings.xml...")
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / 'no_shared_strings.xlsx'
        make_workbook_without_shared_strings(path)
        with zipfile.ZipFile(path) as package:
            names = package.namelist()
            declared = 'sharedStrings.xml' in package.read('xl/_rels/workbook.xml.rels').decode()
    if 'xl/sharedStrings.xml' in names or not declared:
        print(f"  ✗ fixture is wrong: part present={'xl/sharedStrings.xml' in names}, declared={declared}")
        return False
    print("  ✓ part declared in the relationships and absent from the zip")
    return True


def test_sheet_names_list_with_calamine():
    """The listing that used to halt the import now succeeds."""
    print("\nTesting sheet names list on a workbook with no shared-strings part...")
    if not CALAMINE_AVAILABLE:
        print("  ✓ skipped: python-calamine absent (the openpyxl-only test covers this machine)")
        return True
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / 'no_shared_strings.xlsx'
        make_workbook_without_shared_strings(path)
        names = FileReader.get_excel_sheets(str(path))
    if names != ['Sheet0']:
        print(f"  ✗ sheet names were {names}")
        return False
    print("  ✓ sheet names: ['Sheet0']")
    return True


def test_data_reads_by_position_and_by_name():
    """Both ways a recipe addresses a sheet reach the inline values."""
    print("\nTesting the data reads by sheet position and by sheet name...")
    if not CALAMINE_AVAILABLE:
        print("  ✓ skipped: python-calamine absent (the openpyxl-only test covers this machine)")
        return True
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / 'no_shared_strings.xlsx'
        make_workbook_without_shared_strings(path)
        by_position = FileReader.read_file(str(path), sheet=1, read_as_text=True)
        by_name = FileReader.read_file(str(path), sheet='Sheet0', read_as_text=True)
    if not frame_matches_sample(by_position) or not frame_matches_sample(by_name):
        return False
    print(f"  ✓ {len(by_position)} rows by position, {len(by_name)} rows by name, values intact")
    return True


def test_openpyxl_only_failure_explains_itself():
    """Without calamine the read still fails, but says why and what to do."""
    print("\nTesting the openpyxl-only failure names the cause and the remedy...")
    original = excel_reader_module.CALAMINE_AVAILABLE
    excel_reader_module.CALAMINE_AVAILABLE = False
    try:
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'no_shared_strings.xlsx'
            make_workbook_without_shared_strings(path)
            try:
                ExcelReader().get_sheet_names(str(path))
            except ExcelReaderError as error:
                message = str(error)
            else:
                print("  ✗ openpyxl read the file; the fixture no longer reproduces the defect")
                return False
    finally:
        excel_reader_module.CALAMINE_AVAILABLE = original
    wanted = ['shared-strings part it does not contain', 'python-calamine', 'save it once']
    missing = [phrase for phrase in wanted if phrase not in message]
    if missing:
        print(f"  ✗ message lacks {missing}: {message}")
        return False
    print("  ✓ message names the absent part, python-calamine and the re-save remedy")
    return True


def test_hint_is_silent_for_other_errors():
    """The extra sentence must not attach itself to unrelated failures."""
    print("\nTesting the hint stays out of unrelated errors...")
    unrelated = [
        KeyError("There is no item named 'xl/styles.xml' in the archive"),
        ValueError("Worksheet named 'Nope' not found"),
        FileReaderError("Permission denied"),
    ]
    for error in unrelated:
        if missing_shared_strings_hint(error) != '':
            print(f"  ✗ hint attached to: {error}")
            return False
    if not missing_shared_strings_hint(KeyError("There is no item named 'xl/sharedStrings.xml' in the archive")):
        print("  ✗ hint missing for the shared-strings error itself")
        return False
    print("  ✓ hint only for the absent shared-strings part")
    return True


def main():
    """Run every test and report a final score."""
    print("=== missing shared-strings part tests ===")

    if not CALAMINE_AVAILABLE:
        print("(python-calamine absent: the two read tests will skip)")

    tests = [
        test_package_really_lacks_the_part,
        test_sheet_names_list_with_calamine,
        test_data_reads_by_position_and_by_name,
        test_openpyxl_only_failure_explains_itself,
        test_hint_is_silent_for_other_errors,
    ]

    passed = 0

    for test_func in tests:
        try:
            if test_func():
                passed += 1
        except Exception as error:
            print(f"  ✗ {test_func.__name__} crashed: {error}")

    print(f"\n=== Results: {passed}/{len(tests)} tests passed ===")

    if passed == len(tests):
        print("✅ All missing shared-strings tests passed!")
        return 1

    print("❌ Some missing shared-strings tests failed!")
    return 0


if __name__ == '__main__':
    exit(0 if main() else 1)


# End of file #
