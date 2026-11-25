# Workbooks with no shared-strings part (2026-11-25)

ERP 20261125.0. Two files changed, one test added.

## What happened

`erp-cma-download` halted at step 1 on `CMACGM-Invoice-20261125-204351.xlsx`:

    Error reading sheet names from ...: "There is no item named
    'xl/sharedStrings.xml' in the archive"

The recipe had not changed. The download had, but not in its data.

## What changed in the file

The CMA-CGM invoice dashboard writes every string as an inline string
(`t="inlineStr"`), so its shared-strings table has always been empty.
Through 2026-11-09 the export still shipped that empty table as a
162-byte `xl/sharedStrings.xml`. The 2026-11-25 export leaves the part
out of the zip, while `xl/_rels/workbook.xml.rels` and
`[Content_Types].xml` still declare it.

Everything else in the package is the same: same parts, same sheet name
(`Sheet0`), same 12 columns, all text.

| | 2026-11-09 download | 2026-11-25 download |
|---|---|---|
| `xl/sharedStrings.xml` in the zip | yes, empty table | **absent** |
| declared in relationships and content types | yes | yes |
| strings in the sheet | inline | inline |

A declared-but-absent part is a defect in the file. calamine reads it
anyway (tested here). openpyxl does not: it follows the relationship and
raises `KeyError`. Excel was not tested in this session; it is expected to
open the file, since the user works from these downloads directly.

## Why ERP failed even with calamine installed

`FileReader._read_excel_file` reads the DATA with calamine when the wheel
is present. But `ExcelReader.get_sheet_names` opened the file with
`pd.ExcelFile(file_path)` and no engine, which means openpyxl. The import
step lists the sheet names before it reads anything, so the run died in
the listing, before the engine that could read the file was ever used.

## The fix

- `readers/excel_reader.py`: `get_sheet_names` makes the same engine
  choice as the data read (calamine when available, openpyxl otherwise).
- `CALAMINE_AVAILABLE` moved from `core/file_reader.py` to
  `readers/excel_reader.py`, so both reads share one flag. `file_reader`
  imports it, so `from excel_recipe_processor.core.file_reader import
  CALAMINE_AVAILABLE` keeps working.
- On a machine WITHOUT calamine the file still cannot be read. Both
  failure messages now add what is wrong and what to do: install
  `python-calamine`, or open the file in Excel and save it once.

No recipe change. Nothing about how a healthy file is read changes on a
machine without calamine. On a machine with it, sheet names now come from
calamine instead of openpyxl.

## Not done, on purpose

No repair of the file (writing the missing part into a temp copy so
openpyxl can open it). calamine already reads the file as it is, and a
silent repair step would be one more thing touching the user's download.
If a machine without calamine ever needs these files, that is the place
to add it.

## Verification

- `tests/test_missing_shared_strings.py`: hand-built package with the
  same defect. Sheet names list; data reads by position and by name; the
  openpyxl-only failure carries the explanation; the explanation does not
  attach to unrelated errors.
- The real 2026-11-25 download through `cma_download_process.yaml`: exit
  0, no ERROR or WARNING lines, 290 rows, every Amount and date equal to
  the raw text values.
- `test_calamine_reader`, `test_file_reader`, `test_import_file_processor`,
  `test_version_bumped`: pass.

# End of file #
