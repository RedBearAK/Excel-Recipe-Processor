# `infer_column_types`

**Family:** `transform`

Type text columns from content: dates, decimals; integers only by name

## Notes

- **reporting**: every decision logged with its reason

## Keys

Generated from the declared schema; keys not listed are refused at recipe load.

- `step_description`: str - Human-readable step name; apostrophe-free by house style
- `processor_type`: str; REQUIRED - Registered processor name
- `on_error`: str; one of halt, continue, log_and_continue, skip_remaining - Per-step override of settings.on_error; same vocabulary (ErrorAction)
- `source_stage`: stage_in; REQUIRED - Stage to read
- `save_to_stage`: stage_out; REQUIRED - Stage to write
- `confirm_stage_replacement`: bool; default false - Required true to overwrite an existing stage
- `integer_columns`: list of str - Columns allowed to become integers when every value parses (identifiers are NOT listed)
- `text_columns`: list of str - Columns never coerced, whatever their content
- `date_formats`: list of str - strptime formats tried in order; the first that parses every value wins. Default covers ISO and US m/d/y with optional times
- `decimals`: bool; default true - Turn all-numeric columns with a decimal point into floats
- `dates`: bool; default true - Turn columns that parse in one date format into datetimes
- `strict`: bool; default false - A named integer column that would not parse is an error, not a warning

## Examples

Every step below validates against the schema (tests/test_examples_validate_against_schemas.py).

### basic

Type a system export whose columns arrived as text

```yaml
# A Parquet or csv from an export has every column as text. This gives
# each column the type its CONTENT proves, so Excel sorts, filters and
# sums it correctly on open - and leaves alone anything it cannot prove.
#
# Conservative by content, generous by name:
#   dates     every value parses in one of date_formats -> datetime
#   decimals  every value numeric and at least one has a point -> float
#   integers  ONLY columns named in integer_columns -> Int64, because an
#             integer-looking column is where identifiers live: package
#             numbers, lot numbers with leading zeros, sequence numbers
#   text      text_columns are never touched, whatever they hold
# All or nothing per column: one value that does not parse keeps the
# whole column text. No value is ever turned into NaN here. Every
# decision is logged with its reason.

settings:
  description: "Type an export before writing it as xlsx"
  stages:
    - stage_name: "stg_text"
      description: "The export, every column text"
      protected: false
    - stage_name: "stg_typed"
      description: "The same rows, typed where proven"
      protected: false

recipe:
  - step_description: "Read the export"
    processor_type: "import_file"
    input_file: "exports/packages.parquet"
    parquet_types: "text"
    save_to_stage: "stg_text"

  - # OPT - Human-readable step description
    step_description: "Give each column the type its content proves"
    # REQ - Must be "infer_column_types" for this processor type
    processor_type: "infer_column_types"
    # REQ - The stage to read, every column text
    source_stage: "stg_text"
    # OPT - counts that may become integers; identifiers are NOT listed
    integer_columns: ["Packages", "Units/Package", "Unit Count"]
    # OPT - never coerced, whatever they look like
    text_columns: ["Lot Number", "Package Number"]
    # OPT - strptime formats tried in order (default: ISO and US m/d/y, with and without times)
    date_formats: ["%m/%d/%y", "%m/%d/%y %H:%M", "%Y-%m-%d"]
    # OPT - a named integer column that would not parse is an error rather than a warning
    strict: false
    # REQ - Where the typed rows go
    save_to_stage: "stg_typed"

  - step_description: "Write it"
    processor_type: "export_file"
    source_stage: "stg_typed"
    output_file: "exports/packages.xlsx"
    sheet_name: "Data"
```

