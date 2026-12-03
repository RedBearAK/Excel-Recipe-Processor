# `flush_workbooks`

**Family:** `file_ops`

Write session-held workbooks now: the named ones (target_files) or all

## Notes

- **when to use**: a file is finished and will not be touched again; an external tool or risky operation needs it on disk mid-run
- **named form**: target_files writes and closes only those; a named file not open in the session is an error
- **after effects**: flushed workbooks leave the session; a later file operation on one reloads it from disk

## Keys

Generated from the declared schema; keys not listed are refused at recipe load.

- `step_description`: str - Human-readable step name; apostrophe-free by house style
- `processor_type`: str; REQUIRED - Registered processor name
- `on_error`: str; one of halt, continue, log_and_continue, skip_remaining - Per-step override of settings.on_error; same vocabulary (ErrorAction)
- `target_files`: list of str - Workbooks to write and close now; the rest of the session is untouched. Absent: flush every dirty workbook.

## Examples

Every step below validates against the schema (tests/test_examples_validate_against_schemas.py).

### basic

Checkpoint the output file mid-run

```yaml
# File operations (named ranges, formula seeding, formatting) share one
# live in-memory workbook per file and normally save ONCE, after the
# last step succeeds. If an external tool needs the file on disk
# mid-run, or you want a checkpoint before a risky operation, flush
# explicitly. After a flush the session is empty; a later file
# operation reloads from disk, which is correct because the disk copy
# is now the truth.

settings:
  description: "Checkpoint pending workbook writes before a risky step"

recipe:
  - # OPT - Human-readable step description
    # Default value: "Unnamed flush_workbooks step"
    step_description: "Write all pending workbook changes to disk"
    # REQ - Must be "flush_workbooks" for this processor type
    processor_type: "flush_workbooks"
```

### named

A file is finished: write and close just that one

```yaml
# The unnamed form above flushes whatever happens to be open, which a
# file operation added earlier in the recipe silently changes. When a
# file is DONE - a reference workbook written near the start that the
# run will not touch again - name it. Only the named workbooks are
# written and closed; everything else stays in the session for the
# single save at run end. Naming a file that is not open is an error:
# the step is in the wrong place.

settings:
  description: "Emit a reference workbook early and be done with it"
  stages:
    - stage_name: "stg_glossary"
      description: "Reference rows"
      protected: false

recipe:
  - step_description: "Export the glossary"
    processor_type: "export_file"
    source_stage: "stg_glossary"
    output_file: "output/glossary.xlsx"
    sheet_name: "Glossary"
    create_backup: false

  - step_description: "Format it"
    processor_type: "format_excel"
    target_file: "output/glossary.xlsx"
    formatting:
      - sheet_names: ["Glossary"]
        header_bold: true

  - step_description: "The glossary is finished: write it now, not at run end"
    processor_type: "flush_workbooks"
    # OPT - Workbooks to write and close; the rest of the session is untouched
    target_files: ["output/glossary.xlsx"]
```

