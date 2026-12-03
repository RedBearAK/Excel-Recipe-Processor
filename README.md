# Excel Recipe Processor

🚀 **Automated Excel data processing with YAML/JSON recipes**

Transform your Excel automation workflows into reusable, version-controlled recipes. No more manual clicking through Excel - define your data processing steps once and run them repeatedly with consistent results.

[![Python 3.8+](https://img.shields.io/badge/python-3.8+-blue.svg)](https://www.python.org/downloads/)
[![License: GPL v3](https://img.shields.io/badge/License-GPLv3-blue.svg)](https://www.gnu.org/licenses/gpl-3.0)

## 🎯 **What It Does**

Excel Recipe Processor automates complex Excel data transformations using simple YAML configuration files. Perfect for:

- **Business Report Automation** - Transform raw data exports into polished reports
- **Data Pipeline Integration** - Reliable, repeatable Excel processing in data workflows  
- **ETL Operations** - Extract, transform, and load Excel data with consistency
- **Report Standardization** - Ensure consistent data processing across teams

## ⚡ **Quick Start**

### Installation

```bash
pip install excel-recipe-processor
```

### Your First Recipe

Data flows between steps through named **stages**. A recipe imports into a
stage, transforms stage to stage, and exports a stage. Create `my_recipe.yaml`:

```yaml
settings:
  description: "Electronics report"
  stages:
    - stage_name: "stg_raw"
      description: "Everything in the download"
      protected: false
    - stage_name: "stg_electronics"
      description: "Electronics rows only"
      protected: false
    - stage_name: "stg_valued"
      description: "With a total value per row"
      protected: false
    - stage_name: "stg_sorted"
      description: "Highest value first"
      protected: false

recipe:
  - step_description: "Import the download"
    processor_type: "import_file"
    input_file: "raw_data.xlsx"
    save_to_stage: "stg_raw"

  - step_description: "Keep electronics"
    processor_type: "filter_data"
    source_stage: "stg_raw"
    filters:
      - column: "Category"
        condition: "equals"
        value: "Electronics"
    save_to_stage: "stg_electronics"

  - step_description: "Total value per row"
    processor_type: "add_calculated_column"
    source_stage: "stg_electronics"
    new_column: "Total_Value"
    calculation:
      pandas_formula: "{{col:Quantity}} * {{col:Price}}"
    save_to_stage: "stg_valued"

  - step_description: "Highest value first"
    processor_type: "sort_data"
    source_stage: "stg_valued"
    columns: ["Total_Value"]
    sort_type: "descending"
    save_to_stage: "stg_sorted"

  - step_description: "Write the report"
    processor_type: "export_file"
    source_stage: "stg_sorted"
    # Stamped, so every run is a new file: Excel keeps showing a workbook
    # it already has open, and a same-named rewrite looks like nothing
    # changed. {{timestamp}} here; {{hour}}{{minute}}{{second}} is enough when the
    # name already carries a date.
    output_file: "electronics_report_{{timestamp}}.xlsx"
```

Check it, then run it:

```bash
python -m excel_recipe_processor my_recipe.yaml --validate
python -m excel_recipe_processor my_recipe.yaml
```

Or from Python:

```python
from excel_recipe_processor.core.recipe_pipeline import RecipePipeline

report = RecipePipeline().run_complete_recipe("my_recipe.yaml")
```

## 🔧 **What It Can Do**

48 processors in five families. The one-line version is here; the prose
description of each, with the run-level features (stages, validation,
auto-free, variables, the workbook session, audits), is in
[`docs/CAPABILITIES.md`](docs/CAPABILITIES.md).

File formats: `.xlsx` / `.xls` / `.xlsm` / `.xlsb` in, `.xlsx` out; `.csv`,
`.tsv`; and `.parquet` both ways (2026-09-13), which keeps column types
across the file boundary where csv cannot. `import_file` and
`export_file` take `parquet_types: preserve` (the default) or `text` to
discard the types on purpose - read every column as characters, or write
an all-string file the way a raw capture layer keeps it.

Large exports (2026-09-14): a single-sheet `export_file` now rides the
workbook session's export bridge like a multi-sheet one, so the workbook
is built in memory and written once at run end instead of serialized
and read straight back (263 s + 233 s on 728,631 rows). `fit_columns:
true` on the export sets column widths from the data as it is written,
every row measured, vectorized, with the same rule and bounds as
`format_excel`'s `auto_fit_columns` - which walks every cell in Python
and took 290 s on the same sheet. Use one or the other, not both.

A `--set` or `--var` value written as a YAML/JSON list or mapping is
passed to the recipe as that structure (2026-09-14), so a launcher can
hand a recipe a list variable: `--set var_integer_columns '["Packages"]'`
reaches `{{list_str:var_integer_columns}}` as a list. Anything not starting
with `[` or `{` is the string it always was.

**csv and tsv columns arrive as text** (breaking change, 2026-09-14).
The reader used to turn any all-numeric column into numbers on import,
which changed data silently at the boundary: `01234` became `1234`, an
all-digit identifier column became `int64`. Now a column is the text
the file held, missing values missing; deciding what it means is a
step. `infer_column_types` types columns from their content and says
why; `infer_numeric: true` on the import restores the old on-import
conversion for a recipe that wants it. `read_as_text: true` extends
"text as read" to xlsx cells and means `parquet_types: text` for
Parquet. A csv import with neither key logs one line saying so.

A generic recipe on top of that and `infer_column_types` - one file in,
every column text, types where the content proves them, one compact xlsx
out beside the source - is a few steps; the `parquet_to_xlsx` and
`csv_to_xlsx` recipes that do it live with the other recipes, not here.

| Purpose | Processors |
|---|---|
| Bring data in | `import_file`, `infer_column_types`, `create_stage`, `profile_files`, `profile_workbooks`, `profile_sheets`, `profile_named_objects` |
| Shape tables | `select_columns`, `rename_columns`, `filter_data`, `sort_data`, `deduplicate_data`, `slice_data`, `split_column`, `fill_data`, `clean_data`, `columns_to_rows`, `rows_to_columns`, `copy_stage` |
| Enrich and combine | `add_calculated_column` (expressions and first-match rule tables), `lookup_data`, `merge_data`, `combine_data`, `group_data`, `diff_data` |
| Summarise | `aggregate_data`, `pivot_table`, `add_subtotals` |
| Check | `verify_columns`, `verify_stage_data` (stages); `verify_sheet_data`, `verify_excel_storage` (files) |
| Write files | `export_file`, `debug_breakpoint`, `export_filter_step` |
| Work on the workbook | `format_excel`, `inject_formulas`, `manage_named_objects`, `conditional_format`, `excel_data_validation`, `seed_donor_formulas`, `declare_dynamic_formulas`, `strip_formula_caches`, `generate_column_config`, `flush_workbooks`, `audit_external_ties`, `sever_external_ties` |
| Stage utilities | `free_stages`, `filter_terms_detector` |

The workbook row is what makes the output a real Excel deliverable rather
than a data dump: live formulas addressed by header name, defined names and
lambdas, native conditional formatting and data validation, formats and
templates - all written into the file the export produced.

## 📋 **Recipe Examples**

Every processor ships worked examples that are validated against its schema
in the test suite, so they cannot drift from the code:

```bash
python -m excel_recipe_processor --get-usage-examples filter_data
python -m excel_recipe_processor --get-usage-examples            # every processor
python -m excel_recipe_processor --get-settings-examples         # the settings block
```

The Quick Start above is a complete, runnable recipe. Settings-block
features (variables, external variables, stages, error policy) are documented
by `--get-settings-examples`; the CLI in [`docs/cli/commands.md`](docs/cli/commands.md).

## 📐 **Start Here: The Declared Schemas**

Every processor declares exactly which keys its recipe step accepts - kinds,
required, defaults, allowed values, nested shapes, and which keys go with
which mode. A recipe is validated against those declarations before any step
runs, and a key the processor does not declare is refused at load with a
nearest-name suggestion. There is no vocabulary outside the declarations.

Two documents let a person or a model learn the whole structure quickly:

| Read this | To |
|---|---|
| [`docs/STEP_SCHEMAS.md`](docs/STEP_SCHEMAS.md) | write or check a **recipe**: every processor, every key, generated from the live declarations |
| [`docs/WRITING_A_PROCESSOR.md`](docs/WRITING_A_PROCESSOR.md) | write a **new processor**: pick its family, declare its schema, follow the naming rules |

Regenerate the schema document from the code any time (this is the source; the
committed file is a convenience):

```bash
python -m excel_recipe_processor --export-schemas md > docs/STEP_SCHEMAS.md
python -m excel_recipe_processor --export-docs docs/processors   # one page per processor
python -m excel_recipe_processor --export-schemas json           # machine form
```

Check a recipe without running it - the same checks run at the start of every
real run, so a recipe that validates will not fail on vocabulary or stage
wiring mid-pipeline:

```bash
python -m excel_recipe_processor recipe.yaml --validate
```

### Processor families

Each processor belongs to a family, set by the base class it inherits, and the
family contributes the step keys it needs and decides how columns may be named:

- **transform** - reads a stage, returns a stage; columns by header name only
  (`source_stage`, `save_to_stage`). A *check* is a transform that writes nothing.
- **import** - creates a stage from a file, inline data, or a profile (`save_to_stage`)
- **export** - consumes a stage into a file (`source_stage`)
- **file_ops** - changes a workbook in place; the only family where a positional
  column ref is legal (`column_names` / `column_refs` pairs)
- **base** - stage utilities that touch no data (`free_stages`)

### Conventions the schemas enforce

- One key per concept, no aliases. Renames are breaking and land with the recipes.
  The project is in alpha: the recipe vocabulary can still change between
  versions, and a recipe written against an older vocabulary may need
  updating - the loader names the retired key and its replacement, and an LLM
  can carry a large recipe across such a change in one pass. Each recipe
  records the ERP version that last validated it (`erp_metadata`), so a
  mismatch is announced at the top of the run.
- An evaluated string never sits under a bare key: `pandas_formula`,
  `pandas_rules`, `pandas_default`, `excel_formula` name their dialect.
- Column-name lists are lists of strings, never positions.
- A cell or range address may name its columns by header instead of
  by letter: `{{col:Header}}2:{{col:Other}}5`. `inject_formulas` and
  `conditional_format` have always resolved `{{col:}}` inside formulas;
  since 2026-09-10 the RANGE fields do too - `conditional_format`'s
  `range:`, `format_excel`'s `cells:`, `excel_data_validation`'s
  `apply_to_ranges` - so a directive follows its columns when others are
  inserted to their left, instead of needing its letters re-typed.
- Enum values are snake_case ERP vocabulary; a library's own spelling is storage.
- `case_sensitive: false` by default, everywhere.
- Stage graph is strict: a stage read before it is written, written twice
  without `confirm_stage_replacement`, or declared but never used, is an error.
- A table with no rows is an ordinary value: every transform accepts one and
  hands on an empty table with the columns it would have produced. A stage
  that must not be empty says `must_have_rows: true` in `settings.stages`,
  and the run halts at the step that produced it empty. No step has a key
  for this (`filter_data`'s `empty_input_policy` was removed 2026-12-03).

## 🏗️ **Recipe Structure**

### Basic Recipe Format
```yaml
settings:
  description: "What this recipe produces"
  stages:
    - stage_name: "stg_raw"
      description: "Imported rows"
      protected: false
      # optional: halt at the step that writes this stage with no rows
      must_have_rows: true

recipe:
  - step_description: "Human readable step description"
    processor_type: "processor_name"
    # ... processor-specific keys: see docs/STEP_SCHEMAS.md
```

### Reusing a block: `settings.yaml_anchors`

When the same *structure* repeats across steps - a formatting template
used by three `format_excel` steps, say - write it once as a YAML anchor
and alias it where it's needed:

```yaml
settings:
  description: "Emit several workbooks that share one header style"
  variables:
    var_header_green: "548235"
  yaml_anchors:
    - &tpl_lookup_header
      template_name: "tpl_lookup_header"
      header_bold: true
      header_background_color: "{{var_header_green}}"

recipe:
  - step_description: "Format the reference workbook"
    processor_type: "format_excel"
    target_file: "reference.xlsx"
    templates:
      - *tpl_lookup_header
    formatting:
      - sheet_names: ["Glossary"]
        apply_templates: ["tpl_lookup_header"]
```

`yaml_anchors` is a parking place and nothing else: the YAML parser
expands every alias before the recipe is loaded, so the tool never reads
what's in there, and each step ends up with its own complete copy of the
block - copy that step into another recipe and it still works. The key
exists because an alias must appear *later* in the document than its
anchor, and `settings` always comes first; anchoring inside whichever
step happens to use the block first would make the definition's home an
accident of step order.

Use an anchor for a repeated **structure**, a variable for a repeated
**value**. They compose - the anchored block above contains a variable,
substituted per step as usual. An anchor can't be overridden per step;
YAML's merge key (`<<: *anchor`) is the tool for that.

### Step Configuration

Each step must have:
- **`step_description`** - Human-readable description
- **`processor_type`** - Which processor to use
- **Family keys** - `source_stage` / `save_to_stage` for transforms, `target_file` for file operations
- **Processor-specific keys** - exactly those the processor declares

## 🔍 **Processor Details**

One generated page per processor - description, declared keys, and its
validated examples - in [`docs/processors/`](docs/processors/README.md).
All keys on one page: [`docs/STEP_SCHEMAS.md`](docs/STEP_SCHEMAS.md).
Both are generated from the code (`--export-docs docs/processors`,
`--export-schemas md`), so they cannot drift; the prose lives in each
processor's example file and key descriptions, which the tests validate.

## 🛠️ **Beyond the Basics**

- **External variables** - a recipe declares `required_external_vars`; supply
  them with `--set NAME VALUE` (repeatable) or answer the prompt.
- **Inspection** - `--list-stages RECIPE`, `--dump-stage NAME` (to CSV),
  `--stop-after STAGE`, `--log-file PATH`.
- **The workbook layer** - after `export_file`, file-operation steps act on the
  written workbook: `format_excel`, `inject_formulas`, `manage_named_objects`,
  `conditional_format`, `excel_data_validation`. See `docs/CAPABILITIES.md`.
- **Programmatic use** - `RecipePipeline().run_complete_recipe(path, cli_variables)`
  returns a completion report; `RecipePipelineError` is the failure type.

## 📊 **Use Cases**

### Business Intelligence
- **Monthly Sales Reports** - Automate recurring report generation
- **KPI Dashboards** - Transform raw data into dashboard-ready formats
- **Financial Analysis** - Standardize financial data processing

### Data Operations  
- **ETL Pipelines** - Reliable Excel processing in data workflows
- **Data Quality** - Consistent cleaning and validation rules
- **Report Distribution** - Automated report generation and formatting

### Team Collaboration
- **Standardized Processes** - Share processing recipes across teams
- **Version Control** - Track changes to data processing logic
- **Documentation** - Self-documenting data transformation workflows

## 🧪 **Development**

### Running Tests
Tests are standalone modules (no pytest style): each runs on its own, prints
what it checked, and exits 0/1.

```bash
# One module
PYTHONPATH=. python3 tests/test_filter_data_processor.py

# All modules, four at a time (fast map); rerun any non-zero serially for a verdict
ls tests/test_*.py | xargs -P 4 -I{} sh -c 'PYTHONPATH=. python3 {} >/dev/null 2>&1; echo "$? {}"' | grep -v "^0 "
```

Three tests guard the vocabulary itself: `test_examples_validate_against_schemas.py`
(every example step validates against its schema), `test_docs_fragments_validate.py`
(every YAML fragment in the README and docs validates; a `# ...` line marks an
illustration), and `test_schema_export.py` (the published schema covers every processor).

### Project Structure
```
excel_recipe_processor/
├── config/          # Recipe loading, settings examples
├── core/            # Pipeline, stages, schema vocabulary, validation phase, export
├── processors/      # One module per processor; _helpers/ and _examples/ beside them
├── readers/         # File reading
├── utils/           # Shared utilities
docs/                # processors/ and STEP_SCHEMAS.md (generated), CAPABILITIES.md, WRITING_A_PROCESSOR.md, cli/
dev_notes/           # Design notes and the key-migration ledger
tests/               # Standalone test modules
```

### Adding New Processors

Read [`docs/WRITING_A_PROCESSOR.md`](docs/WRITING_A_PROCESSOR.md) first: it
has the family decision table, a schema template, and the naming rules. The
short version:

1. Inherit the family base (`TransformBaseProcessor`, `ImportBaseProcessor`,
   `ExportBaseProcessor`, `FileOpsBaseProcessor`) by what the step addresses.
2. Declare `config_schema()` - a processor without one cannot register.
3. Implement `execute()` (transforms), `load_data()` (imports), or
   `perform_file_operation()` (file operations).
4. Add `get_minimal_config()`, an `_examples/<name>_examples.yaml`, and a
   standalone test module.
5. Register it in `core/pipeline.py`.

## 🤝 **Contributing**

Contributions welcome! Please:

1. **Fork the repository**
2. **Create a feature branch** (`git checkout -b feature/amazing-processor`)
3. **Add tests** for new functionality (standalone modules, house style)
4. **Read [`docs/WRITING_A_PROCESSOR.md`](docs/WRITING_A_PROCESSOR.md)** before adding a processor; declare its schema
5. **Submit a pull request**

### Code Guidelines
- Use native Python types (`list`, `dict`) instead of `typing` imports
- Follow existing error handling patterns
- Add comprehensive test coverage
- Include docstrings for public methods

## 📄 **License**

GNU General Public License 3.0 - see LICENSE file for details.

## 🔗 **Links**

- **Repository:** [RedBearAK/Excel-Recipe-Processor](https://github.com/RedBearAK/Excel-Recipe-Processor)
- **Issues:** [Report bugs](https://github.com/RedBearAK/Excel-Recipe-Processor/issues)
