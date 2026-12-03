# Empty tables are values; `must_have_rows` says where they are not allowed

`dev_notes/empty_tables_and_must_have_rows_2026-12-03.md`

Designed with Kris on 2026-12-03, after `vms_merge_downloads.yaml` died on
two downloads that shared no vans.

## What happened

A 2026 ship-date download merged with a 2025 ship-date one has no van in
common. The recipe's conflict section starts from "rows whose van is in
both files", which was empty, and its first step (`add_calculated_column`)
refused the empty stage. The merged workbook, exported eight steps earlier,
was lost with the run: exports are held until run end and discarded on
failure.

The first fix (same morning, superseded by this one) added an opt-in
`empty_input_policy: pass_through` to `add_calculated_column` and
`sort_data`, matching the key `filter_data` already had. That closed the
hole in one recipe. A survey of the processors showed the hole was general:

| Behaviour on a zero-row input | Processors |
|---|---|
| Opt-in key | `filter_data` (and, for a morning, `add_calculated_column`, `sort_data`) |
| Always warn and pass through | `clean_data`, `deduplicate_data`, `aggregate_data` |
| Never checked | `select_columns`, `combine_data`, `diff_data`, `verify_columns`, `verify_stage_data` |
| Always halt, no opt-out | `rename_columns`, `fill_data`, `split_column`, `slice_data`, `copy_stage`, `group_data`, `pivot_table`, `merge_data`, `add_subtotals`, `columns_to_rows`, `rows_to_columns`, `lookup_data` |

No principle lay behind the split; each processor recorded whichever recipe
first ran into it.

## The decision

1. **A table with no rows is an ordinary value.** A transform does its
   work on whatever rows it is given, none included, and returns the columns
   it would have returned. This is how SQL and pandas treat an empty table.
2. **Transforming and checking are different jobs.** Whether an empty table
   is acceptable is said explicitly, where it matters, and nowhere else.
3. **The default is to pass through.** Most recipes have one main path and
   several optional branches, so "empty is fine unless stated" needs far
   fewer statements than the reverse - and a missed statement under the
   reverse rule only shows on the first run where that branch is empty.

Halting by default protects an author who never thought about empty data.
That is its only advantage, and it was unreliable anyway (see the table).
The same protection is now a deliberate statement.

## What changed

**The shared guard** (`BaseStepProcessor.validate_data_not_empty`) refuses
`None` and a frame with no COLUMNS. A frame with columns and no rows passes.
The name is kept because seventeen processors call it.

**A stage can require rows.** In `settings.stages`:

```yaml
- stage_name: "stg_orders_imported"
  description: "Orders as imported"
  protected: false
  must_have_rows: true
```

`StageManager.save_stage` refuses a zero-row frame for such a stage, naming
the stage and the step that produced it. Every save goes through it, imports
included, so the halt is at the source - the import that read nothing, the
filter that kept nothing - not at whichever step reads the stage next. The
value must be a real `true` / `false`.

**The step where rows become none says so once, at info.**
`execute_stage_to_stage` logs one line (marked `∅`) when a step receives
rows and returns none. Empty in, empty out is the ordinary continuation and
is quiet. It is info and not a warning on purpose: a filter that keeps
nothing is the designed result of every "usually empty" report, and the
first real run showed it firing on a good merge (135 conflict rows, none on
the secondary side). A stage whose emptiness is a problem is declared
`must_have_rows`, and that halts. The three processors that used to warn on
every empty input now log at info too.

**Per processor:**

- The twelve that only halted needed no new logic: their normal code already
  returns zero rows with the right columns. `lookup_data`'s private guard was
  replaced by the shared one.
- `add_calculated_column` returns the empty frame with `new_column` and any
  `spill_columns` added, empty, for every calculation type. Nothing is
  calculated.
- `slice_data`: a row range of no rows is no rows. A start row beyond data
  that HAS rows is still an error. Header promotion with no first row keeps
  the incoming headers and warns.
- `aggregate_data`: the empty summary is typed like a real one (group
  columns keep the input type; counts are integers, averages floats).
- `pivot_table` and `rows_to_columns` name their new columns from the data,
  so with no rows there are none to make. They return the index / id columns
  and no rows, and warn, because a later step that addresses a value column
  by name will not find it.
- `filter_data` no longer has `empty_input_policy` (20261203.2, breaking).
  20261203.1 kept it, defaulting to `pass_through`, because recipes used
  it; that left one processor with a key for a question the stage
  declaration now answers. The key is refused as unknown. A recipe that
  said `pass_through` deletes the line; one that said `error` deletes it
  and declares `must_have_rows: true` on the stage the filter reads. The
  key added to `add_calculated_column` and `sort_data` that morning went
  in 20261203.1.

## One mechanism (20261203.2)

After 20261203.2 there is exactly one way to say anything about empty
tables in a recipe step or stage: `must_have_rows`. No step key exists.
(`export_file`'s `empty_stage_policy` and `import_file`'s
`on_missing_file` answer different questions - whether to write a file,
and what to do when one is absent.)

## What a recipe should do

Declare `must_have_rows: true` on the main table's stages - at least the
import and the stage the main export reads. An empty main table otherwise
runs to the end and writes an empty workbook; and where side reports use
"the file exists" as the signal, an empty main table would write none and
read as "nothing to chase".

`export_file`'s `empty_stage_policy` (`write` / `skip` / `error`) is a
different question - what to do with the file - and is unchanged.

## Not done, on purpose

- **`import_file` does not halt on a zero-row file by default.** A hand
  sheet that exists with headers and no rows yet (a corrections sheet with
  no rulings) is legitimate, and halting would need a new opt-out key. An
  import that must have rows says so with `must_have_rows` on its stage.
- **No load-time check.** Under the earlier "declare what may be empty"
  design, validation could have checked that the declarations were complete.
  With "declare what must have rows" there is nothing to complete.
- **No stable-shape option for `pivot_table` / `rows_to_columns`.** A recipe
  that needs the value columns to exist on an empty run could be given a way
  to name them; nothing needs it yet. `vms_inventory.yaml` renames a pivot
  value column by name and so declares `must_have_rows` on the pivot's
  input instead: an inventory with no lines halts there, plainly.

## Tests

- `tests/test_empty_table_transforms.py` - every transform, one
  configuration, run on three rows and on none; same columns, no rows.
- `tests/test_stage_must_have_rows.py` - the declaration, the halt, the
  boolean check, and the origin warning.
- `tests/test_filter_data_processor.py`, `tests/test_copy_stage_processor.py`
  - updated to the new default. Both modules used to exit 0 whatever their
  tests returned; they now exit 1 on a failure.
