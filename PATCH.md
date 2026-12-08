# RedEye fork of apache/iceberg-go

Fork of `github.com/apache/iceberg-go`, branched off the upstream **v0.6.0** tag.
The module path is intentionally kept as `github.com/apache/iceberg-go` so caver-go
consumes it via a `replace` directive with no import churn, and so the patch stays a
minimal diff that rebases cleanly onto future upstream tags.

## Why

caver-go's lake writes Parquet through iceberg-go. Upstream v0.6.0 HARDCODES Parquet
dictionary encoding OFF in `GetWriteProperties`:

```
// table/internal/parquet_files.go (upstream v0.6.0)
parquet.WithDictionaryDefault(false)
```

There is no table property or config hook to turn it on. Dictionary encoding is a large
on-disk win for the low-cardinality columns the Caver lake is dominated by
(index / host / source / sourcetype), so we need it ON for new writes.

## The patch (single file: `table/internal/parquet_files.go`)

The change is the UPSTREAMABLE, property-honoring form: `GetWriteProperties` now reads a
table property `write.parquet.dictionary-enabled` (via `props.GetBool`, mirroring the
existing `props.GetInt` calls in the same writer-properties block). Default stays
`false`, so behavior is identical to upstream unless a table opts in. It is a pure
superset of upstream and could be sent upstream as-is.

1. New constants in the `write.parquet.*` const block:

   ```go
   ParquetDictEnabledKey     = "write.parquet.dictionary-enabled"
   ParquetDictEnabledDefault = false
   ```

2. `GetWriteProperties` honors it:

   ```go
   // was: parquet.WithDictionaryDefault(false)
   parquet.WithDictionaryDefault(props.GetBool(ParquetDictEnabledKey, ParquetDictEnabledDefault)),
   ```

Parquet auto-falls-back to PLAIN per column-chunk when a dictionary would exceed
`write.parquet.dict-size-bytes` (`WithDictionaryPageSizeLimit`), so enabling globally is
safe: high-cardinality columns silently stay PLAIN.

zstd compression, schema, partitioning, and the read path are untouched.

## Per-column dictionary (`write.parquet.dictionary-enabled.column.<col>`) - redeye.2

The global key is blunt: turning dictionary ON for the whole table also dictionary-encodes
high-cardinality columns. For columns like `_time` (monotonic microsecond timestamps) and
`_raw` (free-form event text), a dictionary is near-useless and can make the column-chunk
*larger* than plain + zstd (measured: `_time` ~77% larger). Net result on some files is a
storage *increase*, defeating the point.

So redeye.2 adds PER-COLUMN control, mirroring upstream's existing per-column bloom-filter
prefix (`write.parquet.bloom-filter-enabled.column.<col>`):

3. New constant:

   ```go
   ParquetDictEnabledColumnKeyPrefix = "write.parquet.dictionary-enabled.column"
   ```

4. `GetWriteProperties` scans props for that prefix and emits a per-column override
   (mirrors the bloom-filter `strings.CutPrefix` loop in the same function):

   ```go
   dictPrefix := ParquetDictEnabledColumnKeyPrefix + "."
   for key, val := range props {
       colName, ok := strings.CutPrefix(key, dictPrefix)
       if !ok || colName == "" { continue }
       enabled := strings.EqualFold(val, "true")
       writerProps = append(writerProps, parquet.WithDictionaryFor(colName, enabled))
   }
   ```

`parquet.WithDictionaryFor(path, bool)` writes to the writer's per-column `dictEnabled`
map, which `WriterProperties` resolves *over* the global `WithDictionaryDefault` for the
named column. So **a per-column key takes precedence over the global default for that
column**; columns with no per-column key follow the global default. The column path is the
parquet column path string: a plain field name for top-level columns (`index`, `host`,
`source`, `sourcetype`, `_time`, `_raw`), exactly like the bloom-filter prefix. The global
`write.parquet.dictionary-enabled` key is unaffected because it is read by exact-match
(`props.GetBool`), not by prefix.

Both keys still default OFF, so with no properties set behavior is identical to upstream.

A unit test (`TestGetWritePropertiesDictionary` in
`table/internal/parquet_files_test.go`) asserts: absent property -> OFF (upstream
default), global `"true"` -> ON, global `"false"` -> OFF, per-column keys resolve per
column and override the global default, and - at the actual encoding level - a per-column
dict-enabled column comes out `RLE_DICTIONARY` while an unlisted column stays `PLAIN`.

## How caver-go enables it

caver-go sets the per-column keys for its genuinely low-cardinality columns in the OCSF
events-table write properties at `internal/lake/iceberg.go` (`retentionTableProps`, applied
at CreateTable and ensured on open):

```
write.parquet.dictionary-enabled.column.index      = "true"
write.parquet.dictionary-enabled.column.host       = "true"
write.parquet.dictionary-enabled.column.source     = "true"
write.parquet.dictionary-enabled.column.sourcetype = "true"
```

It deliberately sets NO dict property on `_time` or `_raw`, so those stay PLAIN (no
high-cardinality bloat). It pins this fork via:

```
replace github.com/apache/iceberg-go => github.com/redeyesecurity/iceberg-go <tag/sha>
```

The property flows table-metadata -> `writeFiles(... meta.props ...)`
(`table/arrow_utils.go`) -> `GetWriteProperties(w.props)` (`table/writer.go`) at write
time, so only files written AFTER the table carries the property are dictionary-encoded.

## Re-syncing onto a future upstream release

The patch is two small hunks in one file on a branch based off `v0.6.0`. To move to a
newer upstream tag (e.g. `v0.7.0`):

```
git remote add upstream https://github.com/apache/iceberg-go      # once
git fetch upstream --tags
git checkout -b redeye-dict-encoding-v0.7.0 v0.7.0
git cherry-pick <this branch's patch commit>      # or re-apply the two hunks by hand
# resolve any drift in GetWriteProperties (rare), keep module path = apache/iceberg-go
go test ./table/internal/ -run TestGetWritePropertiesDictionary
git tag v0.7.0-redeye.1 && git push origin redeye-dict-encoding-v0.7.0 --tags
```

Then bump the `replace` line in caver-go's go.mod to the new tag/sha and `go mod tidy`.

If upstream adds a native `write.parquet.dictionary-enabled` (or equivalent) property,
drop the fork entirely and delete the `replace` line.

## 3. Per-column encoding: `write.parquet.encoding.column.<col-name>`

Upstream exposes no encoding property at all. A table that wants
`DELTA_BINARY_PACKED` on a timestamp column has no way to ask for it, which is
how caver-go#3032 nearly shipped an encoding table property against a writer
with no encoding hook: the key would have been accepted, changed nothing, and
taught everyone that delta encoding does not help.

`GetWriteProperties` now scans for the `write.parquet.encoding.column.` prefix
and emits `parquet.WithEncodingFor(col, enc)`. Accepted values are the Parquet
encoding names as the format spells them, case-insensitive: `PLAIN`,
`DELTA_BINARY_PACKED`, `DELTA_BYTE_ARRAY`, `DELTA_LENGTH_BYTE_ARRAY`,
`BYTE_STREAM_SPLIT`. `RLE_DICTIONARY` / `PLAIN_DICTIONARY` are deliberately NOT
accepted here: dictionary is reachable through the dictionary property, and two
ways to say one thing is how they drift apart.

An unrecognised value is IGNORED, not fatal. A table property is
operator-supplied config and a typo must not take the writer down; the column
keeps its default encoding.

Dictionary wins when both apply, which is parquet's own resolution order, so
this is safe to set unconditionally: a dictionary column keeps
`RLE_DICTIONARY`, and only a column left non-dictionary takes the requested
encoding. That is precisely the `_time` / `_raw` case the per-column dictionary
patch above created.

### Measured

Both sides zstd (the default), so these are what delta adds ON TOP of the codec,
not delta versus raw PLAIN:

| `_time` column shape | PLAIN | delta | ratio |
|---|---|---|---|
| perfectly ordered | 3882 B | 111 B | 35.0x |
| host-sorted (40 hosts interleaved) | 2385 B | 268 B | 8.9x |

The second row is the shape caver-go actually writes, since its lake sorts on
the host dimension. Both are a synthetic corpus: they establish that the knob
works and that delta is not a pessimisation on interleaved data. What it is
worth on the estate has to be measured on real files after it is deployed.

## 4. `CreateTable` honors declared field ids: `catalog.WithPreserveFieldIDs()`

caver-go#3867: two different functions in this codebase assign Iceberg field
ids and disagreed. A fresh `CreateTable` hands the schema to the catalog,
which upstream unconditionally runs through `iceberg.AssignFreshSchemaIDs`,
discarding every id the caller declared and renumbering each node by its
PRE-ORDER RANK. caver-go's own additive-evolution path
(`internal/lake/schema_evolve.go`) never renumbers anything and mints new
ids from `live.HighestFieldID()+1` instead. The two agree only when a new
field lands last in a full pre-order walk of the whole schema - the entire,
previously-undocumented "you can only append at the trailing group" rule.

caver-go maintains `internal/lake/schema.go` as a single, hand-reviewed
field-id registry (constants like `FieldIDEHRPath = 9`, with nested leaves
declared 300-305) specifically so a field's id is a stable, deliberate fact
about the schema, not an accident of where it sits in the struct. A fresh
create threw that away: `ehr_path`'s declared 300-305 came out of
`CreateTable` as 76-81, silently. That is what forced every schema
extension to land at the very end of the whole tree, closing off earlier
groups (`ehr_path`, then `process_lineage`, then `rf`) to further growth one
at a time.

### The patch

`catalog.CreateTableCfg` gains a `PreserveFieldIDs bool` field and a
`catalog.WithPreserveFieldIDs()` `CreateTableOpt`. When set, `CreateTable`
uses the schema's own field ids verbatim instead of calling
`iceberg.AssignFreshSchemaIDs`:

- `table.NewMetadataPreservingIDs` / `NewMetadataWithUUIDPreservingIDs`
  (`table/metadata.go`) are new functions mirroring `NewMetadata` /
  `NewMetadataWithUUID`, threading a `preserveIDs bool` into `reassignIDs`
  instead of changing those two functions' existing signatures.
- `reassignIDs`, when `preserveIDs` is true, skips `AssignFreshSchemaIDs`
  and uses the input schema as its own "fresh" schema for the downstream
  partition-spec and sort-order id remapping (which already works by
  resolving names against the schema, so it needs no other change).
- A new guard, `requirePositiveFieldIDs`, walks the schema (including list
  and map elements) and rejects any id `<= 0` before preserving it. A
  builder-style schema with unassigned placeholder ids (negative, by this
  library's own convention - see `checkDuplicateFieldIDs` in `schema.go`)
  was never meant to be preserved verbatim; without this guard, passing one
  with `PreserveFieldIDs` would silently create a table with invalid field
  ids instead of failing at creation time.
- `catalog/internal.CreateStagedTable` (the shared staging path both the SQL
  and Hadoop catalogs use) picks `table.NewMetadataPreservingIDs` over
  `table.NewMetadata` when `cfg.PreserveFieldIDs` is set.

`catalog/rest` and `catalog/hive` call `iceberg.AssignFreshSchemaIDs`
directly rather than through `table.NewMetadata`/`reassignIDs`, and are
UNCHANGED by this patch: caver-go only ever constructs its catalog via
`catalog/sql` (`internal/lake/iceberg.go`), so those two call sites are out
of scope here. A future user of `PreserveFieldIDs` against a REST or Hive
catalog would need the same option threaded through those two call sites
first; it isn't, and `WithPreserveFieldIDs()` is silently ignored by both
today (matches every other `CreateTableOpt` field they don't read).

### How caver-go uses it

`internal/lake/iceberg.go`'s `CreateTable` passes `catalog.WithPreserveFieldIDs()`
alongside its existing options, so the OCSF events table now gets exactly the
ids `internal/lake/schema.go` declares - the registry is the fresh-create
output, not a suggestion a pre-order walk overrides.

### What this does NOT do: existing tables keep their old ids

A table created before this patch already has ITS ids baked into every
parquet file it holds (Iceberg resolves columns by id; nothing can safely
renumber a live table). This patch only changes what a *fresh* `CreateTable`
produces - an old table is never touched, is never fresh-created again
(`CreateTable` is idempotent and routes an existing table through schema
evolution, not creation), and keeps disagreeing with a fresh create by
design. `internal/doctor/check_lake.go`'s `lake.schema_identity` check
(caver-go#3864) accounts for this by testing a live table against BOTH
candidate id schemes (declared and legacy pre-order) and comparing against
whichever one it actually matches, rather than assuming every table was
created under today's scheme.

### Testing

`go test ./table/... ./catalog/...` (all green, including the two new
`table` unit tests and the new `catalog/sql` integration test that exercises
`WithPreserveFieldIDs()` through the real SQL-catalog `CreateTable` path
caver-go uses).

## 5. `MetadataBuilder.AddSchema` stores a copy, and `-race ./table/...` is part of green

`AddSchema` used to write the id it assigned back into the caller's
`*iceberg.Schema` and keep that pointer. The position-delete tests hand
`iceberg.PositionalDeleteSchema`, a package global, to their own builders in
parallel, so under `-race` one test's write raced another test's
`Build -> validate` read (caver-go#9680). Production callers pass a table's
own schema, so nothing in a caver-go binary tripped it. `AddSchema` now
stores `iceberg.NewSchemaWithIdentifiers(newID, ...)` when the id changes,
the same thing `view.MetadataBuilder.addSchema` already did, and the tests
give each builder its own copy of the positional-delete schema.

### Testing

The lineage suite is `go test ./ ./io/... ./table/... ./catalog/...` AND
`go test -race ./table/...`. The fork's workflows do not run, so a change to
`table/` records both results in its PR. `-race ./table/...` needs the
`PartitionField.EscapedName` fix from fork PR #31 as well: with only one of
the two on the branch, `./table` still reds under `-race`.

## 6. `WriteRecords` can write a file with only the record's columns: `table.WithRecordFileSchema()`

`WriteRecords` documents that the Arrow schema may be a subset of the table
schema, but the writer still set the file schema to the table's current schema
and ran every batch through `ToRequestedSchema`, which pads each missing field
back in as nulls. So a data file always declared every column of the table.

On a wide table whose batches each use a few columns that is most of a small
file. Measured on the caver-go EHR benchmark (caver-go#8012, 2,000,000 events,
1,060 files): footers are 45 percent of the data files at about 283 bytes per
leaf column per file, and 154 of the 180 leaves a file declares hold only
nulls in that file.

### The patch

- `table/write_records.go`: `WithRecordFileSchema()`, a `WriteRecordOption`.
- `table/arrow_utils.go`: with the option, `recordsToDataFiles` hands the
  writer factory `recordFileSchema(table schema, task schema, spec)` through the
  existing `withFactoryFileSchema`. That is the table schema pruned
  (`iceberg.PruneColumns`) to the leaf fields the provided schema has, so the
  file keeps the table's field ids, names and types and the batch is still
  promoted to the table's types. Column names are sanitized as before.

Default behavior is unchanged: without the option the file schema is the
table's current schema.

Refused, with `iceberg.ErrInvalidSchema`: a provided schema that leaves out the
source column of a partition field. A missing required column is refused as
before by `checkArrowSchemaCompat`.

Readers: a file that lacks a column is what a file written before the column
was added looks like, so a reader that resolves by field id returns null for
it. The test reads the narrow file back through `ToRequestedSchema` against the
full table schema and checks the omitted columns are null and the written
values are unchanged.

### What this does NOT do

It does not decide which columns to leave out. The caller prunes the record
(caver-go drops the leaves that are entirely null in the batch) and passes the
narrower schema. Rewrites that go through other entry points (compaction, the
roll) still write the table's full schema.

### Testing

`table/write_records_file_schema_test.go`: the file declares only the record's
leaves with the table's field ids and types; the omitted columns read back as
null; a partition source column cannot be omitted; a required column still
cannot be omitted.

## 7. A struct leaf named in a per-column metrics property keeps its bounds

caver-go#12139.

### The problem

The stats plan downgrades every nested column from `full` or `truncate(N)` to
`counts` (`arrowStatsCollector.Primitive`: any column whose name holds a dot).
So a manifest entry never carries a lower or an upper bound for a struct leaf,
whatever the table asks for, and a filter on one cannot skip a file at plan
time. Every file in the window is opened for its footer.

Measured on a caver-go box, 2026-11-18: the same 123 rows over 7 days took
0.3 s read from the one index that holds them and 10.1 s warm (62.6 s cold)
read through a class table with a filter on `ocsf.class_uid`, a struct leaf.

### The change

A nested column keeps bounds when both are true:

1. the table names it: `write.metadata.metrics.column.<dotted name>` is set to
   `full` or `truncate(N)`;
2. every ancestor is a struct. No list and no map above it.

A struct leaf holds one value a row, so the file's min and max bound every row.
A column under a list or a map holds several, and stays at `counts` even when a
property names it.

The default mode (`write.metadata.metrics.default`) still never gives a nested
column bounds. A wide struct would otherwise put two bounds a leaf into every
manifest entry, which is the bloat the downgrade exists to prevent.

### What this does NOT do

- It changes nothing for a table that names no nested column. Output is
  identical.
- It writes bounds for new files only. A file registered before it has none
  and is planned, as before.
- It does not touch the evaluators. `inclusiveMetricsEval` already works by
  field id and treats a missing bound as "might match".

### Testing

`table/arrow_utils_internal_test.go`, in `FileStatsMetricsSuite`: a named
struct leaf carries bounds 1 and 54 for rows 1, null, (null struct), 54; the
default mode `full` gives no nested column bounds; a named list element, map
key and map value carry counts and no bounds. Six changes to the rule each
fail a test.

## 8. A failed manifest-list Close fails the commit (caver-go#12674)

On an object store a file's `Close` is its PUT. `snapshotProducer.commit`
wrote the manifest list with `out, err := sp.io.Create(...)` inside an `else`
block and a deferred `CheckedClose(out, &err)`: the `:=` declared a new `err`
that shadowed the named return, so the Close error landed in a dead variable.
During an object-store stall on the lab cluster the manifest-list PUT was
canceled, the commit went on, and the catalog pointer moved to a snapshot
whose manifest list did not exist. Every read and append of that table then
failed until a hand rollback.

The list is now written by `writeManifestList`, which closes the writer and
the file before it returns and returns either error. Upstream has the same
shape; this is a candidate to send there.

### Testing

`table/manifest_list_close_12674_test.go`: a FileIO whose manifest-list (or
manifest) Close fails without persisting makes `commit` return that error and
no updates, for format v1, v2 and v3; the normal path still persists a
readable list. The manifest-list test fails on the old code.
