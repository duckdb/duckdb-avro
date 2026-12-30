# The DuckDB Avro Extension
This repo contains a DuckDB community extension that enables DuckDB to *read* [Apache Avro (TM)](https://avro.apache.org) files. Avro is the (self-declared) "leading serialization format for record data". Avro is a self-describing *row-major* binary table format. This is in contrast to the (much more popular) Parquet format that is *columnar*. Its row-major design enables Avro - for example - to handle appends of a few rows somewhat efficiently. 

The extension also supports writing Avro files using `COPY ... TO` with `FORMAT AVRO`.

### Installation & Loading
Installation is simple through the DuckDB Community Extension repository, just type

```
INSTALL avro FROM community;
LOAD avro;
```
in a DuckDB instance near you.

### The `read_avro` Function
The extension adds a single DuckDB function, `read_avro`. This function can be used like so:
```SQL
FROM read_avro('some_example_file.avro');
```
This function will expose the contents of the avro file as a DuckDB table. You can then use any arbitrary SQL constructs to further transform this table.


### Writing field names

By default, field names must be valid Avro identifiers. Use `SANITIZE_FIELD_NAMES true`
to convert column and nested struct field names when exporting:

```SQL
COPY (SELECT 42 AS "a key") TO 'output.avro'
    (FORMAT AVRO, SANITIZE_FIELD_NAMES true);
-- Read back as column a_x20key
```

Valid ASCII names stay unchanged. A leading digit gets an underscore (`1col` → `_1col`);
other invalid bytes become `_x` followed by uppercase hexadecimal (`a-b` → `a_x2Db`).
Non-ASCII names are escaped byte by byte using their UTF-8 encoding. This follows the
ASCII escaping convention in [Apache Iceberg's AvroSchemaUtil](https://github.com/apache/iceberg/blob/main/core/src/main/java/org/apache/iceberg/avro/AvroSchemaUtil.java#L519).

The option defaults to `false` and requires a Boolean value. It applies recursively,
including structs inside lists and maps, but does not change map keys or `ROOT_NAME`.
`FIELD_IDS` must use the original input names. If two fields in the same record map to
the same output name, the export fails. Repeated names of record, enum and fixed types
get suffixes `_2`, `_3`, and so on. Exported field names are not automatically restored
when reading the file.

### Writing types and metadata

`COPY ... TO` supports `ENUM` and `UNION` columns, including nested ones. ENUM symbols
must be valid Avro identifiers. UNION members are written in member order, with `null`
first for nullable fields; member names are not stored, so reading names them by branch
index (`u1`, `u2`, and so on when `null` is first). A union with only one non-null member
reads back as that member's type. Nested UNION or `"NULL"` members and members that map
to the same unnamed Avro type are rejected.

`TIMESTAMP_MS` is written with `timestamp-millis` and raw millisecond values. It reads
back as `TIMESTAMP`, preserving positive and negative infinity.

Use `METADATA {key: 'value'}` for extra header entries. Keys beginning with `avro.` are
reserved and rejected. `CODEC` accepts `null`, `deflate`, `snappy`, `zstandard`, `bzip2`,
`xz` and `lzma`, case-insensitively.

### File IO
The `read_avro` function is integrated into DuckDB's file system abstraction, meaning you can read Avro files directly from e.g. HTTP or S3 sources. For example

```SQL
FROM read_avro('http://blob.duckdb.org/data/userdata1.avro');
FROM read_avro('s3://my-example-bucket/some_example_file.avro');
```

should "just" work. 

You can also *glob* multiple files in a single read call or pass a list of files to the functions:

```SQL
FROM read_avro('some_example_file_*.avro');
FROM read_avro(['some_example_file_1.avro', 'some_example_file_2.avro']);
```

If the filenames somehow contain valuable information (as is unfortunately all-too-common), you can pass the `filename` argument to `read_avro`:

```SQL
FROM read_avro('some_example_file_*.avro', filename=true);
```
This will result in an additional column in the result set that contains the actual filename of the Avro file. 

### Files with Different Schemas
By default the first file decides the columns and types of a multi-file read. Files whose schema evolved can be read in two ways. `union_by_name` opens every file and combines their columns by name, a column a file lacks reading as `NULL`:

```SQL
FROM read_avro('some_example_file_*.avro', union_by_name=true);
```

The `schema` argument pins the columns instead, without opening a file to find them: a `MAP` from the column name to its name, type and the default a file without the column reads. Each file is mapped onto that schema by name (case-insensitively), a column of another type is cast, and columns of a file that are not in the map are not read. With `INTEGER` keys the files are mapped by Avro field id (the `field-id` attribute Iceberg writes) instead of by name.

```SQL
FROM read_avro('some_example_file_*.avro', schema=MAP {
    'id': {name: 'id', type: 'BIGINT', default_value: NULL},
    'added_later': {name: 'added_later', type: 'VARCHAR', default_value: 'n/a'}
});
```

### Schema Conversion
This extension automatically translates the Avro Schema to the DuckDB schema. *All* Avro types can be translated, except for *recursive type definitions*, which DuckDB does not support.

The type mapping is very straightforward except for Avro's "unique" way of handling `NULL`. Unlike other systems, Avro does not treat `NULL` as a possible value in a range of e.g. `INTEGER` but instead represents `NULL` as a union of the actual type with a special `NULL` type. This is different to DuckDB, where any value can be `NULL`. Of course DuckDB also supports `UNION` types, but this would be quite cumbersome to work with. 

This extension *simplifies* the Avro schema where possible: An Avro union of any type and the special null type is simplified to just the non-null type. For example, an Avro record of the union type ` ["int","null"]` becomes a DuckDB `INTEGER`, which just happens to be `NULL` sometimes. Similarly, an Avro union that contains only a single type is converted to the type it contains. For example, an Avro record of the union type ` ["int"]` also becomes a DuckDB `INTEGER`.

The extension also "flattens" the Avro schema. Avro defines tables as root-level "record" fields, which are the same as DuckDB `STRUCT` fields. For more convenient handling, this extension turns the entries of a single top-level record into top-level columns.

Logical types select the DuckDB type: `date` (`DATE`), `time-millis` and `time-micros` (`TIME`, up to and including `24:00:00`), `timestamp-millis`, `-micros` and `-nanos` (`TIMESTAMP` or `TIMESTAMP_NS`, with time zone when `adjust-to-utc` is set), `local-timestamp-millis`, `-micros` and `-nanos` (`TIMESTAMP` or `TIMESTAMP_NS`), `decimal` on `bytes` or `fixed` (`DECIMAL`), `uuid` on a `string` or a `fixed` of 16 bytes (`UUID`) and `duration` on a `fixed` of 12 bytes (`INTERVAL`). As the Avro specification asks, an unknown logical type and a `decimal` whose precision or scale DuckDB cannot hold are ignored and the underlying type is read; a known logical type on an Avro type it does not apply to is an error. Names in a file's schema need not be valid Avro identifiers, and the `error` record of an Avro protocol is read like a record.

### Implementation
The extension is written in Rust against [duckdb-neo](https://github.com/duckdb/duckdb-rs/tree/main/crates/duckdb-neo), the Rust wrapper of DuckDB's V2 C API, and contains no C or C++ code. Avro itself (schemas, the binary encoding, object container files and the `null`, `deflate`, `snappy`, `zstandard`, `bzip2`, `xz` and `lzma` codecs, whose names are matched case-insensitively) is implemented in the extension, in pure Rust.

`read_avro` is a multi-file function built on top of `read_single_avro_file`, which reads a single file; the multi-file layer provides globbing, lists of files, `filename`, `union_by_name`, hive partitioning and the like. A single file is scanned in parallel, one Avro block per thread at a time.

### Building
The build follows DuckDB's [Rust extension template](https://github.com/duckdb/extension-template-rs). It needs Rust, Python 3 (with `venv`), Make, libclang and a DuckDB source tree built with `make reldebug`: the extension is built against the `neo-to-2.1` branch of duckdb-neo, which follows the C API of DuckDB's development branch, so its bindings are generated from the headers of that tree (`DUCKDB_SOURCE`) and the extension loads only into that build.

```shell
git submodule update --init
make configure                                  # sets up a Python venv for the build scripts
make debug DUCKDB_SOURCE=path/to/duckdb         # or: make release
make test_debug DUCKDB_SOURCE=path/to/duckdb    # or: make test_release; runs test/sql with the tree's test runner
```

The loadable extension is written to `build/debug/avro.duckdb_extension`. Load it into the DuckDB it was built against with `path/to/duckdb/build/reldebug/duckdb -unsigned -cmd "LOAD 'build/debug/avro.duckdb_extension'"`. `DUCKDB_INCLUDE_DIR=path/to/duckdb/src/include DUCKDB_LIB_DIR=path/to/duckdb/build/reldebug/src cargo test -p avro_core` runs the Rust tests.

### Limitations & Next Steps
- There is currently no support for filter **pushdown**; projection pushdown is supported.

- As mentioned above, DuckDB cannot express recursive type definitions that Avro has, this is unlikely to ever change.

- There is no support to allow users to provide a separate Avro schema file. This is unlikely to change, all Avro files we have seen so far had their schema embedded.
