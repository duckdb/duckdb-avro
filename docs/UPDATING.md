# Extension updating
The extension is built against the `neo-to-2.1` branch of duckdb-neo, which follows the C API of DuckDB's development
branch rather than a release. Its bindings are generated from the headers of a DuckDB source tree (`DUCKDB_SOURCE`),
and with the `C_STRUCT_UNSTABLE` ABI the extension loads only into exactly that build. To move to a newer DuckDB:

- Update the `duckdb-neo` git dependency (`cargo update -p duckdb-neo`) to a revision that matches the DuckDB commit.
- Set `DUCKDB_COMMIT` in `.github/workflows/RustChecks.yml` to the full hash of that commit, and rebuild the local tree with
  `make reldebug`.

Once a DuckDB release has the C API duckdb-neo uses, the extension can go back to targeting that release: a
`duckdb-neo` version from crates.io, `TARGET_DUCKDB_VERSION` in the `Makefile`, the `duckdb_version` inputs of
`.github/workflows/MainDistributionPipeline.yml` (whose triggers are manual until then), the `api_version` of the
entrypoints in `crates/native/src/lib.rs` and `crates/wasm/src/lib.rs`, and `./extension-ci-tools` at the commit
corresponding to the release.

# API changes
This extension is written in Rust against [duckdb-neo](https://github.com/duckdb/duckdb-rs/tree/main/crates/duckdb-neo),
the Rust wrapper of DuckDB's V2 C API. It contains no C or C++ code and does not use DuckDB's internal C++ API.

Some of the parts of the V2 C API it relies on are still marked as *unstable*: the data sources and the multi-file
function behind `read_avro`, the per-block batch claiming of its scan, the field ids and metadata it reports for a file, and the
statistics of `COPY ... TO`. Because of this, the extension is built with the `C_STRUCT_UNSTABLE` ABI
(`USE_UNSTABLE_C_API=1`), which pins a build to the exact DuckDB version it was built against.
