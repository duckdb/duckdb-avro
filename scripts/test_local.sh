#!/usr/bin/env bash
# Runs test/sql with the test runner of a DuckDB source tree, loading the extension from a file.
# usage: test_local.sh <duckdb source> <duckdb build> <avro.duckdb_extension> [test patterns...]
set -euo pipefail

source=$(cd "$1" && pwd)
build=$(cd "$2" && pwd)
extension=$(cd "$(dirname "$3")" && pwd)/$(basename "$3")
shift 3
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

# The runner only loads extensions it knows of, so `require avro` becomes a LOAD of the file. The fixtures are named
# relative to the repository root, so the rest of test/ and README.md are linked in next to the rewritten tests.
scratch=$root/duckdb_unittest_tempdir/local
rm -rf "$scratch" && mkdir -p "$scratch/test"
ln -s "$root/README.md" "$scratch/README.md"
for entry in "$root"/test/*; do
  if [ "$(basename "$entry")" != sql ]; then
    ln -s "$entry" "$scratch/test/$(basename "$entry")"
  fi
done
(cd "$root" && find test/sql -name '*.test') | while read -r test; do
  mkdir -p "$scratch/$(dirname "$test")"
  sed "s#^require avro\$#statement ok\nLOAD '$extension'#" "$root/$test" > "$scratch/$test"
done

cd "$scratch"
if [ $# -eq 0 ]; then
  set -- 'test/sql/*'
fi
python3 "$source/scripts/ci/run_tests.py" "$build/duckdb" \
  --test-extension "$build/extension/test/test.duckdb_extension" \
  --test-bundle-root "$build/test/extension" \
  --test-root "$scratch/test" \
  --working-directory "$scratch" "$@"
