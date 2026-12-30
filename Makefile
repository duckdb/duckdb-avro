.PHONY: clean clean_all check_duckdb_source

PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

EXTENSION_NAME=avro

# Mark the extension as C_STRUCT_UNSTABLE: DuckDB 2.x requires the _init_c_api_v2 entrypoint.
# Binaries load only in the exact TARGET_DUCKDB_VERSION, not in newer DuckDB releases.
USE_UNSTABLE_C_API=1
CAPI_VERSION=2

# duckdb-neo generates its bindings from the headers of a DuckDB source tree, built with `make reldebug`, and the
# extension targets exactly that build: DUCKDB_SOURCE must point at it.
DUCKDB_SOURCE?=
DUCKDB_BUILD?=$(DUCKDB_SOURCE)/build/reldebug
ifneq ($(DUCKDB_SOURCE),)
export DUCKDB_INCLUDE_DIR=$(abspath $(DUCKDB_SOURCE))/src/include
export DUCKDB_LIB_DIR=$(abspath $(DUCKDB_BUILD))/src
# A development build checks an extension against its source id
TARGET_DUCKDB_VERSION=$(shell git -C $(DUCKDB_SOURCE) rev-parse --short=10 HEAD)
endif

# No Python wheel matches TARGET_DUCKDB_VERSION, so the wheel only serves the configure helpers, and the SQL tests use
# DuckDB's own test runner instead of the Python one.
DUCKDB_TEST_VERSION=main

all: configure debug

# Include makefiles from DuckDB
include extension-ci-tools/makefiles/c_api_extensions/base.Makefile
include extension-ci-tools/makefiles/c_api_extensions/rust.Makefile

# Build against a local checkout of duckdb-rs instead of the git dependency
ifneq ($(LOCAL_DUCKDB_NEO_PATH),)
	NEO_PATCH='patch."https://github.com/okruitho/duckdb-rs"
	CARGO_OVERRIDE_DUCKDB_RS_FLAG=--config $(NEO_PATCH).duckdb-neo.path="$(LOCAL_DUCKDB_NEO_PATH)/crates/duckdb-neo"' \
		--config $(NEO_PATCH).libduckdb-sys.path="$(LOCAL_DUCKDB_NEO_PATH)/crates/libduckdb-sys"' \
		--config $(NEO_PATCH).duckdb-loadable-macros.path="$(LOCAL_DUCKDB_NEO_PATH)/crates/duckdb-loadable-macros"'
endif

# Build workspace libraries rather than the CI tools' Wasm example target.
IS_EXAMPLE=
ifneq ($(DUCKDB_WASM_PLATFORM),)
	TARGET_INFO=--target $(TARGET) --package avro_wasm
else
	TARGET_INFO+=--package avro
endif

# The runner writes the files of __TEST_DIR__ into its test directory, so keep that out of test/sql.
TEST_SCRATCH_DIR=duckdb_unittest_tempdir
TEST_LIST=$(TEST_SCRATCH_DIR)/tests.txt
TEST_RUNNER_BASE=rm -rf $(TEST_SCRATCH_DIR) && mkdir -p $(TEST_SCRATCH_DIR) && find test/sql -name '*.test' | sort > $(TEST_LIST) && \
	$(TEST_RUNNER) --test-dir $(TEST_SCRATCH_DIR) --file-list $(TEST_LIST) $(EXTRA_EXTENSIONS_PARAM)

configure: venv platform extension_version

check_duckdb_source:
ifeq ($(DUCKDB_SOURCE),)
	$(error DUCKDB_SOURCE is not set: point it at a DuckDB source tree built with `make reldebug`)
endif

debug: check_duckdb_source build_extension_library_debug build_extension_with_metadata_debug
release: check_duckdb_source build_extension_library_release build_extension_with_metadata_release

# There is no Python package of a development build, so the tests run with the source tree's own runner
test: test_debug
test_debug: debug
	scripts/test_local.sh $(DUCKDB_SOURCE) $(DUCKDB_BUILD) build/debug/$(EXTENSION_FILENAME)
test_release: release
	scripts/test_local.sh $(DUCKDB_SOURCE) $(DUCKDB_BUILD) build/release/$(EXTENSION_FILENAME)

clean: clean_build clean_rust
clean_all: clean_configure clean
