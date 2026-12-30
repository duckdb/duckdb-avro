//! `avro_metadata(path)`, which lists the key-value metadata of a file.

use std::sync::Mutex;

use duckdb_neo::{
    DuckDBType, Result,
    bind_arguments::BindArguments,
    connection::Context,
    data_chunk::DataChunk,
    data_source::{
        DataSourceBuilder, DataSourceCallbacks, DataSourceInitGlobalCallbacks, ExecInfo,
        InitGlobalInfo,
    },
    signature::{FunctionParameter, SignatureBuilder},
    table_function::{BindFunctionHandle, TableFunctionBuilder, TableFunctionCallbacks},
    vector::{Unknown, Vector},
};

use crate::avro::PrefixError;
use crate::avro::container::FileInfo;
use crate::error::binder;
use crate::file::FileArgument;

#[derive(Debug)]
pub struct MetadataState {
    entries: Vec<(String, String)>,
    offset: Mutex<usize>,
}

#[derive(Debug)]
pub struct AvroMetadata;

impl TableFunctionCallbacks for AvroMetadata {
    type BindData = String;

    fn bind(
        &self,
        context: &Context,
        arguments: BindArguments<'_>,
        bind_handle: BindFunctionHandle<'_>,
    ) -> Result<String> {
        let varchar = String::logical_type(context)?;
        bind_handle.add_result_column("key", &varchar)?;
        bind_handle.add_result_column("value", &varchar)?;
        arguments
            .arg(0)?
            .resolved_value::<String>()?
            .flatten()
            .ok_or_else(|| binder("avro_metadata requires a constant path"))
    }
}

/// Emits the metadata entries of the file.
#[derive(Debug)]
pub struct MetadataSource;

impl DataSourceInitGlobalCallbacks for MetadataSource {
    fn init_global(
        &self,
        context: &Context,
        path: &String,
        _info: InitGlobalInfo<'_>,
    ) -> Result<MetadataState> {
        let buffer = FileArgument::from(path.clone()).read(context)?;
        let info = FileInfo::parse_header(&buffer).prefixed("Failed to read Avro file: ")?;
        let entries = info
            .metadata
            .into_iter()
            .map(|(key, value)| (key, String::from_utf8_lossy(&value).into_owned()))
            .collect();
        Ok(MetadataState {
            entries,
            offset: Mutex::new(0),
        })
    }
}

impl DataSourceCallbacks for MetadataSource {
    type BindData = String;
    type GlobalState = MetadataState;
    type LocalState = ();

    fn exec(
        &self,
        _context: &Context,
        _path: &String,
        _local_state: Option<&mut ()>,
        global_state: Option<&MetadataState>,
        output: &mut DataChunk<'_>,
        _exec_info: ExecInfo<'_>,
    ) -> Result<()> {
        let Some(state) = global_state else {
            return Ok(());
        };
        let mut offset = state
            .offset
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let count = (state.entries.len() - *offset).min(output.capacity()?);
        let rows = &state.entries[*offset..*offset + count];
        let [keys, values] = output.get_vector_array_mut([0, 1])?;
        write_strings(keys, rows.iter().map(|(key, _)| key.as_str()))?;
        write_strings(values, rows.iter().map(|(_, value)| value.as_str()))?;
        *offset += count;
        Ok(())
    }
}

fn write_strings<'t>(
    vector: Vector<'_, Unknown>,
    strings: impl ExactSizeIterator<Item = &'t str>,
) -> Result<()> {
    let mut vector = vector.cast::<String>()?;
    vector.set_size(strings.len())?;
    let mut writer = vector.writer()?;
    for (row, string) in strings.enumerate() {
        writer.set(row, string)?;
    }
    Ok(())
}

/// `avro_metadata(path)`.
pub fn table_function() -> TableFunctionBuilder<AvroMetadata, MetadataSource> {
    let signature = SignatureBuilder::new().param(FunctionParameter::new::<String>("path"));
    let source = DataSourceBuilder::new(MetadataSource).with_init_global();
    TableFunctionBuilder::new("avro_metadata", signature, AvroMetadata, source)
}
