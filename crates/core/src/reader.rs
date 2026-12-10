//! `read_single_avro_file`, which reads one Avro object container file, and `read_avro`, the multi-file function on
//! top of it that adds globbing, lists of files, `filename`, `union_by_name`, hive partitioning and the like.
//!
//! A file is read into memory and its blocks are indexed at bind time; the scan then hands out a run of consecutive
//! blocks holding at least a chunk of rows per batch, so a single file is read by several threads in parallel.

use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use duckdb_neo::{
    Result, ToValue,
    bind_arguments::BindArguments,
    connection::Context,
    data_chunk::DataChunk,
    data_source::{
        DataSourceBuilder, DataSourceCallbacks, DataSourceClaimBatchCallbacks,
        DataSourceInitGlobalCallbacks, DataSourceInitLocalCallbacks, ExecInfo, InitGlobalInfo,
        InitLocalInfo,
    },
    logical_type::LogicalTypeID,
    multi_file::MultiFileFunctionBuilder,
    signature::{FunctionParameter, SignatureBuilder},
    table_function::{
        BindFunctionHandle, BindInfoApi, ColumnIndex, TableFunctionBuilder, TableFunctionCallbacks,
        TableGetBindInfoCallbacks,
    },
    types::Any,
    vector::Unknown,
};

use crate::avro::binary::Decoder;
use crate::avro::codec::Codec;
use crate::avro::container::{BlockInfo, FileInfo};
use crate::decode::{Column, fill_vector, read_union_branch, skip};
use crate::error::{binder, internal, invalid_input};
use crate::file::FileArgument;
use crate::types::{AvroColumn, AvroKind, AvroType, transform_schema};

const SINGLE_FILE_FUNCTION: &str = "read_single_avro_file";
const BATCH_ROWS: u64 = 2048;

/// An Avro object container file, read into memory.
#[derive(Debug)]
pub struct AvroFile {
    buffer: Vec<u8>,
    info: FileInfo,
    avro_type: Arc<AvroType>,
    // A record root has its fields pulled up into the columns.
    root_is_struct: bool,
    columns: Vec<AvroColumn>,
    // Writers may put very few rows in a block, so small blocks are scanned together.
    batches: Vec<Range<usize>>,
}

impl AvroFile {
    fn open(context: &Context, file: &FileArgument) -> Result<AvroFile> {
        let buffer = file.read(context)?;
        let info = FileInfo::parse(&buffer)?;
        let schema = &info.schema;
        let root_name = schema
            .node(schema.root())
            .name_and_namespace()
            .map_or("avro_schema", |(name, _)| name)
            .to_owned();
        let avro_type = transform_schema(schema, schema.root())?;
        let root = avro_type.to_column(context, &root_name)?;
        let root_is_struct = root.logical_type.id()? == LogicalTypeID::Struct;
        let columns = if root_is_struct {
            root.children
        } else {
            vec![root]
        };
        let batches = group_blocks(&info.blocks);
        Ok(AvroFile {
            buffer,
            info,
            avro_type: Arc::new(avro_type),
            root_is_struct,
            columns,
            batches,
        })
    }
}

fn group_blocks(blocks: &[BlockInfo]) -> Vec<Range<usize>> {
    let mut batches = Vec::new();
    let mut start = 0;
    let mut rows = 0;
    for (index, block) in blocks.iter().enumerate() {
        rows += block.object_count;
        if rows >= BATCH_ROWS {
            batches.push(start..index + 1);
            start = index + 1;
            rows = 0;
        }
    }
    if start < blocks.len() {
        batches.push(start..blocks.len());
    }
    batches
}

#[derive(Debug)]
enum RowReader {
    Value(Column),
    // The record may be wrapped in unions with NULL; fields that are not projected are skipped.
    Record {
        root: Arc<AvroType>,
        fields: Vec<Option<usize>>,
        columns: Vec<Column>,
    },
}

impl RowReader {
    fn new(file: &AvroFile, column_ids: &[usize]) -> Result<RowReader> {
        if !file.root_is_struct {
            if column_ids.iter().any(|column_id| *column_id != 0) {
                return Err(invalid_input(format!(
                    "Invalid column indexes {column_ids:?}"
                )));
            }
            return Ok(RowReader::Value(Column::new(&file.avro_type)?));
        }

        let record = root_record(&file.avro_type);
        let mut fields = vec![None; record.children.len()];
        let mut columns = Vec::with_capacity(column_ids.len());
        for (output, column_id) in column_ids.iter().enumerate() {
            let slot = fields
                .get_mut(*column_id)
                .ok_or_else(|| invalid_input(format!("Invalid column index {column_id}")))?;
            *slot = Some(output);
            columns.push(Column::new(&record.children[*column_id].1)?);
        }
        Ok(RowReader::Record {
            root: file.avro_type.clone(),
            fields,
            columns,
        })
    }

    fn columns(&self) -> &[Column] {
        match self {
            RowReader::Value(column) => std::slice::from_ref(column),
            RowReader::Record { columns, .. } => columns,
        }
    }

    fn clear(&mut self) {
        match self {
            RowReader::Value(column) => column.clear(),
            RowReader::Record { columns, .. } => columns.iter_mut().for_each(Column::clear),
        }
    }

    fn read_row(&mut self, decoder: &mut Decoder<'_>) -> Result<()> {
        let (root, fields, columns) = match self {
            RowReader::Value(column) => return column.read(decoder),
            RowReader::Record {
                root,
                fields,
                columns,
            } => (root, fields, columns),
        };
        let mut record: &AvroType = root;
        while record.kind == AvroKind::Union {
            let branch = read_union_branch(decoder, record.children.len())?;
            record = &record.children[branch].1;
            if record.type_id == LogicalTypeID::SqlNull {
                columns.iter_mut().for_each(Column::push_null);
                return Ok(());
            }
        }
        for (field, (_, field_type)) in record.children.iter().enumerate() {
            match fields[field] {
                Some(output) => columns[output].read(decoder)?,
                None => skip(field_type, decoder)?,
            }
        }
        Ok(())
    }
}

fn root_record(root: &AvroType) -> &AvroType {
    let mut record = root;
    while record.kind == AvroKind::Union {
        let branch = record
            .single_member_branch()
            .expect("a STRUCT root has one member");
        record = &record.children[branch].1;
    }
    record
}

#[derive(Debug, Clone, Copy)]
enum BlockData {
    File { offset: usize, size: usize },
    Scratch { size: usize },
}

/// The scan of one thread: it reads the batches of blocks it claims, one at a time.
#[derive(Debug)]
pub struct ScanState {
    rows: RowReader,
    blocks: Range<usize>,
    block: Option<(BlockInfo, BlockData)>,
    scratch: Vec<u8>,
    position: usize,
    rows_read: u64,
}

impl ScanState {
    fn new(rows: RowReader) -> Self {
        ScanState {
            rows,
            blocks: 0..0,
            block: None,
            scratch: Vec::new(),
            position: 0,
            rows_read: 0,
        }
    }

    fn select_block(&mut self, file: &AvroFile, block: &BlockInfo) -> Result<BlockData> {
        if file.info.codec == Codec::Null {
            return Ok(BlockData::File {
                offset: block.offset,
                size: block.size,
            });
        }

        let size = file
            .info
            .decode_block(&file.buffer, block, &mut self.scratch)?
            .len();
        Ok(BlockData::Scratch { size })
    }

    fn scan(&mut self, file: &AvroFile, output: &mut DataChunk<'_>) -> Result<()> {
        self.rows.clear();
        let capacity = output.capacity()?;
        let mut count = 0;
        while count < capacity {
            let Some((block, data)) = self.current_block(file)? else {
                break;
            };
            let bytes = match data {
                BlockData::File { offset, size } => &file.buffer[offset..offset + size],
                BlockData::Scratch { size } => &self.scratch[..size],
            };
            let mut decoder = Decoder::new(&bytes[self.position..]);
            while count < capacity && self.rows_read < block.object_count {
                if let Err(error) = self.rows.read_row(&mut decoder) {
                    // Running out of data at a value boundary is what avro-c reports as the block ending early
                    if decoder.is_empty() && decoder.ran_out() {
                        return Err(invalid_input(
                            "Avro file block ended before its declared object count",
                        ));
                    }
                    return Err(error);
                }
                self.rows_read += 1;
                count += 1;
            }
            self.position += decoder.position();
            if self.rows_read == block.object_count {
                if !decoder.is_empty() {
                    return Err(invalid_input("Avro file block contains trailing data"));
                }
                self.block = None;
            }
        }
        self.fill(output, count)
    }

    // The block being read, or the next one the scan claimed when the last one is done.
    fn current_block(&mut self, file: &AvroFile) -> Result<Option<(BlockInfo, BlockData)>> {
        if let Some(selected) = self.block {
            return Ok(Some(selected));
        }

        let Some(index) = self.blocks.next() else {
            return Ok(None);
        };
        let block = file.info.blocks[index];
        let data = self.select_block(file, &block)?;
        self.block = Some((block, data));
        self.position = 0;
        self.rows_read = 0;
        Ok(Some((block, data)))
    }

    fn fill(&self, output: &mut DataChunk<'_>, count: usize) -> Result<()> {
        for (index, column) in self.rows.columns().iter().enumerate() {
            let mut vector = output.get_vector_at_mut::<Unknown>(index)?;
            vector.set_size(count)?;
            fill_vector(vector, column)?;
        }
        Ok(())
    }
}

/// Binds `read_single_avro_file`.
#[derive(Debug)]
pub struct AvroScan;

impl TableFunctionCallbacks for AvroScan {
    type BindData = AvroFile;

    fn bind(
        &self,
        context: &Context,
        arguments: BindArguments<'_>,
        bind_handle: BindFunctionHandle<'_>,
    ) -> Result<AvroFile> {
        // The file is a path, or a file struct that also holds the options to open it with - e.g. its size, as
        // globbing a remote store reported it
        let file = arguments.arg(0)?.value()?.ok_or_else(|| {
            binder(format!(
                "{SINGLE_FILE_FUNCTION} requires a constant file argument"
            ))
        })?;
        let file = AvroFile::open(context, &FileArgument::try_from(&file)?)?;

        for column in &file.columns {
            bind_handle.add_result_column(&column.name, &column.logical_type)?;
        }
        Ok(file)
    }
}

/// Reads the batches of blocks of one file, which the threads claim one at a time.
#[derive(Debug)]
pub struct AvroScanSource;

impl DataSourceCallbacks for AvroScanSource {
    type BindData = AvroFile;
    type GlobalState = AtomicUsize;
    type LocalState = ScanState;

    fn exec(
        &self,
        _context: &Context,
        bind_data: &AvroFile,
        local_state: Option<&mut ScanState>,
        _global_state: Option<&AtomicUsize>,
        output: &mut DataChunk<'_>,
        _exec_info: ExecInfo<'_>,
    ) -> Result<()> {
        match local_state {
            Some(state) => state.scan(bind_data, output),
            None => Ok(()),
        }
    }
}

impl DataSourceInitGlobalCallbacks for AvroScanSource {
    fn init_global(
        &self,
        _context: &Context,
        bind_data: &AvroFile,
        info: InitGlobalInfo<'_>,
    ) -> Result<AtomicUsize> {
        if let Some(threads) = NonZeroUsize::new(bind_data.batches.len()) {
            info.set_max_threads(threads)?;
        }
        Ok(AtomicUsize::new(0))
    }
}

impl DataSourceInitLocalCallbacks for AvroScanSource {
    fn init_local(
        &self,
        _context: &Context,
        bind_data: &AvroFile,
        _global_state: Option<&AtomicUsize>,
        info: InitLocalInfo<'_>,
    ) -> Result<ScanState> {
        let column_ids = (0..info.count()?)
            .map(|index| match info.get_column_index(index)? {
                ColumnIndex::Declared(column) => Ok(column),
                ColumnIndex::Virtual(column) => {
                    Err(internal(format!("Unsupported virtual column {column:?}")))
                }
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(ScanState::new(RowReader::new(bind_data, &column_ids)?))
    }
}

impl DataSourceClaimBatchCallbacks for AvroScanSource {
    fn claim_batch(
        &self,
        _context: &Context,
        bind_data: &AvroFile,
        local_state: Option<&mut ScanState>,
        global_state: Option<&AtomicUsize>,
    ) -> Result<bool> {
        let (Some(next_batch), Some(state)) = (global_state, local_state) else {
            return Ok(false);
        };
        let index = next_batch.fetch_add(1, Ordering::Relaxed);
        let Some(blocks) = bind_data.batches.get(index) else {
            return Ok(false);
        };
        state.blocks = blocks.clone();
        state.block = None;
        Ok(true)
    }
}

fn set_column_identifiers(
    api: &BindInfoApi<'_>,
    context: &Context,
    column: &AvroColumn,
    column_index: usize,
    child_path: &mut Vec<u64>,
) -> Result<()> {
    if let Some(field_id) = column.field_id {
        api.set_column_identifier(column_index, child_path, &field_id.value(context)?)?;
    }
    // A MAP addresses its keys and values directly, without the key/value STRUCT in between
    let children = if column.logical_type.id()? == LogicalTypeID::Map {
        &column.children[0].children
    } else {
        &column.children
    };
    for (index, child) in children.iter().enumerate() {
        child_path.push(index as u64);
        set_column_identifiers(api, context, child, column_index, child_path)?;
        child_path.pop();
    }
    Ok(())
}

impl TableGetBindInfoCallbacks for AvroScan {
    /// Describes the file: the field ids of its columns, and its key-value metadata as options - which a multi-file
    /// reader exposes as the metadata of the reader of the file.
    fn bind_info(
        &self,
        context: &Context,
        bind_data: &AvroFile,
        api: BindInfoApi<'_>,
    ) -> Result<()> {
        for (index, column) in bind_data.columns.iter().enumerate() {
            set_column_identifiers(&api, context, column, index, &mut Vec::new())?;
        }
        for (key, value) in &bind_data.info.metadata {
            let value = String::from_utf8_lossy(value);
            api.set_option(key, &value.as_ref().value(context)?)?;
        }
        Ok(())
    }
}

/// `read_single_avro_file(file)`, which reads a single file given as a path or as a file struct.
pub fn single_file_function() -> TableFunctionBuilder<AvroScan, AvroScanSource> {
    let signature = SignatureBuilder::new().param(FunctionParameter::new::<Any>("file"));
    let source = DataSourceBuilder::new(AvroScanSource)
        .with_init_global()
        .with_init_local()
        .with_claim_batch();
    TableFunctionBuilder::new(SINGLE_FILE_FUNCTION, signature, AvroScan, source)
        .with_projection_pushdown(true)
        .with_get_bind_info()
}

/// `read_avro`, the multi-file function on top of `read_single_avro_file`.
pub fn multi_file_function() -> MultiFileFunctionBuilder {
    MultiFileFunctionBuilder::new("read_avro", SINGLE_FILE_FUNCTION).reader_type("Avro")
}
