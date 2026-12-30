//! Writes the object container file of one `COPY ... TO (FORMAT AVRO)` output file.

use duckdb_neo::{
    Result,
    column_data_collection::ColumnDataCollection,
    connection::Context,
    file::{File, FileBuilder, FileSystem},
    vector::Unknown,
};

use super::encoder::{ColumnEncoder, ColumnReader, flatten_chunk};
use crate::avro::codec::Codec;
use crate::avro::container::{ContainerWriter, generate_sync};
use crate::error::invalid_input;

/// The file being written and its current block; every chunk of rows is written as one block.
pub struct AvroFileWriter {
    file: File,
    container: ContainerWriter,
    block: Vec<u8>,
    block_rows: u64,
    output: Vec<u8>,
    bytes_written: usize,
    row_count: usize,
}

impl AvroFileWriter {
    /// Creates the file at `path` and writes its header.
    pub fn create(
        context: &Context,
        path: &str,
        schema_json: &str,
        codec: Codec,
        metadata: &[(String, String)],
    ) -> Result<Self> {
        let file_system = FileSystem::new(context)?;
        let file = FileBuilder::new(&file_system, path)?
            .write()
            .create_new()
            .open()?;
        let mut writer = Self {
            file,
            container: ContainerWriter::new(codec, generate_sync()),
            block: Vec::new(),
            block_rows: 0,
            output: Vec::new(),
            bytes_written: 0,
            row_count: 0,
        };
        writer
            .container
            .write_header(&mut writer.output, schema_json, metadata);
        writer.write_output()?;
        Ok(writer)
    }

    /// The number of bytes written to the file so far.
    pub fn bytes_written(&self) -> usize {
        self.bytes_written
    }

    /// The number of rows written to the file so far.
    pub fn row_count(&self) -> usize {
        self.row_count
    }

    /// Encodes the rows of `input` with `columns`, one block per chunk.
    pub fn write_rows(
        &mut self,
        context: &Context,
        columns: &[ColumnEncoder],
        input: &ColumnDataCollection<'_>,
    ) -> Result<()> {
        let mut scan = input.to_scan(context)?;
        let mut row = Vec::new();
        while let Some(mut chunk) = scan.next_chunk_mut()? {
            flatten_chunk(&mut chunk)?;
            let mut readers = Vec::with_capacity(columns.len());
            for (index, column) in columns.iter().enumerate() {
                readers.push(ColumnReader::new(
                    column,
                    chunk.get_vector_at::<Unknown>(index)?,
                )?);
            }

            let row_count = chunk.row_count()?;
            for index in 0..row_count {
                row.clear();
                for reader in &readers {
                    reader.encode(index, &mut row)?;
                }
                self.append_row(&row);
            }
            self.finish_chunk(row_count)?;
        }
        Ok(())
    }

    /// Closes the file.
    pub fn close(&self) -> Result<()> {
        self.file.close()
    }

    fn append_row(&mut self, encoded: &[u8]) {
        self.block.extend_from_slice(encoded);
        self.block_rows += 1;
    }

    fn finish_chunk(&mut self, rows: usize) -> Result<()> {
        if self.block_rows > 0 {
            self.write_block()?;
        }
        self.row_count += rows;
        Ok(())
    }

    fn write_block(&mut self) -> Result<()> {
        self.container
            .write_block(&mut self.output, self.block_rows, &self.block)?;
        self.block.clear();
        self.block_rows = 0;
        self.write_output()
    }

    fn write_output(&mut self) -> Result<()> {
        let result = self.write_all();
        self.output.clear();
        result
    }

    fn write_all(&mut self) -> Result<()> {
        let mut data = self.output.as_slice();
        while !data.is_empty() {
            let written = self.file.write(data)?.min(data.len());
            if written == 0 {
                return Err(invalid_input("Could not write to the Avro file"));
            }
            data = &data[written..];
            self.bytes_written += written;
        }
        Ok(())
    }
}
