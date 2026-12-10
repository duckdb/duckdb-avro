//! Encodes the rows of DuckDB vectors as Avro binary data, following the schema of the file.

use duckdb_neo::{
    Result,
    data_chunk::{ChildrenMut, DataChunk},
    logical_type::{LogicalType, LogicalTypeID},
    types::{
        BlobValue, DateValue, DecimalSignature, EnumIndex, HugeDecimal, List, ListIndex,
        LongDecimal, Map, ShortDecimal, Struct, TimeValue, TimestampMsValue, TimestampNsValue,
        TimestampTzNsValue, TimestampTzValue, TimestampValue, UncheckedString, Union, UuidValueRaw,
        WordDecimal,
    },
    vector::{ReadableNativeElement, Unknown, Vector, VectorReader},
};

use super::schema::{EMPTY_STRUCT_MARKER, decimal_fixed_size};
use crate::avro::binary::AvroWrite;
use crate::avro::schema::{Node, NodeId, Schema};
use crate::error::{internal, invalid_input};
use crate::logical_type::NestedLogicalType;
use crate::types::{DecimalStorage, EnumIndexWidth};

#[derive(Debug)]
enum EncoderKind {
    Null,
    Boolean,
    Integer,
    BigInt,
    Float,
    Double,
    Varchar,
    Blob,
    Date,
    Time,
    Timestamp,
    TimestampMs,
    TimestampNs,
    TimestampTz,
    TimestampTzNs,
    Uuid,
    Decimal {
        width: u32,
        size: usize,
    },
    Struct(Vec<(usize, ColumnEncoder)>),
    List(Box<ColumnEncoder>),
    Map {
        key: Box<ColumnEncoder>,
        value: Box<ColumnEncoder>,
    },
    Enum(EnumIndexWidth),
    Union(Vec<ColumnEncoder>),
}

/// How the values of one column (or nested field) are encoded: its Avro type is nullable when it is the union
/// `["null", T]`.
#[derive(Debug)]
pub struct ColumnEncoder {
    type_name: String,
    nullable: bool,
    kind: EncoderKind,
}

/// The encoders of the columns of the root record of `schema`.
pub fn column_encoders(schema: &Schema, types: &[LogicalType]) -> Result<Vec<ColumnEncoder>> {
    let Node::Record { fields, .. } = schema.node(schema.resolve(schema.root())) else {
        return Err(internal("The Avro schema of the file is not a record"));
    };
    if fields.len() != types.len() {
        return Err(internal("The Avro schema does not match the columns"));
    }
    types
        .iter()
        .zip(fields)
        .map(|(logical_type, field)| ColumnEncoder::new(logical_type, schema, field.schema))
        .collect()
}

fn schema_mismatch(logical_type: &LogicalType) -> duckdb_neo::Error {
    internal(format!(
        "The Avro schema does not match the column type {}",
        logical_type.to_text().unwrap_or_default()
    ))
}

fn non_null_branch(schema: &Schema, node: NodeId) -> (bool, NodeId) {
    let node = schema.resolve(node);
    if let Node::Union { branches } = schema.node(node)
        && let [null, value] = branches.as_slice()
        && matches!(schema.node(schema.resolve(*null)), Node::Null)
    {
        return (true, schema.resolve(*value));
    }
    (false, node)
}

fn union_branches(schema: &Schema, node: NodeId, member_count: usize) -> Option<(bool, &[NodeId])> {
    let Node::Union { branches } = schema.node(schema.resolve(node)) else {
        return None;
    };
    if branches.len() == member_count {
        return Some((false, branches));
    }
    match branches.split_first() {
        Some((null, members))
            if members.len() == member_count
                && matches!(schema.node(schema.resolve(*null)), Node::Null) =>
        {
            Some((true, members))
        }
        _ => None,
    }
}

impl ColumnEncoder {
    fn new(logical_type: &LogicalType, schema: &Schema, node: NodeId) -> Result<Self> {
        if logical_type.id()? == LogicalTypeID::Union {
            return Self::union(logical_type, schema, node);
        }

        let (nullable, node) = non_null_branch(schema, node);
        let kind = match logical_type.id()? {
            LogicalTypeID::SqlNull => EncoderKind::Null,
            LogicalTypeID::Boolean => EncoderKind::Boolean,
            LogicalTypeID::Integer => EncoderKind::Integer,
            LogicalTypeID::BigInt => EncoderKind::BigInt,
            LogicalTypeID::Float => EncoderKind::Float,
            LogicalTypeID::Double => EncoderKind::Double,
            LogicalTypeID::Varchar => EncoderKind::Varchar,
            LogicalTypeID::Blob => EncoderKind::Blob,
            LogicalTypeID::Date => EncoderKind::Date,
            LogicalTypeID::Time => EncoderKind::Time,
            LogicalTypeID::Timestamp => EncoderKind::Timestamp,
            LogicalTypeID::TimestampMs => EncoderKind::TimestampMs,
            LogicalTypeID::TimestampNs => EncoderKind::TimestampNs,
            LogicalTypeID::TimestampTz => EncoderKind::TimestampTz,
            LogicalTypeID::TimestampTzNs => EncoderKind::TimestampTzNs,
            LogicalTypeID::Uuid => EncoderKind::Uuid,
            LogicalTypeID::Decimal => EncoderKind::decimal(logical_type, schema.node(node))?,
            LogicalTypeID::Struct => EncoderKind::record(logical_type, schema, node)?,
            LogicalTypeID::List => EncoderKind::list(logical_type, schema, node)?,
            LogicalTypeID::Map => EncoderKind::map(logical_type, schema, node)?,
            LogicalTypeID::Enum => EncoderKind::enumeration(logical_type, schema.node(node))?,
            _ => return Err(schema_mismatch(logical_type)),
        };
        Ok(Self {
            type_name: logical_type.name()?.to_owned(),
            nullable,
            kind,
        })
    }

    fn union(logical_type: &LogicalType, schema: &Schema, node: NodeId) -> Result<Self> {
        let members = logical_type.struct_children()?;
        let (nullable, branches) = union_branches(schema, node, members.len())
            .ok_or_else(|| schema_mismatch(logical_type))?;
        let members = members
            .iter()
            .zip(branches)
            .map(|((_, member_type), branch)| ColumnEncoder::new(member_type, schema, *branch))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            type_name: logical_type.name()?.to_owned(),
            nullable,
            kind: EncoderKind::Union(members),
        })
    }
}

impl EncoderKind {
    fn decimal(logical_type: &LogicalType, node: &Node) -> Result<Self> {
        let Node::Fixed {
            size: fixed_size, ..
        } = node
        else {
            return Err(schema_mismatch(logical_type));
        };
        let width = DecimalSignature::from_logical_type(logical_type)?.width;
        let size = decimal_fixed_size(width)?;
        if *fixed_size != size as i64 {
            return Err(schema_mismatch(logical_type));
        }
        Ok(EncoderKind::Decimal { width, size })
    }

    fn record(logical_type: &LogicalType, schema: &Schema, node: NodeId) -> Result<Self> {
        let Node::Record { fields, .. } = schema.node(node) else {
            return Err(schema_mismatch(logical_type));
        };
        let children = logical_type
            .struct_children()?
            .into_iter()
            .enumerate()
            .filter(|(_, (name, _))| name != EMPTY_STRUCT_MARKER)
            .collect::<Vec<_>>();
        if children.len() != fields.len() {
            return Err(schema_mismatch(logical_type));
        }

        let encoders = children
            .into_iter()
            .zip(fields)
            .map(|((index, (_, child_type)), field)| {
                Ok((
                    index,
                    ColumnEncoder::new(&child_type, schema, field.schema)?,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(EncoderKind::Struct(encoders))
    }

    fn list(logical_type: &LogicalType, schema: &Schema, node: NodeId) -> Result<Self> {
        let Node::Array { items, .. } = schema.node(node) else {
            return Err(schema_mismatch(logical_type));
        };
        Ok(EncoderKind::List(Box::new(ColumnEncoder::new(
            &logical_type.type_param(0)?,
            schema,
            *items,
        )?)))
    }

    fn map(logical_type: &LogicalType, schema: &Schema, node: NodeId) -> Result<Self> {
        let Node::Array { items, .. } = schema.node(node) else {
            return Err(schema_mismatch(logical_type));
        };
        let Node::Record { fields, .. } = schema.node(schema.resolve(*items)) else {
            return Err(schema_mismatch(logical_type));
        };
        let [key, value] = fields.as_slice() else {
            return Err(schema_mismatch(logical_type));
        };
        Ok(EncoderKind::Map {
            key: Box::new(ColumnEncoder::new(
                &logical_type.type_param(0)?,
                schema,
                key.schema,
            )?),
            value: Box::new(ColumnEncoder::new(
                &logical_type.type_param(1)?,
                schema,
                value.schema,
            )?),
        })
    }

    fn enumeration(logical_type: &LogicalType, node: &Node) -> Result<Self> {
        let Node::Enum { symbols, .. } = node else {
            return Err(schema_mismatch(logical_type));
        };
        if symbols.len() != logical_type.param_count()? {
            return Err(schema_mismatch(logical_type));
        }
        Ok(EncoderKind::Enum(EnumIndexWidth::for_symbol_count(
            symbols.len(),
        )))
    }
}

/// Flattens every vector of the chunk, children included, so rows map to their physical slots one to one.
pub fn flatten_chunk(chunk: &mut DataChunk<'_>) -> Result<()> {
    for index in 0..chunk.col_count() {
        let mut vector = chunk.get_vector_at_mut::<Unknown>(index)?;
        vector.flatten()?;
        flatten_children(vector.children_mut())?;
    }
    Ok(())
}

fn flatten_children(children: Option<ChildrenMut<'_>>) -> Result<()> {
    let Some(mut children) = children else {
        return Ok(());
    };
    for index in 0..children.col_count() {
        let mut child = children.get_untyped_vector_at_mut(index)?;
        child.flatten()?;
        flatten_children(child.children_mut())?;
    }
    Ok(())
}

enum Values<'a> {
    Null,
    Boolean(VectorReader<'a, bool>),
    Integer(VectorReader<'a, i32>),
    BigInt(VectorReader<'a, i64>),
    Float(VectorReader<'a, f32>),
    Double(VectorReader<'a, f64>),
    Varchar(VectorReader<'a, UncheckedString>),
    Blob(VectorReader<'a, BlobValue>),
    Date(VectorReader<'a, DateValue>),
    Time(VectorReader<'a, TimeValue>),
    Timestamp(VectorReader<'a, TimestampValue>),
    TimestampMs(VectorReader<'a, TimestampMsValue>),
    TimestampNs(VectorReader<'a, TimestampNsValue>),
    TimestampTz(VectorReader<'a, TimestampTzValue>),
    TimestampTzNs(VectorReader<'a, TimestampTzNsValue>),
    Uuid(VectorReader<'a, UuidValueRaw>),
    ShortDecimal(VectorReader<'a, ShortDecimal>, usize),
    WordDecimal(VectorReader<'a, WordDecimal>, usize),
    LongDecimal(VectorReader<'a, LongDecimal>, usize),
    HugeDecimal(VectorReader<'a, HugeDecimal>, usize),
    Struct {
        rows: VectorReader<'a, Struct>,
        fields: Vec<ColumnReader<'a>>,
    },
    List {
        rows: VectorReader<'a, List<Unknown>>,
        items: Box<ColumnReader<'a>>,
    },
    Map {
        rows: VectorReader<'a, Map<Unknown, Unknown>>,
        entries: VectorReader<'a, Struct>,
        key: Box<ColumnReader<'a>>,
        value: Box<ColumnReader<'a>>,
    },
    Enum(EnumValues<'a>),
    Union {
        rows: VectorReader<'a, Union>,
        tags: VectorReader<'a, u8>,
        members: Vec<ColumnReader<'a>>,
    },
}

impl<'a> Values<'a> {
    fn decimal(vector: &'a Vector<'a, Unknown>, width: u32, size: usize) -> Result<Self> {
        // The width is at most 38 here: wider DECIMALs have no fixed size
        Ok(
            match DecimalStorage::for_width(width).unwrap_or(DecimalStorage::Huge) {
                DecimalStorage::Short => Values::ShortDecimal(reader(vector)?, size),
                DecimalStorage::Word => Values::WordDecimal(reader(vector)?, size),
                DecimalStorage::Long => Values::LongDecimal(reader(vector)?, size),
                DecimalStorage::Huge => Values::HugeDecimal(reader(vector)?, size),
            },
        )
    }
}

/// The rows of one (flat) vector, read to be encoded with its column's encoder.
pub struct ColumnReader<'a> {
    encoder: &'a ColumnEncoder,
    values: Values<'a>,
}

fn reader<'a, T: ReadableNativeElement>(
    vector: &'a Vector<'a, Unknown>,
) -> Result<VectorReader<'a, T>> {
    vector.cast_ref::<T>()?.reader()
}

fn child<'a>(vector: &'a Vector<'a, Unknown>, index: usize) -> Result<&'a Vector<'a, Unknown>> {
    vector
        .children()
        .ok_or_else(|| internal("Nested vector has no children"))?
        .get_untyped_vector_at(index)
}

/// The dictionary indices of an ENUM vector, in the integer its dictionary size picks.
enum EnumValues<'a> {
    U8(VectorReader<'a, EnumIndex<u8>>),
    U16(VectorReader<'a, EnumIndex<u16>>),
    U32(VectorReader<'a, EnumIndex<u32>>),
}

impl<'a> EnumValues<'a> {
    fn new(vector: &'a Vector<'a, Unknown>, width: EnumIndexWidth) -> Result<Self> {
        Ok(match width {
            EnumIndexWidth::U8 => Self::U8(reader(vector)?),
            EnumIndexWidth::U16 => Self::U16(reader(vector)?),
            EnumIndexWidth::U32 => Self::U32(reader(vector)?),
        })
    }

    fn get(&self, row: usize) -> Result<Option<u32>> {
        Ok(match self {
            Self::U8(values) => values.get(row)?.map(|index| index.index()),
            Self::U16(values) => values.get(row)?.map(|index| index.index()),
            Self::U32(values) => values.get(row)?.map(|index| index.index()),
        })
    }
}

trait AvroElement: ReadableNativeElement + 'static {
    fn write_avro(value: Self::Ref<'_>, out: &mut Vec<u8>);
}

macro_rules! avro_elements {
    ($($element:ty => |$value:ident, $out:ident| $write:expr;)*) => {
        $(impl AvroElement for $element {
            fn write_avro($value: Self::Ref<'_>, $out: &mut Vec<u8>) {
                $write
            }
        })*
    };
}

avro_elements! {
    bool => |value, out| out.write_boolean(*value);
    i32 => |value, out| out.write_int(*value);
    i64 => |value, out| out.write_long(*value);
    f32 => |value, out| out.write_float(*value);
    f64 => |value, out| out.write_double(*value);
    UncheckedString => |value, out| out.write_bytes(value.as_bytes());
    BlobValue => |value, out| out.write_bytes(value);
    DateValue => |value, out| out.write_int(value.0);
    TimeValue => |value, out| out.write_long(value.0);
    TimestampValue => |value, out| out.write_long(value.0);
    TimestampMsValue => |value, out| out.write_long(value.0);
    TimestampNsValue => |value, out| out.write_long(value.0);
    TimestampTzValue => |value, out| out.write_long(value.0);
    TimestampTzNsValue => |value, out| out.write_long(value.0);
    UuidValueRaw => |value, out| out.extend_from_slice(&value.to_bytes());
}

trait DecimalElement: ReadableNativeElement + 'static {
    fn unscaled(value: Self::Ref<'_>) -> i128;
}

macro_rules! decimal_elements {
    ($($element:ty),*) => {
        $(impl DecimalElement for $element {
            fn unscaled(value: Self::Ref<'_>) -> i128 {
                value.0.into()
            }
        })*
    };
}

decimal_elements!(ShortDecimal, WordDecimal, LongDecimal, HugeDecimal);

fn write_decimal(out: &mut Vec<u8>, value: i128, size: usize) {
    let bytes = value.to_be_bytes();
    out.extend_from_slice(&bytes[bytes.len() - size..]);
}

impl<'a> ColumnReader<'a> {
    /// Prepares reading `vector` with `encoder`.
    pub fn new(encoder: &'a ColumnEncoder, vector: &'a Vector<'a, Unknown>) -> Result<Self> {
        let values = match &encoder.kind {
            EncoderKind::Null => Values::Null,
            EncoderKind::Boolean => Values::Boolean(reader(vector)?),
            EncoderKind::Integer => Values::Integer(reader(vector)?),
            EncoderKind::BigInt => Values::BigInt(reader(vector)?),
            EncoderKind::Float => Values::Float(reader(vector)?),
            EncoderKind::Double => Values::Double(reader(vector)?),
            EncoderKind::Varchar => Values::Varchar(reader(vector)?),
            EncoderKind::Blob => Values::Blob(reader(vector)?),
            EncoderKind::Date => Values::Date(reader(vector)?),
            EncoderKind::Time => Values::Time(reader(vector)?),
            EncoderKind::Timestamp => Values::Timestamp(reader(vector)?),
            EncoderKind::TimestampMs => Values::TimestampMs(reader(vector)?),
            EncoderKind::TimestampNs => Values::TimestampNs(reader(vector)?),
            EncoderKind::TimestampTz => Values::TimestampTz(reader(vector)?),
            EncoderKind::TimestampTzNs => Values::TimestampTzNs(reader(vector)?),
            EncoderKind::Uuid => Values::Uuid(reader(vector)?),
            EncoderKind::Decimal { width, size } => Values::decimal(vector, *width, *size)?,
            EncoderKind::Struct(fields) => Values::Struct {
                rows: reader(vector)?,
                fields: fields
                    .iter()
                    .map(|(index, field)| ColumnReader::new(field, child(vector, *index)?))
                    .collect::<Result<_>>()?,
            },
            EncoderKind::List(items) => Values::List {
                rows: reader(vector)?,
                items: Box::new(ColumnReader::new(items, child(vector, 0)?)?),
            },
            EncoderKind::Map { key, value } => {
                let entries = child(vector, 0)?;
                Values::Map {
                    rows: reader(vector)?,
                    entries: reader(entries)?,
                    key: Box::new(ColumnReader::new(key, child(entries, 0)?)?),
                    value: Box::new(ColumnReader::new(value, child(entries, 1)?)?),
                }
            }
            EncoderKind::Enum(width) => Values::Enum(EnumValues::new(vector, *width)?),
            // A UNION vector holds its tags in the first child, and its members after it.
            EncoderKind::Union(members) => Values::Union {
                rows: reader(vector)?,
                tags: reader(child(vector, 0)?)?,
                members: members
                    .iter()
                    .enumerate()
                    .map(|(index, member)| ColumnReader::new(member, child(vector, index + 1)?))
                    .collect::<Result<_>>()?,
            },
        };
        Ok(Self { encoder, values })
    }

    fn write_null(&self, out: &mut Vec<u8>) -> Result<()> {
        if self.encoder.nullable {
            out.write_long(0);
        } else if !matches!(self.encoder.kind, EncoderKind::Null) {
            return Err(non_nullable_error(&self.encoder.type_name));
        }
        Ok(())
    }

    fn write<V>(
        &self,
        value: Option<V>,
        out: &mut Vec<u8>,
        write: impl FnOnce(&mut Vec<u8>, V) -> Result<()>,
    ) -> Result<()> {
        let Some(value) = value else {
            return self.write_null(out);
        };
        if self.encoder.nullable {
            out.write_long(1);
        }
        write(out, value)
    }

    fn write_element<T: AvroElement>(
        &self,
        values: &VectorReader<'_, T>,
        row: usize,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        self.write(values.get(row)?, out, |out, value| {
            T::write_avro(value, out);
            Ok(())
        })
    }

    fn write_decimal_element<T: DecimalElement>(
        &self,
        values: &VectorReader<'_, T>,
        size: usize,
        row: usize,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        self.write(values.get(row)?, out, |out, value| {
            write_decimal(out, T::unscaled(value), size);
            Ok(())
        })
    }

    /// Appends the encoding of `row`.
    pub fn encode(&self, row: usize, out: &mut Vec<u8>) -> Result<()> {
        match &self.values {
            Values::Null => self.write_null(out),
            Values::Boolean(values) => self.write_element(values, row, out),
            Values::Integer(values) => self.write_element(values, row, out),
            Values::BigInt(values) => self.write_element(values, row, out),
            Values::Float(values) => self.write_element(values, row, out),
            Values::Double(values) => self.write_element(values, row, out),
            Values::Varchar(values) => self.write_element(values, row, out),
            Values::Blob(values) => self.write_element(values, row, out),
            Values::Date(values) => self.write_element(values, row, out),
            Values::Time(values) => self.write_element(values, row, out),
            Values::Timestamp(values) => self.write_element(values, row, out),
            Values::TimestampMs(values) => self.write_element(values, row, out),
            Values::TimestampNs(values) => self.write_element(values, row, out),
            Values::TimestampTz(values) => self.write_element(values, row, out),
            Values::TimestampTzNs(values) => self.write_element(values, row, out),
            Values::Uuid(values) => self.write_element(values, row, out),
            Values::ShortDecimal(values, size) => {
                self.write_decimal_element(values, *size, row, out)
            }
            Values::WordDecimal(values, size) => {
                self.write_decimal_element(values, *size, row, out)
            }
            Values::LongDecimal(values, size) => {
                self.write_decimal_element(values, *size, row, out)
            }
            Values::HugeDecimal(values, size) => {
                self.write_decimal_element(values, *size, row, out)
            }
            Values::Struct { rows, fields } => self.write(rows.get(row)?, out, |out, ()| {
                for field in fields {
                    field.encode(row, out)?;
                }
                Ok(())
            }),
            Values::List { rows, items } => self.write(rows.get(row)?, out, |out, entry| {
                write_items(out, entry, |item, out| items.encode(item, out))
            }),
            Values::Map {
                rows,
                entries,
                key,
                value,
            } => self.write(rows.get(row)?, out, |out, entry| {
                write_items(out, entry, |item, out| {
                    if entries.is_null(item)? {
                        return Err(non_nullable_error("STRUCT"));
                    }
                    key.encode(item, out)?;
                    value.encode(item, out)
                })
            }),
            Values::Enum(values) => self.write(values.get(row)?, out, |out, index| {
                out.write_long(i64::from(index));
                Ok(())
            }),
            Values::Union {
                rows,
                tags,
                members,
            } => self.encode_union(rows, tags, members, row, out),
        }
    }

    fn encode_union(
        &self,
        rows: &VectorReader<'_, Union>,
        tags: &VectorReader<'_, u8>,
        members: &[ColumnReader<'_>],
        row: usize,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        let tag = match tags.get(row)? {
            Some(tag) if !rows.is_null(row)? => *tag,
            _ => return self.write_null(out),
        };
        let member = members.get(usize::from(tag)).ok_or_else(|| {
            internal(format!(
                "UNION tag {tag} beyond the {} members",
                members.len()
            ))
        })?;
        out.write_long(i64::from(tag) + i64::from(self.encoder.nullable));
        member.encode(row, out)
    }
}

// An array or map is one block of all its items, then the empty block that ends it.
fn write_items(
    out: &mut Vec<u8>,
    entry: ListIndex,
    mut write_item: impl FnMut(usize, &mut Vec<u8>) -> Result<()>,
) -> Result<()> {
    let (offset, length) = entry_range(entry)?;
    if length > 0 {
        out.write_long(entry.length() as i64);
    }
    for item in offset..offset + length {
        write_item(item, out)?;
    }
    out.write_long(0);
    Ok(())
}

fn entry_range(entry: ListIndex) -> Result<(usize, usize)> {
    let offset =
        usize::try_from(entry.offset()).map_err(|_| internal("LIST offset out of range"))?;
    let length =
        usize::try_from(entry.length()).map_err(|_| internal("LIST length out of range"))?;
    offset
        .checked_add(length)
        .ok_or_else(|| internal("LIST entry out of range"))?;
    Ok((offset, length))
}

fn non_nullable_error(type_name: &str) -> duckdb_neo::Error {
    invalid_input(format!(
        "Cannot insert NULL to non-nullable field of type {type_name}"
    ))
}
