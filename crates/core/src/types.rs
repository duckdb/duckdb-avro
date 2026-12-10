//! How Avro schemas map onto DuckDB types.
//!
//! An Avro schema is first converted into an [`AvroType`] tree, which keeps what is needed to decode values, and then
//! into the [`AvroColumn`]s DuckDB sees. Unions with NULL get special treatment: the NULL does not become a union
//! member, and a union that is left with a single member is replaced by that member.

use duckdb_neo::{
    Parameters, QueryParameter, Result,
    connection::Context,
    logical_type::{LogicalType, LogicalTypeID},
};

use crate::avro::schema::{Node, NodeId, Schema};
use crate::error::{internal, invalid_configuration, invalid_input};

/// The kind of an Avro schema node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AvroKind {
    Null,
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Bytes,
    String,
    Record,
    Enum,
    Fixed,
    Array,
    Map,
    Union,
}

/// How the values of a primitive are converted on the way into DuckDB.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Conversion {
    None,
    /// `time-millis`: range-checked milliseconds, scaled to microseconds.
    TimeMillis,
    /// `time-micros`: range-checked microseconds.
    TimeMicros,
    /// `timestamp-millis` and `local-timestamp-millis`: scaled to microseconds, the infinities kept.
    TimestampMillis,
    /// A `uuid` string, parsed from its text form.
    UuidText,
    /// A `duration` fixed(12): months, days and milliseconds.
    Duration,
}

/// The integer DuckDB stores the values of a DECIMAL in, which its width picks.
#[derive(Debug, Clone, Copy)]
pub(crate) enum DecimalStorage {
    Short,
    Word,
    Long,
    Huge,
}

impl DecimalStorage {
    /// `None` for widths beyond the widest DECIMAL.
    pub(crate) fn for_width(width: u32) -> Option<Self> {
        match width {
            0..=4 => Some(Self::Short),
            5..=9 => Some(Self::Word),
            10..=18 => Some(Self::Long),
            19..=38 => Some(Self::Huge),
            _ => None,
        }
    }
}

/// The integer DuckDB stores the dictionary indices of an ENUM in, which its symbol count picks.
#[derive(Debug, Clone, Copy)]
pub(crate) enum EnumIndexWidth {
    U8,
    U16,
    U32,
}

impl EnumIndexWidth {
    pub(crate) fn for_symbol_count(count: usize) -> Self {
        if count <= usize::from(u8::MAX) {
            Self::U8
        } else if count <= usize::from(u16::MAX) {
            Self::U16
        } else {
            Self::U32
        }
    }
}

/// An Avro schema node, together with the DuckDB type it is read as.
#[derive(Debug, Clone)]
pub struct AvroType {
    pub kind: AvroKind,
    pub type_id: LogicalTypeID,
    pub children: Vec<(String, AvroType)>,
    /// The DuckDB union member of each union branch, `None` for the NULL branches.
    pub union_members: Vec<Option<usize>>,
    pub field_id: Option<i32>,
    pub conversion: Conversion,
    pub decimal_width: u8,
    pub decimal_scale: u8,
    pub enum_symbols: Vec<String>,
    pub fixed_size: usize,
    /// The fewest bytes a value of this type is encoded in, which bounds how many items a block can claim to hold.
    pub min_size: usize,
}

impl AvroType {
    fn new(kind: AvroKind, type_id: LogicalTypeID) -> Self {
        AvroType {
            kind,
            type_id,
            children: Vec::new(),
            union_members: Vec::new(),
            field_id: None,
            conversion: Conversion::None,
            decimal_width: 0,
            decimal_scale: 0,
            enum_symbols: Vec::new(),
            fixed_size: 0,
            min_size: 0,
        }
    }

    fn with_conversion(kind: AvroKind, type_id: LogicalTypeID, conversion: Conversion) -> Self {
        let mut result = AvroType::new(kind, type_id);
        result.conversion = conversion;
        result
    }

    fn decimal(kind: AvroKind, precision: u8, scale: u8) -> Self {
        let mut result = AvroType::new(kind, LogicalTypeID::Decimal);
        result.decimal_width = precision;
        result.decimal_scale = scale;
        result
    }

    /// The number of union branches that are not NULL.
    pub fn non_null_member_count(&self) -> usize {
        self.union_members.iter().flatten().count()
    }

    /// The branch of the only union member that is not NULL.
    pub fn single_member_branch(&self) -> Option<usize> {
        self.union_members.iter().position(Option::is_some)
    }
}

/// A column (or nested field) as DuckDB sees it. The children mirror the layout of the vector: the fields of a STRUCT,
/// the element of a LIST, the key/value STRUCT of a MAP and the members of a UNION.
#[derive(Debug, Clone)]
pub struct AvroColumn {
    pub name: String,
    pub logical_type: LogicalType,
    pub children: Vec<AvroColumn>,
    pub field_id: Option<i32>,
}

impl AvroColumn {
    fn new(name: impl Into<String>, logical_type: LogicalType) -> Self {
        AvroColumn {
            name: name.into(),
            logical_type,
            children: Vec::new(),
            field_id: None,
        }
    }
}

const MAX_DECIMAL_PRECISION: i64 = 38;

enum LogicalKind {
    Date,
    TimeMillis,
    TimeMicros,
    TimestampMillis { utc: bool },
    TimestampMicros { utc: bool },
    TimestampNanos { utc: bool },
    LocalTimestampMillis,
    LocalTimestampMicros,
    LocalTimestampNanos,
    Decimal { precision: u8, scale: u8 },
    Uuid,
    Duration,
}

impl LogicalKind {
    fn of(node: &Node) -> Option<LogicalKind> {
        // Unknown logical types and invalid decimals are ignored, as the specification asks: the underlying
        // type is read
        let utc = matches!(
            node,
            Node::Long {
                adjust_to_utc: Some(true),
                ..
            }
        );
        let annotation = node.annotation()?;
        Some(match annotation.logical_type.as_deref()? {
            "date" => LogicalKind::Date,
            "decimal" => {
                let precision = annotation.precision?;
                let scale = annotation.scale.unwrap_or(0);
                if !(1..=MAX_DECIMAL_PRECISION).contains(&precision)
                    || !(0..=precision).contains(&scale)
                {
                    return None;
                }
                LogicalKind::Decimal {
                    precision: precision as u8,
                    scale: scale as u8,
                }
            }
            "time-millis" => LogicalKind::TimeMillis,
            "time-micros" => LogicalKind::TimeMicros,
            "timestamp-millis" => LogicalKind::TimestampMillis { utc },
            "timestamp-micros" => LogicalKind::TimestampMicros { utc },
            "timestamp-nanos" => LogicalKind::TimestampNanos { utc },
            "local-timestamp-millis" => LogicalKind::LocalTimestampMillis,
            "local-timestamp-micros" => LogicalKind::LocalTimestampMicros,
            "local-timestamp-nanos" => LogicalKind::LocalTimestampNanos,
            "uuid" => LogicalKind::Uuid,
            "duration" => LogicalKind::Duration,
            _ => return None,
        })
    }
}

fn unsupported_annotation(node: &Node, type_name: &str) -> duckdb_neo::Error {
    invalid_input(format!(
        "Avro logical type '{}' is not supported on Avro type '{type_name}'",
        node.annotation()
            .and_then(|annotation| annotation.logical_type.as_deref())
            .unwrap_or("")
    ))
}

fn primitive(node: &Node) -> Result<AvroType> {
    let logical_kind = LogicalKind::of(node);
    let timestamp = |utc: bool| {
        if utc {
            LogicalTypeID::TimestampTz
        } else {
            LogicalTypeID::Timestamp
        }
    };
    Ok(match (node, logical_kind) {
        (Node::Boolean(_), None) => AvroType::new(AvroKind::Boolean, LogicalTypeID::Boolean),
        (Node::Boolean(_), Some(_)) => return Err(unsupported_annotation(node, "boolean")),
        (Node::Float(_), None) => AvroType::new(AvroKind::Float, LogicalTypeID::Float),
        (Node::Float(_), Some(_)) => return Err(unsupported_annotation(node, "float")),
        (Node::Double(_), None) => AvroType::new(AvroKind::Double, LogicalTypeID::Double),
        (Node::Double(_), Some(_)) => return Err(unsupported_annotation(node, "double")),
        (Node::Int(_), logical_kind) => match logical_kind {
            None => AvroType::new(AvroKind::Int, LogicalTypeID::Integer),
            Some(LogicalKind::Date) => AvroType::new(AvroKind::Int, LogicalTypeID::Date),
            Some(LogicalKind::TimeMillis) => AvroType::with_conversion(
                AvroKind::Int,
                LogicalTypeID::Time,
                Conversion::TimeMillis,
            ),
            Some(_) => return Err(unsupported_annotation(node, "int")),
        },
        (Node::Long { .. }, logical_kind) => {
            let long = |type_id| AvroType::new(AvroKind::Long, type_id);
            let millis = |type_id| {
                AvroType::with_conversion(AvroKind::Long, type_id, Conversion::TimestampMillis)
            };
            match logical_kind {
                None => long(LogicalTypeID::BigInt),
                Some(LogicalKind::TimeMicros) => AvroType::with_conversion(
                    AvroKind::Long,
                    LogicalTypeID::Time,
                    Conversion::TimeMicros,
                ),
                Some(LogicalKind::TimestampMillis { utc }) => millis(timestamp(utc)),
                Some(LogicalKind::TimestampMicros { utc }) => long(timestamp(utc)),
                Some(LogicalKind::TimestampNanos { utc: true }) => {
                    long(LogicalTypeID::TimestampTzNs)
                }
                Some(LogicalKind::TimestampNanos { utc: false }) => {
                    long(LogicalTypeID::TimestampNs)
                }
                Some(LogicalKind::LocalTimestampMillis) => millis(LogicalTypeID::Timestamp),
                Some(LogicalKind::LocalTimestampMicros) => long(LogicalTypeID::Timestamp),
                Some(LogicalKind::LocalTimestampNanos) => long(LogicalTypeID::TimestampNs),
                Some(_) => return Err(unsupported_annotation(node, "long")),
            }
        }
        (Node::String(_), logical_kind) => match logical_kind {
            None => AvroType::new(AvroKind::String, LogicalTypeID::Varchar),
            Some(LogicalKind::Uuid) => AvroType::with_conversion(
                AvroKind::String,
                LogicalTypeID::Uuid,
                Conversion::UuidText,
            ),
            Some(_) => return Err(unsupported_annotation(node, "string")),
        },
        (Node::Bytes(_), logical_kind) => match logical_kind {
            None => AvroType::new(AvroKind::Bytes, LogicalTypeID::Blob),
            Some(LogicalKind::Decimal { precision, scale }) => {
                AvroType::decimal(AvroKind::Bytes, precision, scale)
            }
            Some(_) => return Err(unsupported_annotation(node, "bytes")),
        },
        (Node::Fixed { size, .. }, logical_kind) => {
            let mut result = match logical_kind {
                None => AvroType::new(AvroKind::Fixed, LogicalTypeID::Blob),
                Some(LogicalKind::Decimal { precision, scale }) => {
                    AvroType::decimal(AvroKind::Fixed, precision, scale)
                }
                Some(LogicalKind::Uuid) if *size == 16 => {
                    AvroType::new(AvroKind::Fixed, LogicalTypeID::Uuid)
                }
                Some(LogicalKind::Uuid) => {
                    return Err(invalid_configuration(
                        "logical type is uuid, but size != 16",
                    ));
                }
                Some(LogicalKind::Duration) if *size == 12 => AvroType::with_conversion(
                    AvroKind::Fixed,
                    LogicalTypeID::Interval,
                    Conversion::Duration,
                ),
                Some(LogicalKind::Duration) => {
                    return Err(invalid_input(
                        "Avro logical type 'duration' requires a fixed of size 12",
                    ));
                }
                Some(_) => return Err(unsupported_annotation(node, "fixed")),
            };
            result.fixed_size =
                usize::try_from(*size).map_err(|_| invalid_input("Invalid Avro fixed size"))?;
            result
        }
        _ => return Err(internal("Avro schema node is not a primitive")),
    })
}

/// Converts the Avro schema node `id` into the type tree it is read with.
pub fn transform_schema(schema: &Schema, id: NodeId) -> Result<AvroType> {
    TypeTransformer::new(schema).transform_node(id)
}

// Named types can be referenced any number of times, so a small schema can expand into a huge or very deep tree.
const MAX_TYPE_DEPTH: usize = 128;
const MAX_TYPE_NODES: usize = 100_000;

struct TypeTransformer<'s> {
    schema: &'s Schema,
    parent_records: Vec<NodeId>,
    depth: usize,
    nodes: usize,
}

impl<'s> TypeTransformer<'s> {
    fn new(schema: &'s Schema) -> Self {
        Self {
            schema,
            parent_records: Vec::new(),
            depth: 0,
            nodes: 0,
        }
    }

    fn transform_node(&mut self, id: NodeId) -> Result<AvroType> {
        self.nodes += 1;
        if self.nodes > MAX_TYPE_NODES {
            return Err(invalid_input("Avro schema expands into too many types"));
        }
        if self.depth == MAX_TYPE_DEPTH {
            return Err(invalid_input("Avro schema is nested too deeply"));
        }
        self.depth += 1;
        let result = self.transform_kind(id);
        self.depth -= 1;
        let mut result = result?;
        result.min_size = match result.kind {
            AvroKind::Null => 0,
            AvroKind::Float => 4,
            AvroKind::Double => 8,
            AvroKind::Fixed => result.fixed_size,
            AvroKind::Record => result
                .children
                .iter()
                .map(|(_, child)| child.min_size)
                .sum(),
            _ => 1,
        };
        Ok(result)
    }

    fn transform_kind(&mut self, id: NodeId) -> Result<AvroType> {
        let node = self.schema.node(id);
        Ok(match node {
            Node::Null => AvroType::new(AvroKind::Null, LogicalTypeID::SqlNull),
            Node::Boolean(_)
            | Node::Int(_)
            | Node::Long { .. }
            | Node::Float(_)
            | Node::Double(_)
            | Node::Bytes(_)
            | Node::String(_)
            | Node::Fixed { .. } => primitive(node)?,
            Node::Union { branches } => {
                let mut result = AvroType::new(AvroKind::Union, LogicalTypeID::Union);
                let mut member_count = 0;
                for (index, branch) in branches.iter().enumerate() {
                    let child = self.transform_node(*branch)?;
                    if child.type_id == LogicalTypeID::SqlNull {
                        result.union_members.push(None);
                    } else {
                        result.union_members.push(Some(member_count));
                        member_count += 1;
                    }
                    result.children.push((format!("u{index}"), child));
                }
                result
            }
            Node::Record { name, fields, .. } => {
                if self.parent_records.contains(&id) {
                    return Err(invalid_input(format!(
                        "Recursive Avro types not supported: {name}"
                    )));
                }
                if fields.is_empty() {
                    // Kept as a marker, so that the offsets of the fields around it stay right
                    return Ok(AvroType::new(AvroKind::Record, LogicalTypeID::SqlNull));
                }
                self.parent_records.push(id);
                let mut result = AvroType::new(AvroKind::Record, LogicalTypeID::Struct);
                for field in fields {
                    let mut child = self.transform_node(field.schema)?;
                    child.field_id = field.field_id;
                    if field.name.is_empty() {
                        return Err(invalid_input("Empty avro field name"));
                    }
                    result.children.push((field.name.clone(), child));
                }
                self.parent_records.pop();
                result
            }
            Node::Enum { symbols, .. } => {
                let mut result = AvroType::new(AvroKind::Enum, LogicalTypeID::Enum);
                result.enum_symbols = symbols.clone();
                result
            }
            Node::Array {
                items,
                element_id,
                logical_type,
            } => {
                let mut child = self.transform_node(*items)?;
                child.field_id = *element_id;
                let is_map = logical_type.as_deref() == Some("map");
                let type_id = if is_map {
                    LogicalTypeID::Map
                } else {
                    LogicalTypeID::List
                };
                let mut result = AvroType::new(AvroKind::Array, type_id);
                result.children.push(("list_entry".to_owned(), child));
                result
            }
            Node::Map {
                values,
                key_id,
                value_id,
            } => {
                let mut key = AvroType::new(AvroKind::String, LogicalTypeID::Varchar);
                key.field_id = *key_id;
                let mut value = self.transform_node(*values)?;
                value.field_id = *value_id;
                let mut result = AvroType::new(AvroKind::Map, LogicalTypeID::Map);
                result.children.push(("key_entry".to_owned(), key));
                result.children.push(("value_entry".to_owned(), value));
                result
            }
            Node::Link { target } => self.transform_node(*target)?,
        })
    }
}

// The SQLNULL type, which the type constructors do not create.
fn null_type(context: &Context) -> Result<LogicalType> {
    LogicalType::from_text(context, "\"NULL\"")
}

fn named_type(
    context: &Context,
    type_id: LogicalTypeID,
    children: &[AvroColumn],
) -> Result<LogicalType> {
    let params: Vec<(&str, &dyn QueryParameter)> = children
        .iter()
        .map(|child| {
            (
                child.name.as_str(),
                &child.logical_type as &dyn QueryParameter,
            )
        })
        .collect();
    LogicalType::create_from_id(context, type_id, Parameters::named(&params))
}

fn positional_type(
    context: &Context,
    type_id: LogicalTypeID,
    children: &[&LogicalType],
) -> Result<LogicalType> {
    let params: Vec<&dyn QueryParameter> = children
        .iter()
        .map(|child| *child as &dyn QueryParameter)
        .collect();
    LogicalType::create_from_id(context, type_id, Parameters::positional(&params))
}

fn primitive_type(context: &Context, avro_type: &AvroType) -> Result<LogicalType> {
    match avro_type.type_id {
        LogicalTypeID::SqlNull => null_type(context),
        LogicalTypeID::Decimal => {
            let width = i64::from(avro_type.decimal_width);
            let scale = i64::from(avro_type.decimal_scale);
            LogicalType::create_from_id(
                context,
                LogicalTypeID::Decimal,
                Parameters::positional(&[&width, &scale]),
            )
        }
        LogicalTypeID::Enum => {
            let symbols: Vec<&dyn QueryParameter> = avro_type
                .enum_symbols
                .iter()
                .map(|symbol| symbol as &dyn QueryParameter)
                .collect();
            LogicalType::create_from_id(
                context,
                LogicalTypeID::Enum,
                Parameters::positional(&symbols),
            )
        }
        type_id => LogicalType::create_from_id(context, type_id, Parameters::None),
    }
}

fn with_field_id(mut column: AvroColumn, avro_type: &AvroType) -> AvroColumn {
    if avro_type.field_id.is_some() {
        column.field_id = avro_type.field_id;
    }
    column
}

impl AvroType {
    /// The DuckDB column this type is read into.
    pub fn to_column(&self, context: &Context, name: &str) -> Result<AvroColumn> {
        match self.type_id {
            LogicalTypeID::Struct => {
                let children = self
                    .children
                    .iter()
                    .map(|(child_name, child)| child.to_column(context, child_name))
                    .collect::<Result<Vec<_>>>()?;
                let mut result =
                    AvroColumn::new(name, named_type(context, LogicalTypeID::Struct, &children)?);
                result.children = children;
                Ok(with_field_id(result, self))
            }
            LogicalTypeID::Map | LogicalTypeID::List => {
                let mut children = if self.kind == AvroKind::Array {
                    let element = self.children[0].1.to_column(context, "list")?;
                    if self.type_id == LogicalTypeID::List {
                        let list_type = positional_type(
                            context,
                            LogicalTypeID::List,
                            &[&element.logical_type],
                        )?;
                        let mut result = AvroColumn::new(name, list_type);
                        result.children.push(element);
                        return Ok(with_field_id(result, self));
                    }
                    if element.logical_type.id()? != LogicalTypeID::Struct
                        || element.children.len() != 2
                    {
                        return Err(invalid_input(
                            "Avro array with logical type 'map' must contain key/value records",
                        ));
                    }
                    element.children
                } else {
                    vec![
                        self.children[0].1.to_column(context, "key")?,
                        self.children[1].1.to_column(context, "value")?,
                    ]
                };
                children[0].name = "key".to_owned();
                children[1].name = "value".to_owned();
                let map_type = positional_type(
                    context,
                    LogicalTypeID::Map,
                    &[&children[0].logical_type, &children[1].logical_type],
                )?;
                let mut key_value = AvroColumn::new(
                    "key_value",
                    named_type(context, LogicalTypeID::Struct, &children)?,
                );
                key_value.children = children;
                let mut result = AvroColumn::new(name, map_type);
                result.children.push(key_value);
                Ok(with_field_id(result, self))
            }
            LogicalTypeID::Union => {
                let mut children = self
                    .children
                    .iter()
                    .filter(|(_, child)| child.type_id != LogicalTypeID::SqlNull)
                    .map(|(child_name, child)| child.to_column(context, child_name))
                    .collect::<Result<Vec<_>>>()?;
                if children.len() == 1 {
                    let mut result = children.pop().expect("one child");
                    result.name = name.to_owned();
                    return Ok(with_field_id(result, self));
                }
                if children.is_empty() {
                    if self.children.is_empty() {
                        return Err(invalid_input("Empty union type"));
                    }
                    return Ok(with_field_id(
                        AvroColumn::new(name, null_type(context)?),
                        self,
                    ));
                }
                let mut result =
                    AvroColumn::new(name, named_type(context, LogicalTypeID::Union, &children)?);
                result.children = children;
                Ok(with_field_id(result, self))
            }
            _ => Ok(with_field_id(
                AvroColumn::new(name, primitive_type(context, self)?),
                self,
            )),
        }
    }
}
