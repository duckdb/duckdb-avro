//! The `FIELD_IDS` option of `COPY ... TO (FORMAT AVRO)`: Iceberg-style field ids for columns and nested fields.

use std::collections::{HashMap, HashSet};

use duckdb_neo::{
    DuckDBType, Result,
    connection::Context,
    logical_type::{LogicalType, LogicalTypeID},
    value::Value,
};

use crate::error::{binder, internal, invalid_input};
use crate::logical_type::{NestedLogicalType, param_type};

const DUCKDB_FIELD_ID: &str = "__duckdb_field_id";
const DUCKDB_NULLABLE_ID: &str = "__duckdb_nullable";

/// The field id of one column or nested field, and those of its children.
#[derive(Debug)]
pub struct FieldId {
    id: Option<i32>,
    pub nullable: bool,
    pub children: ChildFieldIds,
}

impl Default for FieldId {
    fn default() -> Self {
        Self {
            id: None,
            nullable: true,
            children: ChildFieldIds::default(),
        }
    }
}

impl FieldId {
    /// The id; a field that is only listed for the ids of its children has none, which is an error here.
    pub fn field_id(&self) -> Result<i32> {
        self.id
            .ok_or_else(|| binder("Field id of the field is not set"))
    }
}

/// The field ids of the children of a column (or of the columns), keyed by lowercase name.
#[derive(Debug, Default)]
pub struct ChildFieldIds {
    ids: HashMap<String, FieldId>,
}

impl ChildFieldIds {
    /// The field id of a child, looked up by name case-insensitively.
    pub fn find(&self, name: &str) -> Option<&FieldId> {
        self.ids.get(&name.to_ascii_lowercase())
    }
}

/// Parses the `FIELD_IDS` value for the columns `names` of types `types`.
pub fn parse_field_ids(
    context: &Context,
    input: &Value,
    names: &[String],
    types: &[LogicalType],
) -> Result<ChildFieldIds> {
    let mut name_to_type = Vec::with_capacity(names.len());
    for (name, logical_type) in names.iter().zip(types) {
        if name == DUCKDB_FIELD_ID {
            return Err(binder(format!(
                "Cannot have a column named \"{DUCKDB_FIELD_ID}\" when writing FIELD_IDS"
            )));
        }
        name_to_type.push((name.to_ascii_lowercase(), logical_type.clone()));
    }
    FieldIdParser {
        context,
        unique_field_ids: HashSet::new(),
        integer: i32::logical_type(context)?,
        boolean: bool::logical_type(context)?,
    }
    .parse_children(input, &name_to_type)
}

fn child_name_to_type(logical_type: &LogicalType) -> Result<Vec<(String, LogicalType)>> {
    match logical_type.id()? {
        LogicalTypeID::List => Ok(vec![("list".to_owned(), logical_type.type_param(0)?)]),
        LogicalTypeID::Map => Ok(vec![
            ("key".to_owned(), logical_type.type_param(0)?),
            ("value".to_owned(), logical_type.type_param(1)?),
        ]),
        LogicalTypeID::Struct => {
            let mut result = Vec::new();
            for (name, value) in logical_type.get_params()? {
                if name == DUCKDB_FIELD_ID {
                    return Err(binder(format!(
                        "Cannot have column named \"{DUCKDB_FIELD_ID}\" with FIELD_IDS"
                    )));
                }
                result.push((name.to_ascii_lowercase(), param_type(&value)?));
            }
            Ok(result)
        }
        _ => Err(internal("Unexpected type for nested FIELD_IDS")),
    }
}

fn non_null<T>(value: Option<T>, column: &str) -> Result<T> {
    value.ok_or_else(|| invalid_input(format!("FIELD_IDS of column \"{column}\" can not be NULL")))
}

fn column_type<'t>(
    name_to_type: &'t [(String, LogicalType)],
    col_name: &str,
) -> Result<&'t LogicalType> {
    if let Some((_, col_type)) = name_to_type.iter().find(|(name, _)| *name == col_name) {
        return Ok(col_type);
    }

    let names = name_to_type
        .iter()
        .map(|(name, _)| name.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    Err(binder(format!(
        "Column name \"{col_name}\" specified in FIELD_IDS not found. Consider using WRITE_PARTITION_COLUMNS if this column is a partition column. Available column names: [{names}]"
    )))
}

// One member of a FIELD_IDS struct: a field id, or a struct of the id, the nullability and the children's ids.
struct FieldIdEntry {
    value: Value,
    field_id: Option<Value>,
    nullable: Option<Value>,
    has_children: bool,
}

impl FieldIdEntry {
    fn read(field_ids_value: &Value, index: usize) -> Result<Self> {
        let value = field_ids_value.get_child(index)?;
        let value_type = value.logical_type()?;
        let mut entry = FieldIdEntry {
            value,
            field_id: None,
            nullable: None,
            has_children: false,
        };
        if value_type.id()? != LogicalTypeID::Struct {
            entry.field_id = Some(field_ids_value.get_child(index)?);
            return Ok(entry);
        }
        for (nested_index, (nested_name, _)) in value_type.get_params()?.into_iter().enumerate() {
            if nested_name == DUCKDB_FIELD_ID {
                entry.field_id = Some(entry.value.get_child(nested_index)?);
            } else if nested_name == DUCKDB_NULLABLE_ID {
                entry.nullable = Some(entry.value.get_child(nested_index)?);
            } else {
                entry.has_children = true;
            }
        }
        Ok(entry)
    }
}

struct FieldIdParser<'c> {
    context: &'c Context,
    unique_field_ids: HashSet<i32>,
    integer: LogicalType,
    boolean: LogicalType,
}

impl FieldIdParser<'_> {
    fn parse_children(
        &mut self,
        field_ids_value: &Value,
        name_to_type: &[(String, LogicalType)],
    ) -> Result<ChildFieldIds> {
        let struct_type = field_ids_value.logical_type()?;
        if struct_type.id()? != LogicalTypeID::Struct {
            return Err(binder(format!(
                "Expected FIELD_IDS to be a STRUCT, e.g., {{col1: 42, col2: {{{DUCKDB_FIELD_ID}: 43, nested_col: 44}}, col3: 44}}"
            )));
        }

        let mut field_ids = ChildFieldIds::default();
        for (index, (name, _)) in struct_type.get_params()?.into_iter().enumerate() {
            let col_name = name.to_ascii_lowercase();
            if col_name == DUCKDB_FIELD_ID || col_name == DUCKDB_NULLABLE_ID {
                continue;
            }

            let col_type = column_type(name_to_type, &col_name)?;
            let entry = FieldIdEntry::read(field_ids_value, index)?;
            let mut field_id = match &entry.field_id {
                Some(field_id_value) => {
                    self.field_id(field_id_value, entry.nullable.as_ref(), &col_name)?
                }
                None => FieldId::default(),
            };
            if entry.has_children {
                if !matches!(
                    col_type.id()?,
                    LogicalTypeID::List | LogicalTypeID::Map | LogicalTypeID::Struct
                ) {
                    return Err(binder(format!(
                        "Column \"{col_name}\" with type \"{}\" cannot have a nested FIELD_IDS specification",
                        col_type.name()?
                    )));
                }
                field_id.children =
                    self.parse_children(&entry.value, &child_name_to_type(col_type)?)?;
            }
            field_ids.ids.entry(col_name).or_insert(field_id);
        }
        Ok(field_ids)
    }

    fn field_id(
        &mut self,
        field_id_value: &Value,
        nullable_value: Option<&Value>,
        col_name: &str,
    ) -> Result<FieldId> {
        let id = non_null(
            field_id_value
                .cast(self.context, &self.integer)?
                .get::<i32>()?,
            col_name,
        )?;
        if !self.unique_field_ids.insert(id) {
            return Err(binder(format!(
                "Duplicate field_id {id} found in FIELD_IDS"
            )));
        }

        let mut field_id = FieldId {
            id: Some(id),
            ..FieldId::default()
        };
        if let Some(nullable_value) = nullable_value {
            field_id.nullable = non_null(
                nullable_value
                    .cast(self.context, &self.boolean)?
                    .get::<bool>()?,
                col_name,
            )?;
        }
        Ok(field_id)
    }
}
