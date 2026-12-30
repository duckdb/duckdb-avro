//! The children of nested DuckDB types.

use duckdb_neo::{Result, logical_type::LogicalType, value::Value};

use crate::error::internal;

/// The type a parameter of a nested type holds.
pub fn param_type(value: &Value) -> Result<LogicalType> {
    value
        .get::<LogicalType>()?
        .ok_or_else(|| internal("Type parameter is not a type"))
}

/// Access to the children of LIST, MAP, STRUCT, UNION and ENUM types.
pub trait NestedLogicalType {
    /// The type of the `index`th parameter of a LIST, MAP or STRUCT type.
    fn type_param(&self, index: usize) -> Result<LogicalType>;

    /// The field names and types of a STRUCT type, or the member names and types of a UNION type.
    fn struct_children(&self) -> Result<Vec<(String, LogicalType)>>;

    /// The symbols of an ENUM type, in dictionary order.
    fn enum_symbols(&self) -> Result<Vec<String>>;
}

impl NestedLogicalType for LogicalType {
    fn type_param(&self, index: usize) -> Result<LogicalType> {
        param_type(&self.get_param(index)?.1)
    }

    fn struct_children(&self) -> Result<Vec<(String, LogicalType)>> {
        let mut children = Vec::new();
        for (name, value) in self.get_params()? {
            children.push((name, param_type(&value)?));
        }
        Ok(children)
    }

    fn enum_symbols(&self) -> Result<Vec<String>> {
        let mut symbols = Vec::new();
        for (_, value) in self.get_params()? {
            symbols.push(
                value
                    .get::<String>()?
                    .ok_or_else(|| internal("ENUM symbol is not a string"))?,
            );
        }
        Ok(symbols)
    }
}
