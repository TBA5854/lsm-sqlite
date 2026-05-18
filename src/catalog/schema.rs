use crate::catalog::TableMeta;
use crate::errors::CatalogError;
use crate::types::{ColumnDef, DataType, Value};

pub struct SchemaValidator;

impl SchemaValidator {
    pub fn validate_row(table: &TableMeta, row: &[Value]) -> Result<(), CatalogError> {
        if row.len() != table.columns.len() {
            return Err(CatalogError::ColumnCountMismatch {
                expected: table.columns.len(),
                got: row.len(),
            });
        }

        for (col_def, value) in table.columns.iter().zip(row.iter()) {
            Self::check_type_compatible(col_def, value)?;
            Self::check_nullable(col_def, value)?;
        }

        Ok(())
    }

    pub fn validate_rows(table: &TableMeta, rows: &[Vec<Value>]) -> Result<(), CatalogError> {
        for row in rows {
            Self::validate_row(table, row)?;
        }
        Ok(())
    }

    pub fn validate_partial_row(
        table: &TableMeta,
        column_names: &[String],
        values: &[Value],
    ) -> Result<Vec<Value>, CatalogError> {
        if column_names.len() != values.len() {
            return Err(CatalogError::ColumnCountMismatch {
                expected: column_names.len(),
                got: values.len(),
            });
        }

        let mut full_row: Vec<Option<Value>> = vec![None; table.columns.len()];

        for (col_name, value) in column_names.iter().zip(values.iter()) {
            let idx = table.column_index(col_name).ok_or_else(|| {
                CatalogError::ColumnNotFound {
                    table: table.name.clone(),
                    column: col_name.clone(),
                }
            })?;

            Self::check_type_compatible(&table.columns[idx], value)?;
            full_row[idx] = Some(value.clone());
        }

        Self::apply_defaults(table, full_row)
    }

    pub fn apply_defaults(
        table: &TableMeta,
        partial: Vec<Option<Value>>,
    ) -> Result<Vec<Value>, CatalogError> {
        let mut result = Vec::with_capacity(table.columns.len());

        for (i, col_def) in table.columns.iter().enumerate() {
            let value = if let Some(v) = partial.get(i).and_then(|v| v.clone()) {
                v
            } else if let Some(ref default) = col_def.default_value {
                default.clone()
            } else if col_def.nullable {
                // For now, we use a sentinel. When we add Value::Null, replace this.
                // Using Int(0) / Float(0.0) / String("") as zero-value defaults
                // is wrong semantically, so we return an error for non-nullable
                // columns without defaults.
                match col_def.data_type {
                    DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                    | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
                        Value::Int(0)
                    }
                    DataType::Float32 | DataType::Float64 => Value::Float(0.0),
                    DataType::Varchar => Value::String(String::new()),
                    DataType::Bool => Value::Int(0),
                    _ => Value::Int(0),
                }
            } else {
                return Err(CatalogError::NullConstraintViolated(col_def.name.clone()));
            };
            result.push(value);
        }

        Ok(result)
    }

    pub fn resolve_column<'a>(
        table: &'a TableMeta,
        column_name: &str,
    ) -> Result<(usize, &'a ColumnDef), CatalogError> {
        let idx = table.column_index(column_name).ok_or_else(|| {
            CatalogError::ColumnNotFound {
                table: table.name.clone(),
                column: column_name.to_string(),
            }
        })?;
        Ok((idx, &table.columns[idx]))
    }

    fn check_type_compatible(col_def: &ColumnDef, value: &Value) -> Result<(), CatalogError> {
        let actual_type = value.data_type();
        let expected = col_def.data_type;

        let compatible = match (expected, actual_type) {
            (a, b) if a == b => true,
            // Int64 accepts all integer types
            (DataType::Int64, DataType::Int64) => true,
            // Float64 accepts Int64 (widening)
            (DataType::Float64, DataType::Int64) => true,
            (DataType::Float32, DataType::Int64) => true,
            // Any integer type accepts Int64 value (narrowing checked at insert time)
            (dt, DataType::Int64) if dt.is_integer() => true,
            // Any float type accepts float
            (dt, DataType::Float64) if dt.is_float() => true,
            // Bool stored as Int
            (DataType::Bool, DataType::Int64) => true,
            // Date/Timestamp stored as Int64
            (DataType::Date, DataType::Int64) => true,
            (DataType::Timestamp, DataType::Int64) => true,
            _ => false,
        };

        if !compatible {
            return Err(CatalogError::TypeMismatch {
                column: col_def.name.clone(),
                expected,
                actual: actual_type,
            });
        }

        Ok(())
    }

    fn check_nullable(col_def: &ColumnDef, _value: &Value) -> Result<(), CatalogError> {
        // When we add Value::Null variant, check here:
        // if !col_def.nullable && matches!(value, Value::Null) { error }
        // For now, all concrete values pass the null check.
        let _ = col_def;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_table() -> TableMeta {
        TableMeta {
            id: 1,
            name: "events".to_string(),
            columns: vec![
                ColumnDef::new("id", DataType::Int64).not_null(),
                ColumnDef::new("name", DataType::Varchar),
                ColumnDef::new("score", DataType::Float64),
            ],
            row_groups: Vec::new(),
            total_rows: 0,
            created_at: 0,
            updated_at: 0,
            sort_key: None,
            next_row_group_id: 1,
        }
    }

    #[test]
    fn test_validate_row_ok() {
        let table = make_table();
        let row = vec![
            Value::Int(1),
            Value::String("alice".into()),
            Value::Float(95.5),
        ];
        SchemaValidator::validate_row(&table, &row).unwrap();
    }

    #[test]
    fn test_validate_row_wrong_count() {
        let table = make_table();
        let row = vec![Value::Int(1), Value::String("alice".into())];
        let err = SchemaValidator::validate_row(&table, &row).unwrap_err();
        assert!(matches!(err, CatalogError::ColumnCountMismatch { .. }));
    }

    #[test]
    fn test_validate_row_type_mismatch() {
        let table = make_table();
        let row = vec![
            Value::String("not_an_int".into()),
            Value::String("alice".into()),
            Value::Float(95.5),
        ];
        let err = SchemaValidator::validate_row(&table, &row).unwrap_err();
        assert!(matches!(err, CatalogError::TypeMismatch { .. }));
    }

    #[test]
    fn test_validate_row_int_to_float_ok() {
        let table = make_table();
        let row = vec![
            Value::Int(1),
            Value::String("alice".into()),
            Value::Int(95), // Int is compatible with Float64
        ];
        SchemaValidator::validate_row(&table, &row).unwrap();
    }

    #[test]
    fn test_validate_partial_row() {
        let table = make_table();
        let cols = vec!["id".to_string(), "name".to_string()];
        let vals = vec![Value::Int(1), Value::String("alice".into())];
        let full = SchemaValidator::validate_partial_row(&table, &cols, &vals).unwrap();
        assert_eq!(full.len(), 3);
        assert_eq!(full[0], Value::Int(1));
        assert_eq!(full[1], Value::String("alice".into()));
        // score is nullable, gets default
        assert_eq!(full[2], Value::Float(0.0));
    }

    #[test]
    fn test_validate_partial_row_missing_not_null() {
        let table = make_table();
        // omit "id" which is NOT NULL without default
        let cols = vec!["name".to_string()];
        let vals = vec![Value::String("alice".into())];
        let err = SchemaValidator::validate_partial_row(&table, &cols, &vals).unwrap_err();
        assert!(matches!(err, CatalogError::NullConstraintViolated(_)));
    }

    #[test]
    fn test_validate_partial_row_with_default() {
        let mut table = make_table();
        table.columns[0] = ColumnDef::new("id", DataType::Int64)
            .not_null()
            .with_default(Value::Int(-1));

        let cols = vec!["name".to_string()];
        let vals = vec![Value::String("alice".into())];
        let full = SchemaValidator::validate_partial_row(&table, &cols, &vals).unwrap();
        assert_eq!(full[0], Value::Int(-1)); // default applied
    }

    #[test]
    fn test_resolve_column() {
        let table = make_table();
        let (idx, def) = SchemaValidator::resolve_column(&table, "score").unwrap();
        assert_eq!(idx, 2);
        assert_eq!(def.data_type, DataType::Float64);
    }

    #[test]
    fn test_resolve_column_not_found() {
        let table = make_table();
        let err = SchemaValidator::resolve_column(&table, "missing").unwrap_err();
        assert!(matches!(err, CatalogError::ColumnNotFound { .. }));
    }

    #[test]
    fn test_validate_rows_batch() {
        let table = make_table();
        let rows = vec![
            vec![Value::Int(1), Value::String("a".into()), Value::Float(1.0)],
            vec![Value::Int(2), Value::String("b".into()), Value::Float(2.0)],
        ];
        SchemaValidator::validate_rows(&table, &rows).unwrap();
    }

    #[test]
    fn test_bool_and_date_stored_as_int() {
        let table = TableMeta {
            id: 1,
            name: "t".to_string(),
            columns: vec![
                ColumnDef::new("active", DataType::Bool),
                ColumnDef::new("created", DataType::Date),
                ColumnDef::new("ts", DataType::Timestamp),
            ],
            row_groups: Vec::new(),
            total_rows: 0,
            created_at: 0,
            updated_at: 0,
            sort_key: None,
            next_row_group_id: 1,
        };
        let row = vec![Value::Int(1), Value::Int(19000), Value::Int(1700000000)];
        SchemaValidator::validate_row(&table, &row).unwrap();
    }
}
