use crate::error::Result;
use arrow::array::{
    ArrayRef, BooleanBuilder, Float64Builder, Int64Builder, ListBuilder, NullBuilder, StringBuilder,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use serde_json::Value;
use std::collections::HashMap;
use std::fs::File;
use std::sync::Arc;

/// Write records to a Parquet file
pub fn write_parquet(path: &str, records: &[Value]) -> Result<()> {
    if records.is_empty() {
        // Create empty file
        let schema = Arc::new(Schema::empty());
        let file = File::create(path)?;
        let props = WriterProperties::builder().build();
        let writer = ArrowWriter::try_new(file, schema, Some(props))?;
        writer.close()?;
        return Ok(());
    }

    // Infer schema from all records (to handle nulls properly)
    let schema = Arc::new(infer_schema(records)?);

    // Convert records to RecordBatch
    let batch = json_to_record_batch(records, schema.clone())?;

    // Write to Parquet
    let file = File::create(path)?;
    let props = WriterProperties::builder()
        .set_compression(parquet::basic::Compression::SNAPPY)
        .build();

    let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
    writer.write(&batch)?;
    writer.close()?;

    Ok(())
}

/// Infer Arrow schema from JSON records
fn infer_schema(records: &[Value]) -> Result<Schema> {
    let mut field_types: HashMap<String, DataType> = HashMap::new();

    // Scan all records to build complete field map
    for record in records {
        if let Value::Object(obj) = record {
            for (key, value) in obj {
                let new_type = infer_type(value);
                field_types
                    .entry(key.clone())
                    .and_modify(|existing| {
                        *existing = merge_types(existing.clone(), new_type.clone());
                    })
                    .or_insert(new_type);
            }
        }
    }

    // Convert to fields (sorted for consistent ordering)
    let mut fields: Vec<Field> = field_types
        .into_iter()
        .map(|(name, dtype)| Field::new(name, dtype, true)) // All fields nullable
        .collect();
    fields.sort_by(|a, b| a.name().cmp(b.name()));

    Ok(Schema::new(fields))
}

/// Infer Arrow DataType from a JSON value
fn infer_type(value: &Value) -> DataType {
    match value {
        Value::Null => DataType::Null,
        Value::Bool(_) => DataType::Boolean,
        Value::Number(n) => {
            if n.is_i64() {
                DataType::Int64
            } else {
                DataType::Float64
            }
        }
        Value::String(_) => DataType::Utf8,
        Value::Array(arr) => {
            if arr.is_empty() {
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)))
            } else {
                // Infer from first non-null element
                let inner_type = arr
                    .iter()
                    .find(|v| !v.is_null())
                    .map(infer_type)
                    .unwrap_or(DataType::Utf8);
                DataType::List(Arc::new(Field::new("item", inner_type, true)))
            }
        }
        Value::Object(obj) => {
            let fields: Vec<Field> = obj
                .iter()
                .map(|(k, v)| Field::new(k, infer_type(v), true))
                .collect();
            DataType::Struct(fields.into())
        }
    }
}

/// Merge two types (handle null + type -> type)
fn merge_types(a: DataType, b: DataType) -> DataType {
    match (&a, &b) {
        (DataType::Null, other) | (other, DataType::Null) => other.clone(),
        (DataType::Int64, DataType::Float64) | (DataType::Float64, DataType::Int64) => {
            DataType::Float64
        }
        _ => a, // Keep first type for other cases
    }
}

/// Convert JSON records to Arrow RecordBatch
fn json_to_record_batch(records: &[Value], schema: Arc<Schema>) -> Result<RecordBatch> {
    let mut columns: Vec<ArrayRef> = Vec::new();

    for field in schema.fields() {
        let array = build_array(records, field.name(), field.data_type())?;
        columns.push(array);
    }

    let batch = RecordBatch::try_new(schema, columns)?;
    Ok(batch)
}

/// Build an Arrow array from JSON values for a specific field
fn build_array(records: &[Value], field_name: &str, data_type: &DataType) -> Result<ArrayRef> {
    match data_type {
        DataType::Null => {
            let mut builder = NullBuilder::new();
            for _ in records {
                builder.append_null();
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Boolean => {
            let mut builder = BooleanBuilder::new();
            for record in records {
                match record.get(field_name) {
                    Some(Value::Bool(b)) => builder.append_value(*b),
                    _ => builder.append_null(),
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Int64 => {
            let mut builder = Int64Builder::new();
            for record in records {
                match record.get(field_name) {
                    Some(Value::Number(n)) => {
                        if let Some(i) = n.as_i64() {
                            builder.append_value(i);
                        } else if let Some(f) = n.as_f64() {
                            builder.append_value(f as i64);
                        } else {
                            builder.append_null();
                        }
                    }
                    _ => builder.append_null(),
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Float64 => {
            let mut builder = Float64Builder::new();
            for record in records {
                match record.get(field_name) {
                    Some(Value::Number(n)) => {
                        if let Some(f) = n.as_f64() {
                            builder.append_value(f);
                        } else {
                            builder.append_null();
                        }
                    }
                    _ => builder.append_null(),
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Utf8 => {
            let mut builder = StringBuilder::new();
            for record in records {
                match record.get(field_name) {
                    Some(Value::String(s)) => builder.append_value(s),
                    Some(Value::Null) | None => builder.append_null(),
                    Some(other) => {
                        // Convert non-strings to string representation
                        builder.append_value(other.to_string())
                    }
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::List(inner_field) => {
            build_list_array(records, field_name, inner_field.data_type())
        }
        DataType::Struct(fields) => build_struct_array(records, field_name, fields),
        _ => {
            // Fallback: convert to string
            let mut builder = StringBuilder::new();
            for record in records {
                match record.get(field_name) {
                    Some(v) => builder.append_value(v.to_string()),
                    None => builder.append_null(),
                }
            }
            Ok(Arc::new(builder.finish()))
        }
    }
}

/// Build a List array
fn build_list_array(
    records: &[Value],
    field_name: &str,
    inner_type: &DataType,
) -> Result<ArrayRef> {
    match inner_type {
        DataType::Utf8 => {
            let mut builder = ListBuilder::new(StringBuilder::new());
            for record in records {
                match record.get(field_name) {
                    Some(Value::Array(arr)) => {
                        for item in arr {
                            match item {
                                Value::String(s) => builder.values().append_value(s),
                                Value::Null => builder.values().append_null(),
                                other => builder.values().append_value(other.to_string()),
                            }
                        }
                        builder.append(true);
                    }
                    _ => builder.append(false),
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Int64 => {
            let mut builder = ListBuilder::new(Int64Builder::new());
            for record in records {
                match record.get(field_name) {
                    Some(Value::Array(arr)) => {
                        for item in arr {
                            match item {
                                Value::Number(n) => {
                                    if let Some(i) = n.as_i64() {
                                        builder.values().append_value(i);
                                    } else {
                                        builder.values().append_null();
                                    }
                                }
                                _ => builder.values().append_null(),
                            }
                        }
                        builder.append(true);
                    }
                    _ => builder.append(false),
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        _ => {
            // Fallback: convert to string list
            let mut builder = ListBuilder::new(StringBuilder::new());
            for record in records {
                match record.get(field_name) {
                    Some(Value::Array(arr)) => {
                        for item in arr {
                            builder.values().append_value(item.to_string());
                        }
                        builder.append(true);
                    }
                    _ => builder.append(false),
                }
            }
            Ok(Arc::new(builder.finish()))
        }
    }
}

/// Build a Struct array
fn build_struct_array(
    records: &[Value],
    field_name: &str,
    fields: &arrow::datatypes::Fields,
) -> Result<ArrayRef> {
    // Extract nested objects
    let nested_records: Vec<Value> = records
        .iter()
        .map(|r| {
            r.get(field_name)
                .cloned()
                .unwrap_or(Value::Object(serde_json::Map::new()))
        })
        .collect();

    // Build child arrays
    let mut child_arrays: Vec<ArrayRef> = Vec::new();
    for field in fields.iter() {
        let array = build_array(&nested_records, field.name(), field.data_type())?;
        child_arrays.push(array);
    }

    // Build null buffer
    let nulls: Vec<bool> = records
        .iter()
        .map(|r| r.get(field_name).map(|v| !v.is_null()).unwrap_or(false))
        .collect();

    let struct_array =
        arrow::array::StructArray::try_new(fields.clone(), child_arrays, Some(nulls.into()))?;

    Ok(Arc::new(struct_array))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::fs;

    #[test]
    fn test_infer_simple_schema() {
        let records = vec![
            json!({"name": "Alice", "age": 30, "active": true}),
            json!({"name": "Bob", "age": 25, "active": false}),
        ];

        let schema = infer_schema(&records).unwrap();
        assert_eq!(schema.fields().len(), 3);
    }

    #[test]
    fn test_write_parquet() {
        let records = vec![
            json!({"id": 1, "name": "Alice", "score": 95.5}),
            json!({"id": 2, "name": "Bob", "score": 87.0}),
            json!({"id": 3, "name": "Charlie", "score": null}),
        ];

        let path = std::env::temp_dir().join("test_longbow.parquet");
        let path = path.to_str().unwrap();
        write_parquet(path, &records).unwrap();

        // Verify file exists and has content
        let metadata = fs::metadata(path).unwrap();
        assert!(metadata.len() > 0);

        // Clean up
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn test_write_empty_parquet() {
        let records: Vec<Value> = vec![];
        let path = std::env::temp_dir().join("test_longbow_empty.parquet");
        let path = path.to_str().unwrap();
        write_parquet(path, &records).unwrap();

        let metadata = fs::metadata(path).unwrap();
        assert!(metadata.len() > 0);

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn test_nullable_fields() {
        let records = vec![
            json!({"name": "Alice", "description": null}),
            json!({"name": "Bob", "description": "A person"}),
        ];

        let schema = infer_schema(&records).unwrap();
        let desc_field = schema.field_with_name("description").unwrap();
        assert_eq!(desc_field.data_type(), &DataType::Utf8);
    }
}
