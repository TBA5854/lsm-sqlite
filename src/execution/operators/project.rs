use crate::execution::pipeline::{ExecutionError, PhysicalOperator, RuntimeStats};
use crate::execution::vector::{DataChunk, Vector, VectorData};
use crate::types::{DataType, Value};

#[derive(Debug, Clone)]
pub enum Expression {
    ColumnRef(usize),
    Constant(Value),
    Add(Box<Expression>, Box<Expression>),
    Sub(Box<Expression>, Box<Expression>),
    Mul(Box<Expression>, Box<Expression>),
    Div(Box<Expression>, Box<Expression>),
    Negate(Box<Expression>),
    /// Built-in scalar function call: (name, args)
    ScalarFunc(String, Vec<Expression>),
}

pub struct ProjectOperator {
    expressions: Vec<Expression>,
    output_names: Vec<String>,
    output_types: Vec<DataType>,
    stats: RuntimeStats,
}

impl ProjectOperator {
    pub fn new(
        expressions: Vec<Expression>,
        output_names: Vec<String>,
        output_types: Vec<DataType>,
    ) -> Self {
        Self {
            expressions,
            output_names,
            output_types,
            stats: RuntimeStats::default(),
        }
    }

    pub fn column_select(indices: &[usize], schema: &[(String, DataType)]) -> Self {
        let expressions = indices.iter().map(|&i| Expression::ColumnRef(i)).collect();
        let output_names = indices.iter().map(|&i| schema[i].0.clone()).collect();
        let output_types = indices.iter().map(|&i| schema[i].1).collect();
        Self::new(expressions, output_names, output_types)
    }
}

impl PhysicalOperator for ProjectOperator {
    fn execute(
        &mut self,
        input: Option<DataChunk>,
    ) -> Result<Option<DataChunk>, ExecutionError> {
        let mut chunk = match input {
            Some(c) => c,
            None => return Ok(None),
        };

        // Compact selection before projecting
        chunk.compact();

        self.stats.rows_in += chunk.len() as u64;

        let mut out_cols = Vec::with_capacity(self.expressions.len());
        for expr in &self.expressions {
            let vec = evaluate_expression(expr, &chunk)?;
            out_cols.push(vec);
        }

        self.stats.rows_out += chunk.len() as u64;
        Ok(Some(DataChunk::new(out_cols)))
    }

    fn output_schema(&self) -> Vec<(String, DataType)> {
        self.output_names
            .iter()
            .zip(self.output_types.iter())
            .map(|(n, t)| (n.clone(), *t))
            .collect()
    }

    fn runtime_stats(&self) -> &RuntimeStats {
        &self.stats
    }
}

fn evaluate_expression(
    expr: &Expression,
    chunk: &DataChunk,
) -> Result<Vector, ExecutionError> {
    match expr {
        Expression::ColumnRef(idx) => {
            if *idx >= chunk.num_columns() {
                return Err(ExecutionError::ColumnOutOfBounds {
                    index: *idx,
                    count: chunk.num_columns(),
                });
            }
            Ok(chunk.column(*idx).clone())
        }
        Expression::Constant(val) => {
            let n = chunk.len();
            Ok(match val {
                Value::Int(v) => Vector::new_constant_i64(*v, n),
                Value::Float(v) => Vector::new_constant_f64(*v, n),
                Value::String(s) | Value::Json(s) => Vector::new_varchar(vec![s.clone(); n]),
                Value::Array(items) => {
                    let s = format!("[{}]", items.iter().map(|v| format!("{:?}", v)).collect::<Vec<_>>().join(","));
                    Vector::new_varchar(vec![s; n])
                }
                Value::Null => Vector::new_varchar(vec!["NULL".to_string(); n]),
            })
        }
        Expression::Add(left, right) => {
            let l = evaluate_expression(left, chunk)?;
            let r = evaluate_expression(right, chunk)?;
            numeric_binop(&l, &r, |a, b| a + b, |a, b| a + b)
        }
        Expression::Sub(left, right) => {
            let l = evaluate_expression(left, chunk)?;
            let r = evaluate_expression(right, chunk)?;
            numeric_binop(&l, &r, |a, b| a - b, |a, b| a - b)
        }
        Expression::Mul(left, right) => {
            let l = evaluate_expression(left, chunk)?;
            let r = evaluate_expression(right, chunk)?;
            numeric_binop(&l, &r, |a, b| a * b, |a, b| a * b)
        }
        Expression::Div(left, right) => {
            let l = evaluate_expression(left, chunk)?;
            let r = evaluate_expression(right, chunk)?;
            numeric_binop(&l, &r, |a, b| {
                if b == 0 { 0 } else { a / b }
            }, |a, b| {
                if b == 0.0 { f64::NAN } else { a / b }
            })
        }
        Expression::Negate(inner) => {
            let v = evaluate_expression(inner, chunk)?;
            match &v.data {
                VectorData::Int64(data) => {
                    Ok(Vector::new_i64(data.iter().map(|x| -x).collect()))
                }
                VectorData::Float64(data) => {
                    Ok(Vector::new_f64(data.iter().map(|x| -x).collect()))
                }
                _ => Err(ExecutionError::TypeMismatch("cannot negate non-numeric".into())),
            }
        }
        Expression::ScalarFunc(name, args) => {
            let evaluated: Result<Vec<_>, _> = args.iter()
                .map(|a| evaluate_expression(a, chunk))
                .collect();
            let evaled = evaluated?;
            eval_scalar_func(name, &evaled, chunk.len())
        }
    }
}

fn eval_scalar_func(name: &str, args: &[Vector], n: usize) -> Result<Vector, ExecutionError> {
    let upper = name.to_uppercase();
    match upper.as_str() {
        // ── String functions ──────────────────────────────────────────────────
        "UPPER" => apply_str(args, n, |s| s.to_uppercase()),
        "LOWER" => apply_str(args, n, |s| s.to_lowercase()),
        "LENGTH" | "LEN" => {
            let vals = extract_str_values(&args[0], n);
            Ok(Vector::new_i64(vals.iter().map(|s| s.len() as i64).collect()))
        }
        "TRIM" => apply_str(args, n, |s| s.trim().to_string()),
        "LTRIM" => apply_str(args, n, |s| s.trim_start().to_string()),
        "RTRIM" => apply_str(args, n, |s| s.trim_end().to_string()),
        "CONCAT" => {
            let mut result = vec![String::new(); n];
            for arg in args {
                let strs = extract_str_values(arg, n);
                for (i, s) in strs.into_iter().enumerate() {
                    result[i].push_str(&s);
                }
            }
            Ok(Vector::new_varchar(result))
        }
        "SUBSTRING" | "SUBSTR" => {
            if args.len() < 2 {
                return Err(ExecutionError::TypeMismatch("SUBSTRING requires at least 2 args".into()));
            }
            let strs = extract_str_values(&args[0], n);
            let starts = extract_i64_values(&args[1], n);
            let lens: Option<Vec<i64>> = if args.len() >= 3 {
                Some(extract_i64_values(&args[2], n))
            } else {
                None
            };
            let result: Vec<String> = (0..n).map(|i| {
                let s = &strs[i];
                let start = (starts[i] as usize).saturating_sub(1);
                match &lens {
                    Some(ls) => {
                        let len = ls[i] as usize;
                        s.chars().skip(start).take(len).collect()
                    }
                    None => s.chars().skip(start).collect(),
                }
            }).collect();
            Ok(Vector::new_varchar(result))
        }
        "REPLACE" => {
            if args.len() != 3 {
                return Err(ExecutionError::TypeMismatch("REPLACE requires 3 args".into()));
            }
            let strs = extract_str_values(&args[0], n);
            let from = extract_str_values(&args[1], n);
            let to = extract_str_values(&args[2], n);
            Ok(Vector::new_varchar((0..n).map(|i| strs[i].replace(&*from[i], &to[i])).collect()))
        }
        // ── Math functions ────────────────────────────────────────────────────
        "ABS" => {
            let vals = extract_f64_values(&args[0], n);
            Ok(Vector::new_f64(vals.iter().map(|v| v.abs()).collect()))
        }
        "CEIL" | "CEILING" => {
            let vals = extract_f64_values(&args[0], n);
            Ok(Vector::new_f64(vals.iter().map(|v| v.ceil()).collect()))
        }
        "FLOOR" => {
            let vals = extract_f64_values(&args[0], n);
            Ok(Vector::new_f64(vals.iter().map(|v| v.floor()).collect()))
        }
        "ROUND" => {
            let vals = extract_f64_values(&args[0], n);
            let places = if args.len() > 1 { extract_i64_values(&args[1], n) } else { vec![0i64; n] };
            Ok(Vector::new_f64((0..n).map(|i| {
                let scale = 10f64.powi(places[i] as i32);
                (vals[i] * scale).round() / scale
            }).collect()))
        }
        "SQRT" => {
            let vals = extract_f64_values(&args[0], n);
            Ok(Vector::new_f64(vals.iter().map(|v| v.sqrt()).collect()))
        }
        "MOD" => {
            if args.len() != 2 { return Err(ExecutionError::TypeMismatch("MOD requires 2 args".into())); }
            let a = extract_i64_values(&args[0], n);
            let b = extract_i64_values(&args[1], n);
            Ok(Vector::new_i64((0..n).map(|i| if b[i] == 0 { 0 } else { a[i] % b[i] }).collect()))
        }
        "POWER" | "POW" => {
            if args.len() != 2 { return Err(ExecutionError::TypeMismatch("POWER requires 2 args".into())); }
            let a = extract_f64_values(&args[0], n);
            let b = extract_f64_values(&args[1], n);
            Ok(Vector::new_f64((0..n).map(|i| a[i].powf(b[i])).collect()))
        }
        // ── Null handling ─────────────────────────────────────────────────────
        "COALESCE" => {
            let mut result = vec![Value::Null; n];
            for arg in args {
                let vals = extract_values(arg, n);
                for (i, v) in vals.into_iter().enumerate() {
                    if matches!(result[i], Value::Null) && !matches!(v, Value::Null) {
                        result[i] = v;
                    }
                }
            }
            Ok(Vector::from_values(&result))
        }
        "NULLIF" => {
            if args.len() != 2 { return Err(ExecutionError::TypeMismatch("NULLIF requires 2 args".into())); }
            let a = extract_values(&args[0], n);
            let b = extract_values(&args[1], n);
            let result: Vec<Value> = (0..n).map(|i| {
                if a[i] == b[i] { Value::Null } else { a[i].clone() }
            }).collect();
            Ok(Vector::from_values(&result))
        }
        // ── JSON functions ────────────────────────────────────────────────────
        "JSON_EXTRACT" | "JSON_VALUE" => {
            if args.len() != 2 { return Err(ExecutionError::TypeMismatch("JSON_EXTRACT requires 2 args".into())); }
            let jsons = extract_str_values(&args[0], n);
            let paths = extract_str_values(&args[1], n);
            let result: Vec<Value> = (0..n).map(|i| {
                json_extract(&jsons[i], &paths[i]).unwrap_or(Value::Null)
            }).collect();
            Ok(Vector::from_values(&result))
        }
        "JSON_ARRAY_LENGTH" => {
            let jsons = extract_str_values(&args[0], n);
            let result: Vec<i64> = jsons.iter().map(|s| {
                serde_json::from_str::<serde_json::Value>(s)
                    .ok()
                    .and_then(|v| if let serde_json::Value::Array(a) = v { Some(a.len() as i64) } else { None })
                    .unwrap_or(0)
            }).collect();
            Ok(Vector::new_i64(result))
        }
        "TO_JSON" | "JSON" => {
            let vals = extract_str_values(&args[0], n);
            Ok(Vector::new_varchar(vals))
        }
        // ── Array functions ───────────────────────────────────────────────────
        "ARRAY_LENGTH" => {
            let arrs = extract_str_values(&args[0], n);
            let result: Vec<i64> = arrs.iter().map(|s| {
                serde_json::from_str::<serde_json::Value>(s)
                    .ok()
                    .and_then(|v| if let serde_json::Value::Array(a) = v { Some(a.len() as i64) } else { None })
                    .unwrap_or(0)
            }).collect();
            Ok(Vector::new_i64(result))
        }
        "ARRAY_CONTAINS" => {
            if args.len() != 2 { return Err(ExecutionError::TypeMismatch("ARRAY_CONTAINS requires 2 args".into())); }
            let arrs = extract_str_values(&args[0], n);
            let needles = extract_str_values(&args[1], n);
            let result: Vec<i64> = (0..n).map(|i| {
                let needle = serde_json::Value::String(needles[i].clone());
                serde_json::from_str::<serde_json::Value>(&arrs[i])
                    .ok()
                    .and_then(|v| if let serde_json::Value::Array(a) = v {
                        Some(if a.contains(&needle) { 1i64 } else { 0 })
                    } else { None })
                    .unwrap_or(0)
            }).collect();
            Ok(Vector::new_i64(result))
        }
        // ── Type casting ──────────────────────────────────────────────────────
        "CAST_INT" | "INT" => {
            let vals = extract_f64_values(&args[0], n);
            Ok(Vector::new_i64(vals.iter().map(|v| *v as i64).collect()))
        }
        "CAST_FLOAT" | "FLOAT" => {
            let vals = extract_i64_values(&args[0], n);
            Ok(Vector::new_f64(vals.iter().map(|v| *v as f64).collect()))
        }
        "TO_STRING" | "TOSTRING" => {
            let vals = extract_values(&args[0], n);
            Ok(Vector::new_varchar(vals.iter().map(|v| match v {
                Value::Int(n) => n.to_string(),
                Value::Float(f) => f.to_string(),
                Value::String(s) | Value::Json(s) => s.clone(),
                Value::Array(a) => format!("{:?}", a),
                Value::Null => "NULL".to_string(),
            }).collect()))
        }
        _ => Err(ExecutionError::TypeMismatch(format!("Unknown scalar function: {}", name))),
    }
}

fn apply_str(args: &[Vector], n: usize, f: impl Fn(String) -> String) -> Result<Vector, ExecutionError> {
    let strs = extract_str_values(&args[0], n);
    Ok(Vector::new_varchar(strs.into_iter().map(f).collect()))
}

fn extract_str_values(v: &Vector, n: usize) -> Vec<String> {
    (0..n).map(|i| match v.get_value(i) {
        Value::String(s) | Value::Json(s) => s,
        Value::Int(n) => n.to_string(),
        Value::Float(f) => f.to_string(),
        Value::Null => String::new(),
        other => format!("{:?}", other),
    }).collect()
}

fn extract_i64_values(v: &Vector, n: usize) -> Vec<i64> {
    (0..n).map(|i| match v.get_value(i) {
        Value::Int(n) => n,
        Value::Float(f) => f as i64,
        _ => 0,
    }).collect()
}

fn extract_f64_values(v: &Vector, n: usize) -> Vec<f64> {
    (0..n).map(|i| match v.get_value(i) {
        Value::Int(n) => n as f64,
        Value::Float(f) => f,
        _ => 0.0,
    }).collect()
}

fn extract_values(v: &Vector, n: usize) -> Vec<Value> {
    (0..n).map(|i| v.get_value(i)).collect()
}

fn json_extract(json_str: &str, path: &str) -> Option<Value> {
    let parsed: serde_json::Value = serde_json::from_str(json_str).ok()?;
    // Simple path: $.field or $.field.sub or $[0]
    let path = path.trim_start_matches('$');
    let mut current = &parsed;
    for part in path.split('.').filter(|s| !s.is_empty()) {
        if let Some(idx_str) = part.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            let idx: usize = idx_str.parse().ok()?;
            current = current.get(idx)?;
        } else {
            current = current.get(part)?;
        }
    }
    Some(match current {
        serde_json::Value::String(s) => Value::String(s.clone()),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() { Value::Int(i) }
            else { Value::Float(n.as_f64().unwrap_or(0.0)) }
        }
        serde_json::Value::Bool(b) => Value::Int(if *b { 1 } else { 0 }),
        serde_json::Value::Null => Value::Null,
        other => Value::String(other.to_string()),
    })
}

fn numeric_binop(
    left: &Vector,
    right: &Vector,
    int_op: impl Fn(i64, i64) -> i64,
    float_op: impl Fn(f64, f64) -> f64,
) -> Result<Vector, ExecutionError> {
    match (&left.data, &right.data) {
        (VectorData::Int64(l), VectorData::Int64(r)) => {
            let result: Vec<i64> = l.iter().zip(r.iter()).map(|(a, b)| int_op(*a, *b)).collect();
            Ok(Vector::new_i64(result))
        }
        (VectorData::Float64(l), VectorData::Float64(r)) => {
            let result: Vec<f64> = l.iter().zip(r.iter()).map(|(a, b)| float_op(*a, *b)).collect();
            Ok(Vector::new_f64(result))
        }
        (VectorData::Int64(l), VectorData::Float64(r)) => {
            let result: Vec<f64> = l.iter().zip(r.iter()).map(|(a, b)| float_op(*a as f64, *b)).collect();
            Ok(Vector::new_f64(result))
        }
        (VectorData::Float64(l), VectorData::Int64(r)) => {
            let result: Vec<f64> = l.iter().zip(r.iter()).map(|(a, b)| float_op(*a, *b as f64)).collect();
            Ok(Vector::new_f64(result))
        }
        _ => Err(ExecutionError::TypeMismatch(
            "arithmetic on non-numeric types".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_chunk() -> DataChunk {
        DataChunk::new(vec![
            Vector::new_i64(vec![10, 20, 30]),
            Vector::new_f64(vec![1.5, 2.5, 3.5]),
            Vector::new_varchar(vec!["a".into(), "b".into(), "c".into()]),
        ])
    }

    #[test]
    fn test_project_column_ref() {
        let schema = vec![
            ("id".into(), DataType::Int64),
            ("val".into(), DataType::Float64),
            ("name".into(), DataType::Varchar),
        ];
        let mut proj = ProjectOperator::column_select(&[0, 2], &schema);
        let result = proj.execute(Some(test_chunk())).unwrap().unwrap();
        assert_eq!(result.num_columns(), 2);
        assert_eq!(result.column(0).data_type(), DataType::Int64);
        assert_eq!(result.column(1).data_type(), DataType::Varchar);
    }

    #[test]
    fn test_project_arithmetic() {
        let mut proj = ProjectOperator::new(
            vec![
                Expression::Mul(
                    Box::new(Expression::ColumnRef(0)),
                    Box::new(Expression::Constant(Value::Int(2))),
                ),
            ],
            vec!["doubled".into()],
            vec![DataType::Int64],
        );
        let result = proj.execute(Some(test_chunk())).unwrap().unwrap();
        assert_eq!(result.column(0).as_i64_slice().unwrap(), &[20, 40, 60]);
    }

    #[test]
    fn test_project_mixed_arithmetic() {
        let mut proj = ProjectOperator::new(
            vec![
                Expression::Add(
                    Box::new(Expression::ColumnRef(0)),
                    Box::new(Expression::ColumnRef(1)),
                ),
            ],
            vec!["sum".into()],
            vec![DataType::Float64],
        );
        let result = proj.execute(Some(test_chunk())).unwrap().unwrap();
        let vals = result.column(0).as_f64_slice().unwrap();
        assert!((vals[0] - 11.5).abs() < 1e-10);
        assert!((vals[1] - 22.5).abs() < 1e-10);
    }
}
