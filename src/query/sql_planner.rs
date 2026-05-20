use crate::execution::operators::aggregate::HashAggregateOperator;
use crate::execution::operators::filter::FilterOperator;
use crate::execution::operators::limit::LimitOperator;
use crate::execution::operators::project::ProjectOperator;
use crate::execution::operators::scan::InMemoryScanOperator;
use crate::execution::operators::sort::SortOperator;
use crate::execution::operators::top_n::TopNOperator;
use crate::execution::pipeline::{ExecutionError, PhysicalOperator, Pipeline};
use crate::execution::vector::DataChunk;
use crate::query::binder::*;
use crate::types::{DataType, Value};

pub struct QueryResult {
    pub columns: Vec<String>,
    pub types: Vec<DataType>,
    pub rows: Vec<Vec<Value>>,
}

pub fn execute_bound_plan(
    plan: BoundPlan,
    table_data: &dyn Fn(&str) -> Option<(Vec<Vec<Value>>, Vec<(String, DataType)>)>,
) -> Result<QueryResult, ExecutionError> {
    match plan {
        BoundPlan::Select(sel) => execute_select(sel, table_data),
        BoundPlan::Insert(_) | BoundPlan::Update(_) | BoundPlan::Delete(_) => {
            Err(ExecutionError::Internal("DML not yet supported in planner".into()))
        }
        BoundPlan::CreateTable(_)
        | BoundPlan::CreateTableAs { .. }
        | BoundPlan::DropTable(_)
        | BoundPlan::CreateView { .. }
        | BoundPlan::DropView { .. }
        | BoundPlan::Vacuum(_) => {
            Err(ExecutionError::Internal("DDL not yet supported in planner".into()))
        }
    }
}

pub fn execute_select_plan(
    sel: BoundSelect,
    table_data: &dyn Fn(&str) -> Option<(Vec<Vec<Value>>, Vec<(String, DataType)>)>,
) -> Result<QueryResult, ExecutionError> {
    execute_select(sel, table_data)
}

/// Like execute_bound_plan but accepts pre-built DataChunks instead of Vec<Vec<Value>>.
/// Avoids the Value boxing/unboxing round-trip — chunks are fed directly into the scan operator.
pub fn execute_bound_plan_chunks(
    plan: BoundPlan,
    table_chunks: &dyn Fn(&str) -> Option<(Vec<DataChunk>, Vec<(String, DataType)>)>,
) -> Result<QueryResult, ExecutionError> {
    match plan {
        BoundPlan::Select(sel) => execute_select_chunks(sel, table_chunks),
        _ => Err(ExecutionError::Internal("Only SELECT supported in chunk path".into())),
    }
}

fn execute_select_chunks(
    sel: BoundSelect,
    table_chunks: &dyn Fn(&str) -> Option<(Vec<DataChunk>, Vec<(String, DataType)>)>,
) -> Result<QueryResult, ExecutionError> {
    let mut operators: Vec<Box<dyn PhysicalOperator>> = Vec::new();

    // Source: chunks fed directly — no Value boxing
    if let Some(ref table_name) = sel.table {
        let (chunks, schema) = table_chunks(table_name).ok_or_else(|| {
            ExecutionError::Internal(format!("Table '{}' not found", table_name))
        })?;
        operators.push(Box::new(InMemoryScanOperator::new(chunks, schema)));
    } else {
        return Err(ExecutionError::Internal("No table in SELECT".into()));
    }

    build_and_run_pipeline(sel, operators)
}

fn execute_select(
    sel: BoundSelect,
    table_data: &dyn Fn(&str) -> Option<(Vec<Vec<Value>>, Vec<(String, DataType)>)>,
) -> Result<QueryResult, ExecutionError> {
    let mut operators: Vec<Box<dyn PhysicalOperator>> = Vec::new();

    // Source: scan from rows (Value-based path, used for SAMPLE and fallback)
    if let Some(ref table_name) = sel.table {
        let (rows, schema) = table_data(table_name).ok_or_else(|| {
            ExecutionError::Internal(format!("Table '{}' not found", table_name))
        })?;
        operators.push(Box::new(InMemoryScanOperator::from_rows(rows, schema)));
    } else {
        return Err(ExecutionError::Internal("No table in SELECT".into()));
    }

    build_and_run_pipeline(sel, operators)
}

/// Collect every column index actually referenced by a SELECT plan.
/// Used for projection pushdown: only decode these columns from storage.
pub fn needed_columns(sel: &BoundSelect) -> Vec<usize> {
    use crate::execution::operators::filter::Predicate;
    use crate::execution::operators::project::Expression;
    use crate::execution::operators::aggregate::AggregateExpr;

    let mut cols = std::collections::BTreeSet::new();

    // Projections
    fn expr_cols(e: &Expression, out: &mut std::collections::BTreeSet<usize>) {
        match e {
            Expression::ColumnRef(i) => { out.insert(*i); }
            Expression::Add(a,b)|Expression::Sub(a,b)|
            Expression::Mul(a,b)|Expression::Div(a,b) => {
                expr_cols(a, out); expr_cols(b, out);
            }
            Expression::Negate(a) => expr_cols(a, out),
            Expression::ScalarFunc(_, args) => args.iter().for_each(|a| expr_cols(a, out)),
            Expression::Constant(_) => {}
        }
    }
    for (e, _, _) in &sel.projections { expr_cols(e, &mut cols); }

    // Filter predicate
    fn pred_cols(p: &Predicate, out: &mut std::collections::BTreeSet<usize>) {
        match p {
            Predicate::Eq(c,_)|Predicate::Neq(c,_)|Predicate::Lt(c,_)|
            Predicate::Le(c,_)|Predicate::Gt(c,_)|Predicate::Ge(c,_) => { out.insert(*c); }
            Predicate::And(a,b)|Predicate::Or(a,b) => { pred_cols(a,out); pred_cols(b,out); }
            Predicate::Not(a) => pred_cols(a, out),
        }
    }
    if let Some(p) = &sel.filter { pred_cols(p, &mut cols); }

    // GROUP BY
    cols.extend(sel.group_by_indices.iter().copied());

    // Aggregates
    for (agg, _, _) in &sel.aggregates {
        match agg {
            AggregateExpr::Sum(c)|AggregateExpr::Avg(c)|AggregateExpr::Min(c)|
            AggregateExpr::Max(c)|AggregateExpr::CountColumn(c)|
            AggregateExpr::ApproxCountDistinct(c)|AggregateExpr::ApproxPercentile(c,_)|
            AggregateExpr::Stddev(c)|AggregateExpr::Variance(c)|
            AggregateExpr::StringAgg(c,_)|AggregateExpr::CountDistinct(c) => { cols.insert(*c); }
            AggregateExpr::Count => {}
        }
    }

    // ORDER BY
    cols.extend(sel.order_by.iter().map(|(c,_)| *c));

    cols.into_iter().collect()
}

fn build_and_run_pipeline(
    sel: BoundSelect,
    mut operators: Vec<Box<dyn PhysicalOperator>>,
) -> Result<QueryResult, ExecutionError> {
    // Filter
    if let Some(predicate) = sel.filter {
        operators.push(Box::new(FilterOperator::new(predicate, sel.table_schema.clone())));
    }

    // Determine output schema and build remaining operators
    if sel.is_aggregate {
        // Aggregate query
        let agg_exprs: Vec<_> = sel.aggregates.iter().map(|(e, _, _)| e.clone()).collect();
        let mut out_names: Vec<String> = sel.group_by_indices.iter()
            .map(|&i| sel.table_schema[i].0.clone())
            .collect();
        let mut out_types: Vec<DataType> = sel.group_by_indices.iter()
            .map(|&i| sel.table_schema[i].1)
            .collect();
        for (_, name, dt) in &sel.aggregates {
            out_names.push(name.clone());
            out_types.push(*dt);
        }

        operators.push(Box::new(HashAggregateOperator::new(
            sel.group_by_indices.clone(),
            agg_exprs,
            out_names.clone(),
            out_types.clone(),
        )));

        // Sort (on aggregate output)
        if !sel.order_by.is_empty() {
            let sort_schema: Vec<(String, DataType)> = out_names.iter()
                .zip(out_types.iter())
                .map(|(n, t)| (n.clone(), *t))
                .collect();
            operators.push(Box::new(SortOperator::new(sel.order_by.clone(), sort_schema)));
        }

        // Limit
        if sel.limit.is_some() || sel.offset.is_some() {
            let limit_schema: Vec<(String, DataType)> = out_names.iter()
                .zip(out_types.iter())
                .map(|(n, t)| (n.clone(), *t))
                .collect();
            operators.push(Box::new(LimitOperator::new(
                sel.limit.unwrap_or(u64::MAX),
                sel.offset.unwrap_or(0),
                limit_schema,
            )));
        }

        let mut pipeline = Pipeline::new(operators);
        let chunks = pipeline.execute()?;
        let rows = chunks_to_rows(&chunks);

        Ok(QueryResult {
            columns: out_names,
            types: out_types,
            rows,
        })
    } else {
        // Non-aggregate query
        let all_names: Vec<String> = sel.projections.iter().map(|(_, n, _)| n.clone()).collect();
        let all_types: Vec<DataType> = sel.projections.iter().map(|(_, _, t)| *t).collect();
        let visible_count = all_names.len() - sel.hidden_projection_count;
        let out_names: Vec<String> = all_names[..visible_count].to_vec();
        let out_types: Vec<DataType> = all_types[..visible_count].to_vec();

        // Project (include hidden columns for ORDER BY)
        let exprs: Vec<_> = sel.projections.iter().map(|(e, _, _)| e.clone()).collect();
        let needs_project = exprs.iter().any(|e| !matches!(e, crate::execution::operators::project::Expression::ColumnRef(_)))
            || exprs.len() != sel.table_schema.len()
            || exprs.iter().enumerate().any(|(i, e)| {
                if let crate::execution::operators::project::Expression::ColumnRef(idx) = e {
                    *idx != i
                } else {
                    true
                }
            });

        if needs_project {
            operators.push(Box::new(ProjectOperator::new(
                exprs,
                all_names.clone(),
                all_types.clone(),
            )));
        }

        // ORDER BY + LIMIT: use TopN (bounded heap, O(N log K)) instead of Sort+Limit
        if !sel.order_by.is_empty() && sel.limit.is_some() {
            let k      = sel.limit.unwrap_or(u64::MAX) as usize;
            let offset = sel.offset.unwrap_or(0) as usize;
            let topn_schema: Vec<(String, DataType)> = all_names.iter()
                .zip(all_types.iter())
                .map(|(n, t)| (n.clone(), *t))
                .collect();
            operators.push(Box::new(TopNOperator::new(
                sel.order_by.clone(),
                k,
                offset,
                topn_schema,
            )));
            // Strip hidden columns from TopN output
            if sel.hidden_projection_count > 0 {
                let strip_exprs: Vec<_> = (0..visible_count)
                    .map(|i| crate::execution::operators::project::Expression::ColumnRef(i))
                    .collect();
                operators.push(Box::new(ProjectOperator::new(
                    strip_exprs,
                    out_names.clone(),
                    out_types.clone(),
                )));
            }
        } else {
            // ORDER BY without LIMIT: full sort
            if !sel.order_by.is_empty() {
                let sort_schema: Vec<(String, DataType)> = all_names.iter()
                    .zip(all_types.iter())
                    .map(|(n, t)| (n.clone(), *t))
                    .collect();
                operators.push(Box::new(SortOperator::new(sel.order_by.clone(), sort_schema)));
            }

            // Strip hidden columns after sorting
            if sel.hidden_projection_count > 0 {
                let strip_exprs: Vec<_> = (0..visible_count)
                    .map(|i| crate::execution::operators::project::Expression::ColumnRef(i))
                    .collect();
                operators.push(Box::new(ProjectOperator::new(
                    strip_exprs,
                    out_names.clone(),
                    out_types.clone(),
                )));
            }

            // Limit without ORDER BY
            if sel.limit.is_some() || sel.offset.is_some() {
                let limit_schema: Vec<(String, DataType)> = out_names.iter()
                    .zip(out_types.iter())
                    .map(|(n, t)| (n.clone(), *t))
                    .collect();
                operators.push(Box::new(LimitOperator::new(
                    sel.limit.unwrap_or(u64::MAX),
                    sel.offset.unwrap_or(0),
                    limit_schema,
                )));
            }
        }

        let mut pipeline = Pipeline::new(operators);
        let chunks = pipeline.execute()?;
        let rows = chunks_to_rows(&chunks);

        Ok(QueryResult {
            columns: out_names,
            types: out_types,
            rows,
        })
    }
}

fn chunks_to_rows(chunks: &[DataChunk]) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    for chunk in chunks {
        for row in chunk.iter_rows() {
            rows.push(row);
        }
    }
    rows
}
