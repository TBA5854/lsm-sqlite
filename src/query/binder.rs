use crate::catalog::CatalogSnapshot;
use crate::errors::QueryError;
use crate::execution::operators::aggregate::AggregateExpr;
use crate::execution::operators::filter::Predicate;
use crate::execution::operators::project::Expression;
use crate::execution::operators::sort::SortOrder;
use crate::query::sql_ast::*;
use crate::types::{DataType, Value};

pub struct BoundQuery {
    pub plan: BoundPlan,
}

#[derive(Debug, Clone)]
pub enum BoundWindowKind {
    RowNumber,
    Rank,
    RunningSum { col: usize },
    Lag { col: usize, offset: usize },
    Lead { col: usize, offset: usize },
}

#[derive(Debug, Clone)]
pub struct BoundWindowSpec {
    pub kind: BoundWindowKind,
    pub partition_by: Vec<usize>,
    pub order_by: Vec<(usize, bool)>,
    pub output_name: String,
    pub output_dt: crate::types::DataType,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum HavingOp { Gt, Ge, Lt, Le, Eq, Neq }

#[derive(Debug, Clone)]
pub struct HavingPred {
    pub agg_idx: usize,
    pub op: HavingOp,
    pub val: f64,
}

#[derive(Debug)]
pub enum BoundPlan {
    Select(BoundSelect),
    Insert(BoundInsert),
    Update(BoundUpdate),
    Delete(BoundDelete),
    CreateTable(CreateTableStmt),
    CreateTableAs { name: String, if_not_exists: bool, select: BoundSelect },
    DropTable(DropTableStmt),
    CreateView { name: String, or_replace: bool, select: BoundSelect },
    DropView { name: String, if_exists: bool },
    Vacuum(Option<String>),
}

#[derive(Debug)]
pub struct BoundSelect {
    pub table: Option<String>,
    pub table_schema: Vec<(String, DataType)>,
    pub projections: Vec<(Expression, String, DataType)>,
    pub filter: Option<Predicate>,
    pub group_by_indices: Vec<usize>,
    pub aggregates: Vec<(AggregateExpr, String, DataType)>,
    pub order_by: Vec<(usize, SortOrder)>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
    pub is_aggregate: bool,
    pub joins: Vec<BoundJoin>,
    pub hidden_projection_count: usize,
    pub sample: Option<crate::query::sql_ast::SampleClause>,
    pub having: Option<HavingPred>,
    /// For JOIN queries: number of columns from the left table.
    /// Combined table_schema = left_cols[0..left_col_count] + right_cols[left_col_count..].
    /// 0 if no join.
    pub left_col_count: usize,
    /// Window function specifications (empty for non-window queries)
    pub windows: Vec<BoundWindowSpec>,
}

#[derive(Debug)]
pub struct BoundJoin {
    pub join_type: JoinType,
    pub table: String,
    pub table_schema: Vec<(String, DataType)>,
    pub condition: Option<Predicate>,
    pub left_key_col: Option<usize>,   // col idx in left schema (0-based)
    pub right_key_col: Option<usize>,  // col idx in right schema (0-based)
}

#[derive(Debug)]
pub struct BoundInsert {
    pub table: String,
    pub column_indices: Vec<usize>,
    pub rows: Vec<Vec<Value>>,
}

#[derive(Debug)]
pub struct BoundUpdate {
    pub table: String,
    pub assignments: Vec<(usize, Expression)>,
    pub filter: Option<Predicate>,
}

#[derive(Debug)]
pub struct BoundDelete {
    pub table: String,
    pub filter: Option<Predicate>,
}

pub struct Binder {
    catalog: CatalogSnapshot,
}

impl Binder {
    pub fn new(catalog: CatalogSnapshot) -> Self {
        Self { catalog }
    }

    pub fn bind(&self, stmt: Statement) -> Result<BoundQuery, QueryError> {
        let plan = match stmt {
            Statement::Select(s) => BoundPlan::Select(self.bind_select(s)?),
            Statement::Insert(i) => BoundPlan::Insert(self.bind_insert(i)?),
            Statement::Update(u) => BoundPlan::Update(self.bind_update(u)?),
            Statement::Delete(d) => BoundPlan::Delete(self.bind_delete(d)?),
            Statement::CreateTable(ct) => BoundPlan::CreateTable(ct),
            Statement::CreateTableAs { name, if_not_exists, query } => {
                let select = self.bind_select(*query)?;
                BoundPlan::CreateTableAs { name, if_not_exists, select }
            }
            Statement::DropTable(dt) => BoundPlan::DropTable(dt),
            Statement::CreateView { name, or_replace, query } => {
                let select = self.bind_select(*query)?;
                BoundPlan::CreateView { name, or_replace, select }
            }
            Statement::DropView { name, if_exists } => BoundPlan::DropView { name, if_exists },
            Statement::Vacuum(table) => BoundPlan::Vacuum(table),
            Statement::Explain(inner) => {
                return self.bind(*inner);
            }
        };
        Ok(BoundQuery { plan })
    }

    fn bind_select(&self, stmt: SelectStmt) -> Result<BoundSelect, QueryError> {
        let (table_name, left_schema) = if let Some(ref from) = stmt.from {
            match from {
                TableRef::Table(name, _alias) => {
                    let meta = self.catalog.get_table(name)
                        .ok_or_else(|| QueryError::ParseError(format!("Table '{}' not found", name)))?;
                    let schema: Vec<(String, DataType)> = meta.columns.iter()
                        .map(|c| (c.name.clone(), c.data_type))
                        .collect();
                    (Some(name.clone()), schema)
                }
                TableRef::Subquery(_, _) => {
                    return Err(QueryError::UnsupportedOperation("Subqueries not yet supported".into()));
                }
            }
        } else {
            (None, vec![])
        };

        // Handle JOINs: build combined schema and bind join conditions
        let left_col_count = left_schema.len();
        let (table_schema, bound_joins) = if stmt.joins.is_empty() {
            (left_schema.clone(), vec![])
        } else {
            // Get left table alias for qualified column resolution
            let left_alias = match stmt.from.as_ref() {
                Some(TableRef::Table(name, alias)) => alias.as_deref().unwrap_or(name.as_str()).to_string(),
                _ => String::new(),
            };
            let mut combined = left_schema.clone();
            let mut bjoins = Vec::new();
            for jc in &stmt.joins {
                let (right_name, right_alias) = match &jc.table {
                    TableRef::Table(n, a) => (n.clone(), a.as_deref().unwrap_or(n.as_str()).to_string()),
                    _ => return Err(QueryError::UnsupportedOperation("Subquery join not supported".into())),
                };
                let right_meta = self.catalog.get_table(&right_name)
                    .ok_or_else(|| QueryError::ParseError(format!("Table '{}' not found", right_name)))?;
                let right_schema: Vec<(String, DataType)> = right_meta.columns.iter()
                    .map(|c| (c.name.clone(), c.data_type))
                    .collect();

                // Extract join key columns from ON condition (must be col_a = col_b)
                let (left_key_col, right_key_col) = match jc.condition.as_ref() {
                    Some(Expr::BinaryOp(lhs, BinOp::Eq, rhs)) => {
                        let lk = self.resolve_join_col(lhs, &left_schema, &right_schema, &left_alias, &right_alias, true)
                            .ok();
                        let rk = self.resolve_join_col(rhs, &left_schema, &right_schema, &left_alias, &right_alias, false)
                            .ok();
                        (lk, rk)
                    }
                    _ => (None, None),
                };

                combined.extend(right_schema.clone());
                bjoins.push(BoundJoin {
                    join_type: jc.join_type.clone(),
                    table: right_name,
                    table_schema: right_schema,
                    condition: None,
                    left_key_col,
                    right_key_col,
                });
            }
            (combined, bjoins)
        };

        // Determine if this is an aggregate query
        let has_agg_in_columns = stmt.columns.iter().any(|c| match c {
            SelectExpr::Expr(expr, _) => expr_has_aggregate(expr),
            _ => false,
        });
        let is_aggregate = has_agg_in_columns || !stmt.group_by.is_empty();

        // Bind filter (using combined schema for JOINs)
        let filter = if let Some(ref filter_expr) = stmt.filter {
            Some(self.bind_predicate(filter_expr, &table_schema)?)
        } else {
            None
        };

        // Bind GROUP BY
        let group_by_indices: Vec<usize> = stmt.group_by.iter()
            .map(|expr| self.resolve_column_index(expr, &table_schema))
            .collect::<Result<Vec<_>, _>>()?;

        // Bind projections, aggregates, and window functions
        let mut projections = Vec::new();
        let mut aggregates = Vec::new();
        let mut windows: Vec<BoundWindowSpec> = Vec::new();

        if is_aggregate {
            for col in &stmt.columns {
                match col {
                    SelectExpr::Star => {
                        return Err(QueryError::ParseError(
                            "Cannot use * with aggregate functions".into()
                        ));
                    }
                    SelectExpr::Expr(expr, alias) => {
                        if expr_has_aggregate(expr) {
                            let (agg_expr, dt) = self.bind_aggregate(expr, &table_schema)?;
                            let name = alias.clone().unwrap_or_else(|| format_agg_name(&agg_expr));
                            aggregates.push((agg_expr, name, dt));
                        } else {
                            let idx = self.resolve_column_index(expr, &table_schema)?;
                            let name = alias.clone().unwrap_or_else(|| table_schema[idx].0.clone());
                            let dt = table_schema[idx].1;
                            projections.push((Expression::ColumnRef(idx), name, dt));
                        }
                    }
                }
            }
        } else {
            match &stmt.columns[..] {
                [SelectExpr::Star] => {
                    for (i, (name, dt)) in table_schema.iter().enumerate() {
                        projections.push((Expression::ColumnRef(i), name.clone(), *dt));
                    }
                }
                _ => {
                    for col in &stmt.columns {
                        match col {
                            SelectExpr::Star => {
                                for (i, (name, dt)) in table_schema.iter().enumerate() {
                                    projections.push((Expression::ColumnRef(i), name.clone(), *dt));
                                }
                            }
                            SelectExpr::Expr(expr, alias) => {
                                if let Expr::WindowFunc { name: fn_name, args, over } = expr {
                                    let spec = self.bind_window_func(fn_name, args, over, alias.as_deref(), &table_schema)?;
                                    windows.push(spec);
                                } else {
                                    let (bound_expr, dt) = self.bind_expression(expr, &table_schema)?;
                                    let name = alias.clone().unwrap_or_else(|| expr_name(expr));
                                    projections.push((bound_expr, name, dt));
                                }
                            }
                        }
                    }
                }
            }
        }

        // Bind HAVING clause
        let having = if let Some(ref hav_expr) = stmt.having {
            if is_aggregate {
                self.bind_having(hav_expr, &table_schema, &aggregates).ok()
            } else {
                None
            }
        } else {
            None
        };

        // Bind ORDER BY
        let mut order_by = Vec::new();
        let mut hidden_projection_count = 0usize;
        for ob in &stmt.order_by {
            match self.resolve_output_index(&ob.expr, &projections, &aggregates, &group_by_indices) {
                Ok(idx) => {
                    let sort_order = if ob.descending { SortOrder::Desc } else { SortOrder::Asc };
                    order_by.push((idx, sort_order));
                }
                Err(_) => {
                    if let Expr::Column(name) = &ob.expr {
                        if let Some(pos) = table_schema.iter().position(|(n, _)| n.eq_ignore_ascii_case(name)) {
                            let idx = projections.len();
                            let (col_name, dt) = &table_schema[pos];
                            projections.push((Expression::ColumnRef(pos), col_name.clone(), *dt));
                            hidden_projection_count += 1;
                            let sort_order = if ob.descending { SortOrder::Desc } else { SortOrder::Asc };
                            order_by.push((idx, sort_order));
                        } else {
                            return Err(QueryError::ParseError(format!("Cannot resolve ORDER BY column: {}", name)));
                        }
                    } else {
                        return Err(QueryError::ParseError(format!("Cannot resolve ORDER BY: {:?}", ob.expr)));
                    }
                }
            }
        }

        Ok(BoundSelect {
            table: table_name,
            table_schema,
            projections,
            filter,
            group_by_indices,
            aggregates,
            order_by,
            limit: stmt.limit,
            offset: stmt.offset,
            is_aggregate,
            joins: bound_joins,
            hidden_projection_count,
            sample: stmt.sample,
            having,
            left_col_count,
            windows,
        })
    }

    /// Resolve a column reference to its index within the left schema (left_side=true) or right schema (false).
    /// Used for extracting join key columns from ON conditions.
    fn resolve_join_col(
        &self,
        expr: &Expr,
        left_schema: &[(String, DataType)],
        right_schema: &[(String, DataType)],
        left_alias: &str,
        right_alias: &str,
        expect_left: bool,
    ) -> Result<usize, QueryError> {
        match expr {
            Expr::QualifiedColumn(tbl, col) => {
                if tbl.eq_ignore_ascii_case(left_alias) {
                    left_schema.iter().position(|(n, _)| n.eq_ignore_ascii_case(col))
                        .ok_or_else(|| QueryError::ParseError(format!("Column '{}' not found in left table", col)))
                } else if tbl.eq_ignore_ascii_case(right_alias) {
                    right_schema.iter().position(|(n, _)| n.eq_ignore_ascii_case(col))
                        .ok_or_else(|| QueryError::ParseError(format!("Column '{}' not found in right table", col)))
                } else {
                    Err(QueryError::ParseError(format!("Unknown table alias '{}'", tbl)))
                }
            }
            Expr::Column(col) => {
                let schema = if expect_left { left_schema } else { right_schema };
                schema.iter().position(|(n, _)| n.eq_ignore_ascii_case(col))
                    .ok_or_else(|| QueryError::ParseError(format!("Column '{}' not found", col)))
            }
            _ => Err(QueryError::ParseError("Expected column in JOIN condition".into())),
        }
    }

    fn bind_having(
        &self,
        expr: &Expr,
        schema: &[(String, DataType)],
        aggregates: &[(AggregateExpr, String, DataType)],
    ) -> Result<HavingPred, QueryError> {
        let (lhs, binop, rhs) = match expr {
            Expr::BinaryOp(l, op, r) => (l.as_ref(), *op, r.as_ref()),
            _ => return Err(QueryError::UnsupportedOperation("Unsupported HAVING expression".into())),
        };

        // Try: agg_expr op literal_value
        let try_agg_lit = |agg_expr: &Expr, lit: &Expr| -> Option<(usize, f64)> {
            let (bound, _) = self.bind_aggregate(agg_expr, schema).ok()?;
            let idx = aggregates.iter().position(|(a, _, _)| aggregate_eq(a, &bound))?;
            let val = match lit {
                Expr::Literal(Value::Int(v)) => *v as f64,
                Expr::Literal(Value::Float(v)) => *v,
                _ => return None,
            };
            Some((idx, val))
        };

        let (agg_idx, val, flipped) = if let Some((i, v)) = try_agg_lit(lhs, rhs) {
            (i, v, false)
        } else if let Some((i, v)) = try_agg_lit(rhs, lhs) {
            (i, v, true)
        } else {
            return Err(QueryError::UnsupportedOperation("HAVING: cannot resolve aggregate expression".into()));
        };

        let op = match (binop, flipped) {
            (BinOp::Gt, false) | (BinOp::Lt, true)  => HavingOp::Gt,
            (BinOp::Ge, false) | (BinOp::Le, true)  => HavingOp::Ge,
            (BinOp::Lt, false) | (BinOp::Gt, true)  => HavingOp::Lt,
            (BinOp::Le, false) | (BinOp::Ge, true)  => HavingOp::Le,
            (BinOp::Eq, _)                           => HavingOp::Eq,
            (BinOp::Neq, _)                          => HavingOp::Neq,
            _ => return Err(QueryError::UnsupportedOperation("Unsupported HAVING operator".into())),
        };
        Ok(HavingPred { agg_idx, op, val })
    }

    fn bind_insert(&self, stmt: InsertStmt) -> Result<BoundInsert, QueryError> {
        let meta = self.catalog.get_table(&stmt.table)
            .ok_or_else(|| QueryError::ParseError(format!("Table '{}' not found", stmt.table)))?;

        let column_indices = if let Some(ref cols) = stmt.columns {
            cols.iter().map(|c| {
                meta.columns.iter().position(|cd| cd.name.eq_ignore_ascii_case(c))
                    .ok_or_else(|| QueryError::ParseError(format!("Column '{}' not found in table '{}'", c, stmt.table)))
            }).collect::<Result<Vec<_>, _>>()?
        } else {
            (0..meta.columns.len()).collect()
        };

        let mut rows = Vec::new();
        for row_exprs in &stmt.values {
            if row_exprs.len() != column_indices.len() {
                return Err(QueryError::ParseError(format!(
                    "Expected {} values, got {}", column_indices.len(), row_exprs.len()
                )));
            }
            let mut row = Vec::new();
            for expr in row_exprs {
                match expr {
                    Expr::Literal(v) => row.push(v.clone()),
                    Expr::UnaryOp(UnaryOp::Negate, inner) => {
                        if let Expr::Literal(Value::Int(n)) = inner.as_ref() {
                            row.push(Value::Int(-n));
                        } else if let Expr::Literal(Value::Float(f)) = inner.as_ref() {
                            row.push(Value::Float(-f));
                        } else {
                            return Err(QueryError::ParseError("Non-literal in VALUES".into()));
                        }
                    }
                    _ => return Err(QueryError::ParseError("Non-literal in VALUES".into())),
                }
            }
            rows.push(row);
        }

        Ok(BoundInsert {
            table: stmt.table,
            column_indices,
            rows,
        })
    }

    fn bind_update(&self, stmt: UpdateStmt) -> Result<BoundUpdate, QueryError> {
        let meta = self.catalog.get_table(&stmt.table)
            .ok_or_else(|| QueryError::ParseError(format!("Table '{}' not found", stmt.table)))?;

        let schema: Vec<(String, DataType)> = meta.columns.iter()
            .map(|c| (c.name.clone(), c.data_type))
            .collect();

        let mut assignments = Vec::new();
        for (col_name, expr) in &stmt.assignments {
            let idx = meta.columns.iter().position(|c| c.name.eq_ignore_ascii_case(col_name))
                .ok_or_else(|| QueryError::ParseError(format!("Column '{}' not found", col_name)))?;
            let (bound_expr, _) = self.bind_expression(expr, &schema)?;
            assignments.push((idx, bound_expr));
        }

        let filter = if let Some(ref f) = stmt.filter {
            Some(self.bind_predicate(f, &schema)?)
        } else {
            None
        };

        Ok(BoundUpdate {
            table: stmt.table,
            assignments,
            filter,
        })
    }

    fn bind_delete(&self, stmt: DeleteStmt) -> Result<BoundDelete, QueryError> {
        let meta = self.catalog.get_table(&stmt.table)
            .ok_or_else(|| QueryError::ParseError(format!("Table '{}' not found", stmt.table)))?;

        let schema: Vec<(String, DataType)> = meta.columns.iter()
            .map(|c| (c.name.clone(), c.data_type))
            .collect();

        let filter = if let Some(ref f) = stmt.filter {
            Some(self.bind_predicate(f, &schema)?)
        } else {
            None
        };

        Ok(BoundDelete { table: stmt.table, filter })
    }

    fn bind_predicate(&self, expr: &Expr, schema: &[(String, DataType)]) -> Result<Predicate, QueryError> {
        match expr {
            Expr::BinaryOp(left, op, right) => {
                match op {
                    BinOp::And => {
                        let l = self.bind_predicate(left, schema)?;
                        let r = self.bind_predicate(right, schema)?;
                        Ok(Predicate::And(Box::new(l), Box::new(r)))
                    }
                    BinOp::Or => {
                        let l = self.bind_predicate(left, schema)?;
                        let r = self.bind_predicate(right, schema)?;
                        Ok(Predicate::Or(Box::new(l), Box::new(r)))
                    }
                    BinOp::Eq | BinOp::Neq | BinOp::Lt | BinOp::Gt | BinOp::Le | BinOp::Ge => {
                        let col_idx = self.resolve_column_index(left, schema)?;
                        let value = self.expr_to_value(right)?;
                        match op {
                            BinOp::Eq => Ok(Predicate::Eq(col_idx, value)),
                            BinOp::Neq => Ok(Predicate::Neq(col_idx, value)),
                            BinOp::Lt => Ok(Predicate::Lt(col_idx, value)),
                            BinOp::Gt => Ok(Predicate::Gt(col_idx, value)),
                            BinOp::Le => Ok(Predicate::Le(col_idx, value)),
                            BinOp::Ge => Ok(Predicate::Ge(col_idx, value)),
                            _ => unreachable!(),
                        }
                    }
                    _ => Err(QueryError::UnsupportedOperation(format!("Unsupported predicate op: {:?}", op))),
                }
            }
            Expr::UnaryOp(UnaryOp::Not, inner) => {
                let p = self.bind_predicate(inner, schema)?;
                Ok(Predicate::Not(Box::new(p)))
            }
            _ => Err(QueryError::UnsupportedOperation(format!("Unsupported predicate: {:?}", expr))),
        }
    }

    fn bind_expression(&self, expr: &Expr, schema: &[(String, DataType)]) -> Result<(Expression, DataType), QueryError> {
        match expr {
            Expr::Column(name) => {
                let idx = schema.iter().position(|(n, _)| n.eq_ignore_ascii_case(name))
                    .ok_or_else(|| QueryError::ParseError(format!("Column '{}' not found", name)))?;
                Ok((Expression::ColumnRef(idx), schema[idx].1))
            }
            Expr::Literal(v) => {
                Ok((Expression::Constant(v.clone()), v.data_type()))
            }
            Expr::BinaryOp(left, op, right) => {
                let (l, lt) = self.bind_expression(left, schema)?;
                let (r, rt) = self.bind_expression(right, schema)?;
                let result_type = if lt.is_float() || rt.is_float() {
                    DataType::Float64
                } else {
                    DataType::Int64
                };
                let bound = match op {
                    BinOp::Add => Expression::Add(Box::new(l), Box::new(r)),
                    BinOp::Sub => Expression::Sub(Box::new(l), Box::new(r)),
                    BinOp::Mul => Expression::Mul(Box::new(l), Box::new(r)),
                    BinOp::Div => Expression::Div(Box::new(l), Box::new(r)),
                    _ => return Err(QueryError::UnsupportedOperation(format!("Unsupported expression op: {:?}", op))),
                };
                Ok((bound, result_type))
            }
            Expr::UnaryOp(UnaryOp::Negate, inner) => {
                let (bound, dt) = self.bind_expression(inner, schema)?;
                Ok((Expression::Negate(Box::new(bound)), dt))
            }
            Expr::Function(name, args) => {
                // Non-aggregate scalar function
                let bound_args: Result<Vec<_>, _> = args.iter()
                    .map(|a| self.bind_expression(a, schema).map(|(e, _)| e))
                    .collect();
                let return_type = scalar_func_return_type(name);
                Ok((Expression::ScalarFunc(name.clone(), bound_args?), return_type))
            }
            Expr::Cast(inner, target_dt) => {
                let (bound, _) = self.bind_expression(inner, schema)?;
                let cast_name = match target_dt {
                    DataType::Int64 | DataType::Int32 => "CAST_INT",
                    DataType::Float64 | DataType::Float32 => "CAST_FLOAT",
                    DataType::Varchar => "TO_STRING",
                    _ => "TO_STRING",
                };
                Ok((Expression::ScalarFunc(cast_name.to_string(), vec![bound]), *target_dt))
            }
            _ => Err(QueryError::UnsupportedOperation(format!("Unsupported expression: {:?}", expr))),
        }
    }

    fn bind_aggregate(&self, expr: &Expr, schema: &[(String, DataType)]) -> Result<(AggregateExpr, DataType), QueryError> {
        match expr {
            Expr::CountStar => Ok((AggregateExpr::Count, DataType::Int64)),
            Expr::Function(name, args) => {
                let upper = name.to_uppercase();
                match upper.as_str() {
                    "COUNT" => {
                        if args.len() != 1 {
                            return Err(QueryError::ParseError("COUNT expects 1 argument".into()));
                        }
                        let idx = self.resolve_column_index(&args[0], schema)?;
                        Ok((AggregateExpr::CountColumn(idx), DataType::Int64))
                    }
                    "SUM" => {
                        if args.len() != 1 {
                            return Err(QueryError::ParseError("SUM expects 1 argument".into()));
                        }
                        let idx = self.resolve_column_index(&args[0], schema)?;
                        Ok((AggregateExpr::Sum(idx), DataType::Float64))
                    }
                    "AVG" => {
                        if args.len() != 1 {
                            return Err(QueryError::ParseError("AVG expects 1 argument".into()));
                        }
                        let idx = self.resolve_column_index(&args[0], schema)?;
                        Ok((AggregateExpr::Avg(idx), DataType::Float64))
                    }
                    "MIN" => {
                        if args.len() != 1 {
                            return Err(QueryError::ParseError("MIN expects 1 argument".into()));
                        }
                        let idx = self.resolve_column_index(&args[0], schema)?;
                        Ok((AggregateExpr::Min(idx), schema[idx].1))
                    }
                    "MAX" => {
                        if args.len() != 1 {
                            return Err(QueryError::ParseError("MAX expects 1 argument".into()));
                        }
                        let idx = self.resolve_column_index(&args[0], schema)?;
                        Ok((AggregateExpr::Max(idx), schema[idx].1))
                    }
                    "STDDEV" | "STDDEV_SAMP" => {
                        if args.len() != 1 {
                            return Err(QueryError::ParseError("STDDEV expects 1 argument".into()));
                        }
                        let idx = self.resolve_column_index(&args[0], schema)?;
                        Ok((AggregateExpr::Stddev(idx), DataType::Float64))
                    }
                    "VARIANCE" | "VAR_SAMP" => {
                        if args.len() != 1 {
                            return Err(QueryError::ParseError("VARIANCE expects 1 argument".into()));
                        }
                        let idx = self.resolve_column_index(&args[0], schema)?;
                        Ok((AggregateExpr::Variance(idx), DataType::Float64))
                    }
                    "STRING_AGG" => {
                        if args.len() != 2 {
                            return Err(QueryError::ParseError(
                                "STRING_AGG expects 2 arguments: column and separator".into(),
                            ));
                        }
                        let idx = self.resolve_column_index(&args[0], schema)?;
                        let sep = match &args[1] {
                            Expr::Literal(Value::String(s)) => s.clone(),
                            _ => return Err(QueryError::ParseError(
                                "STRING_AGG separator must be a string literal".into(),
                            )),
                        };
                        Ok((AggregateExpr::StringAgg(idx, sep), DataType::Varchar))
                    }
                    "APPROX_COUNT_DISTINCT" => {
                        if args.len() != 1 {
                            return Err(QueryError::ParseError(
                                "APPROX_COUNT_DISTINCT expects 1 argument".into(),
                            ));
                        }
                        let idx = self.resolve_column_index(&args[0], schema)?;
                        Ok((AggregateExpr::ApproxCountDistinct(idx), DataType::Int64))
                    }
                    "APPROX_PERCENTILE" => {
                        if args.len() != 2 {
                            return Err(QueryError::ParseError(
                                "APPROX_PERCENTILE expects 2 arguments: column and quantile".into(),
                            ));
                        }
                        let idx = self.resolve_column_index(&args[0], schema)?;
                        let quantile = match &args[1] {
                            Expr::Literal(Value::Float(q)) => *q,
                            Expr::Literal(Value::Int(q)) => *q as f64,
                            _ => return Err(QueryError::ParseError(
                                "APPROX_PERCENTILE quantile must be a numeric literal".into(),
                            )),
                        };
                        if !(0.0..=1.0).contains(&quantile) {
                            return Err(QueryError::ParseError(
                                "APPROX_PERCENTILE quantile must be in [0, 1]".into(),
                            ));
                        }
                        Ok((AggregateExpr::ApproxPercentile(idx, quantile), DataType::Float64))
                    }
                    "COUNT_DISTINCT" => {
                        if args.len() != 1 {
                            return Err(QueryError::ParseError("COUNT(DISTINCT) expects 1 argument".into()));
                        }
                        let idx = self.resolve_column_index(&args[0], schema)?;
                        Ok((AggregateExpr::CountDistinct(idx), DataType::Int64))
                    }
                    _ => Err(QueryError::UnsupportedOperation(format!("Unknown aggregate: {}", name))),
                }
            }
            _ => Err(QueryError::ParseError("Expected aggregate function".into())),
        }
    }

    fn bind_window_func(
        &self,
        fn_name: &str,
        args: &[Expr],
        over: &crate::query::sql_ast::OverClause,
        alias: Option<&str>,
        schema: &[(String, DataType)],
    ) -> Result<BoundWindowSpec, QueryError> {
        let upper = fn_name.to_uppercase();
        let partition_by: Vec<usize> = over.partition_by.iter()
            .map(|e| self.resolve_column_index(e, schema))
            .collect::<Result<_, _>>()?;
        let order_by: Vec<(usize, bool)> = over.order_by.iter()
            .map(|ob| Ok((self.resolve_column_index(&ob.expr, schema)?, ob.descending)))
            .collect::<Result<_, QueryError>>()?;

        let (kind, output_dt) = match upper.as_str() {
            "ROW_NUMBER" => (BoundWindowKind::RowNumber, DataType::Int64),
            "RANK" => (BoundWindowKind::Rank, DataType::Int64),
            "SUM" => {
                let col = args.first()
                    .map(|e| self.resolve_column_index(e, schema))
                    .transpose()?
                    .ok_or_else(|| QueryError::ParseError("SUM() requires an argument".into()))?;
                let dt = schema.get(col).map(|(_, dt)| *dt).unwrap_or(DataType::Float64);
                (BoundWindowKind::RunningSum { col }, dt)
            }
            "LAG" => {
                let col = args.first()
                    .map(|e| self.resolve_column_index(e, schema))
                    .transpose()?
                    .ok_or_else(|| QueryError::ParseError("LAG() requires an argument".into()))?;
                let offset = args.get(1)
                    .and_then(|e| if let Expr::Literal(Value::Int(n)) = e { Some(*n as usize) } else { None })
                    .unwrap_or(1);
                let dt = schema.get(col).map(|(_, dt)| *dt).unwrap_or(DataType::Float64);
                (BoundWindowKind::Lag { col, offset }, dt)
            }
            "LEAD" => {
                let col = args.first()
                    .map(|e| self.resolve_column_index(e, schema))
                    .transpose()?
                    .ok_or_else(|| QueryError::ParseError("LEAD() requires an argument".into()))?;
                let offset = args.get(1)
                    .and_then(|e| if let Expr::Literal(Value::Int(n)) = e { Some(*n as usize) } else { None })
                    .unwrap_or(1);
                let dt = schema.get(col).map(|(_, dt)| *dt).unwrap_or(DataType::Float64);
                (BoundWindowKind::Lead { col, offset }, dt)
            }
            _ => return Err(QueryError::UnsupportedOperation(format!("Unsupported window function: {}", fn_name))),
        };

        let output_name = alias.map(|s| s.to_string())
            .unwrap_or_else(|| format!("{}()", fn_name.to_lowercase()));

        Ok(BoundWindowSpec { kind, partition_by, order_by, output_name, output_dt })
    }

    fn resolve_column_index(&self, expr: &Expr, schema: &[(String, DataType)]) -> Result<usize, QueryError> {
        match expr {
            Expr::Column(name) | Expr::QualifiedColumn(_, name) => {
                schema.iter().position(|(n, _)| n.eq_ignore_ascii_case(name))
                    .ok_or_else(|| QueryError::ParseError(format!("Column '{}' not found", name)))
            }
            _ => Err(QueryError::ParseError("Expected column reference".into())),
        }
    }

    fn resolve_output_index(
        &self,
        expr: &Expr,
        projections: &[(Expression, String, DataType)],
        aggregates: &[(AggregateExpr, String, DataType)],
        group_by: &[usize],
    ) -> Result<usize, QueryError> {
        if let Expr::Column(name) = expr {
            // Check projections (group by columns come first in output)
            for (i, (_, pname, _)) in projections.iter().enumerate() {
                if pname.eq_ignore_ascii_case(name) {
                    return Ok(i);
                }
            }
            // Check aggregates (come after group by columns)
            let offset = group_by.len();
            for (i, (_, aname, _)) in aggregates.iter().enumerate() {
                if aname.eq_ignore_ascii_case(name) {
                    return Ok(offset + i);
                }
            }
        }
        // Try treating as output column index for ORDER BY 1, 2, ...
        if let Expr::Literal(Value::Int(n)) = expr {
            let idx = (*n as usize).saturating_sub(1);
            return Ok(idx);
        }
        Err(QueryError::ParseError(format!("Cannot resolve ORDER BY: {:?}", expr)))
    }

    fn expr_to_value(&self, expr: &Expr) -> Result<Value, QueryError> {
        match expr {
            Expr::Literal(v) => Ok(v.clone()),
            Expr::UnaryOp(UnaryOp::Negate, inner) => {
                let v = self.expr_to_value(inner)?;
                match v {
                    Value::Int(n) => Ok(Value::Int(-n)),
                    Value::Float(f) => Ok(Value::Float(-f)),
                    _ => Err(QueryError::ParseError("Cannot negate non-numeric".into())),
                }
            }
            _ => Err(QueryError::ParseError(format!("Expected literal value, got {:?}", expr))),
        }
    }
}

fn expr_has_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::CountStar => true,
        Expr::Function(name, _) => {
            let upper = name.to_uppercase();
            matches!(
                upper.as_str(),
                "COUNT"
                    | "SUM"
                    | "AVG"
                    | "MIN"
                    | "MAX"
                    | "APPROX_COUNT_DISTINCT"
                    | "APPROX_PERCENTILE"
                    | "STDDEV"
                    | "STDDEV_SAMP"
                    | "VARIANCE"
                    | "VAR_SAMP"
                    | "STRING_AGG"
                    | "COUNT_DISTINCT"
            )
        }
        Expr::BinaryOp(l, _, r) => expr_has_aggregate(l) || expr_has_aggregate(r),
        Expr::UnaryOp(_, inner) => expr_has_aggregate(inner),
        _ => false,
    }
}

fn expr_name(expr: &Expr) -> String {
    match expr {
        Expr::Column(name) => name.clone(),
        Expr::QualifiedColumn(t, c) => format!("{}.{}", t, c),
        Expr::CountStar => "count(*)".into(),
        Expr::Function(name, _) => name.clone(),
        Expr::Literal(v) => format!("{:?}", v),
        _ => "?".into(),
    }
}

fn format_agg_name(agg: &AggregateExpr) -> String {
    match agg {
        AggregateExpr::Count => "count(*)".into(),
        AggregateExpr::CountColumn(i) => format!("count(col{})", i),
        AggregateExpr::Sum(i) => format!("sum(col{})", i),
        AggregateExpr::Avg(i) => format!("avg(col{})", i),
        AggregateExpr::Min(i) => format!("min(col{})", i),
        AggregateExpr::Max(i) => format!("max(col{})", i),
        AggregateExpr::ApproxCountDistinct(i) => format!("approx_count_distinct(col{})", i),
        AggregateExpr::ApproxPercentile(i, q) => format!("approx_percentile(col{}, {})", i, q),
        AggregateExpr::Stddev(i) => format!("stddev(col{})", i),
        AggregateExpr::Variance(i) => format!("variance(col{})", i),
        AggregateExpr::StringAgg(i, sep) => format!("string_agg(col{}, '{}')", i, sep),
        AggregateExpr::CountDistinct(i) => format!("count_distinct(col{})", i),
    }
}

fn aggregate_eq(a: &AggregateExpr, b: &AggregateExpr) -> bool {
    match (a, b) {
        (AggregateExpr::Count, AggregateExpr::Count) => true,
        (AggregateExpr::CountColumn(x), AggregateExpr::CountColumn(y)) => x == y,
        (AggregateExpr::Sum(x), AggregateExpr::Sum(y)) => x == y,
        (AggregateExpr::Avg(x), AggregateExpr::Avg(y)) => x == y,
        (AggregateExpr::Min(x), AggregateExpr::Min(y)) => x == y,
        (AggregateExpr::Max(x), AggregateExpr::Max(y)) => x == y,
        (AggregateExpr::CountDistinct(x), AggregateExpr::CountDistinct(y)) => x == y,
        _ => false,
    }
}

fn scalar_func_return_type(name: &str) -> DataType {
    match name.to_uppercase().as_str() {
        "LENGTH" | "LEN" | "JSON_ARRAY_LENGTH" | "ARRAY_LENGTH" | "ARRAY_CONTAINS"
        | "MOD" | "CAST_INT" | "INT" => DataType::Int64,
        "ABS" | "CEIL" | "CEILING" | "FLOOR" | "ROUND" | "SQRT" | "POWER" | "POW"
        | "CAST_FLOAT" | "FLOAT" => DataType::Float64,
        "JSON_EXTRACT" | "JSON_VALUE" => DataType::Varchar, // value type unknown at bind time
        "COALESCE" | "NULLIF" => DataType::Varchar,         // simplified
        _ => DataType::Varchar, // default: string output
    }
}
