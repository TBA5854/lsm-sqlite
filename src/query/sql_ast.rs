use crate::types::{DataType, Value};

#[derive(Debug, Clone)]
pub enum Statement {
    Select(SelectStmt),
    Insert(InsertStmt),
    Update(UpdateStmt),
    Delete(DeleteStmt),
    CreateTable(CreateTableStmt),
    /// CREATE TABLE name AS SELECT ...
    CreateTableAs { name: String, if_not_exists: bool, query: Box<SelectStmt> },
    DropTable(DropTableStmt),
    /// CREATE VIEW name AS SELECT ...
    CreateView { name: String, or_replace: bool, query: Box<SelectStmt> },
    DropView { name: String, if_exists: bool },
    /// VACUUM [table_name]
    Vacuum(Option<String>),
    Explain(Box<Statement>),
}

#[derive(Debug, Clone)]
pub struct SelectStmt {
    pub columns: Vec<SelectExpr>,
    pub from: Option<TableRef>,
    pub joins: Vec<JoinClause>,
    pub filter: Option<Expr>,
    pub group_by: Vec<Expr>,
    pub having: Option<Expr>,
    pub order_by: Vec<OrderByExpr>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
    /// USING SAMPLE n% or USING SAMPLE n ROWS
    pub sample: Option<SampleClause>,
}

#[derive(Debug, Clone)]
pub enum SampleClause {
    Percent(f64),
    Rows(u64),
}

#[derive(Debug, Clone)]
pub enum SelectExpr {
    Star,
    Expr(Expr, Option<String>),
}

#[derive(Debug, Clone)]
pub enum TableRef {
    Table(String, Option<String>),
    Subquery(Box<SelectStmt>, String),
}

#[derive(Debug, Clone)]
pub enum JoinType {
    Inner,
    Left,
    Right,
    Cross,
}

#[derive(Debug, Clone)]
pub struct JoinClause {
    pub join_type: JoinType,
    pub table: TableRef,
    pub condition: Option<Expr>,
}

#[derive(Debug, Clone)]
pub struct OverClause {
    pub partition_by: Vec<Expr>,
    pub order_by: Vec<OrderByExpr>,
}

#[derive(Debug, Clone)]
pub enum Expr {
    Column(String),
    QualifiedColumn(String, String),
    Literal(Value),
    BinaryOp(Box<Expr>, BinOp, Box<Expr>),
    UnaryOp(UnaryOp, Box<Expr>),
    Function(String, Vec<Expr>),
    IsNull(Box<Expr>),
    IsNotNull(Box<Expr>),
    Between(Box<Expr>, Box<Expr>, Box<Expr>),
    In(Box<Expr>, Vec<Expr>),
    Case {
        operand: Option<Box<Expr>>,
        when_clauses: Vec<(Expr, Expr)>,
        else_clause: Option<Box<Expr>>,
    },
    Cast(Box<Expr>, DataType),
    Star,
    CountStar,
    WindowFunc { name: String, args: Vec<Expr>, over: OverClause },
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Eq,
    Neq,
    Lt,
    Gt,
    Le,
    Ge,
    And,
    Or,
    Like,
}

#[derive(Debug, Clone, Copy)]
pub enum UnaryOp {
    Not,
    Negate,
}

#[derive(Debug, Clone)]
pub struct OrderByExpr {
    pub expr: Expr,
    pub descending: bool,
}

#[derive(Debug, Clone)]
pub struct InsertStmt {
    pub table: String,
    pub columns: Option<Vec<String>>,
    pub values: Vec<Vec<Expr>>,
}

#[derive(Debug, Clone)]
pub struct UpdateStmt {
    pub table: String,
    pub assignments: Vec<(String, Expr)>,
    pub filter: Option<Expr>,
}

#[derive(Debug, Clone)]
pub struct DeleteStmt {
    pub table: String,
    pub filter: Option<Expr>,
}

#[derive(Debug, Clone)]
pub struct CreateTableStmt {
    pub name: String,
    pub if_not_exists: bool,
    pub columns: Vec<ColumnDefStmt>,
    pub order_by: Option<Vec<String>>,
}

#[derive(Debug, Clone)]
pub struct ColumnDefStmt {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub default: Option<Expr>,
}

#[derive(Debug, Clone)]
pub struct DropTableStmt {
    pub name: String,
    pub if_exists: bool,
}
