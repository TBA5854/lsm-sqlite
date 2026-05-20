use crate::errors::QueryError;
use crate::query::sql_ast::*;
use crate::types::{DataType, Value};

#[derive(Debug, Clone, PartialEq)]
pub enum Token {
    // Keywords
    Select, From, Where, Group, By, Having, Order, Asc, Desc,
    Limit, Offset, As, On, Join, Inner, Left, Right, Cross, Full, Outer,
    And, Or, Not, In, Between, Like, Is, Null,
    Insert, Into, Values, Update, Set, Delete,
    Create, Drop, Table, If, Exists,
    Case, When, Then, Else, End,
    Cast, Distinct,
    Explain,
    True, False,
    // Types
    Int, Integer, Bigint, Smallint, Float, Double, Real, Bool, Boolean,
    Varchar, Text, Blob, Date, Timestamp,
    // Literals
    IntLit(i64),
    FloatLit(f64),
    StringLit(String),
    // Identifiers
    Ident(String),
    // Operators
    Plus, Minus, Star, Slash, Percent,
    Eq, Neq, Lt, Gt, Le, Ge,
    // Punctuation
    LParen, RParen, Comma, Semicolon, Dot,
    // End
    Eof,
}

pub struct SqlParser {
    tokens: Vec<Token>,
    pos: usize,
}

impl SqlParser {
    pub fn new(sql: &str) -> Result<Self, QueryError> {
        let tokens = tokenize(sql)?;
        Ok(Self { tokens, pos: 0 })
    }

    pub fn parse(&mut self) -> Result<Statement, QueryError> {
        let stmt = match self.peek() {
            Token::Select => Statement::Select(self.parse_select()?),
            Token::Insert => Statement::Insert(self.parse_insert()?),
            Token::Update => Statement::Update(self.parse_update()?),
            Token::Delete => Statement::Delete(self.parse_delete()?),
            Token::Create => self.parse_create_statement()?,
            Token::Drop => self.parse_drop_statement()?,
            Token::Explain => {
                self.advance();
                let inner = self.parse()?;
                Statement::Explain(Box::new(inner))
            }
            Token::Ident(s) if s.eq_ignore_ascii_case("VACUUM") => {
                self.advance();
                let table = if matches!(self.peek(), Token::Ident(_)) && !self.is_keyword_next() {
                    Some(self.expect_ident()?)
                } else {
                    None
                };
                Statement::Vacuum(table)
            }
            _ => return Err(QueryError::ParseError(format!(
                "Unexpected token: {:?}", self.peek()
            ))),
        };
        if self.peek() == &Token::Semicolon {
            self.advance();
        }
        Ok(stmt)
    }

    fn parse_select(&mut self) -> Result<SelectStmt, QueryError> {
        self.expect(&Token::Select)?;

        let columns = self.parse_select_columns()?;

        let from = if self.peek() == &Token::From {
            self.advance();
            Some(self.parse_table_ref()?)
        } else {
            None
        };

        let mut joins = Vec::new();
        loop {
            if let Some(jt) = self.try_parse_join_type() {
                let table = self.parse_table_ref()?;
                let condition = if self.peek() == &Token::On {
                    self.advance();
                    Some(self.parse_expr()?)
                } else {
                    None
                };
                joins.push(JoinClause { join_type: jt, table, condition });
            } else {
                break;
            }
        }

        let filter = if self.peek() == &Token::Where {
            self.advance();
            Some(self.parse_expr()?)
        } else {
            None
        };

        let group_by = if self.peek() == &Token::Group {
            self.advance();
            self.expect(&Token::By)?;
            self.parse_expr_list()?
        } else {
            vec![]
        };

        let having = if self.peek() == &Token::Having {
            self.advance();
            Some(self.parse_expr()?)
        } else {
            None
        };

        let order_by = if self.peek() == &Token::Order {
            self.advance();
            self.expect(&Token::By)?;
            self.parse_order_by_list()?
        } else {
            vec![]
        };

        let limit = if self.peek() == &Token::Limit {
            self.advance();
            Some(self.expect_int_literal()? as u64)
        } else {
            None
        };

        let offset = if self.peek() == &Token::Offset {
            self.advance();
            Some(self.expect_int_literal()? as u64)
        } else {
            None
        };

        // USING SAMPLE n% or USING SAMPLE n ROWS
        let sample = if matches!(self.peek(), Token::Ident(s) if s.eq_ignore_ascii_case("USING")) {
            self.advance();
            if matches!(self.peek(), Token::Ident(s) if s.eq_ignore_ascii_case("SAMPLE")) {
                self.advance();
                match self.peek().clone() {
                    Token::FloatLit(f) => {
                        self.advance();
                        if matches!(self.peek(), Token::Ident(s) if s == "%") {
                            self.advance();
                        }
                        Some(SampleClause::Percent(f.clamp(0.0, 100.0)))
                    }
                    Token::IntLit(n) => {
                        self.advance();
                        if matches!(self.peek(), Token::Ident(s) if s.eq_ignore_ascii_case("ROWS")) {
                            self.advance();
                            Some(SampleClause::Rows(n as u64))
                        } else {
                            Some(SampleClause::Percent((n as f64).clamp(0.0, 100.0)))
                        }
                    }
                    _ => None,
                }
            } else {
                None
            }
        } else {
            None
        };

        Ok(SelectStmt {
            columns, from, joins, filter, group_by, having,
            order_by, limit, offset, sample,
        })
    }

    fn parse_select_columns(&mut self) -> Result<Vec<SelectExpr>, QueryError> {
        let mut cols = Vec::new();
        loop {
            if self.peek() == &Token::Star {
                self.advance();
                cols.push(SelectExpr::Star);
            } else {
                let expr = self.parse_expr()?;
                let alias = if self.peek() == &Token::As {
                    self.advance();
                    Some(self.expect_ident()?)
                } else if matches!(self.peek(), Token::Ident(_)) && !self.is_keyword_next() {
                    Some(self.expect_ident()?)
                } else {
                    None
                };
                cols.push(SelectExpr::Expr(expr, alias));
            }
            if self.peek() == &Token::Comma {
                self.advance();
            } else {
                break;
            }
        }
        Ok(cols)
    }

    fn parse_table_ref(&mut self) -> Result<TableRef, QueryError> {
        let name = self.expect_ident()?;
        let alias = if self.peek() == &Token::As {
            self.advance();
            Some(self.expect_ident()?)
        } else if matches!(self.peek(), Token::Ident(_)) && !self.is_keyword_next() {
            Some(self.expect_ident()?)
        } else {
            None
        };
        Ok(TableRef::Table(name, alias))
    }

    fn try_parse_join_type(&mut self) -> Option<JoinType> {
        match self.peek() {
            Token::Join => {
                self.advance();
                Some(JoinType::Inner)
            }
            Token::Inner => {
                self.advance();
                self.expect(&Token::Join).ok()?;
                Some(JoinType::Inner)
            }
            Token::Left => {
                self.advance();
                if self.peek() == &Token::Outer { self.advance(); }
                self.expect(&Token::Join).ok()?;
                Some(JoinType::Left)
            }
            Token::Right => {
                self.advance();
                if self.peek() == &Token::Outer { self.advance(); }
                self.expect(&Token::Join).ok()?;
                Some(JoinType::Right)
            }
            Token::Cross => {
                self.advance();
                self.expect(&Token::Join).ok()?;
                Some(JoinType::Cross)
            }
            _ => None,
        }
    }

    fn parse_order_by_list(&mut self) -> Result<Vec<OrderByExpr>, QueryError> {
        let mut result = Vec::new();
        loop {
            let expr = self.parse_expr()?;
            let descending = if self.peek() == &Token::Desc {
                self.advance();
                true
            } else {
                if self.peek() == &Token::Asc {
                    self.advance();
                }
                false
            };
            result.push(OrderByExpr { expr, descending });
            if self.peek() == &Token::Comma {
                self.advance();
            } else {
                break;
            }
        }
        Ok(result)
    }

    fn parse_insert(&mut self) -> Result<InsertStmt, QueryError> {
        self.expect(&Token::Insert)?;
        self.expect(&Token::Into)?;
        let table = self.expect_ident()?;

        let columns = if self.peek() == &Token::LParen {
            self.advance();
            let cols = self.parse_ident_list()?;
            self.expect(&Token::RParen)?;
            Some(cols)
        } else {
            None
        };

        self.expect(&Token::Values)?;

        let mut values = Vec::new();
        loop {
            self.expect(&Token::LParen)?;
            let row = self.parse_expr_list()?;
            self.expect(&Token::RParen)?;
            values.push(row);
            if self.peek() == &Token::Comma {
                self.advance();
            } else {
                break;
            }
        }

        Ok(InsertStmt { table, columns, values })
    }

    fn parse_update(&mut self) -> Result<UpdateStmt, QueryError> {
        self.expect(&Token::Update)?;
        let table = self.expect_ident()?;
        self.expect(&Token::Set)?;

        let mut assignments = Vec::new();
        loop {
            let col = self.expect_ident()?;
            self.expect(&Token::Eq)?;
            let expr = self.parse_expr()?;
            assignments.push((col, expr));
            if self.peek() == &Token::Comma {
                self.advance();
            } else {
                break;
            }
        }

        let filter = if self.peek() == &Token::Where {
            self.advance();
            Some(self.parse_expr()?)
        } else {
            None
        };

        Ok(UpdateStmt { table, assignments, filter })
    }

    fn parse_delete(&mut self) -> Result<DeleteStmt, QueryError> {
        self.expect(&Token::Delete)?;
        self.expect(&Token::From)?;
        let table = self.expect_ident()?;

        let filter = if self.peek() == &Token::Where {
            self.advance();
            Some(self.parse_expr()?)
        } else {
            None
        };

        Ok(DeleteStmt { table, filter })
    }

    fn parse_create_statement(&mut self) -> Result<Statement, QueryError> {
        self.expect(&Token::Create)?;
        // OR REPLACE (for views) — OR is a keyword token Token::Or
        let or_replace = if self.peek() == &Token::Or {
            self.advance();
            if matches!(self.peek(), Token::Ident(s) if s.eq_ignore_ascii_case("REPLACE")) {
                self.advance();
            }
            true
        } else {
            false
        };

        match self.peek().clone() {
            Token::Table => {
                self.advance(); // consume TABLE
                let if_not_exists = if self.peek() == &Token::If {
                    self.advance();
                    self.expect(&Token::Not)?;
                    self.expect(&Token::Exists)?;
                    true
                } else {
                    false
                };
                let name = self.expect_ident()?;
                // CTAS: CREATE TABLE name AS SELECT ...
                if self.peek() == &Token::As {
                    self.advance();
                    let query = self.parse_select()?;
                    return Ok(Statement::CreateTableAs {
                        name,
                        if_not_exists,
                        query: Box::new(query),
                    });
                }
                // Regular CREATE TABLE
                let ct = self.parse_create_table_columns(name, if_not_exists)?;
                Ok(Statement::CreateTable(ct))
            }
            Token::Ident(ref s) if s.eq_ignore_ascii_case("VIEW") => {
                self.advance();
                let name = self.expect_ident()?;
                if matches!(self.peek(), Token::As) {
                    self.advance();
                }
                let query = self.parse_select()?;
                Ok(Statement::CreateView {
                    name,
                    or_replace,
                    query: Box::new(query),
                })
            }
            _ => Err(QueryError::ParseError(format!(
                "Expected TABLE or VIEW after CREATE, got {:?}",
                self.peek()
            ))),
        }
    }

    fn parse_drop_statement(&mut self) -> Result<Statement, QueryError> {
        self.expect(&Token::Drop)?;
        match self.peek().clone() {
            Token::Table => {
                self.advance(); // consume TABLE
                Ok(Statement::DropTable(self.parse_drop_table_body()?))
            }
            Token::Ident(ref s) if s.eq_ignore_ascii_case("VIEW") => {
                self.advance();
                let if_exists = if self.peek() == &Token::If {
                    self.advance();
                    self.expect(&Token::Exists)?;
                    true
                } else {
                    false
                };
                let name = self.expect_ident()?;
                Ok(Statement::DropView { name, if_exists })
            }
            _ => Err(QueryError::ParseError(format!(
                "Expected TABLE or VIEW after DROP, got {:?}",
                self.peek()
            ))),
        }
    }

    fn parse_create_table(&mut self) -> Result<CreateTableStmt, QueryError> {
        self.expect(&Token::Create)?;
        self.expect(&Token::Table)?;
        let if_not_exists = if self.peek() == &Token::If {
            self.advance();
            self.expect(&Token::Not)?;
            self.expect(&Token::Exists)?;
            true
        } else {
            false
        };
        let name = self.expect_ident()?;
        self.parse_create_table_columns(name, if_not_exists)
    }

    fn parse_create_table_columns(&mut self, name: String, if_not_exists: bool) -> Result<CreateTableStmt, QueryError> {
        self.expect(&Token::LParen)?;

        let mut columns = Vec::new();
        loop {
            let col_name = self.expect_ident()?;
            let data_type = self.parse_data_type()?;
            let mut nullable = true;
            let mut default = None;

            loop {
                if self.peek() == &Token::Not {
                    self.advance();
                    self.expect(&Token::Null)?;
                    nullable = false;
                } else if matches!(self.peek(), Token::Ident(s) if s.to_uppercase() == "DEFAULT") {
                    self.advance();
                    default = Some(self.parse_primary_expr()?);
                } else {
                    break;
                }
            }

            columns.push(ColumnDefStmt { name: col_name, data_type, nullable, default });

            if self.peek() == &Token::Comma {
                self.advance();
            } else {
                break;
            }
        }
        self.expect(&Token::RParen)?;

        let order_by = if self.peek() == &Token::Order {
            self.advance();
            self.expect(&Token::By)?;
            self.expect(&Token::LParen)?;
            let cols = self.parse_ident_list()?;
            self.expect(&Token::RParen)?;
            Some(cols)
        } else {
            None
        };

        Ok(CreateTableStmt { name, if_not_exists, columns, order_by })
    }

    fn parse_drop_table(&mut self) -> Result<DropTableStmt, QueryError> {
        self.expect(&Token::Drop)?;
        self.expect(&Token::Table)?;
        self.parse_drop_table_body()
    }

    fn parse_drop_table_body(&mut self) -> Result<DropTableStmt, QueryError> {
        let if_exists = if self.peek() == &Token::If {
            self.advance();
            self.expect(&Token::Exists)?;
            true
        } else {
            false
        };
        let name = self.expect_ident()?;
        Ok(DropTableStmt { name, if_exists })
    }

    fn parse_data_type(&mut self) -> Result<DataType, QueryError> {
        let tok = self.advance().clone();
        match &tok {
            Token::Int | Token::Integer => Ok(DataType::Int64),
            Token::Bigint => Ok(DataType::Int64),
            Token::Smallint => Ok(DataType::Int16),
            Token::Float | Token::Real => Ok(DataType::Float32),
            Token::Double => Ok(DataType::Float64),
            Token::Bool | Token::Boolean => Ok(DataType::Bool),
            Token::Varchar | Token::Text => {
                if self.peek() == &Token::LParen {
                    self.advance();
                    self.expect_int_literal()?;
                    self.expect(&Token::RParen)?;
                }
                Ok(DataType::Varchar)
            }
            Token::Blob => Ok(DataType::Blob),
            Token::Date => Ok(DataType::Date),
            Token::Timestamp => Ok(DataType::Timestamp),
            Token::Ident(s) => match s.to_uppercase().as_str() {
                "INT" | "INTEGER" | "BIGINT" => Ok(DataType::Int64),
                "SMALLINT" => Ok(DataType::Int16),
                "TINYINT" => Ok(DataType::Int8),
                "FLOAT" | "REAL" => Ok(DataType::Float32),
                "DOUBLE" => Ok(DataType::Float64),
                "BOOLEAN" | "BOOL" => Ok(DataType::Bool),
                "VARCHAR" | "TEXT" | "STRING" => {
                    if self.peek() == &Token::LParen {
                        self.advance();
                        self.expect_int_literal()?;
                        self.expect(&Token::RParen)?;
                    }
                    Ok(DataType::Varchar)
                }
                "BLOB" => Ok(DataType::Blob),
                "DATE" => Ok(DataType::Date),
                "TIMESTAMP" => Ok(DataType::Timestamp),
                _ => Err(QueryError::ParseError(format!("Unknown type: {}", s))),
            },
            _ => Err(QueryError::ParseError(format!("Expected data type, got {:?}", tok))),
        }
    }

    // Expression parsing with operator precedence
    fn parse_expr(&mut self) -> Result<Expr, QueryError> {
        self.parse_or_expr()
    }

    fn parse_or_expr(&mut self) -> Result<Expr, QueryError> {
        let mut left = self.parse_and_expr()?;
        while self.peek() == &Token::Or {
            self.advance();
            let right = self.parse_and_expr()?;
            left = Expr::BinaryOp(Box::new(left), BinOp::Or, Box::new(right));
        }
        Ok(left)
    }

    fn parse_and_expr(&mut self) -> Result<Expr, QueryError> {
        let mut left = self.parse_not_expr()?;
        while self.peek() == &Token::And {
            self.advance();
            let right = self.parse_not_expr()?;
            left = Expr::BinaryOp(Box::new(left), BinOp::And, Box::new(right));
        }
        Ok(left)
    }

    fn parse_not_expr(&mut self) -> Result<Expr, QueryError> {
        if self.peek() == &Token::Not {
            self.advance();
            let expr = self.parse_not_expr()?;
            return Ok(Expr::UnaryOp(UnaryOp::Not, Box::new(expr)));
        }
        self.parse_comparison_expr()
    }

    fn parse_comparison_expr(&mut self) -> Result<Expr, QueryError> {
        let mut left = self.parse_addition_expr()?;

        loop {
            let op = match self.peek() {
                Token::Eq => Some(BinOp::Eq),
                Token::Neq => Some(BinOp::Neq),
                Token::Lt => Some(BinOp::Lt),
                Token::Gt => Some(BinOp::Gt),
                Token::Le => Some(BinOp::Le),
                Token::Ge => Some(BinOp::Ge),
                Token::Like => Some(BinOp::Like),
                _ => None,
            };

            if let Some(op) = op {
                self.advance();
                let right = self.parse_addition_expr()?;
                left = Expr::BinaryOp(Box::new(left), op, Box::new(right));
            } else if self.peek() == &Token::Is {
                self.advance();
                if self.peek() == &Token::Not {
                    self.advance();
                    self.expect(&Token::Null)?;
                    left = Expr::IsNotNull(Box::new(left));
                } else {
                    self.expect(&Token::Null)?;
                    left = Expr::IsNull(Box::new(left));
                }
            } else if self.peek() == &Token::In {
                self.advance();
                self.expect(&Token::LParen)?;
                let list = self.parse_expr_list()?;
                self.expect(&Token::RParen)?;
                left = Expr::In(Box::new(left), list);
            } else if self.peek() == &Token::Between {
                self.advance();
                let low = self.parse_addition_expr()?;
                self.expect(&Token::And)?;
                let high = self.parse_addition_expr()?;
                left = Expr::Between(Box::new(left), Box::new(low), Box::new(high));
            } else if self.peek() == &Token::Not {
                let saved = self.pos;
                self.advance();
                if self.peek() == &Token::In {
                    self.advance();
                    self.expect(&Token::LParen)?;
                    let list = self.parse_expr_list()?;
                    self.expect(&Token::RParen)?;
                    left = Expr::UnaryOp(
                        UnaryOp::Not,
                        Box::new(Expr::In(Box::new(left), list)),
                    );
                } else if self.peek() == &Token::Between {
                    self.advance();
                    let low = self.parse_addition_expr()?;
                    self.expect(&Token::And)?;
                    let high = self.parse_addition_expr()?;
                    left = Expr::UnaryOp(
                        UnaryOp::Not,
                        Box::new(Expr::Between(Box::new(left), Box::new(low), Box::new(high))),
                    );
                } else if self.peek() == &Token::Like {
                    self.advance();
                    let right = self.parse_addition_expr()?;
                    left = Expr::UnaryOp(
                        UnaryOp::Not,
                        Box::new(Expr::BinaryOp(Box::new(left), BinOp::Like, Box::new(right))),
                    );
                } else {
                    self.pos = saved;
                    break;
                }
            } else {
                break;
            }
        }

        Ok(left)
    }

    fn parse_addition_expr(&mut self) -> Result<Expr, QueryError> {
        let mut left = self.parse_multiplication_expr()?;
        loop {
            let op = match self.peek() {
                Token::Plus => Some(BinOp::Add),
                Token::Minus => Some(BinOp::Sub),
                _ => None,
            };
            if let Some(op) = op {
                self.advance();
                let right = self.parse_multiplication_expr()?;
                left = Expr::BinaryOp(Box::new(left), op, Box::new(right));
            } else {
                break;
            }
        }
        Ok(left)
    }

    fn parse_multiplication_expr(&mut self) -> Result<Expr, QueryError> {
        let mut left = self.parse_unary_expr()?;
        loop {
            let op = match self.peek() {
                Token::Star => Some(BinOp::Mul),
                Token::Slash => Some(BinOp::Div),
                Token::Percent => Some(BinOp::Mod),
                _ => None,
            };
            if let Some(op) = op {
                self.advance();
                let right = self.parse_unary_expr()?;
                left = Expr::BinaryOp(Box::new(left), op, Box::new(right));
            } else {
                break;
            }
        }
        Ok(left)
    }

    fn parse_unary_expr(&mut self) -> Result<Expr, QueryError> {
        if self.peek() == &Token::Minus {
            self.advance();
            let expr = self.parse_primary_expr()?;
            return Ok(Expr::UnaryOp(UnaryOp::Negate, Box::new(expr)));
        }
        self.parse_primary_expr()
    }

    fn parse_primary_expr(&mut self) -> Result<Expr, QueryError> {
        let tok = self.peek().clone();
        match tok {
            Token::IntLit(n) => {
                self.advance();
                Ok(Expr::Literal(Value::Int(n)))
            }
            Token::FloatLit(f) => {
                self.advance();
                Ok(Expr::Literal(Value::Float(f)))
            }
            Token::StringLit(s) => {
                self.advance();
                Ok(Expr::Literal(Value::String(s)))
            }
            Token::True => {
                self.advance();
                Ok(Expr::Literal(Value::Int(1)))
            }
            Token::False => {
                self.advance();
                Ok(Expr::Literal(Value::Int(0)))
            }
            Token::Null => {
                self.advance();
                Ok(Expr::Literal(Value::Int(0))) // placeholder until Value::Null
            }
            Token::Star => {
                self.advance();
                Ok(Expr::Star)
            }
            Token::Case => self.parse_case_expr(),
            Token::Cast => self.parse_cast_expr(),
            Token::LParen => {
                self.advance();
                let expr = self.parse_expr()?;
                self.expect(&Token::RParen)?;
                Ok(expr)
            }
            Token::Ident(name) => {
                self.advance();
                if self.peek() == &Token::LParen {
                    // Function call
                    self.advance();
                    let upper = name.to_uppercase();
                    if upper == "COUNT" && self.peek() == &Token::Star {
                        self.advance();
                        self.expect(&Token::RParen)?;
                        return Ok(Expr::CountStar);
                    }
                    if upper == "COUNT" && self.peek() == &Token::Distinct {
                        self.advance(); // consume DISTINCT
                        let args = self.parse_expr_list()?;
                        self.expect(&Token::RParen)?;
                        return Ok(Expr::Function("COUNT_DISTINCT".to_string(), args));
                    }
                    let args = if self.peek() == &Token::RParen {
                        vec![]
                    } else {
                        self.parse_expr_list()?
                    };
                    self.expect(&Token::RParen)?;
                    // Check for OVER clause (window function)
                    if matches!(self.peek(), Token::Ident(s) if s.eq_ignore_ascii_case("OVER")) {
                        self.advance(); // consume OVER
                        self.expect(&Token::LParen)?;
                        let partition_by = if matches!(self.peek(), Token::Ident(s) if s.eq_ignore_ascii_case("PARTITION")) {
                            self.advance(); // consume PARTITION
                            self.expect(&Token::By)?;
                            self.parse_expr_list()?
                        } else { vec![] };
                        let order_by = if self.peek() == &Token::Order {
                            self.advance(); // consume ORDER
                            self.expect(&Token::By)?;
                            self.parse_order_by_list()?
                        } else { vec![] };
                        self.expect(&Token::RParen)?;
                        return Ok(Expr::WindowFunc {
                            name,
                            args,
                            over: crate::query::sql_ast::OverClause { partition_by, order_by },
                        });
                    }
                    Ok(Expr::Function(name, args))
                } else if self.peek() == &Token::Dot {
                    // Qualified column: table.column
                    self.advance();
                    let col = self.expect_ident()?;
                    Ok(Expr::QualifiedColumn(name, col))
                } else {
                    Ok(Expr::Column(name))
                }
            }
            _ => Err(QueryError::ParseError(format!(
                "Expected expression, got {:?}", tok
            ))),
        }
    }

    fn parse_case_expr(&mut self) -> Result<Expr, QueryError> {
        self.expect(&Token::Case)?;
        let operand = if self.peek() != &Token::When {
            Some(Box::new(self.parse_expr()?))
        } else {
            None
        };
        let mut when_clauses = Vec::new();
        while self.peek() == &Token::When {
            self.advance();
            let cond = self.parse_expr()?;
            self.expect(&Token::Then)?;
            let result = self.parse_expr()?;
            when_clauses.push((cond, result));
        }
        let else_clause = if self.peek() == &Token::Else {
            self.advance();
            Some(Box::new(self.parse_expr()?))
        } else {
            None
        };
        self.expect(&Token::End)?;
        Ok(Expr::Case { operand, when_clauses, else_clause })
    }

    fn parse_cast_expr(&mut self) -> Result<Expr, QueryError> {
        self.expect(&Token::Cast)?;
        self.expect(&Token::LParen)?;
        let expr = self.parse_expr()?;
        self.expect(&Token::As)?;
        let data_type = self.parse_data_type()?;
        self.expect(&Token::RParen)?;
        Ok(Expr::Cast(Box::new(expr), data_type))
    }

    fn parse_expr_list(&mut self) -> Result<Vec<Expr>, QueryError> {
        let mut exprs = Vec::new();
        exprs.push(self.parse_expr()?);
        while self.peek() == &Token::Comma {
            self.advance();
            exprs.push(self.parse_expr()?);
        }
        Ok(exprs)
    }

    fn parse_ident_list(&mut self) -> Result<Vec<String>, QueryError> {
        let mut names = Vec::new();
        names.push(self.expect_ident()?);
        while self.peek() == &Token::Comma {
            self.advance();
            names.push(self.expect_ident()?);
        }
        Ok(names)
    }

    // Helpers
    fn peek(&self) -> &Token {
        self.tokens.get(self.pos).unwrap_or(&Token::Eof)
    }

    fn advance(&mut self) -> &Token {
        let tok = self.tokens.get(self.pos).unwrap_or(&Token::Eof);
        self.pos += 1;
        tok
    }

    fn expect(&mut self, expected: &Token) -> Result<(), QueryError> {
        let tok = self.peek().clone();
        if std::mem::discriminant(&tok) == std::mem::discriminant(expected) {
            self.advance();
            Ok(())
        } else {
            Err(QueryError::ParseError(format!(
                "Expected {:?}, got {:?}", expected, tok
            )))
        }
    }

    fn expect_ident(&mut self) -> Result<String, QueryError> {
        let tok = self.peek().clone();
        match tok {
            Token::Ident(s) => { self.advance(); Ok(s) }
            // Allow certain keywords as identifiers in column/table name position
            Token::Int | Token::Integer | Token::Float | Token::Double
            | Token::Bool | Token::Text | Token::Date | Token::Timestamp => {
                self.advance();
                Ok(format!("{:?}", tok).to_lowercase())
            }
            _ => Err(QueryError::ParseError(format!(
                "Expected identifier, got {:?}", tok
            ))),
        }
    }

    fn expect_int_literal(&mut self) -> Result<i64, QueryError> {
        let tok = self.peek().clone();
        match tok {
            Token::IntLit(n) => { self.advance(); Ok(n) }
            _ => Err(QueryError::ParseError(format!(
                "Expected integer literal, got {:?}", tok
            ))),
        }
    }

    fn is_keyword_next(&self) -> bool {
        match self.peek() {
            Token::From | Token::Where | Token::Group | Token::Having |
            Token::Order | Token::Limit | Token::Offset | Token::Join |
            Token::Inner | Token::Left | Token::Right | Token::Cross |
            Token::On | Token::And | Token::Or | Token::Not |
            Token::Asc | Token::Desc | Token::As |
            Token::Set | Token::Values | Token::Into |
            Token::Eof | Token::Semicolon | Token::RParen | Token::Comma => true,
            Token::Ident(s) => matches!(
                s.to_uppercase().as_str(),
                "USING" | "SAMPLE" | "ROWS" | "REPLACE" | "VIEW" | "IF"
            ),
            _ => false,
        }
    }
}

fn tokenize(sql: &str) -> Result<Vec<Token>, QueryError> {
    let mut tokens = Vec::new();
    let chars: Vec<char> = sql.chars().collect();
    let mut i = 0;

    while i < chars.len() {
        let ch = chars[i];

        if ch.is_whitespace() {
            i += 1;
            continue;
        }

        // Line comment
        if ch == '-' && i + 1 < chars.len() && chars[i + 1] == '-' {
            while i < chars.len() && chars[i] != '\n' {
                i += 1;
            }
            continue;
        }

        // Block comment
        if ch == '/' && i + 1 < chars.len() && chars[i + 1] == '*' {
            i += 2;
            while i + 1 < chars.len() && !(chars[i] == '*' && chars[i + 1] == '/') {
                i += 1;
            }
            i += 2;
            continue;
        }

        // String literal
        if ch == '\'' {
            i += 1;
            let mut s = String::new();
            while i < chars.len() && chars[i] != '\'' {
                if chars[i] == '\'' && i + 1 < chars.len() && chars[i + 1] == '\'' {
                    s.push('\'');
                    i += 2;
                } else {
                    s.push(chars[i]);
                    i += 1;
                }
            }
            if i < chars.len() { i += 1; } // skip closing quote
            tokens.push(Token::StringLit(s));
            continue;
        }

        // Number
        if ch.is_ascii_digit() || (ch == '.' && i + 1 < chars.len() && chars[i + 1].is_ascii_digit()) {
            let start = i;
            while i < chars.len() && chars[i].is_ascii_digit() {
                i += 1;
            }
            if i < chars.len() && chars[i] == '.' {
                i += 1;
                while i < chars.len() && chars[i].is_ascii_digit() {
                    i += 1;
                }
                let s: String = chars[start..i].iter().collect();
                let f = s.parse::<f64>().map_err(|_| {
                    QueryError::ParseError(format!("Invalid float: {}", s))
                })?;
                tokens.push(Token::FloatLit(f));
            } else {
                let s: String = chars[start..i].iter().collect();
                let n = s.parse::<i64>().map_err(|_| {
                    QueryError::ParseError(format!("Invalid integer: {}", s))
                })?;
                tokens.push(Token::IntLit(n));
            }
            continue;
        }

        // Operators and punctuation
        match ch {
            '+' => { tokens.push(Token::Plus); i += 1; continue; }
            '-' => { tokens.push(Token::Minus); i += 1; continue; }
            '*' => { tokens.push(Token::Star); i += 1; continue; }
            '/' => { tokens.push(Token::Slash); i += 1; continue; }
            '%' => { tokens.push(Token::Percent); i += 1; continue; }
            '(' => { tokens.push(Token::LParen); i += 1; continue; }
            ')' => { tokens.push(Token::RParen); i += 1; continue; }
            ',' => { tokens.push(Token::Comma); i += 1; continue; }
            ';' => { tokens.push(Token::Semicolon); i += 1; continue; }
            '.' => { tokens.push(Token::Dot); i += 1; continue; }
            '=' => { tokens.push(Token::Eq); i += 1; continue; }
            '<' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Le); i += 2;
                } else if i + 1 < chars.len() && chars[i + 1] == '>' {
                    tokens.push(Token::Neq); i += 2;
                } else {
                    tokens.push(Token::Lt); i += 1;
                }
                continue;
            }
            '>' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Ge); i += 2;
                } else {
                    tokens.push(Token::Gt); i += 1;
                }
                continue;
            }
            '!' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Neq); i += 2;
                } else {
                    return Err(QueryError::ParseError(format!("Unexpected character: !")));
                }
                continue;
            }
            _ => {}
        }

        // Identifier or keyword
        if ch.is_alphabetic() || ch == '_' {
            let start = i;
            while i < chars.len() && (chars[i].is_alphanumeric() || chars[i] == '_') {
                i += 1;
            }
            let word: String = chars[start..i].iter().collect();
            let tok = match word.to_uppercase().as_str() {
                "SELECT" => Token::Select,
                "FROM" => Token::From,
                "WHERE" => Token::Where,
                "GROUP" => Token::Group,
                "BY" => Token::By,
                "HAVING" => Token::Having,
                "ORDER" => Token::Order,
                "ASC" => Token::Asc,
                "DESC" => Token::Desc,
                "LIMIT" => Token::Limit,
                "OFFSET" => Token::Offset,
                "AS" => Token::As,
                "ON" => Token::On,
                "JOIN" => Token::Join,
                "INNER" => Token::Inner,
                "LEFT" => Token::Left,
                "RIGHT" => Token::Right,
                "CROSS" => Token::Cross,
                "FULL" => Token::Full,
                "OUTER" => Token::Outer,
                "AND" => Token::And,
                "OR" => Token::Or,
                "NOT" => Token::Not,
                "IN" => Token::In,
                "BETWEEN" => Token::Between,
                "LIKE" => Token::Like,
                "IS" => Token::Is,
                "NULL" => Token::Null,
                "INSERT" => Token::Insert,
                "INTO" => Token::Into,
                "VALUES" => Token::Values,
                "UPDATE" => Token::Update,
                "SET" => Token::Set,
                "DELETE" => Token::Delete,
                "CREATE" => Token::Create,
                "DROP" => Token::Drop,
                "TABLE" => Token::Table,
                "IF" => Token::If,
                "EXISTS" => Token::Exists,
                "CASE" => Token::Case,
                "WHEN" => Token::When,
                "THEN" => Token::Then,
                "ELSE" => Token::Else,
                "END" => Token::End,
                "CAST" => Token::Cast,
                "DISTINCT" => Token::Distinct,
                "EXPLAIN" => Token::Explain,
                "TRUE" => Token::True,
                "FALSE" => Token::False,
                "INT" => Token::Int,
                "INTEGER" => Token::Integer,
                "BIGINT" => Token::Bigint,
                "SMALLINT" => Token::Smallint,
                "FLOAT" => Token::Float,
                "DOUBLE" => Token::Double,
                "REAL" => Token::Real,
                "BOOL" => Token::Bool,
                "BOOLEAN" => Token::Boolean,
                "VARCHAR" => Token::Varchar,
                "TEXT" => Token::Text,
                "BLOB" => Token::Blob,
                "DATE" => Token::Date,
                "TIMESTAMP" => Token::Timestamp,
                _ => Token::Ident(word),
            };
            tokens.push(tok);
            continue;
        }

        // Quoted identifier
        if ch == '"' {
            i += 1;
            let start = i;
            while i < chars.len() && chars[i] != '"' {
                i += 1;
            }
            let ident: String = chars[start..i].iter().collect();
            if i < chars.len() { i += 1; }
            tokens.push(Token::Ident(ident));
            continue;
        }

        return Err(QueryError::ParseError(format!("Unexpected character: {}", ch)));
    }

    Ok(tokens)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_simple_select() {
        let mut p = SqlParser::new("SELECT a, b FROM t1 WHERE a > 10").unwrap();
        let stmt = p.parse().unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.columns.len(), 2);
                assert!(s.from.is_some());
                assert!(s.filter.is_some());
            }
            _ => panic!("expected select"),
        }
    }

    #[test]
    fn test_parse_select_star() {
        let mut p = SqlParser::new("SELECT * FROM users").unwrap();
        let stmt = p.parse().unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.columns.len(), 1);
                assert!(matches!(s.columns[0], SelectExpr::Star));
            }
            _ => panic!("expected select"),
        }
    }

    #[test]
    fn test_parse_select_with_alias() {
        let mut p = SqlParser::new("SELECT a + b AS total FROM t1").unwrap();
        let stmt = p.parse().unwrap();
        match stmt {
            Statement::Select(s) => {
                match &s.columns[0] {
                    SelectExpr::Expr(_, Some(alias)) => assert_eq!(alias, "total"),
                    _ => panic!("expected aliased expression"),
                }
            }
            _ => panic!("expected select"),
        }
    }

    #[test]
    fn test_parse_aggregate_functions() {
        let mut p = SqlParser::new(
            "SELECT COUNT(*), SUM(amount), AVG(price) FROM sales GROUP BY category"
        ).unwrap();
        let stmt = p.parse().unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.columns.len(), 3);
                assert_eq!(s.group_by.len(), 1);
            }
            _ => panic!("expected select"),
        }
    }

    #[test]
    fn test_parse_join() {
        let mut p = SqlParser::new(
            "SELECT a.id, b.name FROM a INNER JOIN b ON a.id = b.aid"
        ).unwrap();
        let stmt = p.parse().unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.joins.len(), 1);
                assert!(matches!(s.joins[0].join_type, JoinType::Inner));
            }
            _ => panic!("expected select"),
        }
    }

    #[test]
    fn test_parse_left_join() {
        let mut p = SqlParser::new(
            "SELECT * FROM a LEFT JOIN b ON a.id = b.id"
        ).unwrap();
        let stmt = p.parse().unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.joins.len(), 1);
                assert!(matches!(s.joins[0].join_type, JoinType::Left));
            }
            _ => panic!("expected select"),
        }
    }

    #[test]
    fn test_parse_order_by() {
        let mut p = SqlParser::new(
            "SELECT * FROM t1 ORDER BY a DESC, b ASC"
        ).unwrap();
        let stmt = p.parse().unwrap();
        match stmt {
            Statement::Select(s) => {
                assert_eq!(s.order_by.len(), 2);
                assert!(s.order_by[0].descending);
                assert!(!s.order_by[1].descending);
            }
            _ => panic!("expected select"),
        }
    }

    #[test]
    fn test_parse_insert() {
        let mut p = SqlParser::new(
            "INSERT INTO users (id, name) VALUES (1, 'alice'), (2, 'bob')"
        ).unwrap();
        let stmt = p.parse().unwrap();
        match stmt {
            Statement::Insert(ins) => {
                assert_eq!(ins.table, "users");
                assert_eq!(ins.columns.as_ref().unwrap().len(), 2);
                assert_eq!(ins.values.len(), 2);
            }
            _ => panic!("expected insert"),
        }
    }

    #[test]
    fn test_parse_update() {
        let mut p = SqlParser::new(
            "UPDATE users SET name = 'carol', age = 30 WHERE id = 1"
        ).unwrap();
        let stmt = p.parse().unwrap();
        match stmt {
            Statement::Update(upd) => {
                assert_eq!(upd.table, "users");
                assert_eq!(upd.assignments.len(), 2);
                assert!(upd.filter.is_some());
            }
            _ => panic!("expected update"),
        }
    }

    #[test]
    fn test_parse_delete() {
        let mut p = SqlParser::new("DELETE FROM users WHERE id = 5").unwrap();
        let stmt = p.parse().unwrap();
        match stmt {
            Statement::Delete(del) => {
                assert_eq!(del.table, "users");
                assert!(del.filter.is_some());
            }
            _ => panic!("expected delete"),
        }
    }

    #[test]
    fn test_parse_create_table() {
        let mut p = SqlParser::new(
            "CREATE TABLE IF NOT EXISTS users (id BIGINT NOT NULL, name VARCHAR, age INTEGER DEFAULT 0)"
        ).unwrap();
        let stmt = p.parse().unwrap();
        match stmt {
            Statement::CreateTable(ct) => {
                assert_eq!(ct.name, "users");
                assert!(ct.if_not_exists);
                assert_eq!(ct.columns.len(), 3);
                assert!(!ct.columns[0].nullable); // NOT NULL
                assert!(ct.columns[1].nullable);   // default nullable
                assert!(ct.columns[2].default.is_some()); // DEFAULT 0
            }
            _ => panic!("expected create table"),
        }
    }

    #[test]
    fn test_parse_drop_table() {
        let mut p = SqlParser::new("DROP TABLE IF EXISTS old_data").unwrap();
        let stmt = p.parse().unwrap();
        match stmt {
            Statement::DropTable(dt) => {
                assert_eq!(dt.name, "old_data");
                assert!(dt.if_exists);
            }
            _ => panic!("expected drop table"),
        }
    }

    #[test]
    fn test_parse_between() {
        let mut p = SqlParser::new("SELECT * FROM t WHERE x BETWEEN 1 AND 10").unwrap();
        let stmt = p.parse().unwrap();
        match stmt {
            Statement::Select(s) => {
                assert!(matches!(s.filter.unwrap(), Expr::Between(_, _, _)));
            }
            _ => panic!("expected select"),
        }
    }

    #[test]
    fn test_parse_in_list() {
        let mut p = SqlParser::new("SELECT * FROM t WHERE status IN ('a', 'b', 'c')").unwrap();
        let stmt = p.parse().unwrap();
        match stmt {
            Statement::Select(s) => {
                match s.filter.unwrap() {
                    Expr::In(_, list) => assert_eq!(list.len(), 3),
                    other => panic!("expected IN, got {:?}", other),
                }
            }
            _ => panic!("expected select"),
        }
    }

    #[test]
    fn test_parse_case_when() {
        let mut p = SqlParser::new(
            "SELECT CASE WHEN x > 0 THEN 'pos' ELSE 'neg' END FROM t"
        ).unwrap();
        let stmt = p.parse().unwrap();
        match stmt {
            Statement::Select(s) => {
                match &s.columns[0] {
                    SelectExpr::Expr(Expr::Case { when_clauses, else_clause, .. }, _) => {
                        assert_eq!(when_clauses.len(), 1);
                        assert!(else_clause.is_some());
                    }
                    other => panic!("expected case, got {:?}", other),
                }
            }
            _ => panic!("expected select"),
        }
    }

    #[test]
    fn test_parse_explain() {
        let mut p = SqlParser::new("EXPLAIN SELECT * FROM t").unwrap();
        let stmt = p.parse().unwrap();
        assert!(matches!(stmt, Statement::Explain(_)));
    }

    #[test]
    fn test_parse_complex_where() {
        let mut p = SqlParser::new(
            "SELECT * FROM t WHERE (a > 1 AND b < 10) OR c = 'x'"
        ).unwrap();
        let stmt = p.parse().unwrap();
        match stmt {
            Statement::Select(s) => assert!(s.filter.is_some()),
            _ => panic!("expected select"),
        }
    }

    #[test]
    fn test_parse_is_null() {
        let mut p = SqlParser::new("SELECT * FROM t WHERE x IS NULL").unwrap();
        let stmt = p.parse().unwrap();
        match stmt {
            Statement::Select(s) => {
                assert!(matches!(s.filter.unwrap(), Expr::IsNull(_)));
            }
            _ => panic!("expected select"),
        }
    }

    #[test]
    fn test_parse_is_not_null() {
        let mut p = SqlParser::new("SELECT * FROM t WHERE x IS NOT NULL").unwrap();
        let stmt = p.parse().unwrap();
        match stmt {
            Statement::Select(s) => {
                assert!(matches!(s.filter.unwrap(), Expr::IsNotNull(_)));
            }
            _ => panic!("expected select"),
        }
    }
}
