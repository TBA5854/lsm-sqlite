use lsm::database::{Database, ExecResult};
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use std::io::{self, BufRead, Write};
use std::path::PathBuf;
use std::time::Instant;

const BANNER: &str = r#"
  TiBeAtDB — embedded OLAP database
  Type .help for commands, .quit to exit
"#;

fn open_database(path: &str) -> Database {
    let page_size = 4096u32;
    let page_count = 65536u64; // 256 MB

    let file = std::fs::File::options()
        .read(true)
        .write(true)
        .create(true)
        .open(path)
        .unwrap_or_else(|e| {
            eprintln!("Cannot open '{}': {}", path, e);
            std::process::exit(1);
        });

    file.set_len(page_count * page_size as u64).unwrap_or_else(|e| {
        eprintln!("Cannot set file size: {}", e);
        std::process::exit(1);
    });

    let mut alloc = PageAllocator::new(file, page_size, page_count);
    alloc.initialize_free_list(&[0, 1, 2]);
    let bm = BufferManager::new(alloc, 64 * 1024 * 1024);
    Database::new(bm)
}

fn print_help() {
    println!(
        "\
.help          — show this message
.tables        — list all tables
.schema <tbl>  — show CREATE TABLE for a table
.timer on|off  — toggle query timing
.mode table|csv|json  — set output format
.quit / .exit  — exit the REPL"
    );
}

fn format_table(columns: &[String], rows: &[Vec<lsm::types::Value>]) -> String {
    use lsm::types::Value;
    if rows.is_empty() {
        return format!("(0 rows)\n");
    }
    let val_str = |v: &Value| match v {
        Value::Int(n) => n.to_string(),
        Value::Float(f) => format!("{:.6}", f),
        Value::String(s) | Value::Json(s) => s.clone(),
        Value::Array(a) => format!("{:?}", a),
        Value::Null => "NULL".to_string(),
    };

    let mut widths: Vec<usize> = columns.iter().map(|c| c.len()).collect();
    for row in rows {
        for (i, v) in row.iter().enumerate() {
            if i < widths.len() {
                widths[i] = widths[i].max(val_str(v).len());
            }
        }
    }

    let sep: String = widths.iter().map(|&w| "-".repeat(w + 2)).collect::<Vec<_>>().join("+");
    let sep = format!("+{}+", sep);

    let header = columns
        .iter()
        .enumerate()
        .map(|(i, c)| format!(" {:width$} ", c, width = widths[i]))
        .collect::<Vec<_>>()
        .join("|");
    let header = format!("|{}|", header);

    let mut out = String::new();
    out.push_str(&sep);
    out.push('\n');
    out.push_str(&header);
    out.push('\n');
    out.push_str(&sep);
    out.push('\n');
    for row in rows {
        let line = row
            .iter()
            .enumerate()
            .map(|(i, v)| {
                let w = widths.get(i).copied().unwrap_or(0);
                format!(" {:width$} ", val_str(v), width = w)
            })
            .collect::<Vec<_>>()
            .join("|");
        out.push_str(&format!("|{}|\n", line));
    }
    out.push_str(&sep);
    out.push('\n');
    out
}

fn format_csv(columns: &[String], rows: &[Vec<lsm::types::Value>]) -> String {
    use lsm::types::Value;
    let val_str = |v: &Value| match v {
        Value::Int(n) => n.to_string(),
        Value::Float(f) => format!("{:.6}", f),
        Value::String(s) | Value::Json(s) => {
            if s.contains(',') || s.contains('"') || s.contains('\n') {
                format!("\"{}\"", s.replace('"', "\"\""))
            } else {
                s.clone()
            }
        }
        Value::Array(a) => format!("{:?}", a),
        Value::Null => String::new(),
    };
    let mut out = columns.join(",");
    out.push('\n');
    for row in rows {
        let line: Vec<String> = row.iter().map(val_str).collect();
        out.push_str(&line.join(","));
        out.push('\n');
    }
    out
}

fn format_json(columns: &[String], rows: &[Vec<lsm::types::Value>]) -> String {
    use lsm::types::Value;
    let mut out = String::from("[\n");
    for (ri, row) in rows.iter().enumerate() {
        out.push_str("  {");
        for (i, (col, val)) in columns.iter().zip(row.iter()).enumerate() {
            let val_json = match val {
                Value::Int(n) => n.to_string(),
                Value::Float(f) => format!("{:.6}", f),
                Value::String(s) | Value::Json(s) => format!("\"{}\"", s.replace('"', "\\\"")),
                Value::Array(a) => format!("{:?}", a),
                Value::Null => "null".to_string(),
            };
            out.push_str(&format!("\"{}\":{}", col, val_json));
            if i + 1 < columns.len() {
                out.push(',');
            }
        }
        out.push('}');
        if ri + 1 < rows.len() {
            out.push(',');
        }
        out.push('\n');
    }
    out.push_str("]\n");
    out
}

enum OutputMode {
    Table,
    Csv,
    Json,
}

fn run_repl(db: &mut Database) {
    println!("{}", BANNER);
    let stdin = io::stdin();
    let mut timer = false;
    let mut mode = OutputMode::Table;

    print!("tba> ");
    io::stdout().flush().unwrap();

    for line in stdin.lock().lines() {
        let line = match line {
            Ok(l) => l.trim().to_string(),
            Err(_) => break,
        };

        if line.is_empty() {
            print!("tba> ");
            io::stdout().flush().unwrap();
            continue;
        }

        if line.starts_with('.') {
            let parts: Vec<&str> = line[1..].splitn(2, ' ').collect();
            match parts[0] {
                "quit" | "exit" => {
                    println!("Bye.");
                    break;
                }
                "help" => print_help(),
                "tables" => {
                    match db.execute_sql("SELECT name FROM sys.tables ORDER BY name") {
                        Ok(ExecResult::Query(qr)) => {
                            for row in &qr.rows {
                                if let Some(lsm::types::Value::String(s)) = row.first() {
                                    println!("{}", s);
                                }
                            }
                        }
                        _ => {
                            for name in db.list_tables() {
                                println!("{}", name);
                            }
                        }
                    }
                }
                "schema" => {
                    let tbl = parts.get(1).copied().unwrap_or("").trim();
                    if tbl.is_empty() {
                        println!("Usage: .schema <table_name>");
                    } else {
                        match db.show_schema(tbl) {
                            Some(ddl) => println!("{}", ddl),
                            None => println!("Table '{}' not found.", tbl),
                        }
                    }
                }
                "timer" => {
                    let arg = parts.get(1).copied().unwrap_or("on");
                    timer = arg == "on";
                    println!("Timer: {}", if timer { "on" } else { "off" });
                }
                "mode" => {
                    let arg = parts.get(1).copied().unwrap_or("table");
                    mode = match arg {
                        "csv" => OutputMode::Csv,
                        "json" => OutputMode::Json,
                        _ => OutputMode::Table,
                    };
                    println!("Output mode: {}", arg);
                }
                _ => println!("Unknown command: .{}", parts[0]),
            }
        } else {
            let start = Instant::now();
            match db.execute_sql(&line) {
                Ok(ExecResult::Query(qr)) => {
                    let elapsed = start.elapsed();
                    let formatted = match mode {
                        OutputMode::Table => format_table(&qr.columns, &qr.rows),
                        OutputMode::Csv => format_csv(&qr.columns, &qr.rows),
                        OutputMode::Json => format_json(&qr.columns, &qr.rows),
                    };
                    print!("{}", formatted);
                    println!("{} row(s)", qr.rows.len());
                    if timer {
                        println!("Time: {:.3}ms", elapsed.as_secs_f64() * 1000.0);
                    }
                }
                Ok(ExecResult::RowsAffected(n)) => {
                    let elapsed = start.elapsed();
                    println!("{} row(s) affected", n);
                    if timer {
                        println!("Time: {:.3}ms", elapsed.as_secs_f64() * 1000.0);
                    }
                }
                Ok(ExecResult::Ok) => {
                    let elapsed = start.elapsed();
                    println!("OK");
                    if timer {
                        println!("Time: {:.3}ms", elapsed.as_secs_f64() * 1000.0);
                    }
                }
                Err(e) => {
                    eprintln!("Error: {:?}", e);
                }
            }
        }

        print!("tba> ");
        io::stdout().flush().unwrap();
    }
}

fn run_query(db: &mut Database, sql: &str) {
    match db.execute_sql(sql) {
        Ok(ExecResult::Query(qr)) => {
            print!("{}", format_table(&qr.columns, &qr.rows));
            eprintln!("{} row(s)", qr.rows.len());
        }
        Ok(ExecResult::RowsAffected(n)) => {
            println!("{} row(s) affected", n);
        }
        Ok(ExecResult::Ok) => println!("OK"),
        Err(e) => {
            eprintln!("Error: {:?}", e);
            std::process::exit(1);
        }
    }
}

fn print_info(db: &Database) {
    println!("=== TiBeAtDB Info ===");
    for name in db.list_tables() {
        if let Some(meta) = db.table_stats(&name) {
            println!(
                "  Table: {:20}  rows: {:>10}  row_groups: {:>4}",
                name, meta.row_count, meta.row_group_count
            );
        }
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();

    if args.len() < 2 {
        eprintln!("Usage: tba <database.tba> [sql]");
        eprintln!("       tba <database.tba> --info");
        std::process::exit(1);
    }

    let db_path = &args[1];
    let mut db = open_database(db_path);

    if args.len() == 2 {
        // Interactive REPL
        run_repl(&mut db);
    } else if args[2] == "--info" {
        print_info(&db);
    } else {
        // One-shot query
        let sql = args[2..].join(" ");
        run_query(&mut db, &sql);
    }
}
