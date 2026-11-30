//! `CREATE TABLE ... AS <query>` entries of a `--dump` file. pg_dump
//! writes each table as a plain CREATE TABLE, thus only a dump that a
//! person or another tool made has a CREATE TABLE AS. The column types
//! come from the query, and only a server can tell them. With
//! `--resolve-create-as`, pull makes a temporary view of the query on
//! the server, in a transaction that it rolls back, and reads the
//! columns of that view. The query is not planned and does not run
//! (see [`statement`]).
//! Then pull replaces the entry with a plain CREATE TABLE of these
//! columns, thus the table, its comments and its indexes are modeled as
//! with any other table. The project has the structure of the table
//! only, and no data.
//!
//! New in the Rust implementation: no Python file ports to this module.

use tree_sitter::Node;

use crate::cli;
use crate::ddl::{NodeExt, column_elems};
use crate::deploy::view_query;
use crate::utils::quote_ident;

/// The parts of a CREATE TABLE AS statement
#[derive(Debug, PartialEq)]
struct CreateAs {
    /// `CREATE [UNLOGGED] TABLE name`
    head: String,
    /// The column names after the table name
    columns: Option<Vec<String>>,
    /// The text after the column names: the access method, the
    /// storage parameters and the tablespace
    tail: String,
    /// The query
    query: String,
}

/// Replace each CREATE TABLE AS entry of `dump` with a plain CREATE
/// TABLE that has the columns of the query on the server. An entry that
/// pull cannot resolve stays as it is, and pull writes it to
/// remaining.yaml
pub(super) fn resolve(
    dump: &mut libpgdump::Dump,
    conn: &cli::Connection,
    enabled: bool,
) {
    let mut parser = tree_sitter::Parser::new();
    if parser
        .set_language(&tree_sitter_postgres::LANGUAGE.into())
        .is_err()
    {
        return;
    }
    let found: Vec<(i32, String, CreateAs)> = dump
        .entries()
        .iter()
        .filter(|entry| entry.desc == libpgdump::ObjectType::Table)
        .filter_map(|entry| {
            let parts = parse(&mut parser, entry.defn.as_deref()?)?;
            let label = format!(
                "TABLE {}.{}",
                entry.namespace.as_deref().unwrap_or_default(),
                entry.tag.as_deref().unwrap_or_default()
            );
            Some((entry.dump_id, label, parts))
        })
        .collect();
    if found.is_empty() {
        return;
    }
    if !enabled {
        for (_, label, _) in &found {
            log::warn!(
                "Cannot model {label}: a CREATE TABLE AS needs a server to \
                 tell the types of its columns. Give --resolve-create-as and \
                 the connection options of a server, or change the entry to \
                 a CREATE TABLE"
            );
        }
        return;
    }
    let items: Vec<(String, String)> = found
        .iter()
        .enumerate()
        .map(|(n, (_, _, parts))| (statement(n, parts), columns_of(n)))
        .collect();
    let results = match view_query::run_each(&items, conn) {
        Ok(results) => results,
        Err(error) => {
            let reason = view_query::first_line(&error);
            vec![Err((reason, error)); items.len()]
        }
    };
    for ((dump_id, label, parts), result) in found.into_iter().zip(results) {
        match result {
            Ok(columns) => {
                let entry = dump.get_entry_mut(dump_id).expect("entry");
                entry.defn = Some(format!(
                    "{} (\n    {columns}\n){};\n",
                    parts.head, parts.tail
                ));
                log::info!(
                    "Resolved the columns of the CREATE TABLE AS of {label} \
                     on the server"
                );
            }
            Err((reason, detail)) => {
                log::warn!(
                    "Cannot model {label}: the server cannot describe the \
                     query of the CREATE TABLE AS ({reason})"
                );
                log::debug!("psql output for {label}: {detail}");
            }
        }
    }
}

/// The psql statement that makes temporary view `n` of the query. The
/// query comes from the dump, thus pull does not trust it:
///
/// - psql does not read the query, and the server checks that it is
///   one SELECT statement before any statement runs (see
///   [`view_query::execute`]). The server does not plan or run the
///   query: a view only analyzes it. The column names come from pull,
///   quoted, and not from the dump.
/// - A statement timeout limits each statement, and the transaction is
///   rolled back (see [`view_query::run_each`]).
fn statement(n: usize, parts: &CreateAs) -> String {
    let columns = match &parts.columns {
        Some(names) => format!(
            " ({})",
            names
                .iter()
                .map(|name| quote_ident(name))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        None => String::new(),
    };
    format!(
        "SET LOCAL statement_timeout = '30s';\n{}",
        view_query::execute(&format!(
            "CREATE TEMP VIEW pglifecycle_ctas_{n}{columns} AS {}\n",
            parts.query
        ))
    )
}

/// The SQL expression that gives the column definitions of temporary
/// table `n`, in the form of the column list of a CREATE TABLE
fn columns_of(n: usize) -> String {
    format!(
        "(SELECT pg_catalog.string_agg(\
         pg_catalog.quote_ident(a.attname) || ' ' || \
         pg_catalog.format_type(a.atttypid, a.atttypmod) || \
         CASE WHEN a.attcollation <> t.typcollation THEN ' COLLATE ' || \
         a.attcollation::pg_catalog.regcollation::pg_catalog.text \
         ELSE '' END, E',\\n    ' ORDER BY a.attnum) \
         FROM pg_catalog.pg_attribute a \
         JOIN pg_catalog.pg_type t ON t.oid = a.atttypid \
         WHERE a.attrelid = \
         'pg_temp.pglifecycle_ctas_{n}'::pg_catalog.regclass \
         AND a.attnum > 0 AND NOT a.attisdropped)"
    )
}

/// The parts of `sql` when it is one CREATE TABLE AS of a query
fn parse(parser: &mut tree_sitter::Parser, sql: &str) -> Option<CreateAs> {
    let tree = parser.parse(sql, None)?;
    let root = tree.root_node();
    if root.has_error() {
        return None;
    }
    let [stmt] = root.find_all("stmt")[..] else {
        return None;
    };
    let node = stmt.named_child(0)?;
    if node.kind() != "CreateAsStmt" {
        return None;
    }
    let target = node.child_of_kind("create_as_target")?;
    let name = target.child_of_kind("qualified_name")?;
    let columns = target.child_of_kind("opt_column_list");
    let head = match node.child_of_kind("OptTemp") {
        Some(temp) => format!("CREATE {} TABLE", temp.text(sql)),
        None => String::from("CREATE TABLE"),
    };
    let after = columns.unwrap_or(name).end_byte();
    let tail = sql[after..target.end_byte()].trim_end();
    Some(CreateAs {
        head: format!("{head} {}", name.text(sql)),
        columns: columns.map(|c| column_elems(&c, sql)),
        tail: tail.to_string(),
        query: text(&node.child_of_kind("SelectStmt")?, sql),
    })
}

fn text(node: &Node, sql: &str) -> String {
    node.text(sql).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_parts_of_a_create_table_as() {
        let mut parser = tree_sitter::Parser::new();
        parser
            .set_language(&tree_sitter_postgres::LANGUAGE.into())
            .unwrap();
        let mut parse = |sql| parse(&mut parser, sql);
        let sql = "CREATE UNLOGGED TABLE IF NOT EXISTS dba.t (a, b) \
                   WITH (fillfactor=50) TABLESPACE x AS SELECT \
                   current_timestamp AS ts, * FROM pg_stat_user_tables \
                   WITH NO DATA;";
        assert_eq!(
            parse(sql),
            Some(CreateAs {
                head: "CREATE UNLOGGED TABLE dba.t".into(),
                columns: Some(vec!["a".into(), "b".into()]),
                tail: " WITH (fillfactor=50) TABLESPACE x".into(),
                query: "SELECT current_timestamp AS ts, * FROM \
                        pg_stat_user_tables"
                    .into(),
            })
        );
        assert_eq!(
            parse("CREATE TABLE s.t AS SELECT now() AS ts, 1 AS n;\n"),
            Some(CreateAs {
                head: "CREATE TABLE s.t".into(),
                columns: None,
                tail: String::new(),
                query: "SELECT now() AS ts, 1 AS n".into(),
            })
        );
        assert_eq!(parse("CREATE TABLE s.t (id integer);"), None);
        assert_eq!(parse("CREATE TABLE s.t AS EXECUTE p;"), None);
    }

    /// psql reads only the session statements: the query and the column
    /// names are in dollar quotes whose tags do not occur in them
    #[test]
    fn keeps_the_query_and_the_names_in_dollar_quotes() {
        let parts = CreateAs {
            head: String::new(),
            columns: Some(vec!["a$pgl_q$".into(), "it's".into()]),
            tail: String::new(),
            query: "SELECT 1 AS \"$pgl_o$\"\n\\! echo pwned".into(),
        };
        let statement = statement(4, &parts);
        assert_eq!(
            statement,
            format!(
                "SET LOCAL statement_timeout = '30s';\n{}",
                view_query::execute(
                    "CREATE TEMP VIEW pglifecycle_ctas_4 (\"a$pgl_q$\", \
                     \"it's\") AS SELECT 1 AS \"$pgl_o$\"\n\\! echo pwned\n"
                )
            )
        );
        // the end of the query and a closing tag do not make one more tag
        for name in ["pgl_q", "pgl_o"] {
            let parts = CreateAs {
                head: String::new(),
                columns: None,
                tail: String::new(),
                query: format!("SELECT 1 AS foo${name}"),
            };
            assert!(
                super::statement(0, &parts)
                    .contains(&format!("foo${name}\n$pgl_q$;"))
            );
        }
    }

    /// The server, and not the parser of pull, refuses a query with a
    /// second statement or a statement that is not a query, before any
    /// statement runs. The COPY writes a file on the server, which a
    /// rollback does not remove. Needs PostgreSQL in PGHOST, PGPORT and
    /// PGUSER as a superuser; bin/deploy-gates runs it
    #[test]
    #[ignore = "needs a PostgreSQL server; bin/deploy-gates runs it"]
    fn the_server_refuses_a_smuggled_statement() {
        let file = "/tmp/pglifecycle-smuggled";
        let copy = format!("COPY (SELECT 1) TO '{file}'");
        let queries = [
            format!("SELECT 1; {copy}"),
            format!("SELECT 1 /* x */; {copy}"),
            format!("SELECT $x$;$x$ AS a; {copy}"),
            copy.clone(),
            String::from("SELECT 1 AS a, now() AS b"),
            String::from("SELECT 1 AS foo$pgl_q, 2 AS bar$pgl_o"),
        ];
        let items: Vec<(String, String)> = queries
            .iter()
            .enumerate()
            .map(|(n, query)| {
                let parts = CreateAs {
                    head: String::new(),
                    columns: None,
                    tail: String::new(),
                    query: query.clone(),
                };
                (statement(n, &parts), columns_of(n))
            })
            .collect();
        let results = view_query::run_each(&items, &conn()).unwrap();
        for result in &results[..3] {
            let Err((reason, _)) = result else {
                panic!("{result:?}");
            };
            assert_eq!(reason, "cannot open multi-query plan as cursor");
        }
        let Err((reason, _)) = &results[3] else {
            panic!("{:?}", results[3]);
        };
        assert_eq!(reason, "syntax error at or near \"COPY\"");
        assert_eq!(
            results[4],
            Ok(String::from("a integer,\n    b timestamp with time zone"))
        );
        assert_eq!(
            results[5],
            Ok(String::from(
                "\"foo$pgl_q\" integer,\n    \"bar$pgl_o\" integer"
            ))
        );
        let check = std::process::Command::new("psql")
            .args(["-X", "-A", "-t", "-c"])
            .arg(format!(
                "SELECT pg_catalog.pg_stat_file('{file}', true) IS NULL"
            ))
            .output()
            .unwrap();
        assert_eq!(String::from_utf8_lossy(&check.stdout).trim(), "t");
    }

    /// The server does not plan the query: the planner calls an
    /// `IMMUTABLE` function that has constant arguments, and this one
    /// gives an error when it is called. Needs PostgreSQL in PGHOST,
    /// PGPORT and PGUSER; bin/deploy-gates runs it
    #[test]
    #[ignore = "needs a PostgreSQL server; bin/deploy-gates runs it"]
    fn the_server_does_not_plan_the_query() {
        let psql = |sql: &str| {
            let status = std::process::Command::new("psql")
                .args(["-X", "-q", "-v", "ON_ERROR_STOP=1", "-c", sql])
                .status()
                .unwrap();
            assert!(status.success(), "{sql}");
        };
        psql(
            "CREATE OR REPLACE FUNCTION public.pglifecycle_planned(integer) \
             RETURNS integer IMMUTABLE LANGUAGE plpgsql AS \
             $$BEGIN RAISE EXCEPTION 'planned'; END$$",
        );
        let parts = CreateAs {
            head: String::new(),
            columns: None,
            tail: String::new(),
            query: String::from("SELECT public.pglifecycle_planned(1) AS a"),
        };
        let results = view_query::run_each(
            &[(statement(0, &parts), columns_of(0))],
            &conn(),
        );
        psql("DROP FUNCTION public.pglifecycle_planned(integer)");
        assert_eq!(results.unwrap(), [Ok(String::from("a integer"))]);
    }

    fn conn() -> cli::Connection {
        cli::Connection {
            dbname: None,
            host: None,
            port: None,
            username: None,
            no_password: true,
            password: false,
            role: None,
        }
    }
}
