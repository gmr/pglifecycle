//! `CREATE TABLE ... AS <query>` entries of a `--dump` file. pg_dump
//! writes each table as a plain CREATE TABLE, thus only a dump that a
//! person or another tool made has a CREATE TABLE AS. The column types
//! come from the query, and only a server can tell them. When the
//! connection options give a server, pull makes a temporary table of
//! the query with no data on the server, in a transaction that it rolls
//! back, and reads the columns of that table. Then pull replaces the
//! entry with a plain CREATE TABLE of these columns, thus the table,
//! its comments and its indexes are modeled as with any other table.
//! The project has the structure of the table only, and no data.
//!
//! New in the Rust implementation: no Python file ports to this module.

use tree_sitter::Node;

use crate::cli;
use crate::ddl::NodeExt;
use crate::deploy::view_query;

/// The parts of a CREATE TABLE AS statement
#[derive(Debug, PartialEq)]
struct CreateAs {
    /// `CREATE [UNLOGGED] TABLE name`
    head: String,
    /// The column names after the table name, with the parentheses
    columns: Option<String>,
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
pub(super) fn resolve(dump: &mut libpgdump::Dump, conn: &cli::Connection) {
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
    if !has_server(conn) {
        for (_, label, _) in &found {
            log::warn!(
                "Cannot model {label}: a CREATE TABLE AS needs a server to \
                 tell the types of its columns. Give the connection options \
                 of a server (such as --host and --dbname), or change the \
                 entry to a CREATE TABLE"
            );
        }
        return;
    }
    let mut pending = Vec::new();
    let mut items = Vec::new();
    for (dump_id, label, parts) in found {
        let n = items.len();
        let create = format!(
            "CREATE TEMP TABLE pglifecycle_ctas_{n} {}AS {} WITH NO DATA\n",
            parts
                .columns
                .as_deref()
                .map(|c| format!("{c} "))
                .unwrap_or_default(),
            parts.query
        );
        // psql reads the script, thus the query must be one statement
        if !view_query::one_statement(&create) {
            log::warn!(
                "Cannot model {label}: the query of the CREATE TABLE AS is \
                 not one SQL statement"
            );
            continue;
        }
        items.push((create, columns_of(n)));
        pending.push((dump_id, label, parts));
    }
    let results = match view_query::run_each(&items, conn) {
        Ok(results) => results,
        Err(error) => {
            let reason = view_query::first_line(&error);
            vec![Err((reason, error)); items.len()]
        }
    };
    for ((dump_id, label, parts), result) in pending.into_iter().zip(results) {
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
                    "Cannot model {label}: the server cannot run the query \
                     of the CREATE TABLE AS ({reason})"
                );
                log::debug!("psql output for {label}: {detail}");
            }
        }
    }
}

/// Whether the connection options or the libpq environment name a
/// server. With `--dump`, pull connects only when they do
fn has_server(conn: &cli::Connection) -> bool {
    conn.dbname.is_some()
        || conn.host.is_some()
        || conn.port.is_some()
        || conn.username.is_some()
        || ["PGHOST", "PGHOSTADDR", "PGPORT", "PGDATABASE", "PGSERVICE"]
            .iter()
            .any(|name| std::env::var_os(name).is_some())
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
        columns: columns.map(|c| text(&c, sql)),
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
                columns: Some("(a, b)".into()),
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
}
