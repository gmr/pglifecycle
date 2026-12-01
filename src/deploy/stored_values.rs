//! Column defaults and partition bounds in the form that the server
//! stores them. PostgreSQL keeps a default `'x'` on a text column as
//! `'x'::text`, and a RANGE bound `'2020-01-01'` on a timestamp key as
//! `'2020-01-01 00:00:00'`. A project that keeps the hand-written form
//! (for example, a project pulled from a pglifecycle 1.x dump) is
//! different from the database on each deploy.
//!
//! Against a live database, deploy gives each such default and bound
//! to the server, as it does a view query (see [`super::view_query`]):
//! in a transaction that it rolls back, it makes a temporary table with
//! the default, or a temporary partition with the bound, and reads it
//! back with `pg_get_expr`, as pg_dump does. When the result is the
//! value of the database, the project value is that value. The server
//! also deparses the bound of the database, because pull keeps `true`
//! and `'true'` as the same string, and the two results must be the
//! same. When the
//! server cannot make the temporary table, deploy compares the value
//! as text.
//!
//! The server runs each statement, thus deploy first parses it and
//! sends it only when it has the shape that deploy makes: the project
//! value stays in its place and adds no column, constraint or clause.
//! Then the server checks that each statement is one CREATE TABLE
//! before any statement runs (see [`super::view_query::execute`]), and
//! a statement timeout limits each statement.
//! The server evaluates a partition bound when it makes the partition,
//! thus deploy sends only a bound of literals. It sends a default with
//! a function call, because the server does not evaluate a default when
//! it makes a table. It does not send a date or time value with the
//! literal `'now'`, `'today'`, `'tomorrow'` or `'yesterday'`: the
//! server stores the time
//! when it makes the table, and that time is not the time of the
//! database value.
//!
//! New in the Rust implementation: the Python implementation had no
//! `deploy` command, so no Python file ports to this module.

use std::collections::HashMap;

use serde_json::{Value, json};

use super::diff::canonical_casts;
use super::view_query::{execute_like, run_each};
use crate::build::{
    render_default, render_partition_column, render_partition_for_values,
};
use crate::cli;
use crate::ddl::{QualifiedName, Statement};
use crate::models::{
    Column, Definition, Table, TablePartition, TablePartitionBehavior,
    TablePartitionColumn,
};
use crate::project::Project;
use crate::pull::Assembly;
use crate::utils::quote_ident;

/// The psql statements that run each statement of `statements`. The
/// server checks that each is one CREATE TABLE and no more
fn probe(statements: &[&str]) -> String {
    let mut sql = String::from("SET LOCAL statement_timeout = '30s';");
    for statement in statements {
        sql.push('\n');
        sql.push_str(&execute_like(
            &format!("{statement}\n"),
            "CREATE TEMP TABLE pglifecycle_one (c integer)",
        ));
    }
    sql
}

/// The probe for default `default` of a column of type `data_type`, as
/// build writes the default, and the SQL expression that gives the
/// stored form. None when the default has a time literal (see
/// [`time_literal`]) and the column or a cast of the default has a date
/// or time type, or the statement does not have its shape. A text
/// default such as `'Buy now'` is not a time, thus deploy sends it
fn default_probe(
    n: usize,
    data_type: &str,
    default: &Value,
) -> Option<(String, String)> {
    let default = render_default(default);
    if time_literal(&default)
        && (time_type(data_type) || default.split("::").skip(1).any(time_type))
    {
        return None;
    }
    let create = format!(
        "CREATE TEMP TABLE pglifecycle_stored_{n} (c {data_type} DEFAULT \
         {default})"
    );
    default_shape(&create, n, data_type, &default).then(|| {
        (
            probe(&[&create]),
            format!(
                "(SELECT pg_catalog.pg_get_expr(adbin, adrelid) \
                 FROM pg_catalog.pg_attrdef WHERE adrelid = \
                 'pg_temp.pglifecycle_stored_{n}'::pg_catalog.regclass)"
            ),
        )
    })
}

/// The probe for the bound of partition `p` of `table`, partitioned
/// by `by`, and the SQL expression that gives the stored form. The
/// temporary parent has the project types of the key columns, or of
/// all columns when the key has an expression. None when the bound is
/// not literals, has a time literal or a statement does not have its
/// shape
fn bound_probe(
    n: usize,
    table: &Table,
    by: &TablePartitionBehavior,
    p: &TablePartition,
) -> Option<(String, String)> {
    if !literal_bound(p) || time_literal(&render_partition_for_values(p)) {
        return None;
    }
    let names: Option<Vec<&str>> = by
        .columns
        .iter()
        .map(|c| match c {
            TablePartitionColumn::Name(name)
            | TablePartitionColumn::Detailed {
                name: Some(name), ..
            } => Some(name.as_str()),
            TablePartitionColumn::Detailed { .. } => None,
        })
        .collect();
    let columns: Vec<&Column> = table
        .columns
        .iter()
        .flatten()
        .filter(|c| names.as_ref().is_none_or(|n| n.contains(&&*c.name)))
        .collect();
    let key: Vec<String> =
        by.columns.iter().map(render_partition_column).collect();
    let parent = format!(
        "CREATE TEMP TABLE pglifecycle_stored_{n} ({}) PARTITION BY {} ({})",
        columns
            .iter()
            .map(|c| format!("{} {}", quote_ident(&c.name), c.data_type))
            .collect::<Vec<_>>()
            .join(", "),
        by.partition_type,
        key.join(", ")
    );
    let child = format!(
        "CREATE TEMP TABLE pglifecycle_stored_{n}_p PARTITION OF \
         pglifecycle_stored_{n} {}",
        render_partition_for_values(p)
    );
    if !parent_shape(&parent, n, &columns, by, &key)
        || !child_shape(&child, n, p)
    {
        return None;
    }
    Some((
        probe(&[&parent, &child]),
        format!(
            "(SELECT pg_catalog.pg_get_expr(relpartbound, oid) \
             FROM pg_catalog.pg_class WHERE oid = \
             'pg_temp.pglifecycle_stored_{n}_p'::pg_catalog.regclass)"
        ),
    ))
}

/// A project value that the server deparses
enum Pending<'a> {
    /// The default of column `column` of table `index` of the inventory
    Default {
        index: usize,
        column: usize,
        stored: &'a Value,
    },
    /// The bound of partition `partition` of table `index`, with two
    /// probes: the project bound and the database bound
    Bound {
        index: usize,
        partition: usize,
        stored: &'a TablePartition,
    },
}

/// Replace each column default and partition bound of the project that
/// is different from the database with the value of the database, when
/// the server stores the project value in that form
pub(super) fn deparse(
    project: &mut Project,
    assembly: &Assembly,
    conn: &cli::Connection,
) {
    let tables: HashMap<(&str, &str), &Table> = assembly
        .tables
        .iter()
        .map(|t| ((t.schema.as_str(), t.name.as_str()), t))
        .collect();
    let mut pending = Vec::new();
    let mut items = Vec::new();
    for (index, item) in project.inventory.iter().enumerate() {
        let Definition::Table(table) = &item.definition else {
            continue;
        };
        let Some(db) =
            tables.get(&(table.schema.as_str(), table.name.as_str()))
        else {
            continue;
        };
        for (column, c) in table.columns.iter().flatten().enumerate() {
            let Some(value @ Value::String(default)) = &c.default else {
                continue;
            };
            let Some(stored @ Value::String(text)) = db
                .columns
                .iter()
                .flatten()
                .find(|d| d.name == c.name)
                .and_then(|d| d.default.as_ref())
            else {
                continue;
            };
            if canonical_casts(default) == canonical_casts(text) {
                continue;
            }
            let Some(item) = default_probe(items.len(), &c.data_type, value)
            else {
                continue;
            };
            items.push(item);
            pending.push(Pending::Default {
                index,
                column,
                stored,
            });
        }
        let Some(by) = &table.partition else { continue };
        for (partition, p) in table.partitions.iter().flatten().enumerate() {
            let Some(stored) = db
                .partitions
                .iter()
                .flatten()
                .find(|d| d.schema == p.schema && d.name == p.name)
            else {
                continue;
            };
            if render_partition_for_values(p)
                == render_partition_for_values(stored)
            {
                continue;
            }
            // pull keeps `true` and `'true'` as the same string, thus
            // the server deparses the database bound too
            let (Some(item), Some(db_item)) = (
                bound_probe(items.len(), table, by, p),
                bound_probe(items.len() + 1, table, by, stored),
            ) else {
                continue;
            };
            items.push(item);
            items.push(db_item);
            pending.push(Pending::Bound {
                index,
                partition,
                stored,
            });
        }
    }
    if items.is_empty() {
        return;
    }
    let results = match run_each(&items, conn) {
        Ok(results) => results,
        Err(error) => {
            log::warn!(
                "Cannot deparse column defaults and partition bounds on \
                 the server; deploy compares them as text"
            );
            log::debug!("psql failed: {error}");
            return;
        }
    };
    let mut results = results.into_iter();
    let mut next = || match results.next()? {
        Ok(deparsed) => Some(deparsed),
        Err((reason, detail)) => {
            log::warn!(
                "Cannot deparse a column default or partition bound on the \
                 server ({reason}); deploy compares it as text"
            );
            log::debug!("psql output: {detail}");
            None
        }
    };
    for pending in pending {
        match pending {
            Pending::Default {
                index,
                column,
                stored,
            } => {
                let Some(deparsed) = next() else { continue };
                if Some(canonical_casts(&deparsed))
                    != stored.as_str().map(canonical_casts)
                {
                    continue;
                }
                if let Definition::Table(table) =
                    &mut project.inventory[index].definition
                {
                    table.columns.as_mut().expect("columns")[column].default =
                        Some(stored.clone());
                }
            }
            Pending::Bound {
                index,
                partition,
                stored,
            } => {
                let (deparsed, db) = (next(), next());
                if deparsed.is_none() || deparsed != db {
                    continue;
                }
                if let Definition::Table(table) =
                    &mut project.inventory[index].definition
                {
                    let p =
                        &mut table.partitions.as_mut().expect("partitions")
                            [partition];
                    p.default = stored.default;
                    p.for_values_in.clone_from(&stored.for_values_in);
                    p.for_values_from.clone_from(&stored.for_values_from);
                    p.for_values_to.clone_from(&stored.for_values_to);
                    p.for_values_with.clone_from(&stored.for_values_with);
                }
            }
        }
    }
}

/// The statements of `sql`, as the DDL parser models them
fn parse(sql: &str) -> Option<Vec<Statement>> {
    crate::ddl::Parser::new()
        .ok()?
        .parse(&format!("{sql};"))
        .ok()
}

/// The one statement of `sql`, as the DDL parser models it
fn parse_one(sql: &str) -> Option<Statement> {
    let mut statements = parse(sql)?;
    if statements.len() != 1 {
        return None;
    }
    statements.pop()
}

/// Whether `create` makes temporary table `n` with only column `c`,
/// of type `data_type` with default `default`, and with no other
/// constraint or clause. Each value must be all of its node: a value
/// that goes out of its place is not the type or the default
fn default_shape(
    create: &str,
    n: usize,
    data_type: &str,
    default: &str,
) -> bool {
    let Some(Statement::CreateTable(table)) = parse_one(create) else {
        return false;
    };
    serde_json::to_value(&*table).ok()
        == Some(json!({
            "name": format!("pglifecycle_stored_{n}"),
            "schema": "",
            "owner": "",
            "columns": [
                {"name": "c", "data_type": data_type, "default": default}
            ],
        }))
}

/// Whether `create` makes temporary table `n` with only `columns`,
/// each with only its name and type, partitioned by `by` on `key`, and
/// with no other constraint or clause
fn parent_shape(
    create: &str,
    n: usize,
    columns: &[&Column],
    by: &TablePartitionBehavior,
    key: &[String],
) -> bool {
    let Some(Statement::CreateTable(mut table)) = parse_one(create) else {
        return false;
    };
    let Some(parsed) = table.partition.take() else {
        return false;
    };
    let columns: Vec<Value> = columns
        .iter()
        .map(|c| json!({"name": c.name, "data_type": c.data_type}))
        .collect();
    parsed
        .partition_type
        .eq_ignore_ascii_case(&by.partition_type)
        && parsed
            .columns
            .iter()
            .map(render_partition_column)
            .eq(key.iter().cloned())
        && serde_json::to_value(&*table).ok()
            == Some(json!({
                "name": format!("pglifecycle_stored_{n}"),
                "schema": "",
                "owner": "",
                "columns": columns,
            }))
}

/// Whether `create` makes partition `n_p` of temporary table `n` with
/// a bound of the same kind and size as the bound of `p`, and with no
/// other clause. The parser splits `PARTITION OF` into a bare CREATE
/// TABLE and an ATTACH PARTITION
fn child_shape(create: &str, n: usize, p: &TablePartition) -> bool {
    let statements = parse(create);
    let Some(
        [
            Statement::CreateTable(table),
            Statement::AttachPartition { parent, partition },
        ],
    ) = statements.as_deref()
    else {
        return false;
    };
    if serde_json::to_value(&**table).ok()
        != Some(json!({
            "name": format!("pglifecycle_stored_{n}_p"),
            "schema": "",
            "owner": "",
        }))
    {
        return false;
    }
    // build writes a missing range value as MINVALUE or MAXVALUE
    let size = |v: &Option<Value>| match v {
        Some(Value::Array(values)) => values.len(),
        _ => 1,
    };
    let kind = |p: &TablePartition| {
        (
            p.default == Some(true),
            p.for_values_in.as_ref().map(Vec::len),
            p.for_values_from.is_some() || p.for_values_to.is_some(),
            size(&p.for_values_from),
            size(&p.for_values_to),
            p.for_values_with.clone(),
        )
    };
    *parent
        == QualifiedName {
            schema: None,
            name: format!("pglifecycle_stored_{n}"),
        }
        && partition.name == format!("pglifecycle_stored_{n}_p")
        && partition.schema.is_empty()
        && kind(partition) == kind(p)
}

/// Whether `sql` has a string literal that the server reads as a time
/// at the time it reads it: a word of the literal is `now`, `today`,
/// `tomorrow` or `yesterday`, such as `' Today '` or `'today 12:00'`
fn time_literal(sql: &str) -> bool {
    sql.split('\'').skip(1).step_by(2).any(|text| {
        text.split_whitespace().any(|part| {
            ["now", "today", "tomorrow", "yesterday"]
                .iter()
                .any(|word| part.eq_ignore_ascii_case(word))
        })
    })
}

/// Whether `sql` starts with a date or time type: `date`, `time`,
/// `timetz`, `timestamp` or `timestamptz`, with or without a precision
/// or `with time zone`
fn time_type(sql: &str) -> bool {
    let sql = sql.trim_start().to_ascii_lowercase();
    let sql = sql.strip_prefix("pg_catalog.").unwrap_or(&sql);
    sql.starts_with("date") || sql.starts_with("time")
}

/// Whether each value of the bound of `p` is a literal. Build writes a
/// string as a quoted literal (or MINVALUE or MAXVALUE in a range), and
/// a number, a boolean or null as it is. A list in a range is the
/// literals of a multi-column key. Another list or an object is not a
/// literal, and a hash bound is only `MODULUS m, REMAINDER r`
fn literal_bound(p: &TablePartition) -> bool {
    let literal = |v: &Value| {
        matches!(
            v,
            Value::String(_) | Value::Number(_) | Value::Bool(_) | Value::Null
        )
    };
    let tuple = |v: &Value| match v {
        Value::Array(values) => values.iter().all(literal),
        other => literal(other),
    };
    p.for_values_in.iter().flatten().all(literal)
        && p.for_values_from.iter().chain(&p.for_values_to).all(tuple)
        && p.for_values_with.as_deref().is_none_or(|with| {
            let part = |text: &str, word: &str| {
                matches!(
                    text.split_whitespace().collect::<Vec<_>>().as_slice(),
                    [w, v] if w.eq_ignore_ascii_case(word)
                        && v.bytes().all(|c| c.is_ascii_digit())
                )
            };
            with.split_once(',').is_some_and(|(m, r)| {
                part(m, "MODULUS") && part(r, "REMAINDER")
            })
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create(data_type: &str, default: &str) -> String {
        format!(
            "CREATE TEMP TABLE pglifecycle_stored_0 (c {data_type} \
             DEFAULT {default})\n"
        )
    }

    fn partition(value: Value) -> TablePartition {
        TablePartition {
            name: "p".into(),
            schema: "public".into(),
            default: None,
            for_values_in: Some(vec![value]),
            for_values_from: None,
            for_values_to: None,
            for_values_with: None,
            attached: None,
            comment: None,
            security_labels: None,
        }
    }

    fn child(p: &TablePartition) -> String {
        format!(
            "CREATE TEMP TABLE pglifecycle_stored_0_p PARTITION OF \
             pglifecycle_stored_0 {}",
            render_partition_for_values(p)
        )
    }

    #[test]
    fn accepts_a_default_in_its_place() {
        assert!(default_shape(&create("text", "'x'"), 0, "text", "'x'"));
        assert!(default_shape(
            &create("character varying(10)", "nextval('s'::regclass)"),
            0,
            "character varying(10)",
            "nextval('s'::regclass)"
        ));
    }

    #[test]
    fn refuses_a_type_or_default_out_of_its_place() {
        for (data_type, default) in [
            ("int, d int", "1"),
            ("int REFERENCES t", "1"),
            ("int", "1 REFERENCES t"),
            ("int", "1 CHECK (pg_sleep(1) IS NULL)"),
            ("int", "1, LIKE t"),
            ("int", "1) INHERITS (t"),
            ("int", "1) WITH (fillfactor = 10"),
            ("int", "1) TABLESPACE pg_default --"),
            ("int", "1); SELECT pg_sleep(1"),
        ] {
            assert!(
                !default_shape(
                    &create(data_type, default),
                    0,
                    data_type,
                    default
                ),
                "{data_type} / {default}"
            );
        }
    }

    #[test]
    fn accepts_a_literal_bound_in_its_place() {
        for value in [json!("a"), json!(1), json!("it's")] {
            let p = partition(value);
            assert!(literal_bound(&p));
            assert!(child_shape(&child(&p), 0, &p));
        }
        let mut p = partition(json!(1));
        p.for_values_in = None;
        p.for_values_with = Some("MODULUS 4, REMAINDER 0".into());
        assert!(literal_bound(&p));
        assert!(child_shape(&child(&p), 0, &p));
    }

    /// A list in a range is the values of a multi-column key, and the
    /// child must have the same number of values
    #[test]
    fn accepts_a_multi_column_range_bound() {
        let mut p = range_partition();
        p.for_values_from = Some(json!([2020, "MINVALUE"]));
        p.for_values_to = Some(json!([2021, "it's"]));
        assert!(literal_bound(&p));
        assert!(child_shape(&child(&p), 0, &p));
        let mut other = p.clone();
        other.for_values_to = Some(json!([2021, 1, 2]));
        assert!(!child_shape(&child(&other), 0, &p));
        p.for_values_to = Some(json!([2021, ["a"]]));
        assert!(!literal_bound(&p));
    }

    #[test]
    fn refuses_a_bound_that_is_not_a_literal() {
        assert!(!literal_bound(&partition(json!(["a"]))));
        assert!(!literal_bound(&partition(json!({"a": 1}))));
        let mut p = partition(json!(1));
        p.for_values_in = None;
        for with in [
            "MODULUS 2, REMAINDER 0) WITH (fillfactor = 10",
            "MODULUS 2, REMAINDER nextval('s')",
            "MODULUS 2",
        ] {
            p.for_values_with = Some(with.into());
            assert!(!literal_bound(&p), "{with}");
        }
    }

    #[test]
    fn does_not_send_a_time_literal() {
        for default in [
            "'now'::text",
            "' Today '::date",
            "('NOW'::text)",
            "'today 12:00:00'::timestamp",
            "'Yesterday  noon'::timestamp",
        ] {
            assert!(default_probe(0, "date", &json!(default)).is_none());
        }
        assert!(default_probe(0, "text", &json!("'nowhere'")).is_some());
        assert!(default_probe(0, "text", &json!("'Buy now'::text")).is_some());
        for (data_type, default) in [
            ("timestamp with time zone", "'now'::text"),
            ("time(3) without time zone", "'now'::text"),
            ("timetz", "'now'::text"),
            ("text", "('now'::timestamp without time zone)::text"),
        ] {
            assert!(
                default_probe(0, data_type, &json!(default)).is_none(),
                "{data_type} / {default}"
            );
        }
        let fixed = json!("'2024-01-01 12:00'::timestamp");
        assert!(default_probe(0, "timestamp", &fixed).is_some());
        assert!(default_probe(0, "text", &json!("now()")).is_some());
        let mut p = range_partition();
        p.for_values_to = Some(json!("tomorrow"));
        let table = range_table("date");
        let by = table.partition.as_ref().unwrap();
        assert!(bound_probe(0, &table, by, &p).is_none());
        assert!(bound_probe(0, &table, by, &range_partition()).is_some());
    }

    #[test]
    fn refuses_a_child_out_of_its_shape() {
        let p = partition(json!(1));
        for create in [
            "CREATE TEMP TABLE pglifecycle_stored_0_p PARTITION OF \
             pglifecycle_stored_0 FOR VALUES IN (1, nextval('s'))",
            "CREATE TEMP TABLE pglifecycle_stored_0_p PARTITION OF \
             other FOR VALUES IN (1)",
            "CREATE TEMP TABLE pglifecycle_stored_0_p PARTITION OF \
             pglifecycle_stored_0 FOR VALUES IN (1) WITH (fillfactor = 10)",
            "CREATE TEMP TABLE pglifecycle_stored_0 (c int)",
        ] {
            assert!(!child_shape(create, 0, &p), "{create}");
        }
    }

    fn range_table(at: &str) -> Table {
        serde_json::from_value(json!({
            "name": "t",
            "schema": "public",
            "owner": "postgres",
            "columns": [
                {"name": "id", "data_type": "integer"},
                {"name": "at", "data_type": at},
            ],
            "partition": {"type": "RANGE", "columns": ["at"]},
        }))
        .unwrap()
    }

    fn range_partition() -> TablePartition {
        let mut p = partition(json!(null));
        p.for_values_in = None;
        p.for_values_from = Some(json!("2020-01-01"));
        p.for_values_to = Some(json!("2021-01-01"));
        p
    }

    #[test]
    fn refuses_a_parent_out_of_its_shape() {
        let table = range_table("timestamp");
        let by = table.partition.as_ref().unwrap();
        let columns: Vec<&Column> =
            table.columns.iter().flatten().skip(1).collect();
        let key = vec!["at".to_string()];
        let make = |key: &str| {
            format!(
                "CREATE TEMP TABLE pglifecycle_stored_0 (at timestamp) \
                 PARTITION BY {key}"
            )
        };
        assert!(parent_shape(&make("RANGE (at)"), 0, &columns, by, &key));
        for partition_by in [
            "RANGE (at) WITH (fillfactor = 10)",
            "RANGE (at) TABLESPACE pg_default",
            "RANGE (at) INHERITS (t)",
            "RANGE (at, b)",
        ] {
            assert!(
                !parent_shape(&make(partition_by), 0, &columns, by, &key),
                "{partition_by}"
            );
        }
        let mut column = columns[0].clone();
        column.data_type = "timestamp, b int".into();
        let create = "CREATE TEMP TABLE pglifecycle_stored_0 \
                      (at timestamp, b int) PARTITION BY RANGE (at)";
        assert!(!parent_shape(create, 0, &[&column], by, &key));
    }

    /// The temporary parent has the key type of the project, not of
    /// the database: a bound on a key that changes from timestamp to
    /// timestamptz is stored in another form
    #[test]
    fn makes_the_parent_with_the_project_key_types() {
        let table = range_table("timestamp with time zone");
        let by = table.partition.as_ref().unwrap();
        let (sql, _) = bound_probe(0, &table, by, &range_partition()).unwrap();
        assert!(
            sql.contains(
                "CREATE TEMP TABLE pglifecycle_stored_0 (at timestamp with \
                 time zone) PARTITION BY RANGE (at)\n"
            ),
            "{sql}"
        );
    }

    /// The default goes to the server as build writes it: a plain
    /// string on a text column is a quoted literal
    #[test]
    fn sends_the_default_as_build_writes_it() {
        let (sql, _) = default_probe(0, "text", &json!("TRUE")).unwrap();
        assert!(
            sql.contains(
                "CREATE TEMP TABLE pglifecycle_stored_0 (c text DEFAULT \
                 'TRUE')\n"
            ),
            "{sql}"
        );
        assert!(sql.starts_with("SET LOCAL statement_timeout = '30s';\n"));
    }

    /// The server, and not the parser of deploy, refuses a probe with a
    /// second statement, before any statement runs, and the bound of
    /// the project key type and the default as build writes it are
    /// stored in their own form. The COPY writes a file on the server,
    /// which a rollback does not remove. The values deparse as in a
    /// dump when the session has other output settings. Needs
    /// PostgreSQL in PGHOST, PGPORT and PGUSER as a superuser;
    /// bin/deploy-gates runs it with `extra_float_digits = 0` and
    /// `DateStyle = 'SQL, DMY'` in PGOPTIONS
    #[test]
    #[ignore = "needs a PostgreSQL server; bin/deploy-gates runs it"]
    fn the_server_refuses_a_smuggled_statement() {
        let file = "/tmp/pglifecycle-smuggled-stored";
        let copy = format!("COPY (SELECT 1) TO '{file}'");
        let parent = "CREATE TEMP TABLE pglifecycle_stored_1 (a integer) \
                      PARTITION BY LIST (a)";
        let table = range_table("timestamp with time zone");
        let by = table.partition.as_ref().unwrap();
        let items = [
            (
                probe(&[&format!(
                    "CREATE TEMP TABLE pglifecycle_stored_0 (c integer); \
                     {copy}"
                )]),
                String::from("'made'"),
            ),
            (
                probe(&[
                    parent,
                    &format!(
                        "CREATE TEMP TABLE pglifecycle_stored_1_p PARTITION \
                         OF pglifecycle_stored_1 FOR VALUES IN (1); {copy}"
                    ),
                ]),
                String::from("'made'"),
            ),
            (probe(&[&copy]), String::from("'made'")),
            default_probe(3, "text", &json!("TRUE")).unwrap(),
            bound_probe(4, &table, by, &range_partition()).unwrap(),
            default_probe(5, "real", &json!("'1.0000001'::real")).unwrap(),
        ];
        let conn = cli::Connection {
            dbname: None,
            host: None,
            port: None,
            username: None,
            no_password: true,
            password: false,
            role: None,
        };
        let results = run_each(&items, &conn).unwrap();
        for result in &results[..2] {
            let Err((reason, _)) = result else {
                panic!("{result:?}");
            };
            assert_eq!(reason, "cannot open multi-query plan as cursor");
        }
        let Err((reason, _)) = &results[2] else {
            panic!("{:?}", results[2]);
        };
        assert_eq!(reason, "cannot open COPY query as cursor");
        assert_eq!(results[3], Ok(String::from("'TRUE'::text")));
        let Ok(bound) = &results[4] else {
            panic!("{:?}", results[4]);
        };
        assert_ne!(
            bound,
            "FOR VALUES FROM ('2020-01-01 00:00:00') TO \
             ('2021-01-01 00:00:00')"
        );
        assert!(bound.starts_with("FOR VALUES FROM ('2020-01-01 00:00:00"));
        assert_eq!(results[5], Ok(String::from("'1.0000001'::real")));
        let check = std::process::Command::new("psql")
            .args(["-X", "-A", "-t", "-c"])
            .arg(format!(
                "SELECT pg_catalog.pg_stat_file('{file}', true) IS NULL"
            ))
            .output()
            .unwrap();
        assert_eq!(String::from_utf8_lossy(&check.stdout).trim(), "t");
    }
}
