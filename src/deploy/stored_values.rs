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
//! value of the database, the project value is that value. When the
//! server cannot make the temporary table, deploy compares the value
//! as text.
//!
//! The server runs each statement, thus deploy first parses it and
//! sends it only when it has the shape that deploy makes: the project
//! value stays in its place and adds no column, constraint or clause.
//! The server evaluates a partition bound when it makes the partition,
//! thus deploy sends only a bound of literals. It sends a default with
//! a function call, because the server does not evaluate a default when
//! it makes a table.
//!
//! New in the Rust implementation: the Python implementation had no
//! `deploy` command, so no Python file ports to this module.

use std::collections::HashMap;

use serde_json::{Value, json};

use super::diff::canonical_casts;
use super::view_query::{dollar_tag, run_each};
use crate::build::{render_partition_column, render_partition_for_values};
use crate::cli;
use crate::ddl::{QualifiedName, Statement};
use crate::models::{
    Definition, Table, TablePartition, TablePartitionBehavior,
};
use crate::project::Project;
use crate::pull::Assembly;
use crate::utils::quote_ident;

/// A DO statement that runs `sql`. psql reads the script and acts on a
/// `\` command or a `:name` variable that is not in quotes. Thus `sql`
/// is only in a dollar quote, and psql does not read it. The tag of
/// each dollar quote does not occur in `sql`; the two tags are
/// different. [`super::view_query::execute`] runs only a CREATE VIEW,
/// thus this module has its own DO statement; the shape checks below
/// make sure that `sql` is only the statements that deploy makes
fn execute(sql: &str) -> String {
    let inner = dollar_tag(sql, "pgl_q");
    let outer = dollar_tag(sql, "pgl_o");
    // `sql` ends with a line break, thus the end of the text and the
    // closing tag do not make one more tag together
    format!("DO {outer} BEGIN EXECUTE {inner}{sql}{inner}; END {outer};")
}

/// A project value that the server deparses
enum Pending<'a> {
    /// The default of column `column` of table `index` of the inventory
    Default {
        index: usize,
        column: usize,
        stored: &'a Value,
    },
    /// The bound of partition `partition` of table `index`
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
            let Some(Value::String(default)) = &c.default else {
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
            let n = items.len();
            let create = format!(
                "CREATE TEMP TABLE pglifecycle_stored_{n} (c {} DEFAULT {})\n",
                c.data_type, default
            );
            if !default_shape(&create, n, &c.data_type, default) {
                continue;
            }
            items.push((
                execute(&create),
                format!(
                    "(SELECT pg_catalog.pg_get_expr(adbin, adrelid) \
                     FROM pg_catalog.pg_attrdef WHERE adrelid = \
                     'pg_temp.pglifecycle_stored_{n}'::pg_catalog.regclass)"
                ),
            ));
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
            let bound = render_partition_for_values(p);
            if bound == render_partition_for_values(stored) {
                continue;
            }
            if !literal_bound(p) {
                continue;
            }
            let n = items.len();
            let columns: Vec<String> =
                by.columns.iter().map(render_partition_column).collect();
            let like = format!(
                "{}.{}",
                quote_ident(&db.schema),
                quote_ident(&db.name)
            );
            let parent = format!(
                "CREATE TEMP TABLE pglifecycle_stored_{n} (LIKE {like}) \
                 PARTITION BY {} ({})",
                by.partition_type,
                columns.join(", ")
            );
            let child = format!(
                "CREATE TEMP TABLE pglifecycle_stored_{n}_p PARTITION OF \
                 pglifecycle_stored_{n} {bound}"
            );
            if !parent_shape(&parent, n, &like, by, &columns)
                || !child_shape(&child, n, p)
            {
                continue;
            }
            items.push((
                execute(&format!("{parent};\n{child}\n")),
                format!(
                    "(SELECT pg_catalog.pg_get_expr(relpartbound, oid) \
                     FROM pg_catalog.pg_class WHERE oid = \
                     'pg_temp.pglifecycle_stored_{n}_p'::pg_catalog.regclass)"
                ),
            ));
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
    for (pending, result) in pending.into_iter().zip(results) {
        let deparsed = match result {
            Ok(deparsed) => deparsed,
            Err((reason, detail)) => {
                log::warn!(
                    "Cannot deparse a column default or partition bound on \
                     the server ({reason}); deploy compares it as text"
                );
                log::debug!("psql output: {detail}");
                continue;
            }
        };
        match pending {
            Pending::Default {
                index,
                column,
                stored,
            } => {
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
                if deparsed != render_partition_for_values(stored) {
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

/// Whether `create` makes temporary table `n` LIKE `like`, partitioned
/// by `by` on `columns`, and with no other column, constraint or clause
fn parent_shape(
    create: &str,
    n: usize,
    like: &str,
    by: &TablePartitionBehavior,
    columns: &[String],
) -> bool {
    let Some(Statement::CreateTable(mut table)) = parse_one(create) else {
        return false;
    };
    let Some(key) = table.partition.take() else {
        return false;
    };
    key.partition_type.eq_ignore_ascii_case(&by.partition_type)
        && key
            .columns
            .iter()
            .map(render_partition_column)
            .eq(columns.iter().cloned())
        && serde_json::to_value(&*table).ok()
            == Some(json!({
                "name": format!("pglifecycle_stored_{n}"),
                "schema": "",
                "owner": "",
                "like_table": {"name": like},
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
    let kind = |p: &TablePartition| {
        (
            p.default == Some(true),
            p.for_values_in.as_ref().map(Vec::len),
            p.for_values_from.is_some() || p.for_values_to.is_some(),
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

/// Whether each value of the bound of `p` is a literal. Build writes a
/// string as a quoted literal (or MINVALUE or MAXVALUE in a range), and
/// a number, a boolean or null as it is. A list or an object is not a
/// literal, and a hash bound is only `MODULUS m, REMAINDER r`
fn literal_bound(p: &TablePartition) -> bool {
    let literal = |v: &Value| {
        matches!(
            v,
            Value::String(_) | Value::Number(_) | Value::Bool(_) | Value::Null
        )
    };
    p.for_values_in
        .iter()
        .flatten()
        .chain(&p.for_values_from)
        .chain(&p.for_values_to)
        .all(literal)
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

    #[test]
    fn refuses_a_parent_out_of_its_shape() {
        let by = TablePartitionBehavior {
            partition_type: "RANGE".into(),
            columns: vec![crate::models::TablePartitionColumn::Name(
                "a".into(),
            )],
        };
        let columns = vec!["a".to_string()];
        let like = "public.t";
        let make = |key: &str| {
            format!(
                "CREATE TEMP TABLE pglifecycle_stored_0 (LIKE {like}) \
                 PARTITION BY {key}"
            )
        };
        assert!(parent_shape(&make("RANGE (a)"), 0, like, &by, &columns));
        for key in [
            "RANGE (a) WITH (fillfactor = 10)",
            "RANGE (a) TABLESPACE pg_default",
            "RANGE (a) INHERITS (t)",
            "RANGE (a, b)",
        ] {
            assert!(
                !parent_shape(&make(key), 0, like, &by, &columns),
                "{key}"
            );
        }
    }
}
