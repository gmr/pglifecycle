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
//! New in the Rust implementation: the Python implementation had no
//! `deploy` command, so no Python file ports to this module.

use std::collections::HashMap;

use serde_json::Value;

use super::diff::canonical_casts;
use super::view_query::{execute, one_statement, run_each};
use crate::build::{render_partition_column, render_partition_for_values};
use crate::cli;
use crate::models::{Definition, Table, TablePartition};
use crate::project::Project;
use crate::pull::Assembly;
use crate::utils::quote_ident;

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
            if !one_statement(&create) {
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
            let n = items.len();
            let columns: Vec<String> =
                by.columns.iter().map(render_partition_column).collect();
            let parent = format!(
                "CREATE TEMP TABLE pglifecycle_stored_{n} (LIKE {}.{}) \
                 PARTITION BY {} ({})",
                quote_ident(&db.schema),
                quote_ident(&db.name),
                by.partition_type,
                columns.join(", ")
            );
            let child = format!(
                "CREATE TEMP TABLE pglifecycle_stored_{n}_p PARTITION OF \
                 pglifecycle_stored_{n} {bound}"
            );
            if !one_statement(&parent) || !one_statement(&child) {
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
            log::debug!("psql failed: {error}");
            return;
        }
    };
    for (pending, result) in pending.into_iter().zip(results) {
        let deparsed = match result {
            Ok(deparsed) => deparsed,
            Err((reason, detail)) => {
                log::debug!("Cannot deparse a value ({reason}): {detail}");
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
