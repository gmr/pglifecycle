//! Table data from the `dml/` directory of a project (ports
//! generate_dump.py `_process_dml`). Each `dml/<schema>/<table>.csv`
//! becomes a TABLE DATA entry of the table. The first line of the file
//! names the columns. A value is written as it is, so `\N` is NULL.
//! When a sequence is owned by a column of the table, a SEQUENCE SET
//! entry restarts it after the largest value of that column.

use std::path::Path;

use libpgdump::{Dump, ObjectType};

use crate::models::Definition;
use crate::project::{
    Project, column_table, dir_name, sorted_dir, split_sql_name,
};
use crate::utils::{make_object_name, quote_ident};

/// Add the table data of each CSV file in `dml/`. A project with no
/// `dml/` directory has no table data.
pub(super) fn add_table_data(
    dump: &mut Dump,
    project: &Project,
) -> Result<(), String> {
    let dml = project.path.join("dml");
    if !dml.is_dir() {
        return Ok(());
    }
    for schema in sorted_dir(&dml)? {
        if !schema.is_dir() {
            continue;
        }
        let schema_name = dir_name(&schema);
        for path in sorted_dir(&schema)? {
            if path.extension().is_some_and(|e| e == "csv") {
                add_file(dump, project, &schema_name, &path)?;
            }
        }
    }
    Ok(())
}

fn add_file(
    dump: &mut Dump,
    project: &Project,
    schema: &str,
    path: &Path,
) -> Result<(), String> {
    let error = |e: String| format!("{}: {e}", path.display());
    let table = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or_default();
    let (table_id, owner) = dump
        .lookup_entry(&ObjectType::Table, schema, table)
        .map(|e| (e.dump_id, e.owner.clone()))
        .ok_or_else(|| error(format!("no table {schema}.{table}")))?;
    let mut reader =
        csv::Reader::from_path(path).map_err(|e| error(e.to_string()))?;
    let columns: Vec<String> = reader
        .headers()
        .map_err(|e| error(e.to_string()))?
        .iter()
        .map(String::from)
        .collect();
    let mut restarts = restarts(project, schema, table);
    let mut indexes = Vec::with_capacity(restarts.len());
    for restart in &restarts {
        indexes.push(
            columns
                .iter()
                .position(|c| *c == restart.column)
                .ok_or_else(|| {
                    error(format!("no column {}", restart.column))
                })?,
        );
    }
    let mut data = String::new();
    let mut record = csv::StringRecord::new();
    while reader
        .read_record(&mut record)
        .map_err(|e| error(e.to_string()))?
    {
        for (i, value) in record.iter().enumerate() {
            if i > 0 {
                data.push('\t');
            }
            push_copy_value(&mut data, value);
        }
        data.push('\n');
        for (restart, &index) in restarts.iter_mut().zip(&indexes) {
            let value = record[index].trim();
            if value == "\\N" {
                continue;
            }
            let value: i64 =
                value.parse().map_err(|e| error(format!("{e}")))?;
            restart.last_value = restart.last_value.max(Some(value));
        }
    }
    // pg_dump ends the data with the end-of-data marker; a restore to
    // a script needs it
    data.push_str("\\.\n\n\n");
    log::debug!("Adding TABLE DATA {schema}.{table}");
    let quoted_columns: Vec<String> =
        columns.iter().map(|c| quote_ident(c)).collect();
    let data_id = dump
        .add_entry(
            ObjectType::TableData,
            Some(schema),
            Some(table),
            owner.as_deref(),
            None,
            None,
            Some(&format!(
                "COPY {}.{} ({}) FROM stdin;\n",
                quote_ident(schema),
                quote_ident(table),
                quoted_columns.join(", ")
            )),
            &[table_id],
        )
        .map_err(|e| error(e.to_string()))?;
    dump.set_entry_data(data_id, data.into_bytes())
        .map_err(|e| error(e.to_string()))?;
    for restart in restarts {
        // an empty column leaves the sequence as it is
        let Some(last_value) = restart.last_value else {
            continue;
        };
        let value = last_value
            .checked_add(1)
            .ok_or_else(|| {
                error(format!(
                    "no value after {last_value} for {}",
                    restart.name
                ))
            })?
            .max(restart.min_value);
        let depends_on = match &restart.alter {
            Alter::Sequence => dump
                .lookup_entry(
                    &ObjectType::Sequence,
                    &restart.schema,
                    &restart.name,
                )
                .map(|e| e.dump_id)
                .ok_or_else(|| {
                    error(format!(
                        "no sequence {}.{}",
                        restart.schema, restart.name
                    ))
                })?,
            Alter::Identity => table_id,
        };
        let alter = match restart.alter {
            Alter::Sequence => format!(
                "ALTER SEQUENCE {}.{}",
                quote_ident(&restart.schema),
                quote_ident(&restart.name)
            ),
            Alter::Identity => format!(
                "ALTER TABLE {}.{} ALTER COLUMN {}",
                quote_ident(schema),
                quote_ident(table),
                quote_ident(&restart.column)
            ),
        };
        dump.add_entry(
            ObjectType::SequenceSet,
            Some(&restart.schema),
            Some(&restart.name),
            None,
            Some(&format!("{alter} RESTART WITH {value};\n")),
            None,
            None,
            &[depends_on],
        )
        .map_err(|e| error(e.to_string()))?;
    }
    Ok(())
}

/// How a sequence is restarted
enum Alter {
    /// `ALTER SEQUENCE`, for a sequence that a column owns
    Sequence,
    /// `ALTER TABLE ... ALTER COLUMN`, for an identity column
    Identity,
}

/// A sequence that restarts after the largest value of a column
struct Restart {
    column: String,
    alter: Alter,
    /// The schema and the name of the sequence
    schema: String,
    name: String,
    /// The smallest value the sequence can have
    min_value: i64,
    last_value: Option<i64>,
}

/// The smallest value of a sequence: the minimum it sets, else
/// PostgreSQL's default for its direction
fn min_value(min_value: Option<i64>, increment_by: Option<i64>) -> i64 {
    match (min_value, increment_by) {
        (Some(value), _) => value,
        (None, Some(step)) if step < 0 => i64::MIN,
        _ => 1,
    }
}

/// The sequences that the columns of the table own
/// (`owned_by: schema.table.column`), and the sequences of its
/// identity columns
fn restarts(project: &Project, schema: &str, table: &str) -> Vec<Restart> {
    let mut restarts = Vec::new();
    for item in &project.inventory {
        match &item.definition {
            Definition::Sequence(s) => {
                let Some(owned_by) = s.owned_by.as_deref() else {
                    continue;
                };
                let (owner_schema, owner_table) =
                    split_sql_name(column_table(owned_by));
                let Some(seq_schema) = item.definition.schema() else {
                    continue;
                };
                if owner_schema != schema || owner_table != table {
                    continue;
                }
                restarts.push(Restart {
                    column: split_sql_name(owned_by).1,
                    alter: Alter::Sequence,
                    schema: seq_schema.to_string(),
                    name: item.definition.name(),
                    min_value: min_value(s.min_value, s.increment_by),
                    last_value: None,
                });
            }
            Definition::Table(t) if t.schema == schema && t.name == table => {
                for column in t.columns.iter().flatten() {
                    let Some(g) = &column.generated else {
                        continue;
                    };
                    if g.expression.is_some()
                        || (g.sequence.is_none()
                            && g.sequence_behavior.is_none())
                    {
                        continue;
                    }
                    let options = g.sequence_options.as_ref();
                    restarts.push(Restart {
                        column: column.name.clone(),
                        alter: Alter::Identity,
                        schema: schema.to_string(),
                        name: options
                            .and_then(|o| o.name.clone())
                            .unwrap_or_else(|| {
                                make_object_name(
                                    table,
                                    Some(&column.name),
                                    "seq",
                                )
                            }),
                        min_value: min_value(
                            options.and_then(|o| o.min_value),
                            options.and_then(|o| o.increment_by),
                        ),
                        last_value: None,
                    });
                }
            }
            _ => {}
        }
    }
    restarts
}

/// Append a CSV value as a COPY text value. A tab, a newline or a
/// carriage return would end the value or the row, so each is escaped.
/// A backslash is kept, so `\N` and other COPY escapes in the file
/// work as in the Python implementation.
fn push_copy_value(data: &mut String, value: &str) {
    for c in value.chars() {
        match c {
            '\t' => data.push_str("\\t"),
            '\n' => data.push_str("\\n"),
            '\r' => data.push_str("\\r"),
            c => data.push(c),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copy_value_escapes_row_and_value_separators() {
        let mut data = String::new();
        push_copy_value(&mut data, "a\tb\nc\rd");
        assert_eq!(data, "a\\tb\\nc\\rd");
        data.clear();
        push_copy_value(&mut data, "\\N");
        assert_eq!(data, "\\N");
    }

    #[test]
    fn min_value_defaults_to_the_direction_of_the_sequence() {
        assert_eq!(min_value(None, None), 1);
        assert_eq!(min_value(None, Some(10)), 1);
        assert_eq!(min_value(None, Some(-1)), i64::MIN);
        assert_eq!(min_value(Some(100), Some(-1)), 100);
    }
}
