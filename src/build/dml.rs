//! Table data from the `dml/` directory of a project (ports
//! generate_dump.py `_process_dml`). Each `dml/<schema>/<table>.csv`
//! becomes a TABLE DATA entry of the table. The first line of the file
//! names the columns, and a file with no rows adds no entry. A value
//! is written as it is, so `\N` is NULL.
//! When a sequence is owned by a column of the table, a SEQUENCE SET
//! entry restarts it after the last value of that column in the
//! direction of the sequence. A column that the file does not name
//! gets its default, so its sequence is not restarted.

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
    let mut restarts: Vec<(Restart, usize)> = restarts(project, schema, table)
        .into_iter()
        .filter_map(|r| {
            let index = columns.iter().position(|c| *c == r.column)?;
            Some((r, index))
        })
        .collect();
    let mut data = String::new();
    let mut rows = 0;
    let mut record = csv::StringRecord::new();
    while reader
        .read_record(&mut record)
        .map_err(|e| error(e.to_string()))?
    {
        rows += 1;
        for (i, value) in record.iter().enumerate() {
            if i > 0 {
                data.push('\t');
            }
            push_copy_value(&mut data, value);
        }
        data.push('\n');
        for (restart, index) in &mut restarts {
            let value = record[*index].trim();
            if value == "\\N" {
                continue;
            }
            let value: i64 =
                value.parse().map_err(|e| error(format!("{e}")))?;
            restart.last_value = Some(match restart.last_value {
                None => value,
                Some(last) if restart.descending => last.min(value),
                Some(last) => last.max(value),
            });
        }
    }
    // a file with no rows (an empty file or only a header) adds no
    // data; COPY with an empty column list does not restore
    if rows == 0 {
        return Ok(());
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
    for (restart, _) in restarts {
        // an empty column leaves the sequence as it is
        let Some(last_value) = restart.last_value else {
            continue;
        };
        let value = restart.next_value(last_value).ok_or_else(|| {
            error(format!("no value after {last_value} for {}", restart.name))
        })?;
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

/// A sequence that restarts after the last value of a column: the
/// largest value when it ascends, the smallest when it descends
struct Restart {
    column: String,
    alter: Alter,
    /// The schema and the name of the sequence
    schema: String,
    name: String,
    descending: bool,
    /// The smallest and the largest value the sequence can have
    min_value: i64,
    max_value: i64,
    last_value: Option<i64>,
}

impl Restart {
    fn new(
        column: String,
        alter: Alter,
        schema: String,
        name: String,
        options: [Option<i64>; 3],
    ) -> Self {
        let [increment_by, min_value, max_value] = options;
        let descending = increment_by.is_some_and(|step| step < 0);
        // PostgreSQL's defaults for the direction of the sequence
        let (min_default, max_default) = if descending {
            (i64::MIN, -1)
        } else {
            (1, i64::MAX)
        };
        Self {
            column,
            alter,
            schema,
            name,
            descending,
            min_value: min_value.unwrap_or(min_default),
            max_value: max_value.unwrap_or(max_default),
            last_value: None,
        }
    }

    /// The value after `last_value` in the direction of the sequence,
    /// not before the start of its range. A value past the end of its
    /// range gives `None`: the sequence is exhausted.
    fn next_value(&self, last_value: i64) -> Option<i64> {
        let value = if self.descending {
            last_value.checked_sub(1)?.min(self.max_value)
        } else {
            last_value.checked_add(1)?.max(self.min_value)
        };
        (self.min_value..=self.max_value)
            .contains(&value)
            .then_some(value)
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
                restarts.push(Restart::new(
                    split_sql_name(owned_by).1,
                    Alter::Sequence,
                    seq_schema.to_string(),
                    item.definition.name(),
                    [s.increment_by, s.min_value, s.max_value],
                ));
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
                    restarts.push(Restart::new(
                        column.name.clone(),
                        Alter::Identity,
                        schema.to_string(),
                        options.and_then(|o| o.name.clone()).unwrap_or_else(
                            || {
                                make_object_name(
                                    table,
                                    Some(&column.name),
                                    "seq",
                                )
                            },
                        ),
                        [
                            options.and_then(|o| o.increment_by),
                            options.and_then(|o| o.min_value),
                            options.and_then(|o| o.max_value),
                        ],
                    ));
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

    fn restart(options: [Option<i64>; 3]) -> Restart {
        Restart::new(
            "id".into(),
            Alter::Identity,
            "s".into(),
            "t_id_seq".into(),
            options,
        )
    }

    #[test]
    fn next_value_follows_the_direction_of_the_sequence() {
        let ascending = restart([None, None, None]);
        assert_eq!(ascending.next_value(3), Some(4));
        assert_eq!(ascending.next_value(-5), Some(1));
        assert_eq!(ascending.next_value(i64::MAX), None);
        let minimum = restart([Some(10), Some(100), None]);
        assert_eq!(minimum.next_value(3), Some(100));
        let descending = restart([Some(-1), None, None]);
        assert_eq!(descending.next_value(-3), Some(-4));
        assert_eq!(descending.next_value(5), Some(-1));
        assert_eq!(descending.next_value(i64::MIN), None);
        let maximum = restart([Some(-1), None, Some(-100)]);
        assert_eq!(maximum.next_value(-3), Some(-100));
    }

    #[test]
    fn next_value_is_none_when_the_sequence_is_exhausted() {
        let ascending = restart([None, None, Some(3)]);
        assert_eq!(ascending.next_value(2), Some(3));
        assert_eq!(ascending.next_value(3), None);
        let descending = restart([Some(-1), Some(-3), None]);
        assert_eq!(descending.next_value(-2), Some(-3));
        assert_eq!(descending.next_value(-3), None);
    }
}
