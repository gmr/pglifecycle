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
use crate::utils::quote_ident;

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
    let sequence = owned_sequence(project, schema, table);
    let sequence_column = match &sequence {
        Some((.., column)) => Some(
            columns
                .iter()
                .position(|c| c == column)
                .ok_or_else(|| error(format!("no column {column}")))?,
        ),
        None => None,
    };
    let mut data = String::new();
    let mut last_value: Option<i64> = None;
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
        if let Some(index) = sequence_column
            && &record[index] != "\\N"
        {
            let value: i64 =
                record[index].parse().map_err(|e| error(format!("{e}")))?;
            last_value = last_value.max(Some(value));
        }
    }
    // pg_dump ends the data with the end-of-data marker; a restore to
    // a script needs it
    data.push_str("\\.\n\n\n");
    log::debug!("Adding TABLE DATA {schema}.{table}");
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
                columns.join(", ")
            )),
            &[table_id],
        )
        .map_err(|e| error(e.to_string()))?;
    dump.set_entry_data(data_id, data.into_bytes())
        .map_err(|e| error(e.to_string()))?;
    let (Some((seq_schema, seq_name, _)), Some(last_value)) =
        (sequence, last_value)
    else {
        return Ok(());
    };
    let seq_id = dump
        .lookup_entry(&ObjectType::Sequence, &seq_schema, &seq_name)
        .map(|e| e.dump_id)
        .ok_or_else(|| {
            error(format!("no sequence {seq_schema}.{seq_name}"))
        })?;
    dump.add_entry(
        ObjectType::SequenceSet,
        Some(&seq_schema),
        Some(&seq_name),
        None,
        Some(&format!(
            "ALTER SEQUENCE {}.{} RESTART WITH {};\n",
            quote_ident(&seq_schema),
            quote_ident(&seq_name),
            last_value + 1
        )),
        None,
        None,
        &[seq_id],
    )
    .map_err(|e| error(e.to_string()))?;
    Ok(())
}

/// The schema, the name and the owning column of the sequence that a
/// column of the table owns (`owned_by: schema.table.column`)
fn owned_sequence(
    project: &Project,
    schema: &str,
    table: &str,
) -> Option<(String, String, String)> {
    project.inventory.iter().find_map(|item| {
        let Definition::Sequence(s) = &item.definition else {
            return None;
        };
        let owned_by = s.owned_by.as_deref()?;
        let (owner_schema, owner_table) =
            split_sql_name(column_table(owned_by));
        if owner_schema != schema || owner_table != table {
            return None;
        }
        Some((
            item.definition.schema()?.to_string(),
            item.definition.name(),
            split_sql_name(owned_by).1,
        ))
    })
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
}
