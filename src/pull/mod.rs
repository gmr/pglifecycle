//! The `pull` command: database/dump → project (replaces
//! generate_project.py)
//!
//! Unlike the Python `generate`, output is the structured YAML format
//! (the test-project/ shape) — entry DDL is parsed through the [`ddl`]
//! module into models and child entries (indexes, constraints,
//! triggers, comments, ACLs, OWNED BY) are merged into their owners.

mod create_as;
mod update;
mod writer;

pub(crate) use writer::without_password;

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write;
use std::io::IsTerminal;
use std::path::Path;
use std::time::Duration;

use serde_json::{Map, Value};

use crate::ddl::{self, Acl, AclTarget, QualifiedName, RoleDef, Statement};
use crate::models;
use crate::utils::{quote_ident, split_signature};
use crate::{cli, diagnostics, pgdump, progress};

/// Every TOC entry type that pull models. pull parses the DDL of each
/// one, except for extension entries, which it models from the entry
/// itself. Every other type goes to
/// `remaining`. The parse-coverage gate (`bin/parse-coverage`) makes
/// sure that the fixtures exercise each type in this list.
pub const MODELED_DESCS: &[libpgdump::ObjectType] = {
    use libpgdump::ObjectType as OT;
    &[
        OT::Extension,
        OT::ProceduralLanguage,
        OT::Schema,
        OT::Domain,
        OT::Type,
        OT::Table,
        OT::View,
        OT::MaterializedView,
        OT::Function,
        OT::Sequence,
        OT::SequenceOwnedBy,
        OT::Index,
        OT::IndexAttach,
        OT::Constraint,
        OT::FkConstraint,
        OT::CheckConstraint,
        OT::Default,
        OT::TableAttach,
        OT::Trigger,
        OT::Policy,
        OT::RowSecurity,
        OT::Aggregate,
        OT::Cast,
        OT::Collation,
        OT::Conversion,
        OT::EventTrigger,
        OT::Publication,
        OT::PublicationTable,
        OT::PublicationTablesInSchema,
        OT::Subscription,
        OT::Transform,
        OT::TextSearchConfiguration,
        OT::TextSearchDictionary,
        OT::TextSearchParser,
        OT::TextSearchTemplate,
        OT::DefaultAcl,
        OT::Statistics,
        OT::Rule,
        OT::Procedure,
        OT::Operator,
        OT::OperatorFamily,
        OT::OperatorClass,
        OT::AccessMethod,
        OT::ForeignTable,
        OT::ForeignDataWrapper,
        OT::ForeignServer,
        OT::Server,
        OT::UserMapping,
        OT::Comment,
        OT::SecurityLabel,
        OT::Acl,
        OT::DatabaseProperties,
        OT::Role,
        OT::User,
        OT::Group,
    ]
};

/// The root-level file holding dump entries that could not be modeled
pub(super) const REMAINING_FILE: &str = "remaining.yaml";

pub fn pull(args: &cli::Pull) -> Result<(), String> {
    if args.update {
        if !args.destination.join("project.yaml").exists() {
            return Err(format!(
                "--update requires an existing project; {} has no \
                 project.yaml",
                args.destination.display()
            ));
        }
    } else if args.destination.exists() && !args.force {
        return Err(format!("{} already exists", args.destination.display()));
    }
    if args.no_owner {
        return Err(String::from(
            "--no-owner is not supported by pull: owner metadata is \
             required to generate the project",
        ));
    }
    if args.connection.password && !std::io::stdin().is_terminal() {
        return Err(String::from(
            "--password requires an interactive terminal; set PGPASSWORD \
             or use a pgpass file instead",
        ));
    }
    let (verb, gerund) = if args.update {
        ("Updated", "Updating")
    } else {
        ("Created", "Creating")
    };
    println!(
        "pglifecycle v{} {gerund} {} → {}",
        env!("CARGO_PKG_VERSION"),
        source_label(args),
        args.destination.display(),
    );
    diagnostics::init(args.error_file.clone());
    let ddl = pgdump::DumpDdl {
        no_owner: args.no_owner,
        no_privileges: args.no_privileges,
        no_security_labels: args.no_security_labels,
        no_tablespaces: args.no_tablespaces,
        exclude_tables: args.exclude_table.clone(),
        exclude_schemas: args.exclude_schema.clone(),
        exclude_extensions: args.exclude_extension.clone(),
    };
    // roles/users come from pg_dumpall, which needs a live connection;
    // skip them when replaying a --dump file (and on --no-roles)
    let roles = if args.no_roles || args.dump.is_some() {
        if args.dump.is_some() && !args.no_roles {
            log::info!("Skipping role extraction: --dump has no live cluster");
        }
        None
    } else {
        Some(args.include_password_hashes)
    };
    let (assembly, _) = snapshot(
        args.dump.as_deref(),
        &args.connection,
        &ddl,
        roles,
        args.no_roles,
        args.style,
        args.resolve_create_as,
    )?;
    let task = progress::spinner("Rendering project");
    let files = writer::render(&assembly, args)?;
    task.finish();
    let counts = assembly.counts_by_type();
    let objects = assembly.object_count();
    if args.update {
        update::merge(&files, args)?;
    } else {
        writer::write_bootstrap(&files, args)?;
    }
    let plural = if objects == 1 { "object" } else { "objects" };
    println!(
        "\n{verb} {} with {objects} {plural}:\n\n{}",
        args.destination.display(),
        count_grid(&counts),
    );
    report_unmodeled(&assembly, args)
}

/// Report entries `pull` could not model. They are always written to
/// remaining.yaml, so the project directory is left in place either
/// way; what differs is whether the command succeeds. Failing is the
/// default because a project that silently omits schema does not
/// reproduce the database it came from, and nothing downstream —
/// `build`, `deploy`, or a code review of the YAML — can tell that
/// something went missing.
fn report_unmodeled(
    assembly: &Assembly,
    args: &cli::Pull,
) -> Result<(), String> {
    let count = assembly.remaining.len();
    if count == 0 {
        return Ok(());
    }
    let plural = if count == 1 { "entry" } else { "entries" };
    let descs = assembly.unmodeled_descs().join(", ");
    let path = args.destination.join(REMAINING_FILE).display().to_string();
    if args.allow_unsupported {
        log::warn!(
            "{count} dump {plural} could not be modeled ({descs}); they \
             were preserved in {path}, but the project will not reproduce \
             the source database"
        );
        return Ok(());
    }
    Err(format!(
        "{count} dump {plural} could not be modeled ({descs}), so the \
         generated project would not reproduce the source database.\n\
         The {plural} {verb} preserved in {path}; re-run with \
         --allow-unsupported to accept the project as it is.",
        verb = if count == 1 { "was" } else { "were" }
    ))
}

/// Render the per-type counts as a three-column, column-major grid with
/// right-aligned counts, e.g.
///
/// ```text
///      37  schemas          278  sequences          523  functions
///      13  extensions      1734  tables             191  users
/// ```
fn count_grid(counts: &[(&'static str, usize)]) -> String {
    const COLS: usize = 3;
    let rows = counts.len().div_ceil(COLS);
    // column c holds counts[c * rows .. c * rows + rows]; size each
    // column to its own widest count and label
    let column: Vec<&[(&str, usize)]> = (0..COLS)
        .map(|c| {
            let start = (c * rows).min(counts.len());
            let end = (start + rows).min(counts.len());
            &counts[start..end]
        })
        .collect();
    let count_w: Vec<usize> = column
        .iter()
        .map(|cells| {
            cells
                .iter()
                .map(|(_, n)| n.to_string().len())
                .max()
                .unwrap_or(0)
        })
        .collect();
    let label_w: Vec<usize> = column
        .iter()
        .map(|cells| cells.iter().map(|(l, _)| l.len()).max().unwrap_or(0))
        .collect();
    let mut out = String::new();
    for r in 0..rows {
        let mut line = String::new();
        for c in 0..COLS {
            if let Some((label, count)) = column[c].get(r) {
                let (cw, lw) = (count_w[c], label_w[c]);
                let _ = write!(line, "  {count:>cw$}  {label:<lw$}");
            }
        }
        out.push_str(line.trim_end());
        out.push('\n');
    }
    out.trim_end().to_string()
}

/// The connection the dump is read from, for the startup banner: the
/// dump file when replaying one, otherwise the label of the connection
/// (see [`pgdump::label`]), which has no password
fn source_label(args: &cli::Pull) -> String {
    match &args.dump {
        Some(dump) => dump.display().to_string(),
        None => pgdump::label(&args.connection),
    }
}

/// Snapshot a database (or an existing dump file) into an [`Assembly`],
/// returning the loaded dump alongside it for callers that need the
/// archive's entry order.
///
/// `roles` controls cluster role/user extraction via pg_dumpall:
/// `None` skips it; `Some(include_passwords)` extracts roles, including
/// password hashes only when `true`. With `no_roles`, the role entries
/// of the archive are ignored too. With `resolve_create_as`, the
/// server of `conn` describes each CREATE TABLE AS of a dump file (see
/// [`create_as`]).
pub fn snapshot(
    dump_path: Option<&Path>,
    conn: &cli::Connection,
    ddl: &pgdump::DumpDdl,
    roles: Option<bool>,
    no_roles: bool,
    style: libpgfmt::style::Style,
    resolve_create_as: bool,
) -> Result<(Assembly, libpgdump::Dump), String> {
    let mut temp_dump: Option<tempfile::NamedTempFile> = None;
    let source = match dump_path {
        Some(path) => Source::File(path),
        None => Source::Connection,
    };
    let dump_path = match dump_path {
        Some(path) => path.to_path_buf(),
        None => {
            let file = tempfile::Builder::new()
                .prefix("pglifecycle-")
                .suffix(".dump")
                .tempfile()
                .map_err(|e| format!("failed to create temp file: {e}"))?;
            let task = progress::spinner("Dumping database");
            pgdump::dump(conn, ddl, file.path())?;
            task.finish();
            let path = file.path().to_path_buf();
            temp_dump = Some(file);
            path
        }
    };
    log::info!("Loading dump from {}", dump_path.display());
    let task = progress::spinner("Loading dump");
    let mut dump = libpgdump::load(&dump_path)
        .map_err(|e| load_error(&dump_path, &e, &source))
        .and_then(|dump| check_session(&dump, &source).map(|()| dump))
        .map_err(|e| source.load_failure(&e))?;
    task.finish();
    drop(temp_dump);
    if let Source::File(_) = source {
        create_as::resolve(&mut dump, conn, resolve_create_as);
    }
    let mut assembly = Assembly {
        no_roles,
        ..Assembly::default()
    };
    assembly.ingest(&dump)?;
    if let Some(include_passwords) = roles {
        // role extraction is best-effort: a locked-down cluster (e.g.
        // RDS restricts pg_authid) should not abort the whole schema
        // export, so a failure is warned and skipped, not propagated
        if let Err(error) =
            extract_roles(conn, include_passwords, ddl, &mut assembly)
        {
            log::warn!(
                "Skipping roles and users: {error}. Use --no-roles to \
                 silence this, or connect with sufficient privileges."
            );
        }
    }
    assembly.format_sql(style);
    Ok((assembly, dump))
}

/// Where the archive of a snapshot comes from. It selects the text of
/// the error when pull cannot read the archive.
enum Source<'a> {
    /// A `--dump` file of the user
    File(&'a Path),
    /// A live connection. pull dumps the database into a temporary
    /// file, thus an error does not name the file.
    Connection,
}

impl Source<'_> {
    /// The error when pull cannot load the archive, with `error` as the
    /// cause
    fn load_failure(&self, error: &str) -> String {
        match self {
            Source::File(path) => {
                format!("failed to load dump {}: {error}", path.display())
            }
            Source::Connection => {
                format!("failed to load the dump of the database: {error}")
            }
        }
    }
}

/// The command that makes a dump file that pull can read
const DUMP_COMMAND: &str = "PGOPTIONS='-c standard_conforming_strings=on' \
                            pg_dump -E UTF8 -Fc --schema-only -d DBNAME \
                            -f FILE";

/// The encoding and the `standard_conforming_strings` setting of the
/// session that made the archive, as its ENCODING and STDSTRINGS
/// entries record them. pull reads the text as UTF-8, and each string
/// literal with `standard_conforming_strings` on, so an archive with
/// other settings is refused. pull and deploy dump with these settings
/// (see [`pgdump::dump`]). Thus only a dump file, or a connection with
/// an `options` value that replaces the PGOPTIONS of the dump, can have
/// other settings. libpq uses PGOPTIONS only when the connection string
/// (`--dbname`) and its service in pg_service.conf do not set
/// `options`.
///
/// A transcode of the archive is not possible: libpgdump reads each
/// string as UTF-8, thus the text of an archive in another encoding
/// is lost before pull can transcode it.
fn check_session(
    dump: &libpgdump::Dump,
    source: &Source,
) -> Result<(), String> {
    use libpgdump::ObjectType as OT;
    for entry in dump.entries() {
        let value = entry.defn.as_deref().and_then(set_value);
        match (&entry.desc, value) {
            (OT::Encoding, Some(encoding)) if !is_utf8(&encoding) => {
                return Err(encoding_error(&encoding, source));
            }
            (OT::StdStrings, Some(setting)) if setting != "on" => {
                return Err(stdstrings_error(&setting, source));
            }
            _ => {}
        }
    }
    Ok(())
}

/// The error for an archive that libpgdump cannot load. The usual
/// cause of text that is not UTF-8 is an archive in another encoding,
/// thus the error names the encoding that the archive records.
fn load_error(
    path: &Path,
    error: &libpgdump::Error,
    source: &Source,
) -> String {
    if let libpgdump::Error::InvalidUtf8(_) = error
        && let Some(encoding) = recorded_encoding(path)
        && !is_utf8(&encoding)
    {
        return encoding_error(&encoding, source);
    }
    error.to_string()
}

/// The error for an archive in another encoding. pull runs pg_dump with
/// `-E UTF8`, and that replaces the `client_encoding` of an `options`
/// value, thus the error of a live connection has no advice.
fn encoding_error(encoding: &str, source: &Source) -> String {
    let error = format!(
        "the dump is in the {encoding} encoding, and pglifecycle reads \
         only a dump in UTF8"
    );
    match source {
        Source::File(_) => {
            format!("{error}. Make the dump again with {DUMP_COMMAND}")
        }
        Source::Connection => error,
    }
}

/// The error for an archive that was made with
/// `standard_conforming_strings` `setting`
fn stdstrings_error(setting: &str, source: &Source) -> String {
    let error = format!(
        "the dump was made with standard_conforming_strings {setting}, \
         and pglifecycle reads only a dump made with it on"
    );
    match source {
        Source::File(_) => format!(
            "{error}. Make the dump again with {DUMP_COMMAND}. An options \
             value in the connection string or in the service replaces \
             PGOPTIONS; if the connection has one, add \
             -c standard_conforming_strings=on to the end of it"
        ),
        Source::Connection => format!(
            "{error}. pglifecycle sets it on in PGOPTIONS, but an options \
             value in the connection string (--dbname) or in the service \
             (pg_service.conf) replaces PGOPTIONS. To use this \
             connection, add -c standard_conforming_strings=on to the end \
             of that options value"
        ),
    }
}

/// Whether an encoding name is UTF8. PostgreSQL ignores case and the
/// characters that are not letters or digits, thus UTF-8 is UTF8.
/// Unicode is an alias of UTF8.
pub(crate) fn is_utf8(encoding: &str) -> bool {
    let name: String = encoding
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .map(|c| c.to_ascii_uppercase())
        .collect();
    name == "UTF8" || name == "UNICODE"
}

/// The encoding that the ENCODING entry of an archive records, found
/// in the bytes of the archive, for an archive that libpgdump cannot
/// load. pg_dump writes the ENCODING entry first, and it does not
/// compress the table of contents, thus the entry is near the start
/// of a custom or tar archive, and of the toc.dat file of a directory
/// archive.
fn recorded_encoding(path: &Path) -> Option<String> {
    use std::io::Read;
    const LIMIT: u64 = 64 * 1024;
    let path = if path.is_dir() {
        path.join("toc.dat")
    } else {
        path.to_path_buf()
    };
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .ok()?
        .take(LIMIT)
        .read_to_end(&mut bytes)
        .ok()?;
    encoding_in(&bytes)
}

/// The value of the first `SET client_encoding = '...'` in `bytes`
fn encoding_in(bytes: &[u8]) -> Option<String> {
    const NEEDLE: &[u8] = b"SET client_encoding = '";
    let start = bytes
        .windows(NEEDLE.len())
        .position(|window| window == NEEDLE)?
        + NEEDLE.len();
    let length = bytes[start..].iter().position(|&b| b == b'\'')?;
    let value = std::str::from_utf8(&bytes[start..start + length]).ok()?;
    (!value.is_empty()).then(|| value.to_string())
}

/// Dump cluster roles, and the tablespaces unless `ddl` sets
/// `no_tablespaces`, via pg_dumpall and merge them into `assembly`
fn extract_roles(
    conn: &cli::Connection,
    include_passwords: bool,
    ddl: &pgdump::DumpDdl,
    assembly: &mut Assembly,
) -> Result<(), String> {
    let file = tempfile::Builder::new()
        .prefix("pglifecycle-roles-")
        .suffix(".sql")
        .tempfile()
        .map_err(|e| format!("failed to create temp file: {e}"))?;
    pgdump::dump_roles(conn, file.path(), include_passwords, ddl)?;
    let text = std::fs::read_to_string(file.path()).map_err(|e| {
        format!("failed to read roles dump {}: {e}", file.path().display())
    })?;
    assembly.ingest_roles(&text)
}

/// The names of the roles of the cluster, from the globals dump of
/// pg_dumpall. The reserved `pg_` roles are not in the dump
pub fn cluster_roles(
    conn: &cli::Connection,
) -> Result<std::collections::BTreeSet<String>, String> {
    let ddl = pgdump::DumpDdl {
        no_privileges: true,
        no_tablespaces: true,
        ..Default::default()
    };
    let mut assembly = Assembly::default();
    extract_roles(conn, false, &ddl, &mut assembly)?;
    Ok(assembly
        .roles
        .into_iter()
        .filter(|(_, state)| state.created)
        .map(|(name, _)| name)
        .collect())
}

/// A dump entry that was not assembled into the project models
#[derive(Debug, PartialEq)]
pub struct Remaining {
    pub desc: String,
    pub namespace: Option<String>,
    pub tag: Option<String>,
    pub defn: Option<String>,
}

/// How a cluster role is written to the project
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoleKind {
    /// A role with the LOGIN attribute → `users/`
    User,
    /// A NOLOGIN role (or an ACL-only grantee like PUBLIC) → `roles/`
    Role,
}

/// Classify a cluster role for the project, shared by the writer and
/// the pull summary. Reserved `pg_*` roles are cluster-managed (and
/// uncreatable), so they are excluded (`None`); a role with the LOGIN
/// attribute is a [`RoleKind::User`], everything else a
/// [`RoleKind::Role`] (pg_dumpall does not distinguish groups).
pub fn classify_role(name: &str, state: &RoleState) -> Option<RoleKind> {
    if name.starts_with("pg_") {
        return None;
    }
    if state.options.login == Some(true) {
        Some(RoleKind::User)
    } else {
        Some(RoleKind::Role)
    }
}

/// Per-role state accumulated from ACL entries and the pg_dumpall
/// roles dump; classified into a user or role file at write time
#[derive(Debug, Default)]
pub struct RoleState {
    /// Whether a CREATE ROLE statement was seen; grantee-only roles
    /// (e.g. PUBLIC) are written with `create: false`
    pub created: bool,
    pub comment: Option<String>,
    pub security_labels: Option<models::SecurityLabels>,
    pub options: models::RoleOptions,
    pub password: Option<String>,
    pub valid_until: Option<String>,
    /// The statements that set VALID UNTIL. They go to remaining.yaml
    /// if the role is NOLOGIN after all its statements are merged.
    valid_until_statements: Vec<String>,
    pub settings: Map<String, Value>,
    pub grants: AclMaps,
    pub revocations: AclMaps,
}

/// Accumulates ACLs as `section → object → [privileges]` plus role
/// memberships, converted to [`models::Acls`] at write time
#[derive(Debug, Default)]
pub struct AclMaps {
    pub roles: Vec<models::Membership>,
    pub sections: BTreeMap<&'static str, Map<String, Value>>,
}

impl AclMaps {
    fn add(&mut self, section: &'static str, object: &str, privilege: &str) {
        let map = self.sections.entry(section).or_default();
        let list = map
            .entry(object.to_string())
            .or_insert_with(|| Value::Array(Vec::new()));
        if let Value::Array(items) = list
            && !items.iter().any(|v| v == privilege)
        {
            items.push(Value::String(privilege.to_string()));
        }
    }

    fn is_empty(&self) -> bool {
        self.roles.is_empty() && self.sections.is_empty()
    }

    pub fn to_acls(&self) -> Option<models::Acls> {
        if self.is_empty() {
            return None;
        }
        let mut acls = models::Acls::default();
        if !self.roles.is_empty() {
            acls.roles = Some(self.roles.clone());
        }
        for (section, map) in &self.sections {
            *acls_section(&mut acls, section) = Some(map.clone());
        }
        Some(acls)
    }
}

fn acls_section<'a>(
    acls: &'a mut models::Acls,
    section: &str,
) -> &'a mut Option<Map<String, Value>> {
    match section {
        "columns" => &mut acls.columns,
        "databases" => &mut acls.databases,
        "domains" => &mut acls.domains,
        "foreign_data_wrappers" => &mut acls.foreign_data_wrappers,
        "foreign_servers" => &mut acls.foreign_servers,
        "functions" => &mut acls.functions,
        "languages" => &mut acls.languages,
        "large_objects" => &mut acls.large_objects,
        "schemata" => &mut acls.schemata,
        "sequences" => &mut acls.sequences,
        "tables" => &mut acls.tables,
        "tablespaces" => &mut acls.tablespaces,
        "types" => &mut acls.types,
        other => unreachable!("unknown ACL section {other}"),
    }
}

/// The [`models::Acls`] section for an ACL target kind
fn section_key(target: AclTarget) -> &'static str {
    match target {
        AclTarget::Database => "databases",
        AclTarget::Domain => "domains",
        AclTarget::ForeignDataWrapper => "foreign_data_wrappers",
        AclTarget::ForeignServer => "foreign_servers",
        AclTarget::Function => "functions",
        AclTarget::Language => "languages",
        AclTarget::LargeObject => "large_objects",
        AclTarget::Schema => "schemata",
        AclTarget::Sequence => "sequences",
        AclTarget::Table => "tables",
        AclTarget::Tablespace => "tablespaces",
        AclTarget::Type => "types",
    }
}

/// The project models assembled from a dump
#[derive(Debug, Default)]
pub struct Assembly {
    pub dbname: String,
    pub extensions: Vec<models::Extension>,
    pub languages: Vec<models::Language>,
    pub schemas: Vec<models::Schema>,
    pub domains: Vec<models::Domain>,
    pub types: Vec<models::Type>,
    pub sequences: Vec<models::Sequence>,
    pub tables: Vec<models::Table>,
    pub views: Vec<models::View>,
    pub materialized_views: Vec<models::MaterializedView>,
    pub functions: Vec<models::Function>,
    pub foreign_data_wrappers: Vec<models::ForeignDataWrapper>,
    pub servers: Vec<models::Server>,
    pub user_mappings: Vec<models::UserMapping>,
    pub aggregates: Vec<models::Aggregate>,
    pub casts: Vec<models::Cast>,
    pub transforms: Vec<models::Transform>,
    pub collations: Vec<models::Collation>,
    pub conversions: Vec<models::Conversion>,
    pub event_triggers: Vec<models::EventTrigger>,
    pub publications: Vec<models::Publication>,
    pub subscriptions: Vec<models::Subscription>,
    /// One per schema, as the project stores them
    pub text_search: Vec<models::TextSearch>,
    pub default_privileges: Vec<models::DefaultPrivileges>,
    pub statistics: Vec<models::Statistics>,
    pub procedures: Vec<models::Procedure>,
    pub operators: Vec<models::Operator>,
    pub operator_families: Vec<models::OperatorFamily>,
    pub operator_classes: Vec<models::OperatorClass>,
    pub access_methods: Vec<models::AccessMethod>,
    /// From the globals dump of pg_dumpall, as the roles
    pub tablespaces: Vec<models::Tablespace>,
    pub roles: BTreeMap<String, RoleState>,
    /// `--no-roles`: ingest ignores the role entries of the archive
    /// and the role memberships of its ACL entries
    pub no_roles: bool,
    /// The comment of the database (`COMMENT ON DATABASE`)
    pub comment: Option<String>,
    /// The security labels of the database (`SECURITY LABEL ON
    /// DATABASE`)
    pub security_labels: Option<models::SecurityLabels>,
    /// The connection limit of the database (`ALTER DATABASE ...
    /// CONNECTION LIMIT`), when pg_dump writes it
    pub connection_limit: Option<i64>,
    /// Whether the database is a template (`ALTER DATABASE ...
    /// IS_TEMPLATE`), when pg_dump writes it
    pub is_template: Option<bool>,
    /// The settings of the database (`ALTER DATABASE ... SET`)
    pub settings: Map<String, Value>,
    /// The settings of each role in the database (`ALTER ROLE ... IN
    /// DATABASE ... SET`), by role name
    pub role_settings: BTreeMap<String, Map<String, Value>>,
    pub remaining: Vec<Remaining>,
    /// The objects that each function and procedure depends on in the
    /// archive, parallel to `functions` and `procedures`
    function_dependencies: Vec<Vec<RoutineParent>>,
    procedure_dependencies: Vec<Vec<RoutineParent>>,
    /// [`routine_parents`] of the archive, by dump id, taken by `apply`
    /// as it adds each function and procedure
    routine_parents: HashMap<i32, Vec<RoutineParent>>,
    /// Indexes whose target relation had not yet been ingested when the
    /// index entry was seen (pg_dump sorts INDEX before MATERIALIZED
    /// VIEW), replayed after the entry loop completes
    deferred_indexes: Vec<(QualifiedName, models::Index)>,
    /// ALTER TABLE ... ALTER COLUMN ... SET DEFAULT statements whose
    /// table had not yet been ingested, replayed after the entry loop
    /// completes
    deferred_defaults: Vec<(QualifiedName, String, Value)>,
    /// ALTER TABLE ... ATTACH PARTITION children, replayed after the
    /// entry loop so both parent and child tables are fully ingested;
    /// each child is folded into its parent's `partitions` and its
    /// standalone table is removed
    attached_partitions: Vec<(QualifiedName, models::TablePartition)>,
    /// The columns that each `PARTITION OF` child, by (schema, name),
    /// got from its parent (see [`partition_columns`]), before the
    /// child's own column options were applied
    inherited_columns: HashMap<(String, String), Vec<models::Column>>,
    /// (schema, name) -> index into `tables`, kept in sync as tables
    /// are ingested so index/constraint/trigger/comment merges are
    /// O(1) instead of a linear scan per lookup
    table_index: HashMap<(String, String), usize>,
    /// (schema, name) -> index into `materialized_views`, mirroring
    /// `table_index`
    matview_index: HashMap<(String, String), usize>,
    /// (schema, index name) -> where the index currently lives, kept
    /// in sync as indexes are attached so `COMMENT ON INDEX` does not
    /// need to scan every index in every table
    index_location: HashMap<(String, String), IndexLocation>,
}

/// An object that a function or procedure depends on in the archive,
/// named as a `dependencies` entry names it: `key` is the plural key,
/// and `tag` is the name, with the argument types for a routine, as
/// pg_dump tags the entry
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RoutineParent {
    key: &'static str,
    schema: String,
    tag: String,
}

/// The objects that each function and procedure entry depends on, by
/// dump id.
///
/// PostgreSQL examines a SQL-standard body (`BEGIN ATOMIC` or
/// `RETURN`) when it makes the routine, so the routine has to come
/// after the functions, aggregates and relations that the body uses.
/// pg_depend records these for such a body, and pg_dump writes them
/// into the archive entry. It records none for a string body (`AS $$
/// ... $$`). A relation that is the argument or return type, as in
/// `RETURNS SETOF t`, is recorded for both. The schema and the other
/// types are not kept: type order already makes them before every
/// routine.
///
/// pg_dump tags an operator with its name only, and overloads share a
/// name, so an operator is named with its argument types as its
/// definition gives them: `=~=(integer, integer)`, with `NONE` for no
/// argument. Type order puts a function before an operator, so the
/// edge is necessary.
fn routine_parents(
    entries: &[libpgdump::Entry],
    parser: &mut ddl::Parser,
) -> HashMap<i32, Vec<RoutineParent>> {
    use libpgdump::ObjectType as OT;
    let by_id: HashMap<i32, &libpgdump::Entry> =
        entries.iter().map(|e| (e.dump_id, e)).collect();
    entries
        .iter()
        .filter(|e| matches!(e.desc, OT::Function | OT::Procedure))
        .map(|entry| {
            let parents = entry
                .dependencies
                .iter()
                .filter_map(|id| by_id.get(id))
                .filter_map(|parent| {
                    if parent.desc == OT::Operator {
                        return operator_parent(parent, parser);
                    }
                    let key = match parent.desc {
                        OT::Aggregate => "aggregates",
                        OT::Function => "functions",
                        OT::MaterializedView => "materialized_views",
                        OT::Sequence => "sequences",
                        OT::Table | OT::ForeignTable => "tables",
                        OT::View => "views",
                        _ => return None,
                    };
                    Some(RoutineParent {
                        key,
                        schema: parent.namespace.clone().unwrap_or_default(),
                        tag: parent.tag.clone().unwrap_or_default(),
                    })
                })
                .collect();
            (entry.dump_id, parents)
        })
        .collect()
}

/// An operator entry as a [`RoutineParent`], named with its argument
/// types (see [`routine_parents`]). An entry that does not parse gives
/// none.
fn operator_parent(
    entry: &libpgdump::Entry,
    parser: &mut ddl::Parser,
) -> Option<RoutineParent> {
    let statements = parser.parse(entry.defn.as_deref()?).ok()?;
    statements
        .into_iter()
        .find_map(|statement| match statement {
            Statement::CreateOperator(operator) => Some(RoutineParent {
                key: "operators",
                schema: operator.schema.clone(),
                tag: format!(
                    "{}({}, {})",
                    operator.name,
                    operator.left_arg.as_deref().unwrap_or("NONE"),
                    operator.right_arg.as_deref().unwrap_or("NONE"),
                ),
            }),
            _ => None,
        })
}

/// Where an ingested index currently lives, for `index_location`
/// lookups
#[derive(Debug, Clone, Copy)]
enum IndexLocation {
    Table(usize),
    MaterializedView(usize),
    Deferred(usize),
}

impl Assembly {
    /// The modeled objects written to the project, by type, in a
    /// readable order and excluding empty categories (the things a user
    /// thinks of as schema objects; excludes unparsed `remaining`
    /// entries and database-level metadata)
    pub fn counts_by_type(&self) -> Vec<(&'static str, usize)> {
        let mut users = 0;
        let mut roles = 0;
        for (name, state) in &self.roles {
            match classify_role(name, state) {
                Some(RoleKind::User) => users += 1,
                Some(RoleKind::Role) => roles += 1,
                None => {}
            }
        }
        [
            ("schemas", self.schemas.len()),
            ("extensions", self.extensions.len()),
            ("languages", self.languages.len()),
            ("domains", self.domains.len()),
            ("types", self.types.len()),
            ("sequences", self.sequences.len()),
            ("tables", self.tables.len()),
            ("views", self.views.len()),
            ("materialized views", self.materialized_views.len()),
            ("functions", self.functions.len()),
            ("aggregates", self.aggregates.len()),
            ("casts", self.casts.len()),
            ("transforms", self.transforms.len()),
            ("collations", self.collations.len()),
            ("conversions", self.conversions.len()),
            (
                "text search objects",
                self.text_search
                    .iter()
                    .map(|t| {
                        t.configurations.as_ref().map_or(0, Vec::len)
                            + t.dictionaries.as_ref().map_or(0, Vec::len)
                            + t.parsers.as_ref().map_or(0, Vec::len)
                            + t.templates.as_ref().map_or(0, Vec::len)
                    })
                    .sum(),
            ),
            ("publications", self.publications.len()),
            ("subscriptions", self.subscriptions.len()),
            ("event triggers", self.event_triggers.len()),
            ("default privileges", self.default_privileges.len()),
            ("statistics", self.statistics.len()),
            ("procedures", self.procedures.len()),
            ("operators", self.operators.len()),
            ("operator families", self.operator_families.len()),
            ("operator classes", self.operator_classes.len()),
            ("access methods", self.access_methods.len()),
            ("foreign data wrappers", self.foreign_data_wrappers.len()),
            ("servers", self.servers.len()),
            ("user mappings", self.user_mappings.len()),
            ("tablespaces", self.tablespaces.len()),
            ("users", users),
            ("roles", roles),
        ]
        .into_iter()
        .filter(|(_, count)| *count > 0)
        .collect()
    }

    /// Total modeled object count across all types
    pub fn object_count(&self) -> usize {
        self.counts_by_type().iter().map(|(_, count)| count).sum()
    }

    /// Parse every supported archive entry into the project models
    pub fn ingest(&mut self, dump: &libpgdump::Dump) -> Result<(), String> {
        use libpgdump::ObjectType as OT;
        let mut parser = ddl::Parser::new()?;
        self.dbname = dump.dbname().to_string();
        let entries = dump.entries();
        self.routine_parents = routine_parents(entries, &mut parser);
        let task = progress::spinner("Ingesting entries");
        for entry in entries {
            task.set_message(format!(
                "Ingesting {} {}",
                entry.desc.as_str(),
                entry.tag.as_deref().unwrap_or_default()
            ));
            match &entry.desc {
                // pg_dump writes a shell type only for a base type
                // that it also dumps, and build writes the shell again
                // for each base type. check_session refuses a dump that
                // is not in UTF8 with standard_conforming_strings on,
                // and build always writes these settings.
                OT::Database
                | OT::Encoding
                | OT::SearchPath
                | OT::SequenceSet
                | OT::ShellType
                | OT::StdStrings
                | OT::TableData => {}
                OT::Extension => self.extensions.push(extension(entry)),
                OT::Role | OT::User | OT::Group if self.no_roles => {}
                desc if MODELED_DESCS.contains(desc) => {
                    let Some(defn) = &entry.defn else { continue };
                    let label = format!(
                        "{} {}",
                        entry.desc.as_str(),
                        entry.tag.as_deref().unwrap_or_default()
                    );
                    diagnostics::enter(&label, defn);
                    let parsed = parser.parse(defn);
                    diagnostics::leave();
                    match parsed {
                        Ok(statements) => {
                            // an ALTER ... OWNER TO in the entry (as 1.x
                            // wrote them) names the owner of the object
                            // that the entry creates; it wins over the
                            // TOC owner
                            let owned;
                            let entry = match statement_owner(&statements) {
                                Some(owner)
                                    if entry.owner.as_deref()
                                        != Some(owner) =>
                                {
                                    owned = libpgdump::Entry {
                                        owner: Some(owner.to_string()),
                                        ..entry.clone()
                                    };
                                    &owned
                                }
                                _ => entry,
                            };
                            for statement in cancel_revokes(statements) {
                                self.apply(statement, entry);
                            }
                        }
                        Err(error) => {
                            log::warn!("Failed to parse {label}: {error}");
                            diagnostics::record_failure(
                                "FAILED TO PARSE",
                                &label,
                                &error,
                                defn,
                            );
                            self.push_remaining(entry);
                        }
                    }
                }
                _ => {
                    log::warn!("Cannot model {}", entry_label(entry));
                    self.push_remaining(entry);
                }
            }
        }
        self.apply_deferred_indexes();
        self.apply_deferred_defaults();
        self.apply_attached_partitions();
        self.apply_referenced_keys();
        self.apply_default_row_security();
        self.apply_empty_argument_lists();
        self.keep_nologin_valid_until();
        task.finish();
        Ok(())
    }

    /// Attach indexes whose target relation was not yet ingested when
    /// the index entry was seen; warn for any that remain unresolved
    fn apply_deferred_indexes(&mut self) {
        for (table, index) in std::mem::take(&mut self.deferred_indexes) {
            if let Some(table) = self.find_table(&table) {
                table.indexes.get_or_insert_default().push(index);
            } else if let Some(view) = self.find_materialized_view(&table) {
                view.indexes.get_or_insert_default().push(index);
            } else {
                log::warn!("Index on unknown relation {table}");
            }
        }
    }

    /// Attach column defaults (`ALTER TABLE ... ALTER COLUMN ... SET
    /// DEFAULT`) whose table was not yet ingested when the statement
    /// was seen; warn for any that remain unresolved
    fn apply_deferred_defaults(&mut self) {
        for (table, column, default) in
            std::mem::take(&mut self.deferred_defaults)
        {
            match self.find_table(&table) {
                Some(t) => set_column_default(t, &column, default),
                None => {
                    log::warn!("Column default on unknown table {table}");
                }
            }
        }
    }

    /// Fold `ATTACH PARTITION` and `PARTITION OF` children into their
    /// parent tables: move each child's bounds (and any table comment
    /// picked up during the entry loop) into the parent's `partitions`,
    /// then drop the child's standalone table so partitions are modeled
    /// only under the parent. A child with properties of its own stays
    /// a table; a `PARTITION OF` child gets its columns from the parent
    fn apply_attached_partitions(&mut self) {
        let attaches = std::mem::take(&mut self.attached_partitions);
        if attaches.is_empty() {
            return;
        }
        // again until no child changes: a child can come before the
        // parent that it gets its columns from
        loop {
            let done = self.inherited_columns.len();
            for (parent, partition) in &attaches {
                self.inherit_partition_columns(parent, partition);
            }
            if self.inherited_columns.len() == done {
                break;
            }
        }
        let mut removed = std::collections::HashSet::new();
        let mut retained = Vec::new();
        let mut folds = Vec::with_capacity(attaches.len());
        for (parent, mut partition) in attaches {
            let key = (partition.schema.clone(), partition.name.clone());
            match self.table_index.get(&key).and_then(|&i| self.tables.get(i))
            {
                // a partition with properties of its own stays a table,
                // attached to its parent; one without folds into the
                // parent's partitions, modeled by its bounds
                Some(child) if self.has_own_properties(child, &key) => {
                    partition.attached = Some(true);
                    if self.inherited_columns.contains_key(&key) {
                        retained.push((key, parent.clone()));
                    }
                }
                Some(child) => {
                    if partition.comment.is_none() {
                        partition.comment = child.comment.clone();
                    }
                    if partition.security_labels.is_none() {
                        partition
                            .security_labels
                            .clone_from(&child.security_labels);
                    }
                    removed.insert(key);
                }
                None => log::warn!(
                    "ATTACH PARTITION of unknown child {}.{}",
                    partition.schema,
                    partition.name
                ),
            }
            folds.push((parent, partition));
        }
        self.tables.retain(|t| {
            !removed.contains(&(t.schema.clone(), t.name.clone()))
        });
        self.rebuild_table_index();
        self.inherit_partition_checks(&retained);
        for (parent, partition) in folds {
            match self.find_table(&parent) {
                Some(table) => {
                    table.partitions.get_or_insert_default().push(partition);
                }
                None => {
                    log::warn!("ATTACH PARTITION to unknown table {parent}")
                }
            }
        }
    }

    /// Give a `PARTITION OF` child of `parent` the columns that
    /// PostgreSQL makes in it from the parent. The child declares only
    /// the columns it changes (`col WITH OPTIONS ...`), with no type;
    /// those options apply to the inherited column. Nothing happens to
    /// a child that has typed columns of its own (pg_dump's CREATE
    /// TABLE and ATTACH form), or when the parent does not have all
    /// its columns yet (not ingested, or a `PARTITION OF` child that
    /// did not get its columns).
    fn inherit_partition_columns(
        &mut self,
        parent: &QualifiedName,
        partition: &models::TablePartition,
    ) {
        let key = (partition.schema.clone(), partition.name.clone());
        if self.inherited_columns.contains_key(&key) {
            return;
        }
        let Some(inherited) = self
            .find_table(parent)
            .and_then(|p| p.columns.as_deref())
            .filter(|c| {
                !c.is_empty() && c.iter().all(|c| !c.data_type.is_empty())
            })
            .map(partition_columns)
        else {
            return;
        };
        let Some(child) = self
            .table_index
            .get(&key)
            .and_then(|&i| self.tables.get_mut(i))
        else {
            return;
        };
        let columns = child.columns.take().unwrap_or_default();
        if columns.iter().any(|c| !c.data_type.is_empty()) {
            child.columns = Some(columns);
            return;
        }
        child.columns = Some(
            inherited
                .iter()
                .map(|c| match columns.iter().find(|o| o.name == c.name) {
                    Some(options) => with_column_options(c, options),
                    None => c.clone(),
                })
                .collect(),
        );
        self.inherited_columns.insert(key, inherited);
    }

    /// Give each `PARTITION OF` child that stays a table the CHECK
    /// constraints of its parent that it does not declare, with their
    /// names. PostgreSQL makes them in the partition. Build makes the
    /// child as a table, then attaches it, and ATTACH PARTITION
    /// refuses a table that does not have the CHECKs of its parent. A
    /// child of a child gets the CHECKs of all its ancestors, thus do
    /// it again until no child changes.
    fn inherit_partition_checks(
        &mut self,
        children: &[((String, String), QualifiedName)],
    ) {
        loop {
            let mut changed = false;
            for (key, parent) in children {
                let Some(checks) = self
                    .find_table(parent)
                    .and_then(|p| p.with_table_checks().check_constraints)
                else {
                    continue;
                };
                let Some(child) = self
                    .table_index
                    .get(key)
                    .and_then(|&i| self.tables.get_mut(i))
                else {
                    continue;
                };
                for check in checks {
                    let mut own = child.check_constraints.iter().flatten();
                    if !own.any(|c| c.name == check.name) {
                        child
                            .check_constraints
                            .get_or_insert_default()
                            .push(check);
                        changed = true;
                    }
                }
            }
            if !changed {
                break;
            }
        }
    }

    /// Whether `child`, a partition, has properties of its own (see
    /// [`models::Table::has_own_partition_properties`]). A column that
    /// a `PARTITION OF` child got from its parent without change is
    /// not one of them; a column that the child changed is one.
    fn has_own_properties(
        &self,
        child: &models::Table,
        key: &(String, String),
    ) -> bool {
        let Some(inherited) = self.inherited_columns.get(key) else {
            return child.has_own_partition_properties();
        };
        if child
            .columns
            .iter()
            .flatten()
            .any(|c| !inherited.contains(c))
        {
            return true;
        }
        let own = models::Table {
            columns: None,
            ..child.clone()
        };
        own.has_own_partition_properties()
    }

    /// Give each foreign key that leaves out the referenced columns the
    /// primary key of the referenced table, as PostgreSQL does. Only
    /// hand-written SQL leaves them out, such as `q int REFERENCES t`
    /// in a 1.x archive; pg_dump always writes them, and the project
    /// needs them. An unqualified table is in the schema of the
    /// referencing table.
    fn apply_referenced_keys(&mut self) {
        let keys: HashMap<String, Vec<String>> = self
            .tables
            .iter()
            .filter_map(|t| {
                let key = t.primary_key.as_ref()?.columns().to_vec();
                Some((format!("{}.{}", t.schema, t.name), key))
            })
            .collect();
        for table in &mut self.tables {
            let fks = table.foreign_keys.iter_mut().flatten();
            for fk in fks.filter(|fk| fk.references.columns.is_empty()) {
                let name = &fk.references.name;
                let name = if name.contains('.') {
                    name.clone()
                } else {
                    format!("{}.{name}", table.schema)
                };
                if let Some(key) = keys.get(&name) {
                    fk.references.columns = key.clone();
                }
            }
        }
    }

    /// Record row security as disabled on each table that has none, so
    /// every pulled table states it. An absent state tells deploy the
    /// project does not manage it, which is right for a project written
    /// before row security was modeled, not for a fresh pull. A foreign
    /// table keeps its state only when the dump gave one.
    fn apply_default_row_security(&mut self) {
        for table in &mut self.tables {
            if table.server.is_none() {
                table.row_level_security.get_or_insert_default();
            }
        }
    }

    /// Write `()` at the end of the name of each routine with no
    /// arguments whose name has `(`, such as `z(x)`. A routine with no
    /// parameters can give its argument types in its name, so the
    /// load reads the list at the end of `z(x)` as the argument `x`.
    /// The load reads the `()` of `z(x)()` as no arguments, and the
    /// name stays `z(x)`. The comments are already attached.
    fn apply_empty_argument_lists(&mut self) {
        let names = self
            .functions
            .iter_mut()
            .filter(|f| f.parameters.is_none())
            .map(|f| &mut f.name)
            .chain(
                self.procedures
                    .iter_mut()
                    .filter(|p| p.parameters.is_none())
                    .map(|p| &mut p.name),
            );
        for name in names.filter(|name| name.contains('(')) {
            name.push_str("()");
        }
    }

    /// Rebuild `table_index` from the current `tables` order after a
    /// removal has shifted positions
    fn rebuild_table_index(&mut self) {
        self.table_index = self
            .tables
            .iter()
            .enumerate()
            .map(|(i, t)| ((t.schema.clone(), t.name.clone()), i))
            .collect();
    }

    /// Parse a `pg_dumpall --globals-only` SQL dump one statement at a
    /// time, skipping comments, SET statements, and psql meta-commands
    /// (PG17 wraps the output in `\restrict` / `\unrestrict`). A
    /// statement can have more than one line: pg_dumpall writes a
    /// comment or a setting with a newline so.
    pub fn ingest_roles(&mut self, text: &str) -> Result<(), String> {
        let mut parser = ddl::Parser::new()?;
        for statement in ddl::split_statements(text) {
            if statement.starts_with("SET ") {
                continue;
            }
            match parser.parse(statement) {
                Ok(statements) => {
                    for parsed in statements {
                        self.apply_role_statement(parsed, statement);
                    }
                }
                Err(error) => {
                    log::warn!(
                        "Failed to parse the statement {statement:?} of \
                         the globals dump: {error}"
                    );
                }
            }
        }
        self.keep_nologin_valid_until();
        Ok(())
    }

    fn apply(&mut self, statement: Statement, entry: &libpgdump::Entry) {
        let owner = entry
            .owner
            .clone()
            .filter(|o| !o.is_empty())
            .unwrap_or_else(|| String::from("postgres"));
        match statement {
            Statement::CreateSchema(mut schema) => {
                schema.owner = owner;
                self.schemas.push(schema);
            }
            Statement::CreateDomain(mut domain) => {
                domain.owner = owner;
                self.domains.push(domain);
            }
            Statement::AddDomainCheck { domain, check } => {
                let found = self.domains.iter_mut().find(|d| {
                    Some(&d.schema) == domain.schema.as_ref()
                        && d.name == domain.name
                });
                match found {
                    Some(found) => {
                        found
                            .check_constraints
                            .get_or_insert_default()
                            .push(check);
                    }
                    None => {
                        log::warn!("CHECK of unknown domain {domain}");
                        self.push_remaining(entry);
                    }
                }
            }
            Statement::CreateType(mut value) => {
                value.owner = owner;
                self.types.push(*value);
            }
            Statement::CreateTable(mut table) => {
                table.owner = owner;
                // a USING clause in the DDL overrides the default
                // access method that pg_restore sets from the entry
                table.access_method = match table.access_method.take() {
                    Some(method) => Some(method).filter(|m| m != "heap"),
                    None => table_access_method(entry),
                };
                self.table_index.insert(
                    (table.schema.clone(), table.name.clone()),
                    self.tables.len(),
                );
                self.tables.push(*table);
            }
            Statement::AttachPartition { parent, partition } => {
                // now, so that a COMMENT ON COLUMN that follows finds
                // the column; the fold after the entry loop does it
                // again for a parent that comes later
                self.inherit_partition_columns(&parent, &partition);
                self.attached_partitions.push((parent, partition));
            }
            Statement::CreateSequence(mut sequence) => {
                sequence.owner = owner;
                self.sequences.push(sequence);
            }
            Statement::AlterSequence(sequence) => {
                self.merge_sequence(sequence);
            }
            Statement::CreateView(mut view) => {
                view.owner = owner;
                self.views.push(view);
            }
            Statement::CreateMaterializedView(mut view) => {
                view.owner = owner;
                view.table_access_method = table_access_method(entry);
                self.matview_index.insert(
                    (view.schema.clone(), view.name.clone()),
                    self.materialized_views.len(),
                );
                self.materialized_views.push(view);
            }
            Statement::CreateProcedure(mut procedure) => {
                procedure.owner = owner;
                self.procedures.push(*procedure);
                self.procedure_dependencies.push(
                    self.routine_parents
                        .remove(&entry.dump_id)
                        .unwrap_or_default(),
                );
            }
            Statement::CreateOperator(mut operator) => {
                operator.owner = owner;
                self.operators.push(*operator);
            }
            Statement::AttachIndex { parent, child } => {
                self.attach_index(&parent, &child, entry);
            }
            Statement::CreateAccessMethod(method) => {
                self.access_methods.push(method);
            }
            Statement::CreateOperatorFamily(mut family) => {
                family.owner = owner;
                self.operator_families.push(family);
            }
            Statement::AlterOperatorFamily {
                family,
                method,
                operators,
                functions,
            } => {
                let schema = family.schema.clone().unwrap_or_default();
                match self.operator_families.iter_mut().find(|f| {
                    f.schema == schema
                        && f.name == family.name
                        && f.method == method
                }) {
                    Some(family) => {
                        if !operators.is_empty() {
                            family
                                .operators
                                .get_or_insert_default()
                                .extend(operators);
                        }
                        if !functions.is_empty() {
                            family
                                .functions
                                .get_or_insert_default()
                                .extend(functions);
                        }
                    }
                    None => {
                        log::warn!(
                            "Members of unknown operator family {family}"
                        );
                        self.push_remaining(entry);
                    }
                }
            }
            Statement::CreateOperatorClass(mut class) => {
                class.owner = owner;
                self.operator_classes.push(*class);
            }
            Statement::CreateFunction(mut function) => {
                function.owner = owner;
                self.functions.push(*function);
                self.function_dependencies.push(
                    self.routine_parents
                        .remove(&entry.dump_id)
                        .unwrap_or_default(),
                );
            }
            Statement::CreateForeignDataWrapper(mut fdw) => {
                fdw.owner = owner;
                self.foreign_data_wrappers.push(fdw);
            }
            Statement::CreateServer(server) => self.servers.push(server),
            Statement::CreateUserMapping(mapping) => {
                // group mappings by user so one UserMapping carries all
                // its servers (matching the project model)
                match self
                    .user_mappings
                    .iter_mut()
                    .find(|m| m.name == mapping.name)
                {
                    Some(existing) => existing.servers.extend(mapping.servers),
                    None => self.user_mappings.push(mapping),
                }
            }
            Statement::CreateIndex { table, mut index } => {
                // pg_dump does not write TABLESPACE in CREATE INDEX: it
                // sets default_tablespace and names the tablespace in
                // the TOC entry
                if index.tablespace.is_none() {
                    index.tablespace =
                        entry.tablespace.clone().filter(|t| !t.is_empty());
                }
                let schema = table.schema.clone().unwrap_or_default();
                let location_key = (schema.clone(), index.name.clone());
                if let Some(&idx) =
                    self.table_index.get(&(schema.clone(), table.name.clone()))
                {
                    self.tables[idx]
                        .indexes
                        .get_or_insert_default()
                        .push(index);
                    self.index_location
                        .insert(location_key, IndexLocation::Table(idx));
                } else if let Some(&idx) =
                    self.matview_index.get(&(schema, table.name.clone()))
                {
                    self.materialized_views[idx]
                        .indexes
                        .get_or_insert_default()
                        .push(index);
                    self.index_location.insert(
                        location_key,
                        IndexLocation::MaterializedView(idx),
                    );
                } else {
                    // the target relation may simply not be ingested
                    // yet (matview indexes sort before their matview);
                    // retry after the entry loop
                    self.index_location.insert(
                        location_key,
                        IndexLocation::Deferred(self.deferred_indexes.len()),
                    );
                    self.deferred_indexes.push((table, index));
                }
            }
            Statement::AddConstraint {
                table,
                name,
                constraint,
            } => match self.find_table(&table) {
                Some(table) => ddl::apply_constraint(table, name, constraint),
                None => log::warn!("Constraint on unknown table {table}"),
            },
            Statement::SetColumnAttribute {
                table,
                column,
                attribute,
            } => {
                let set = self.find_table(&table).is_some_and(|t| {
                    set_column_attribute(t, &column, attribute)
                });
                if !set {
                    log::warn!(
                        "Column attribute on unknown column {table}.{column}"
                    );
                    self.push_remaining(entry);
                }
            }
            Statement::SetColumnDefault {
                table,
                column,
                default,
            } => match self.find_table(&table) {
                Some(t) => set_column_default(t, &column, default),
                None => {
                    self.deferred_defaults.push((table, column, default));
                }
            },
            Statement::AddIdentity {
                table,
                column,
                generated,
            } => {
                let found = self.find_table(&table).and_then(|t| {
                    t.columns.iter_mut().flatten().find(|c| c.name == column)
                });
                match found {
                    Some(c) => c.generated = Some(generated),
                    // pg_dump writes the identity after its table, so a
                    // miss means something upstream went wrong. Keep the
                    // entry rather than drop the identity, so the pull
                    // fails instead of losing it silently.
                    None => {
                        log::warn!(
                            "Identity on unknown column {table}.{column}"
                        );
                        self.push_remaining(entry);
                    }
                }
            }
            Statement::CreateTrigger { table, trigger } => {
                match self.triggers_of(&table) {
                    Some(triggers) => {
                        triggers.get_or_insert_default().push(trigger);
                    }
                    None => {
                        log::warn!("Trigger on unknown relation {table}");
                        self.push_remaining(entry);
                    }
                }
            }
            Statement::CreateAggregate(mut aggregate) => {
                aggregate.owner = owner;
                self.aggregates.push(*aggregate);
            }
            // a cast has no owner of its own
            Statement::CreateCast(cast) => self.casts.push(cast),
            Statement::CreateTransform(transform) => {
                self.transforms.push(transform);
            }
            Statement::CreateCollation(mut collation) => {
                collation.owner = owner;
                self.collations.push(collation);
            }
            Statement::CreateLanguage(language) => {
                self.languages.push(language);
            }
            Statement::CreateConversion(mut conversion) => {
                conversion.owner = owner;
                self.conversions.push(conversion);
            }
            Statement::CreateEventTrigger(mut trigger) => {
                // the owner is optional: an entry with none gives none
                trigger.owner = entry.owner.clone().filter(|o| !o.is_empty());
                self.event_triggers.push(trigger);
            }
            Statement::AlterEventTrigger { name, enabled } => {
                match self.event_triggers.iter_mut().find(|t| t.name == name) {
                    Some(trigger) => trigger.enabled = enabled,
                    None => {
                        log::warn!("State of unknown event trigger {name}");
                        self.push_remaining(entry);
                    }
                }
            }
            Statement::CreatePublication(publication) => {
                self.publications.push(publication);
            }
            Statement::CreateSubscription(subscription) => {
                self.subscriptions.push(subscription);
            }
            Statement::AddToPublication {
                name,
                tables,
                schemas,
            } => match self.publications.iter_mut().find(|p| p.name == name) {
                Some(publication) => {
                    if !tables.is_empty() {
                        publication
                            .tables
                            .get_or_insert_default()
                            .extend(tables);
                    }
                    if !schemas.is_empty() {
                        publication
                            .schemas
                            .get_or_insert_default()
                            .extend(schemas);
                    }
                }
                None => {
                    log::warn!("Tables added to unknown publication {name}");
                    self.push_remaining(entry);
                }
            },
            Statement::CreateTextSearch { schema, object } => {
                self.add_text_search(schema, object);
            }
            Statement::AddTextSearchMapping {
                configuration,
                tokens,
                dictionaries,
            } => {
                let schema = configuration.schema.clone().unwrap_or_default();
                let found = self
                    .text_search
                    .iter_mut()
                    .find(|t| t.schema == schema)
                    .and_then(|t| {
                        t.configurations
                            .iter_mut()
                            .flatten()
                            .find(|c| c.name == configuration.name)
                    });
                match found {
                    Some(config) => {
                        let mappings = config.mappings.get_or_insert_default();
                        for token in tokens {
                            mappings.insert(token, dictionaries.clone());
                        }
                    }
                    None => {
                        log::warn!(
                            "Mapping for unknown text search configuration \
                             {configuration}"
                        );
                        self.push_remaining(entry);
                    }
                }
            }
            Statement::DefaultPrivileges {
                roles,
                schemas,
                revoke,
                object_type,
                privileges,
                grantees,
                with_grant_option,
            } => {
                // pg_dump always names the role; the entry's owner is
                // the same role, for a statement that does not
                let roles = if roles.is_empty() { vec![owner] } else { roles };
                let schemas: Vec<Option<String>> = if schemas.is_empty() {
                    vec![None]
                } else {
                    schemas.into_iter().map(Some).collect()
                };
                for role in roles {
                    let index = match self
                        .default_privileges
                        .iter()
                        .position(|d| d.name == role)
                    {
                        Some(index) => index,
                        None => {
                            self.default_privileges.push(
                                models::DefaultPrivileges {
                                    name: role.clone(),
                                    grants: None,
                                    revocations: None,
                                },
                            );
                            self.default_privileges.len() - 1
                        }
                    };
                    let defaults = &mut self.default_privileges[index];
                    let list = if revoke {
                        defaults.revocations.get_or_insert_default()
                    } else {
                        defaults.grants.get_or_insert_default()
                    };
                    for schema in &schemas {
                        for grantee in &grantees {
                            list.push(models::DefaultPrivilege {
                                schema: schema.clone(),
                                object_type: object_type.clone(),
                                grantee: grantee.clone(),
                                privileges: privileges.clone(),
                                with_grant_option: with_grant_option
                                    .then_some(true),
                            });
                        }
                    }
                }
            }
            Statement::CreateStatistics(mut statistics) => {
                statistics.owner = owner;
                self.statistics.push(statistics);
            }
            Statement::AlterStatistics { name, target } => {
                let schema = name.schema.clone().unwrap_or_default();
                match self
                    .statistics
                    .iter_mut()
                    .find(|s| s.schema == schema && s.name == name.name)
                {
                    Some(statistics) => statistics.target = Some(target),
                    None => {
                        log::warn!("Target of unknown statistics {name}");
                        self.push_remaining(entry);
                    }
                }
            }
            Statement::CreateRule { relation, rule } => {
                self.add_rule(relation, rule, entry);
            }
            Statement::RuleState {
                relation,
                name,
                enabled,
            } => {
                let found = match self.rules_of(&relation) {
                    Some(rules) => rules.iter_mut().find(|r| r.name == name),
                    None => None,
                };
                match found {
                    Some(rule) => rule.enabled = enabled,
                    None => {
                        log::warn!("State of unknown rule {relation} {name}");
                        self.push_remaining(entry);
                    }
                }
            }
            Statement::CreatePolicy { table, policy } => {
                match self.find_table(&table) {
                    Some(table) => {
                        table.policies.get_or_insert_default().push(policy);
                    }
                    // a policy dropped here would leave the rebuilt table
                    // more open than the source, so keep the entry and
                    // let the pull fail
                    None => {
                        log::warn!("Policy on unknown table {table}");
                        self.push_remaining(entry);
                    }
                }
            }
            Statement::ReplicaIdentity { table, identity } => {
                match self.find_table(&table) {
                    Some(table) => table.replica_identity = identity,
                    None => {
                        log::warn!(
                            "Replica identity of unknown table {table}"
                        );
                        self.push_remaining(entry);
                    }
                }
            }
            Statement::ClusterOn { table, index } => {
                match self.find_table(&table) {
                    Some(table) => table.cluster_on = index,
                    None => {
                        log::warn!("CLUSTER ON of unknown table {table}");
                        self.push_remaining(entry);
                    }
                }
            }
            Statement::RowSecurity {
                table,
                enabled,
                forced,
            } => match self.find_table(&table) {
                Some(table) => {
                    let state =
                        table.row_level_security.get_or_insert_default();
                    if let Some(enabled) = enabled {
                        state.enabled = enabled;
                    }
                    if let Some(forced) = forced {
                        state.forced = forced.then_some(true);
                    }
                }
                None => {
                    log::warn!("Row security on unknown table {table}");
                    self.push_remaining(entry);
                }
            },
            Statement::Comment {
                on,
                target,
                comment,
            } => {
                // a comment with nowhere to go would be lost from the
                // project, so its entry is kept and the pull fails
                let namespace = entry.namespace.as_deref();
                if !self.apply_comment(&on, &target, comment, namespace) {
                    self.push_remaining(entry);
                }
            }
            Statement::SecurityLabel {
                on,
                target,
                provider,
                label,
            } => {
                let namespace = entry.namespace.as_deref();
                let applied =
                    match self.security_labels_of(&on, &target, namespace) {
                        Some(labels) => {
                            set_security_label(labels, provider, label);
                            true
                        }
                        None => {
                            on == "COLUMN"
                                && self.set_view_column_label(
                                    &target, namespace, provider, label,
                                )
                        }
                    };
                // as for a comment, a label with nowhere to go keeps
                // its entry
                if !applied {
                    log::warn!(
                        "Security label on unmatched object: {on} {target}"
                    );
                    self.push_remaining(entry);
                }
            }
            Statement::Acl(acl) => self.apply_acl(&acl),
            Statement::RoleMembership { .. } if self.no_roles => {}
            Statement::RoleMembership { .. }
            | Statement::CreateRole(_)
            | Statement::AlterRole(_)
            | Statement::AlterRoleSetting { .. }
            | Statement::CreateTablespace(_)
            | Statement::AlterTablespace { .. } => {
                self.apply_role_statement(
                    statement,
                    entry.defn.as_deref().unwrap_or_default(),
                );
            }
            Statement::DatabaseSetting { role, name, value } => {
                match role {
                    Some(role) => self
                        .role_settings
                        .entry(role)
                        .or_default()
                        .insert(name, value),
                    None => self.settings.insert(name, value),
                };
            }
            Statement::DatabaseProperties {
                connection_limit,
                is_template,
            } => {
                if connection_limit.is_some() {
                    self.connection_limit = connection_limit;
                }
                if is_template.is_some() {
                    self.is_template = is_template;
                }
            }
            // ingest has set the entry owner from it
            Statement::Owner(_) => {}
            Statement::Unsupported(kind) => {
                log::warn!("Cannot model {}: {kind}", entry_label(entry));
                self.push_remaining(entry);
            }
        }
    }

    fn apply_role_statement(&mut self, statement: Statement, source: &str) {
        let created = matches!(statement, Statement::CreateRole(_));
        match statement {
            // role.yml has no valid_until, so a NOLOGIN role keeps its
            // VALID UNTIL statements in remaining.yaml as well. A later
            // ALTER ROLE can change LOGIN, so keep_nologin_valid_until
            // decides after all statements are merged. A password alone
            // is a secret that cannot log in, so it is not a reason to
            // keep the statement.
            Statement::CreateRole(def) | Statement::AlterRole(def)
                if def.valid_until.is_some() =>
            {
                self.role(&def.name)
                    .valid_until_statements
                    .push(source.to_string());
                self.merge_role(def, created);
            }
            Statement::CreateRole(def) => self.merge_role(def, true),
            Statement::AlterRole(def) => self.merge_role(def, false),
            Statement::AlterRoleSetting { role, name, value } => {
                self.role(&role).settings.insert(name, value);
            }
            Statement::RoleMembership {
                revoke,
                roles,
                members,
                options,
            } => {
                for member in &members {
                    // an explicit INHERIT matching what the member role
                    // does anyway is what pg_dumpall writes for every
                    // membership from PostgreSQL 16 on, and says
                    // nothing; for a NOINHERIT member it is the only
                    // thing making the membership inherit, so it stays
                    let member_inherits =
                        self.role(member).options.inherit != Some(false);
                    let state = self.role(member);
                    let maps = if revoke {
                        &mut state.revocations
                    } else {
                        &mut state.grants
                    };
                    for role in &roles {
                        // a REVOKE removes the membership itself, so
                        // its options would only be noise there
                        let membership = if revoke {
                            models::Membership::Name(role.clone())
                        } else {
                            options.membership(role, member_inherits)
                        };
                        if !maps
                            .roles
                            .iter()
                            .any(|existing| existing.role() == role)
                        {
                            maps.roles.push(membership);
                        }
                    }
                }
            }
            Statement::Comment {
                on,
                target,
                comment,
            } if on == "ROLE" => {
                self.role(&target.name).comment = Some(comment);
            }
            Statement::SecurityLabel {
                on,
                target,
                provider,
                label,
            } if on == "ROLE" => set_security_label(
                &mut self.role(&target.name).security_labels,
                provider,
                label,
            ),
            Statement::SecurityLabel {
                on,
                target,
                provider,
                label,
            } if on == "TABLESPACE" => match self.tablespace(&target.name) {
                Some(tablespace) => set_security_label(
                    &mut tablespace.security_labels,
                    provider,
                    label,
                ),
                None => {
                    log::warn!(
                        "Security label on unknown tablespace {target}"
                    );
                    self.push_role_remaining(source);
                }
            },
            Statement::CreateTablespace(tablespace) => {
                self.tablespaces.push(tablespace);
            }
            Statement::AlterTablespace { name, options } => {
                match self.tablespace(&name) {
                    Some(tablespace) => {
                        tablespace
                            .options
                            .get_or_insert_default()
                            .extend(options);
                    }
                    None => {
                        log::warn!("Options of unknown tablespace {name}");
                        self.push_role_remaining(source);
                    }
                }
            }
            Statement::Comment {
                on,
                target,
                comment,
            } if on == "TABLESPACE" => match self.tablespace(&target.name) {
                Some(tablespace) => tablespace.comment = Some(comment),
                None => {
                    log::warn!("Comment on unknown tablespace {target}");
                    self.push_role_remaining(source);
                }
            },
            Statement::Acl(acl) => self.apply_acl(&acl),
            other => {
                log::warn!("Unexpected statement in roles dump: {other:?}");
                self.push_role_remaining(source);
            }
        }
    }

    fn tablespace(&mut self, name: &str) -> Option<&mut models::Tablespace> {
        self.tablespaces.iter_mut().find(|t| t.name == name)
    }

    /// Keep the VALID UNTIL statements of each role that is NOLOGIN
    /// after all its statements are merged; role.yml cannot hold them
    fn keep_nologin_valid_until(&mut self) {
        let mut kept = Vec::new();
        for (name, state) in &mut self.roles {
            let statements = std::mem::take(&mut state.valid_until_statements);
            if state.options.login == Some(true)
                || (state.password.is_none() && state.valid_until.is_none())
            {
                continue;
            }
            log::warn!(
                "Role {name} is NOLOGIN: role.yml cannot hold its PASSWORD \
                 or VALID UNTIL"
            );
            kept.extend(statements);
        }
        for source in kept {
            self.push_role_remaining(&source);
        }
    }

    /// Keep a statement of the globals dump that has nowhere to go
    fn push_role_remaining(&mut self, source: &str) {
        self.remaining.push(Remaining {
            desc: String::from("ROLE"),
            namespace: None,
            tag: None,
            defn: Some(source.to_string()),
        });
    }

    fn role(&mut self, name: &str) -> &mut RoleState {
        self.roles.entry(name.to_string()).or_default()
    }

    fn merge_role(&mut self, def: RoleDef, created: bool) {
        let state = self.role(&def.name);
        state.created |= created;
        if def.password.is_some() {
            state.password = def.password;
        }
        if def.valid_until.is_some() {
            state.valid_until = def.valid_until;
        }
        merge_options(&mut state.options, def.options);
    }

    fn apply_acl(&mut self, acl: &Acl) {
        let section = section_key(acl.target);
        for role in &acl.roles {
            let state = self.role(role);
            let maps = if acl.revoke {
                &mut state.revocations
            } else {
                &mut state.grants
            };
            for object in &acl.objects {
                for privilege in &acl.privileges {
                    // grant option is carried on the privilege string
                    // (acls.yml), e.g. `SELECT WITH GRANT OPTION`
                    let name = if acl.with_grant_option {
                        format!("{} WITH GRANT OPTION", privilege.name)
                    } else {
                        privilege.name.clone()
                    };
                    match &privilege.columns {
                        Some(columns) => {
                            for column in columns {
                                maps.add(
                                    "columns",
                                    &format!("{object}.{column}"),
                                    &name,
                                );
                            }
                        }
                        None => maps.add(section, object, &name),
                    }
                }
            }
        }
    }

    /// Set the comment on the object it names; `false` when no modeled
    /// object has that name
    fn apply_comment(
        &mut self,
        on: &str,
        target: &QualifiedName,
        comment: String,
        namespace: Option<&str>,
    ) -> bool {
        let schema = target.schema.clone().unwrap_or_default();
        let name = &target.name;
        let found = match on {
            // pg_dump writes only the comment of the database that it
            // dumps
            "DATABASE" => {
                self.comment = Some(comment.clone());
                true
            }
            "SCHEMA" => self
                .schemas
                .iter_mut()
                .find(|s| s.name == *name)
                .map(|s| s.comment = Some(comment.clone()))
                .is_some(),
            "EXTENSION" => self
                .extensions
                .iter_mut()
                .find(|e| e.name == *name)
                .map(|e| e.comment = Some(comment.clone()))
                .is_some(),
            "LANGUAGE" => self
                .languages
                .iter_mut()
                .find(|l| l.name == *name)
                .map(|l| l.comment = Some(comment.clone()))
                .is_some(),
            "FOREIGN DATA WRAPPER" => self
                .foreign_data_wrappers
                .iter_mut()
                .find(|w| w.name == *name)
                .map(|w| w.comment = Some(comment.clone()))
                .is_some(),
            "SERVER" => self
                .servers
                .iter_mut()
                .find(|s| s.name == *name)
                .map(|s| s.comment = Some(comment.clone()))
                .is_some(),
            "TABLE" | "FOREIGN TABLE" => self
                .find_table(target)
                .map(|t| t.comment = Some(comment.clone()))
                .is_some(),
            "COLUMN" => self.apply_column_comment(target, &comment, namespace),
            "DOMAIN" => self
                .domains
                .iter_mut()
                .find(|d| d.schema == schema && d.name == *name)
                .map(|d| d.comment = Some(comment.clone()))
                .is_some(),
            "TYPE" => self
                .types
                .iter_mut()
                .find(|t| t.schema == schema && t.name == *name)
                .map(|t| t.comment = Some(comment.clone()))
                .is_some(),
            "SEQUENCE" => self
                .sequences
                .iter_mut()
                .find(|s| s.schema == schema && s.name == *name)
                .map(|s| s.comment = Some(comment.clone()))
                .is_some(),
            "VIEW" => self
                .views
                .iter_mut()
                .find(|v| v.schema == schema && v.name == *name)
                .map(|v| v.comment = Some(comment.clone()))
                .is_some(),
            "MATERIALIZED VIEW" => self
                .materialized_views
                .iter_mut()
                .find(|v| v.schema == schema && v.name == *name)
                .map(|v| v.comment = Some(comment.clone()))
                .is_some(),
            "FUNCTION" => self.apply_function_comment(&schema, name, &comment),
            "PROCEDURE" => {
                self.apply_procedure_comment(&schema, name, &comment)
            }
            "OPERATOR" => self
                .operators
                .iter_mut()
                .find(|o| {
                    o.schema == schema
                        && format!(
                            "{}({}, {})",
                            o.name,
                            o.left_arg.as_deref().unwrap_or("NONE"),
                            o.right_arg.as_deref().unwrap_or("NONE")
                        ) == *name
                })
                .map(|o| o.comment = Some(comment.clone()))
                .is_some(),
            // named `name USING method`
            "OPERATOR FAMILY" => self
                .operator_families
                .iter_mut()
                .find(|f| {
                    f.schema == schema
                        && format!("{} USING {}", f.name, f.method) == *name
                })
                .map(|f| f.comment = Some(comment.clone()))
                .is_some(),
            "OPERATOR CLASS" => self
                .operator_classes
                .iter_mut()
                .find(|c| {
                    c.schema == schema
                        && format!("{} USING {}", c.name, c.method) == *name
                })
                .map(|c| c.comment = Some(comment.clone()))
                .is_some(),
            "ACCESS METHOD" => self
                .access_methods
                .iter_mut()
                .find(|m| m.name == *name)
                .map(|m| m.comment = Some(comment.clone()))
                .is_some(),
            "TRIGGER" => self.apply_trigger_comment(target, &comment),
            "POLICY" => self.apply_policy_comment(target, &comment),
            "RULE" => self.apply_rule_comment(target, &comment),
            "CONSTRAINT" => self.apply_constraint_comment(target, &comment),
            "AGGREGATE" => self
                .aggregates
                .iter_mut()
                .find(|a| {
                    a.schema == schema
                        && format!("{}{}", a.name, aggregate_signature(a))
                            == *name
                })
                .map(|a| a.comment = Some(comment.clone()))
                .is_some(),
            "CAST" => self
                .casts
                .iter_mut()
                .find(|c| {
                    models::Definition::Cast((*c).clone()).name() == *name
                })
                .map(|c| c.comment = Some(comment.clone()))
                .is_some(),
            "TRANSFORM" => self
                .transforms
                .iter_mut()
                .find(|t| {
                    models::Definition::Transform((*t).clone()).name() == *name
                })
                .map(|t| t.comment = Some(comment.clone()))
                .is_some(),
            "COLLATION" => self
                .collations
                .iter_mut()
                .find(|c| c.schema == schema && c.name == *name)
                .map(|c| c.comment = Some(comment.clone()))
                .is_some(),
            "STATISTICS" => self
                .statistics
                .iter_mut()
                .find(|s| s.schema == schema && s.name == *name)
                .map(|s| s.comment = Some(comment.clone()))
                .is_some(),
            "CONVERSION" => self
                .conversions
                .iter_mut()
                .find(|c| c.schema == schema && c.name == *name)
                .map(|c| c.comment = Some(comment.clone()))
                .is_some(),
            "EVENT TRIGGER" => self
                .event_triggers
                .iter_mut()
                .find(|t| t.name == *name)
                .map(|t| t.comment = Some(comment.clone()))
                .is_some(),
            "PUBLICATION" => self
                .publications
                .iter_mut()
                .find(|p| p.name == *name)
                .map(|p| p.comment = Some(comment.clone()))
                .is_some(),
            "SUBSCRIPTION" => self
                .subscriptions
                .iter_mut()
                .find(|s| s.name == *name)
                .map(|s| s.comment = Some(comment.clone()))
                .is_some(),
            kind if kind.starts_with("TEXT SEARCH ") => {
                let kind = kind.trim_start_matches("TEXT SEARCH ");
                self.apply_text_search_comment(kind, &schema, name, &comment)
            }
            "INDEX" => {
                match self.index_location.get(&(schema, name.clone())) {
                    Some(&IndexLocation::Table(idx)) => self.tables[idx]
                        .indexes
                        .iter_mut()
                        .flatten()
                        .find(|i| i.name == *name)
                        .map(|i| i.comment = Some(comment.clone()))
                        .is_some(),
                    Some(&IndexLocation::MaterializedView(idx)) => self
                        .materialized_views[idx]
                        .indexes
                        .iter_mut()
                        .flatten()
                        .find(|i| i.name == *name)
                        .map(|i| i.comment = Some(comment.clone()))
                        .is_some(),
                    Some(&IndexLocation::Deferred(idx)) => self
                        .deferred_indexes
                        .get_mut(idx)
                        .map(|(_, i)| i.comment = Some(comment.clone()))
                        .is_some(),
                    None => false,
                }
            }
            _ => false,
        };
        if !found {
            log::warn!("Comment on unmatched object: {on} {target}");
        }
        found
    }

    /// The security labels of the object that a `SECURITY LABEL`
    /// statement names; `None` when no modeled object has that name.
    /// pg_dump writes the labels of the database that it dumps, and the
    /// globals dump the labels of roles and tablespaces.
    fn security_labels_of(
        &mut self,
        on: &str,
        target: &QualifiedName,
        namespace: Option<&str>,
    ) -> Option<&mut Option<models::SecurityLabels>> {
        let schema = target.schema.clone().unwrap_or_default();
        let name = &target.name;
        match on {
            "DATABASE" => Some(&mut self.security_labels),
            "SCHEMA" => self
                .schemas
                .iter_mut()
                .find(|s| s.name == *name)
                .map(|s| &mut s.security_labels),
            "LANGUAGE" => self
                .languages
                .iter_mut()
                .find(|l| l.name == *name)
                .map(|l| &mut l.security_labels),
            "EVENT TRIGGER" => self
                .event_triggers
                .iter_mut()
                .find(|t| t.name == *name)
                .map(|t| &mut t.security_labels),
            "TABLE" | "FOREIGN TABLE" => {
                self.find_table(target).map(|t| &mut t.security_labels)
            }
            "COLUMN" => self
                .column(target, namespace)
                .map(|c| &mut c.security_labels),
            "DOMAIN" => self
                .domains
                .iter_mut()
                .find(|d| d.schema == schema && d.name == *name)
                .map(|d| &mut d.security_labels),
            "TYPE" => self
                .types
                .iter_mut()
                .find(|t| t.schema == schema && t.name == *name)
                .map(|t| &mut t.security_labels),
            "SEQUENCE" => self
                .sequences
                .iter_mut()
                .find(|s| s.schema == schema && s.name == *name)
                .map(|s| &mut s.security_labels),
            "VIEW" => self
                .views
                .iter_mut()
                .find(|v| v.schema == schema && v.name == *name)
                .map(|v| &mut v.security_labels),
            "MATERIALIZED VIEW" => self
                .materialized_views
                .iter_mut()
                .find(|v| v.schema == schema && v.name == *name)
                .map(|v| &mut v.security_labels),
            "FUNCTION" => {
                self.function(&schema, name).map(|f| &mut f.security_labels)
            }
            "PROCEDURE" => self
                .procedure(&schema, name)
                .map(|p| &mut p.security_labels),
            "AGGREGATE" => self
                .aggregates
                .iter_mut()
                .find(|a| {
                    a.schema == schema
                        && format!("{}{}", a.name, aggregate_signature(a))
                            == *name
                })
                .map(|a| &mut a.security_labels),
            "PUBLICATION" => self
                .publications
                .iter_mut()
                .find(|p| p.name == *name)
                .map(|p| &mut p.security_labels),
            "SUBSCRIPTION" => self
                .subscriptions
                .iter_mut()
                .find(|s| s.name == *name)
                .map(|s| &mut s.security_labels),
            _ => None,
        }
    }

    /// Set the label of `provider` on the column of a view or of a
    /// materialized view that `SECURITY LABEL ON COLUMN` names (see
    /// [`Self::view_column`]). False when no view column has that name.
    fn set_view_column_label(
        &mut self,
        target: &QualifiedName,
        namespace: Option<&str>,
        provider: String,
        label: Option<String>,
    ) -> bool {
        let Some((_, labels)) = self.view_column(target, namespace) else {
            return false;
        };
        set_security_label(labels, provider, label);
        true
    }

    /// `COMMENT ON FUNCTION schema.fn(args)` — match the full identity
    /// signature, or the argument types only, so overloaded functions
    /// are not conflated; fall back to the base name only when it is
    /// unambiguous
    fn apply_function_comment(
        &mut self,
        schema: &str,
        name: &str,
        comment: &str,
    ) -> bool {
        self.function(schema, name)
            .map(|f| f.comment = Some(comment.to_string()))
            .is_some()
    }

    /// The function that `COMMENT ON FUNCTION` or `SECURITY LABEL ON
    /// FUNCTION` names (see [`Self::apply_function_comment`])
    fn function(
        &mut self,
        schema: &str,
        name: &str,
    ) -> Option<&mut models::Function> {
        let base = split_signature(name).map_or(name, |(base, _)| base);
        let exact = self
            .functions
            .iter()
            .position(|f| f.schema == schema && f.identity() == name)
            .or_else(|| {
                self.functions.iter().position(|f| {
                    f.schema == schema
                        && f.name == base
                        && f.matches_types(name)
                })
            });
        let index = exact.or_else(|| {
            let mut candidates = self
                .functions
                .iter()
                .enumerate()
                .filter(|(_, f)| f.schema == schema && f.name == base);
            let first = candidates.next();
            candidates
                .next()
                .is_none()
                .then_some(first)
                .flatten()
                .map(|(i, _)| i)
        })?;
        self.functions.get_mut(index)
    }

    /// As [`Self::apply_function_comment`], for a procedure. pg_dump
    /// writes a procedure's IN modes, which the identity signature
    /// leaves out, as it does for a function.
    fn apply_procedure_comment(
        &mut self,
        schema: &str,
        name: &str,
        comment: &str,
    ) -> bool {
        self.procedure(schema, name)
            .map(|p| p.comment = Some(comment.to_string()))
            .is_some()
    }

    /// The procedure that `COMMENT ON PROCEDURE` or `SECURITY LABEL ON
    /// PROCEDURE` names (see [`Self::apply_procedure_comment`])
    fn procedure(
        &mut self,
        schema: &str,
        name: &str,
    ) -> Option<&mut models::Procedure> {
        let signature = name.replace("(IN ", "(").replace(", IN ", ", ");
        let base = split_signature(name).map_or(name, |(base, _)| base);
        let exact = self
            .procedures
            .iter()
            .position(|p| p.schema == schema && p.identity() == signature)
            .or_else(|| {
                self.procedures.iter().position(|p| {
                    p.schema == schema
                        && p.name == base
                        && p.matches_types(&signature)
                })
            });
        let index = exact.or_else(|| {
            let mut candidates = self
                .procedures
                .iter()
                .enumerate()
                .filter(|(_, p)| p.schema == schema && p.name == base);
            let first = candidates.next();
            candidates
                .next()
                .is_none()
                .then_some(first)
                .flatten()
                .map(|(i, _)| i)
        })?;
        self.procedures.get_mut(index)
    }

    /// `COMMENT ON COLUMN schema.table.column` — the ddl layer puts
    /// everything before the column into `target.schema`. The TOC
    /// entry's namespace is the schema of the relation. The comment
    /// on a column of a view or a materialized view goes into its
    /// `columns` (see [`Self::view_column`]).
    fn apply_column_comment(
        &mut self,
        target: &QualifiedName,
        comment: &str,
        namespace: Option<&str>,
    ) -> bool {
        if let Some(column) = self.column(target, namespace) {
            column.comment = Some(comment.to_string());
            return true;
        }
        if self.apply_type_attribute_comment(target, comment, namespace) {
            return true;
        }
        let Some((column, _)) = self.view_column(target, namespace) else {
            return false;
        };
        *column = Some(comment.to_string());
        true
    }

    /// The comment and the labels of the entry in the `columns` of the
    /// view or the materialized view that `COMMENT ON COLUMN` or
    /// `SECURITY LABEL ON COLUMN` names. The list must name each column,
    /// else it renames the columns, thus a view with no list gets the
    /// names that its query gives (`pg_get_viewdef` writes `AS` for
    /// each name that a column reference does not give). None when the
    /// query does not give each name or no column has the name.
    fn view_column(
        &mut self,
        target: &QualifiedName,
        namespace: Option<&str>,
    ) -> Option<(&mut Option<String>, &mut Option<models::SecurityLabels>)>
    {
        let relation = target.schema.as_deref()?;
        let (schema, name) = split_relation(relation, namespace);
        let schema = schema.unwrap_or_default();
        let (columns, query) = match self
            .views
            .iter()
            .position(|v| v.schema == schema && v.name == name)
        {
            Some(index) => {
                let view = &mut self.views[index];
                (&mut view.columns, view.query.as_deref())
            }
            None => {
                let relation = QualifiedName {
                    schema: Some(schema),
                    name,
                };
                let view = self.find_materialized_view(&relation)?;
                (&mut view.columns, view.query.as_deref())
            }
        };
        let names = match columns {
            Some(_) => None,
            None => Some(query.and_then(ddl::query_column_names)?),
        };
        if let Some(names) = names {
            if !names.contains(&target.name) {
                return None;
            }
            *columns = Some(
                names.into_iter().map(models::ViewColumn::Name).collect(),
            );
        }
        let column = columns.as_mut()?.iter_mut().find(|column| {
            let (models::ViewColumn::Name(name)
            | models::ViewColumn::Detailed { name, .. }) = column;
            *name == target.name
        })?;
        if let models::ViewColumn::Name(name) = column {
            *column = models::ViewColumn::Detailed {
                name: std::mem::take(name),
                comment: None,
                security_labels: None,
            };
        }
        match column {
            models::ViewColumn::Detailed {
                comment,
                security_labels,
                ..
            } => Some((comment, security_labels)),
            models::ViewColumn::Name(_) => None,
        }
    }

    /// pg_dump writes the comment of a composite type attribute as
    /// `COMMENT ON COLUMN schema.type.attribute`
    fn apply_type_attribute_comment(
        &mut self,
        target: &QualifiedName,
        comment: &str,
        namespace: Option<&str>,
    ) -> bool {
        let Some(relation) = target.schema.as_deref() else {
            return false;
        };
        let (schema, name) = split_relation(relation, namespace);
        let schema = schema.unwrap_or_default();
        self.types
            .iter_mut()
            .find(|t| t.schema == schema && t.name == name)
            .and_then(|t| t.columns.as_mut())
            .and_then(|c| c.iter_mut().find(|c| c.name == target.name))
            .map(|c| c.comment = Some(comment.to_string()))
            .is_some()
    }

    /// The table column that `COMMENT ON COLUMN` or `SECURITY LABEL ON
    /// COLUMN` names (see [`Self::apply_column_comment`])
    fn column(
        &mut self,
        target: &QualifiedName,
        namespace: Option<&str>,
    ) -> Option<&mut models::Column> {
        let (schema, name) =
            split_relation(target.schema.as_deref()?, namespace);
        self.find_table(&QualifiedName { schema, name })?
            .columns
            .iter_mut()
            .flatten()
            .find(|c| c.name == target.name)
    }

    /// `COMMENT ON TRIGGER trg ON schema.table` — the ddl layer puts
    /// the owning table's qualified name into `target.schema` (mirrors
    /// `apply_column_comment`'s two-name COMMENT shape)
    fn apply_trigger_comment(
        &mut self,
        target: &QualifiedName,
        comment: &str,
    ) -> bool {
        let Some(relation) = &target.schema else {
            return false;
        };
        let (schema, table) = match relation.split_once('.') {
            Some((schema, table)) => (Some(schema.to_string()), table),
            None => (None, relation.as_str()),
        };
        let relation = QualifiedName {
            schema,
            name: table.to_string(),
        };
        let Some(trigger) = self
            .triggers_of(&relation)
            .and_then(|triggers| triggers.as_mut())
            .into_iter()
            .flatten()
            .find(|t| t.name.as_deref() == Some(target.name.as_str()))
        else {
            return false;
        };
        trigger.comment = Some(comment.to_string());
        true
    }

    /// A rule belongs to its table or view. A view's `_RETURN` rule is
    /// the view's query: pg_dump writes a view that way when its
    /// query depends on something that depends on the view, as a
    /// placeholder view and then the rule, so the rule's SELECT
    /// replaces the placeholder query and is never kept as a rule.
    fn add_rule(
        &mut self,
        relation: QualifiedName,
        rule: models::Rule,
        entry: &libpgdump::Entry,
    ) {
        let schema = relation.schema.clone().unwrap_or_default();
        if rule.name == "_RETURN" && rule.event == "SELECT" {
            let view = self
                .views
                .iter_mut()
                .find(|v| v.schema == schema && v.name == relation.name);
            match (view, rule.commands.as_deref()) {
                (Some(view), Some([query])) => {
                    view.query = Some(query.clone());
                }
                _ => {
                    log::warn!("Cannot model _RETURN rule on {relation}");
                    self.push_remaining(entry);
                }
            }
            return;
        }
        match self.rules_of(&relation) {
            Some(rules) => rules.push(rule),
            None => {
                log::warn!("Rule on unknown relation {relation}");
                self.push_remaining(entry);
            }
        }
    }

    /// The rule list of a table or view, created if absent
    fn rules_of(
        &mut self,
        relation: &QualifiedName,
    ) -> Option<&mut Vec<models::Rule>> {
        let schema = relation.schema.clone().unwrap_or_default();
        if self.find_table(relation).is_some() {
            return self
                .find_table(relation)
                .map(|t| t.rules.get_or_insert_default());
        }
        self.views
            .iter_mut()
            .find(|v| v.schema == schema && v.name == relation.name)
            .map(|v| v.rules.get_or_insert_default())
    }

    /// The triggers of a table or view
    fn triggers_of(
        &mut self,
        relation: &QualifiedName,
    ) -> Option<&mut Option<Vec<models::Trigger>>> {
        let schema = relation.schema.clone().unwrap_or_default();
        if self.find_table(relation).is_some() {
            return self.find_table(relation).map(|t| &mut t.triggers);
        }
        self.views
            .iter_mut()
            .find(|v| v.schema == schema && v.name == relation.name)
            .map(|v| &mut v.triggers)
    }

    /// File a text search object under its schema's container
    fn add_text_search(
        &mut self,
        schema: String,
        object: ddl::TextSearchObject,
    ) {
        let index =
            match self.text_search.iter().position(|t| t.schema == schema) {
                Some(index) => index,
                None => {
                    self.text_search.push(models::TextSearch {
                        schema,
                        sql: None,
                        configurations: None,
                        dictionaries: None,
                        parsers: None,
                        templates: None,
                    });
                    self.text_search.len() - 1
                }
            };
        let container = &mut self.text_search[index];
        match object {
            ddl::TextSearchObject::Configuration(o) => {
                container.configurations.get_or_insert_default().push(o);
            }
            ddl::TextSearchObject::Dictionary(o) => {
                container.dictionaries.get_or_insert_default().push(o);
            }
            ddl::TextSearchObject::Parser(o) => {
                container.parsers.get_or_insert_default().push(o);
            }
            ddl::TextSearchObject::Template(o) => {
                container.templates.get_or_insert_default().push(o);
            }
        }
    }

    /// Set the comment of a text search object, which pull files under
    /// its schema's container
    fn apply_text_search_comment(
        &mut self,
        kind: &str,
        schema: &str,
        name: &str,
        comment: &str,
    ) -> bool {
        let Some(container) =
            self.text_search.iter_mut().find(|t| t.schema == schema)
        else {
            return false;
        };
        let slot = match kind {
            "CONFIGURATION" => container
                .configurations
                .iter_mut()
                .flatten()
                .find(|o| o.name == name)
                .map(|o| &mut o.comment),
            "DICTIONARY" => container
                .dictionaries
                .iter_mut()
                .flatten()
                .find(|o| o.name == name)
                .map(|o| &mut o.comment),
            "PARSER" => container
                .parsers
                .iter_mut()
                .flatten()
                .find(|o| o.name == name)
                .map(|o| &mut o.comment),
            "TEMPLATE" => container
                .templates
                .iter_mut()
                .flatten()
                .find(|o| o.name == name)
                .map(|o| &mut o.comment),
            _ => None,
        };
        slot.map(|slot| *slot = Some(comment.to_string())).is_some()
    }

    /// `COMMENT ON CONSTRAINT c ON schema.table`, the same two-name
    /// shape as [`Self::apply_trigger_comment`]. An exclusion
    /// constraint keeps its comment on itself; any other kind's goes
    /// into the table's `constraint_comments`.
    fn apply_constraint_comment(
        &mut self,
        target: &QualifiedName,
        comment: &str,
    ) -> bool {
        let Some(relation) = &target.schema else {
            return false;
        };
        let (schema, table) = match relation.split_once('.') {
            Some((schema, table)) => (Some(schema.to_string()), table),
            None => (None, relation.as_str()),
        };
        let relation = QualifiedName {
            schema,
            name: table.to_string(),
        };
        let Some(table) = self.find_table(&relation) else {
            // the target has no DOMAIN keyword. A table and a domain
            // cannot have the same name in a schema
            return self.apply_domain_constraint_comment(
                &relation,
                &target.name,
                comment,
            );
        };
        match table
            .exclude_constraints
            .iter_mut()
            .flatten()
            .find(|c| c.name == target.name)
        {
            Some(exclude) => exclude.comment = Some(comment.to_string()),
            None => {
                table
                    .constraint_comments
                    .get_or_insert_default()
                    .insert(target.name.clone(), comment.to_string());
            }
        }
        true
    }

    /// `COMMENT ON CONSTRAINT c ON DOMAIN schema.domain`. A NOT NULL
    /// with no name has the name that PostgreSQL makes for it
    fn apply_domain_constraint_comment(
        &mut self,
        domain: &QualifiedName,
        name: &str,
        comment: &str,
    ) -> bool {
        let schema = domain.schema.clone().unwrap_or_default();
        let Some(domain) = self
            .domains
            .iter_mut()
            .find(|d| d.schema == schema && d.name == domain.name)
        else {
            return false;
        };
        let not_null = domain.not_null_name();
        domain
            .check_constraints
            .iter_mut()
            .flatten()
            .find(|c| match &c.name {
                Some(n) => n == name,
                None => c.is_not_null() && not_null == name,
            })
            .map(|c| c.comment = Some(comment.to_string()))
            .is_some()
    }

    /// `COMMENT ON RULE r ON schema.relation`, the same two-name shape
    /// as [`Self::apply_trigger_comment`]
    fn apply_rule_comment(
        &mut self,
        target: &QualifiedName,
        comment: &str,
    ) -> bool {
        let Some(relation) = &target.schema else {
            return false;
        };
        let (schema, name) = match relation.split_once('.') {
            Some((schema, name)) => (Some(schema.to_string()), name),
            None => (None, relation.as_str()),
        };
        let relation = QualifiedName {
            schema,
            name: name.to_string(),
        };
        let Some(rule) = self.rules_of(&relation).and_then(|rules| {
            rules.iter_mut().find(|r| r.name == target.name)
        }) else {
            return false;
        };
        rule.comment = Some(comment.to_string());
        true
    }

    /// `COMMENT ON POLICY p ON schema.table`, the same two-name shape
    /// as [`Self::apply_trigger_comment`]
    fn apply_policy_comment(
        &mut self,
        target: &QualifiedName,
        comment: &str,
    ) -> bool {
        let Some(relation) = &target.schema else {
            return false;
        };
        let (schema, table) = match relation.split_once('.') {
            Some((schema, table)) => (Some(schema.to_string()), table),
            None => (None, relation.as_str()),
        };
        let relation = QualifiedName {
            schema,
            name: table.to_string(),
        };
        let Some(policy) = self.find_table(&relation).and_then(|table| {
            table
                .policies
                .iter_mut()
                .flatten()
                .find(|p| p.name == target.name)
        }) else {
            return false;
        };
        policy.comment = Some(comment.to_string());
        true
    }

    /// Record that the index of a partition belongs to an index of the
    /// partitioned table. pg_dump writes the INDEX ATTACH after both
    /// indexes. The index of a unique, primary key or exclusion
    /// constraint needs nothing: attaching the partition attaches it.
    fn attach_index(
        &mut self,
        parent: &QualifiedName,
        child: &QualifiedName,
        entry: &libpgdump::Entry,
    ) {
        let index_in = |tables: &[models::Table],
                        name: &QualifiedName|
         -> Option<(usize, usize)> {
            let schema = name.schema.as_deref().unwrap_or_default();
            tables.iter().enumerate().find_map(|(t, table)| {
                (table.schema == schema)
                    .then_some(table.indexes.as_deref()?)?
                    .iter()
                    .position(|index| index.name == name.name)
                    .map(|i| (t, i))
            })
        };
        match (
            index_in(&self.tables, child),
            index_in(&self.tables, parent),
        ) {
            (Some((t, i)), Some(_)) => {
                if let Some(indexes) = self.tables[t].indexes.as_mut() {
                    // quoted, so that a dot in a name is not taken
                    // for the one between the schema and the name
                    let name = quote_ident(&parent.name);
                    indexes[i].parent = Some(match &parent.schema {
                        Some(schema) => {
                            format!("{}.{name}", quote_ident(schema))
                        }
                        None => name,
                    });
                }
            }
            // a constraint's index attaches with its partition
            (None, None) => {}
            _ => {
                log::warn!(
                    "Cannot model the attach of index {child} to {parent}"
                );
                self.push_remaining(entry);
            }
        }
    }

    fn find_table(
        &mut self,
        name: &QualifiedName,
    ) -> Option<&mut models::Table> {
        let schema = name.schema.clone().unwrap_or_default();
        let idx = *self.table_index.get(&(schema, name.name.clone()))?;
        self.tables.get_mut(idx)
    }

    fn find_materialized_view(
        &mut self,
        name: &QualifiedName,
    ) -> Option<&mut models::MaterializedView> {
        let schema = name.schema.clone().unwrap_or_default();
        let idx = *self.matview_index.get(&(schema, name.name.clone()))?;
        self.materialized_views.get_mut(idx)
    }

    /// Merge ALTER SEQUENCE options (including OWNED BY) into the
    /// sequence created by CREATE SEQUENCE
    fn merge_sequence(&mut self, sequence: models::Sequence) {
        let Some(existing) = self
            .sequences
            .iter_mut()
            .find(|s| s.schema == sequence.schema && s.name == sequence.name)
        else {
            self.sequences.push(sequence);
            return;
        };
        macro_rules! merge {
            ($($field:ident),+) => {
                $(if sequence.$field.is_some() {
                    existing.$field = sequence.$field;
                })+
            };
        }
        merge!(
            data_type,
            increment_by,
            min_value,
            max_value,
            start_with,
            cache,
            cycle,
            owned_by
        );
    }

    /// Format view queries and function bodies with libpgfmt (AWeber
    /// style). On a formatting error — or if a single statement exceeds
    /// [`FORMAT_TIMEOUT`] (a likely upstream hang) — the original text
    /// is kept and the statement is recorded to the diagnostics report.
    pub fn format_sql(&mut self, style: libpgfmt::style::Style) {
        let task = progress::spinner("Formatting SQL");
        for view in &mut self.views {
            if let Some(query) = &view.query {
                task.set_message(format!("Formatting view {}", view.name));
                let label = format!("view {}", view.name);
                if let Some(formatted) =
                    format_one(query, false, &label, style)
                {
                    view.query = Some(strip_trailing(&formatted));
                }
            }
        }
        for view in &mut self.materialized_views {
            if let Some(query) = &view.query {
                task.set_message(format!(
                    "Formatting materialized view {}",
                    view.name
                ));
                let label = format!("materialized view {}", view.name);
                if let Some(formatted) =
                    format_one(query, false, &label, style)
                {
                    view.query = Some(strip_trailing(&formatted));
                }
            }
        }
        for function in &mut self.functions {
            let Some(definition) = &function.definition else {
                continue;
            };
            task.set_message(format!("Formatting function {}", function.name));
            let plpgsql = match function.language.as_deref() {
                Some("plpgsql") => true,
                Some("sql") => false,
                _ => {
                    function.definition = Some(unwrap_body(definition));
                    continue;
                }
            };
            let label = format!("function {}", function.name);
            if let Some(formatted) =
                format_one(definition, plpgsql, &label, style)
            {
                function.definition = Some(formatted);
            }
        }
        // procedure bodies are formatted as function bodies are
        for procedure in &mut self.procedures {
            let Some(definition) = &procedure.definition else {
                continue;
            };
            task.set_message(format!(
                "Formatting procedure {}",
                procedure.name
            ));
            let plpgsql = match procedure.language.as_deref() {
                Some("plpgsql") => true,
                Some("sql") => false,
                _ => {
                    procedure.definition = Some(unwrap_body(definition));
                    continue;
                }
            };
            let label = format!("procedure {}", procedure.name);
            if let Some(formatted) =
                format_one(definition, plpgsql, &label, style)
            {
                procedure.definition = Some(formatted);
            }
        }
        task.finish();
    }

    /// Descriptions of the entries that could not be modeled, in dump
    /// order and deduplicated, for the summary `pull` prints and the
    /// error it fails with
    pub fn unmodeled_descs(&self) -> Vec<String> {
        let mut descs: Vec<String> = Vec::new();
        for entry in &self.remaining {
            if !descs.contains(&entry.desc) {
                descs.push(entry.desc.clone());
            }
        }
        descs
    }

    /// Keep `entry` for remaining.yaml. An entry with more than one
    /// statement, as DATABASE PROPERTIES, comes here one time for each
    /// statement that pull cannot model, but it is kept one time
    fn push_remaining(&mut self, entry: &libpgdump::Entry) {
        let remaining = Remaining {
            desc: entry.desc.as_str().to_string(),
            namespace: entry.namespace.clone().filter(|n| !n.is_empty()),
            tag: entry.tag.clone(),
            defn: entry.defn.clone(),
        };
        if self.remaining.last() != Some(&remaining) {
            self.remaining.push(remaining);
        }
    }
}

/// Set the label of `provider` in `labels`, or remove it for IS NULL
fn set_security_label(
    labels: &mut Option<models::SecurityLabels>,
    provider: String,
    label: Option<String>,
) {
    match label {
        Some(label) => {
            labels.get_or_insert_default().insert(provider, label);
        }
        None => {
            if let Some(map) = labels.as_mut() {
                map.remove(&provider);
            }
        }
    }
}

/// An aggregate's arguments as pg_dump writes them in `COMMENT ON
/// AGGREGATE`: `(integer)`, `(x integer ORDER BY integer)` or `(*)`.
/// pg_dump uses the identity arguments, which include the argument
/// names, so each argument is its mode, its name and its type.
fn aggregate_signature(aggregate: &models::Aggregate) -> String {
    let types = |args: &[models::Argument]| {
        args.iter()
            .map(|a| {
                a.mode
                    .iter()
                    .cloned()
                    .chain(a.name.as_deref().map(crate::utils::quote_ident))
                    .chain([a.data_type.clone()])
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    let direct = types(&aggregate.arguments);
    match aggregate.order_by.as_deref() {
        Some(order_by) if direct.is_empty() => {
            format!("(ORDER BY {})", types(order_by))
        }
        Some(order_by) => format!("({direct} ORDER BY {})", types(order_by)),
        None if direct.is_empty() => String::from("(*)"),
        None => format!("({direct})"),
    }
}

/// `DESC namespace.tag` for an archive entry, for log lines and error
/// messages that have to name the object a user would recognize
/// Split the `schema.relation` that the ddl layer joins with no
/// quotes. A `.` can occur in either name, so the TOC entry's
/// namespace gives the schema; with no namespace, split at the first
/// `.`.
fn split_relation(
    relation: &str,
    namespace: Option<&str>,
) -> (Option<String>, String) {
    if let Some(name) = namespace
        .filter(|n| !n.is_empty())
        .and_then(|n| relation.strip_prefix(n)?.strip_prefix('.'))
    {
        return (namespace.map(str::to_string), name.to_string());
    }
    match relation.split_once('.') {
        Some((schema, name)) => (Some(schema.to_string()), name.to_string()),
        None => (None, relation.to_string()),
    }
}

fn entry_label(entry: &libpgdump::Entry) -> String {
    let tag = entry.tag.as_deref().unwrap_or("?");
    match entry.namespace.as_deref().filter(|n| !n.is_empty()) {
        Some(namespace) => {
            format!("{} {namespace}.{tag}", entry.desc.as_str())
        }
        None => format!("{} {tag}", entry.desc.as_str()),
    }
}

/// The table access method of a table or materialized view entry.
/// pg_dump does not write it in the DDL: it keeps it in the entry, and
/// pg_restore sets default_table_access_method before the statement.
/// pg_dump records `heap` for every table that uses it, and a project
/// omits the default.
fn table_access_method(entry: &libpgdump::Entry) -> Option<String> {
    entry
        .tableam
        .clone()
        .filter(|method| !method.is_empty() && method != "heap")
}

/// A body in a language that is not formatted, without the newline
/// after its opening `$$` and the one before its closing `$$`: build
/// writes those newlines around every body
fn unwrap_body(body: &str) -> String {
    body.strip_prefix('\n')
        .and_then(|body| body.strip_suffix('\n'))
        .unwrap_or(body)
        .to_string()
}

pub(crate) fn strip_trailing(formatted: &str) -> String {
    formatted
        .trim_end_matches(|c: char| c == ';' || c.is_whitespace())
        .to_string()
}

/// The SQL (not PL/pgSQL) in the `pg_dump` style, as [`format_one`]
/// formats it for deploy, or none on a formatting error or a
/// [`FORMAT_TIMEOUT`] overrun. This writes no log record and no
/// diagnostics: deploy then compares the text as it is.
pub(crate) fn format_pg_dump(sql: &str) -> Option<String> {
    let owned = sql.to_string();
    run_with_timeout(FORMAT_TIMEOUT, move || {
        libpgfmt::format(&owned, libpgfmt::style::Style::PgDump).ok()
    })
    .flatten()
}

/// Per-statement formatting budget. libpgfmt occasionally loops forever
/// on a pathological statement; well-formed SQL formats far under this,
/// so a statement that exceeds it is treated as a hang — kept
/// unformatted and recorded to the diagnostics report for reproduction.
const FORMAT_TIMEOUT: Duration = Duration::from_millis(500);

/// Format one statement with libpgfmt, tracking it as the in-flight
/// statement so an interrupt or a timeout attributes to it. Returns the
/// formatted SQL, or `None` to mean "keep the original" — on a
/// formatting error or a [`FORMAT_TIMEOUT`] overrun, both recorded to
/// the diagnostics report so the offending DDL can be reproduced.
fn format_one(
    sql: &str,
    plpgsql: bool,
    label: &str,
    style: libpgfmt::style::Style,
) -> Option<String> {
    diagnostics::enter(label, sql);
    let owned = sql.to_string();
    let result = run_with_timeout(FORMAT_TIMEOUT, move || {
        let formatted = if plpgsql {
            libpgfmt::format_plpgsql(&owned, style)
        } else {
            libpgfmt::format(&owned, style)
        };
        formatted.map_err(|e| e.to_string())
    });
    diagnostics::leave();
    match result {
        Some(Ok(formatted)) => Some(formatted),
        Some(Err(error)) => {
            log::warn!("failed to format {label}: {error}");
            diagnostics::record_failure(
                "FAILED TO FORMAT",
                label,
                &error,
                sql,
            );
            None
        }
        None => {
            log::warn!(
                "formatting {label} exceeded {FORMAT_TIMEOUT:?}; keeping it \
                 unformatted"
            );
            diagnostics::record_failure(
                "TIMED OUT FORMATTING",
                label,
                &format!("libpgfmt did not finish within {FORMAT_TIMEOUT:?}"),
                sql,
            );
            None
        }
    }
}

/// Run `op` on a worker thread, returning its result, or `None` if it
/// did not finish within `timeout`. A timed-out worker is abandoned —
/// it keeps running until the process exits, which is the only way to
/// walk away from an upstream infinite loop; for a one-shot CLI the
/// leaked thread is acceptable.
fn run_with_timeout<T: Send + 'static>(
    timeout: Duration,
    op: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(op());
    });
    rx.recv_timeout(timeout).ok()
}

/// Merge ALTER ROLE options over CREATE ROLE options
fn merge_options(into: &mut models::RoleOptions, from: models::RoleOptions) {
    macro_rules! merge {
        ($($field:ident),+) => {
            $(if from.$field.is_some() {
                into.$field = from.$field;
            })+
        };
    }
    merge!(
        bypass_rls,
        connection_limit,
        create_db,
        create_role,
        inherit,
        login,
        replication,
        superuser
    );
}

/// The role of the last ALTER ... OWNER TO in an entry, if any
fn statement_owner(statements: &[Statement]) -> Option<&str> {
    statements
        .iter()
        .rev()
        .find_map(|statement| match statement {
            Statement::Owner(owner) => Some(owner.as_str()),
            _ => None,
        })
}

/// Drop REVOKE statements cancelled by an identical GRANT in the same
/// entry (pg_dump pairs `REVOKE ALL` with the explicit grants;
/// generate_project.py `_maybe_ignore_revoke`)
fn cancel_revokes(statements: Vec<Statement>) -> Vec<Statement> {
    let grants: Vec<Acl> = statements
        .iter()
        .filter_map(|s| match s {
            Statement::Acl(acl) if !acl.revoke => Some(acl.clone()),
            _ => None,
        })
        .collect();
    statements
        .into_iter()
        .filter(|statement| match statement {
            Statement::Acl(acl) if acl.revoke => !grants.iter().any(|g| {
                g.privileges == acl.privileges
                    && g.target == acl.target
                    && g.objects == acl.objects
                    && g.roles == acl.roles
                    && g.with_grant_option == acl.with_grant_option
            }),
            _ => true,
        })
        .collect()
}

/// The columns that CREATE TABLE ... PARTITION OF makes in a partition
/// from its parent: the name, type, NOT NULL, collation, default,
/// generation expression, storage and compression. The other column
/// properties stay with the parent. An identity stays with the parent
/// too: the partition uses the parent's sequence, and a partition that
/// declares the identity again makes a second sequence (or, with a
/// sequence name, makes the same sequence two times).
fn partition_columns(parent: &[models::Column]) -> Vec<models::Column> {
    parent
        .iter()
        .map(|c| models::Column {
            generated: c.generated.clone().filter(|g| {
                g.sequence_behavior.is_none() && g.sequence.is_none()
            }),
            not_null_constraint: None,
            check_constraint: None,
            statistics: None,
            options: None,
            comment: None,
            security_labels: None,
            ..c.clone()
        })
        .collect()
}

/// The `inherited` column of a partition with the column options that
/// CREATE TABLE ... PARTITION OF gives for it (`col WITH OPTIONS ...`)
fn with_column_options(
    inherited: &models::Column,
    options: &models::Column,
) -> models::Column {
    let mut column = options.clone();
    column.data_type.clone_from(&inherited.data_type);
    macro_rules! inherit {
        ($($field:ident),+) => {
            $(if column.$field.is_none() {
                column.$field.clone_from(&inherited.$field);
            })+
        };
    }
    inherit!(
        nullable,
        default,
        collation,
        generated,
        storage,
        compression
    );
    column
}

/// Set a table column's default expression. A column the table does
/// not declare locally is an inherited one — an inheritance child gets
/// its columns from its parents, so pg_dump has no column entry to
/// attach the default to and writes a standalone `ALTER TABLE ONLY`
/// instead; that default is kept in `column_defaults`
fn set_column_default(
    table: &mut models::Table,
    column: &str,
    default: Value,
) {
    match table
        .columns
        .iter_mut()
        .flatten()
        .find(|c| c.name == column)
    {
        Some(c) => c.default = Some(default),
        None => {
            let defaults = table.column_defaults.get_or_insert_default();
            let entry = models::ColumnDefault {
                column: column.to_string(),
                default,
            };
            match defaults.iter_mut().find(|d| d.column == column) {
                Some(existing) => *existing = entry,
                None => defaults.push(entry),
            }
        }
    }
}

/// Set a column attribute on a table column. A column the table does
/// not declare locally is an inherited one, and its statistics target
/// and storage are kept in `column_settings`. False when the model has
/// no place for the attribute.
fn set_column_attribute(
    table: &mut models::Table,
    column: &str,
    attribute: ddl::ColumnAttribute,
) -> bool {
    if let Some(c) = table
        .columns
        .iter_mut()
        .flatten()
        .find(|c| c.name == column)
    {
        match attribute {
            ddl::ColumnAttribute::Storage(v) => c.storage = Some(v),
            ddl::ColumnAttribute::Compression(v) => c.compression = Some(v),
            ddl::ColumnAttribute::Statistics(v) => c.statistics = Some(v),
            ddl::ColumnAttribute::Options(v) => {
                c.options.get_or_insert_default().extend(v);
            }
        }
        return true;
    }
    if !matches!(
        attribute,
        ddl::ColumnAttribute::Statistics(_) | ddl::ColumnAttribute::Storage(_)
    ) {
        return false;
    }
    let settings = table.column_settings.get_or_insert_default();
    let index = match settings.iter().position(|s| s.column == column) {
        Some(index) => index,
        None => {
            settings.push(models::ColumnSetting {
                column: column.to_string(),
                statistics: None,
                storage: None,
            });
            settings.len() - 1
        }
    };
    match attribute {
        ddl::ColumnAttribute::Statistics(v) => {
            settings[index].statistics = Some(v);
        }
        ddl::ColumnAttribute::Storage(v) => settings[index].storage = Some(v),
        _ => unreachable!("only statistics and storage reach here"),
    }
    true
}

/// The quoted value from a `SET name = 'value';` entry definition
fn set_value(defn: &str) -> Option<String> {
    let start = defn.find('\'')? + 1;
    let end = defn.rfind('\'')?;
    (end > start).then(|| defn[start..end].to_string())
}

/// Build an extension model from its entry; the schema comes from the
/// `WITH SCHEMA` clause of the definition
fn extension(entry: &libpgdump::Entry) -> models::Extension {
    let schema = entry.defn.as_deref().and_then(|defn| {
        let mut words = defn.split_whitespace().peekable();
        while let Some(word) = words.next() {
            if word.eq_ignore_ascii_case("schema")
                && let Some(schema) = words.peek()
            {
                return Some(
                    schema.trim_end_matches(';').trim_matches('"').to_string(),
                );
            }
        }
        None
    });
    models::Extension {
        name: entry.tag.clone().unwrap_or_default(),
        schema,
        version: None,
        cascade: None,
        comment: None,
    }
}

#[cfg(test)]
mod tests {
    use libpgdump::ObjectType as OT;
    use serde_json::json;

    use super::*;

    fn add(
        dump: &mut libpgdump::Dump,
        desc: OT,
        namespace: &str,
        tag: &str,
        defn: &str,
    ) {
        dump.add_entry(
            desc,
            Some(namespace),
            Some(tag),
            Some("postgres"),
            Some(defn),
            None,
            None,
            &[],
        )
        .expect("add_entry failed");
    }

    #[test]
    fn strip_trailing_removes_space_before_and_after_semicolons() {
        assert_eq!(strip_trailing("SELECT 1;\n"), "SELECT 1");
        assert_eq!(strip_trailing("SELECT 1 ;\n ; "), "SELECT 1");
        assert_eq!(strip_trailing("SELECT 1"), "SELECT 1");
    }

    fn fixture_dump() -> libpgdump::Dump {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(
            &mut dump,
            OT::Encoding,
            "",
            "ENCODING",
            "SET client_encoding = 'UTF8';",
        );
        add(
            &mut dump,
            OT::StdStrings,
            "",
            "STDSTRINGS",
            "SET standard_conforming_strings = 'on';",
        );
        add(&mut dump, OT::Schema, "", "test", "CREATE SCHEMA test;");
        add(
            &mut dump,
            OT::Acl,
            "",
            "SCHEMA test",
            "REVOKE ALL ON SCHEMA test FROM postgres;\n\
             GRANT ALL ON SCHEMA test TO postgres;\n\
             GRANT USAGE ON SCHEMA test TO PUBLIC;\n",
        );
        add(
            &mut dump,
            OT::Extension,
            "",
            "citext",
            "CREATE EXTENSION IF NOT EXISTS citext WITH SCHEMA public;",
        );
        add(
            &mut dump,
            OT::Comment,
            "",
            "EXTENSION citext",
            "COMMENT ON EXTENSION citext IS 'case-insensitive text';",
        );
        add(
            &mut dump,
            OT::Type,
            "test",
            "user_state",
            "CREATE TYPE test.user_state AS ENUM ('unverified', \
             'verified');",
        );
        add(
            &mut dump,
            OT::Domain,
            "test",
            "email_address",
            "CREATE DOMAIN test.email_address AS public.citext CHECK \
             (VALUE ~ '@');",
        );
        add(
            &mut dump,
            OT::Table,
            "test",
            "users",
            "CREATE TABLE test.users (\n\
             id uuid DEFAULT public.uuid_generate_v4() NOT NULL,\n\
             email public.citext NOT NULL,\n\
             locale text DEFAULT 'en-US'::text NOT NULL\n);",
        );
        add(
            &mut dump,
            OT::Constraint,
            "test",
            "users users_pkey",
            "ALTER TABLE ONLY test.users ADD CONSTRAINT users_pkey \
             PRIMARY KEY (id);",
        );
        add(
            &mut dump,
            OT::Index,
            "test",
            "users_unique_email",
            "CREATE UNIQUE INDEX users_unique_email ON test.users USING \
             btree (email);",
        );
        add(
            &mut dump,
            OT::Table,
            "test",
            "addresses",
            "CREATE TABLE test.addresses (\n\
             id uuid NOT NULL,\n\
             user_id uuid NOT NULL\n);",
        );
        add(
            &mut dump,
            OT::FkConstraint,
            "test",
            "addresses addresses_user_id_fkey",
            "ALTER TABLE ONLY test.addresses ADD CONSTRAINT \
             addresses_user_id_fkey FOREIGN KEY (user_id) REFERENCES \
             test.users(id) ON DELETE CASCADE;",
        );
        add(
            &mut dump,
            OT::Comment,
            "test",
            "TABLE users",
            "COMMENT ON TABLE test.users IS 'User records';",
        );
        add(
            &mut dump,
            OT::Comment,
            "test",
            "COLUMN users.email",
            "COMMENT ON COLUMN test.users.email IS 'Email address';",
        );
        add(
            &mut dump,
            OT::Sequence,
            "test",
            "user_id_seq",
            "CREATE SEQUENCE test.user_id_seq START WITH 1 INCREMENT \
             BY 1 CACHE 1;",
        );
        add(
            &mut dump,
            OT::SequenceOwnedBy,
            "test",
            "user_id_seq",
            "ALTER SEQUENCE test.user_id_seq OWNED BY test.users.id;",
        );
        add(
            &mut dump,
            OT::View,
            "test",
            "us_users",
            "CREATE VIEW test.us_users AS SELECT id FROM test.users \
             WHERE (locale = 'en-US'::text);",
        );
        add(
            &mut dump,
            OT::Function,
            "test",
            "set_last_modified()",
            "CREATE FUNCTION test.set_last_modified() RETURNS trigger \
             LANGUAGE plpgsql AS $$ BEGIN NEW.last_modified_at = \
             CURRENT_TIMESTAMP; RETURN NEW; END; $$;",
        );
        dump
    }

    fn assembled() -> Assembly {
        let mut assembly = Assembly::default();
        assembly.ingest(&fixture_dump()).unwrap();
        assembly
    }

    #[test]
    fn unwrap_body_removes_one_newline_at_each_end() {
        assert_eq!(unwrap_body("\nBEGIN\nEND;\n"), "BEGIN\nEND;");
        assert_eq!(unwrap_body("\n\nx\n\n"), "\nx\n");
        assert_eq!(unwrap_body("begin return 1; end"), "begin return 1; end");
        assert_eq!(unwrap_body("\nx"), "\nx");
    }

    #[test]
    fn function_comments_match_overloads() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "test", "CREATE SCHEMA test;");
        add(
            &mut dump,
            OT::Function,
            "test",
            "fn(a integer)",
            "CREATE FUNCTION test.fn(a integer) RETURNS integer \
             LANGUAGE sql AS $$ SELECT a $$;",
        );
        add(
            &mut dump,
            OT::Function,
            "test",
            "fn(a text)",
            "CREATE FUNCTION test.fn(a text) RETURNS text \
             LANGUAGE sql AS $$ SELECT a $$;",
        );
        add(
            &mut dump,
            OT::Comment,
            "test",
            "FUNCTION fn(a text)",
            "COMMENT ON FUNCTION test.fn(a text) IS 'text variant';",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert_eq!(assembly.functions.len(), 2);
        let data_type = |f: &models::Function| {
            f.parameters.as_ref().unwrap()[0].data_type.clone()
        };
        for function in &assembly.functions {
            match data_type(function).as_str() {
                "integer" => assert_eq!(function.comment, None),
                "text" => assert_eq!(
                    function.comment.as_deref(),
                    Some("text variant")
                ),
                other => panic!("unexpected parameter type {other}"),
            }
        }
    }

    /// A 1.x archive names an overload by its argument types only, so
    /// the comment does not match the identity, which has the names
    #[test]
    fn function_comments_match_overloads_by_types() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "test", "CREATE SCHEMA test;");
        add(
            &mut dump,
            OT::Function,
            "test",
            "fn(a integer)",
            "CREATE FUNCTION test.fn(a integer) RETURNS integer \
             LANGUAGE sql AS $$ SELECT a $$;",
        );
        add(
            &mut dump,
            OT::Function,
            "test",
            "fn(a integer, b timestamp with time zone)",
            "CREATE FUNCTION test.fn(a integer, \
             b timestamp with time zone) RETURNS integer \
             LANGUAGE sql AS $$ SELECT a $$;",
        );
        add(
            &mut dump,
            OT::Comment,
            "test",
            "FUNCTION fn(integer, timestamptz)",
            "COMMENT ON FUNCTION test.fn(integer, timestamptz) \
             IS 'two arguments';",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        let comments: Vec<_> = assembly
            .functions
            .iter()
            .map(|f| {
                (f.parameters.as_ref().unwrap().len(), f.comment.as_deref())
            })
            .collect();
        assert!(comments.contains(&(1, None)));
        assert!(comments.contains(&(2, Some("two arguments"))));
    }

    /// pg_dump writes the tablespace of an index in `SET
    /// default_tablespace` and in the TOC entry, never in the CREATE
    /// INDEX statement
    #[test]
    fn index_takes_the_tablespace_of_its_entry() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "test", "CREATE SCHEMA test;");
        add(
            &mut dump,
            OT::Table,
            "test",
            "t",
            "CREATE TABLE test.t (id integer, v integer, w integer);",
        );
        let in_space = dump
            .add_entry(
                OT::Index,
                Some("test"),
                Some("t_v_i"),
                Some("postgres"),
                Some("CREATE INDEX t_v_i ON test.t USING btree (v);"),
                None,
                None,
                &[],
            )
            .expect("add_entry failed");
        dump.get_entry_mut(in_space).unwrap().tablespace =
            Some("ts1".to_string());
        add(
            &mut dump,
            OT::Index,
            "test",
            "t_w_i",
            "CREATE INDEX t_w_i ON test.t USING btree (w);",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        let indexes = assembly.tables[0].indexes.as_ref().unwrap();
        let tablespace = |name: &str| {
            indexes
                .iter()
                .find(|i| i.name == name)
                .and_then(|i| i.tablespace.as_deref())
        };
        assert_eq!(tablespace("t_v_i"), Some("ts1"));
        assert_eq!(tablespace("t_w_i"), None);
    }

    #[test]
    fn procedure_comments_fall_back_to_the_name() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "test", "CREATE SCHEMA test;");
        add(
            &mut dump,
            OT::Procedure,
            "test",
            "archive(IN \"Days\" integer)",
            "CREATE PROCEDURE test.archive(IN \"Days\" integer) \
             LANGUAGE sql AS $$ SELECT 1 $$;",
        );
        // the quoted parameter name does not match the identity
        // signature, so the unambiguous name match applies
        add(
            &mut dump,
            OT::Comment,
            "test",
            "PROCEDURE archive(IN \"Days\" integer)",
            "COMMENT ON PROCEDURE test.archive(IN \"Days\" integer) \
             IS 'archives rows';",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert_eq!(assembly.procedures.len(), 1);
        assert_eq!(assembly.procedures[0].identity(), "archive(Days integer)");
        assert_eq!(
            assembly.procedures[0].comment.as_deref(),
            Some("archives rows")
        );
    }

    /// A routine with no arguments whose name has `(` gets `()` at the
    /// end of its name, so that the load reads `()` as its argument
    /// list and not the end of the name. A routine with arguments, and
    /// a name with no `(`, keep their names.
    #[test]
    fn empty_argument_list_follows_a_name_with_parentheses() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "test", "CREATE SCHEMA test;");
        let routines = [
            (
                OT::Function,
                "z(x)()",
                "FUNCTION test.\"z(x)\"() RETURNS integer",
            ),
            (
                OT::Function,
                "y(x)(integer)",
                "FUNCTION test.\"y(x)\"(integer) RETURNS integer",
            ),
            (OT::Function, "w()", "FUNCTION test.w() RETURNS integer"),
            (OT::Procedure, "p(y)()", "PROCEDURE test.\"p(y)\"()"),
        ];
        for (desc, tag, create) in routines {
            add(
                &mut dump,
                desc,
                "test",
                tag,
                &format!("CREATE {create} LANGUAGE sql AS $$ SELECT 1 $$;"),
            );
        }
        add(
            &mut dump,
            OT::Comment,
            "test",
            "FUNCTION \"z(x)\"()",
            "COMMENT ON FUNCTION test.\"z(x)\"() IS 'zero';",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        let names: Vec<&str> =
            assembly.functions.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, ["z(x)()", "y(x)", "w"]);
        assert_eq!(assembly.functions[0].comment.as_deref(), Some("zero"));
        assert_eq!(assembly.procedures[0].name, "p(y)()");
        for function in &assembly.functions {
            let base = crate::project::routine_base_name(
                &function.name,
                &function.parameters,
            );
            assert_eq!(base, function.name.trim_end_matches("()"));
        }
    }

    #[test]
    fn trigger_comments_attach_to_owning_table() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "test", "CREATE SCHEMA test;");
        add(
            &mut dump,
            OT::Table,
            "test",
            "users",
            "CREATE TABLE test.users (id uuid NOT NULL);",
        );
        add(
            &mut dump,
            OT::Function,
            "test",
            "set_last_modified()",
            "CREATE FUNCTION test.set_last_modified() RETURNS trigger \
             LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;",
        );
        add(
            &mut dump,
            OT::Trigger,
            "test",
            "users trg_last_modified",
            "CREATE TRIGGER trg_last_modified BEFORE UPDATE ON test.users \
             FOR EACH ROW EXECUTE FUNCTION test.set_last_modified();",
        );
        add(
            &mut dump,
            OT::Comment,
            "test",
            "TRIGGER trg_last_modified ON users",
            "COMMENT ON TRIGGER trg_last_modified ON test.users IS \
             'keeps last_modified_at fresh';",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        let table = assembly
            .tables
            .iter()
            .find(|t| t.name == "users")
            .expect("users table");
        let trigger = table
            .triggers
            .as_ref()
            .unwrap()
            .iter()
            .find(|t| t.name.as_deref() == Some("trg_last_modified"))
            .expect("trigger");
        assert_eq!(
            trigger.comment.as_deref(),
            Some("keeps last_modified_at fresh")
        );
    }

    /// A trigger on a view (an INSTEAD OF trigger) and its comment
    /// attach to the view. A trigger on a relation that pull does not
    /// know goes to remaining.yaml.
    #[test]
    fn view_triggers_attach_to_the_view() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "test", "CREATE SCHEMA test;");
        add(
            &mut dump,
            OT::View,
            "test",
            "v",
            "CREATE VIEW test.v AS SELECT 1 AS id;",
        );
        add(
            &mut dump,
            OT::Trigger,
            "test",
            "v v_ins",
            "CREATE TRIGGER v_ins INSTEAD OF INSERT ON test.v \
             FOR EACH ROW EXECUTE FUNCTION test.f();",
        );
        add(
            &mut dump,
            OT::Comment,
            "test",
            "TRIGGER v_ins ON v",
            "COMMENT ON TRIGGER v_ins ON test.v IS 'redirects inserts';",
        );
        add(
            &mut dump,
            OT::Trigger,
            "test",
            "missing t",
            "CREATE TRIGGER t AFTER INSERT ON test.missing \
             FOR EACH ROW EXECUTE FUNCTION test.f();",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        let triggers = assembly.views[0].triggers.as_deref().unwrap();
        assert_eq!(triggers.len(), 1);
        assert_eq!(triggers[0].name.as_deref(), Some("v_ins"));
        assert_eq!(triggers[0].when.as_deref(), Some("INSTEAD OF"));
        assert_eq!(triggers[0].comment.as_deref(), Some("redirects inserts"));
        assert_eq!(assembly.remaining.len(), 1);
        assert_eq!(assembly.remaining[0].tag.as_deref(), Some("missing t"));
    }

    #[test]
    fn row_security_and_policies_fold_into_their_table() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "test", "CREATE SCHEMA test;");
        // pg_dump writes FORCE inside the TABLE entry itself
        add(
            &mut dump,
            OT::Table,
            "test",
            "notes",
            "CREATE TABLE test.notes (id int);\n\n\
             ALTER TABLE ONLY test.notes FORCE ROW LEVEL SECURITY;",
        );
        add(
            &mut dump,
            OT::Table,
            "test",
            "plain",
            "CREATE TABLE test.plain (id int);",
        );
        add(
            &mut dump,
            OT::RowSecurity,
            "test",
            "notes",
            "ALTER TABLE test.notes ENABLE ROW LEVEL SECURITY;",
        );
        add(
            &mut dump,
            OT::Policy,
            "test",
            "notes own",
            "CREATE POLICY own ON test.notes USING ((id = 1));",
        );
        add(
            &mut dump,
            OT::Comment,
            "test",
            "POLICY own ON notes",
            "COMMENT ON POLICY own ON test.notes IS 'mine';",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert!(assembly.remaining.is_empty(), "{:?}", assembly.remaining);
        let table = |name: &str| {
            assembly
                .tables
                .iter()
                .find(|t| t.name == name)
                .expect("table")
                .clone()
        };
        let notes = table("notes");
        assert_eq!(
            notes.row_level_security,
            Some(models::RowLevelSecurity {
                enabled: true,
                forced: Some(true),
            })
        );
        let policies = notes.policies.expect("policies");
        assert_eq!(policies[0].using.as_deref(), Some("(id = 1)"));
        assert_eq!(policies[0].comment.as_deref(), Some("mine"));
        // every pulled table states its row security, so deploy manages
        // it rather than reading the absence as unmanaged
        assert_eq!(
            table("plain").row_level_security,
            Some(models::RowLevelSecurity::default())
        );
    }

    #[test]
    fn catalog_objects_fold_their_alters_and_comments() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "s", "CREATE SCHEMA s;");
        let entries = [
            (
                OT::Aggregate,
                "s",
                "total(integer)",
                "CREATE AGGREGATE s.total(integer) (SFUNC = int4pl, \
                 STYPE = integer);",
            ),
            (
                OT::Comment,
                "s",
                "AGGREGATE total(integer)",
                "COMMENT ON AGGREGATE s.total(integer) IS 'sums';",
            ),
            (
                OT::Aggregate,
                "s",
                "named(integer, integer)",
                "CREATE AGGREGATE s.named(\"Weird Name\" integer, \
                 other integer) (SFUNC = s.f, STYPE = integer);",
            ),
            (
                OT::Comment,
                "s",
                "AGGREGATE named(\"Weird Name\" integer, other integer)",
                "COMMENT ON AGGREGATE s.named(\"Weird Name\" integer, \
                 other integer) IS 'named';",
            ),
            (
                OT::Cast,
                "",
                "CAST (s.pair AS text)",
                "CREATE CAST (s.pair AS text) WITH INOUT;",
            ),
            (
                OT::Comment,
                "",
                "CAST (s.pair AS text)",
                "COMMENT ON CAST (s.pair AS text) IS 'as text';",
            ),
            (
                OT::EventTrigger,
                "",
                "et",
                "CREATE EVENT TRIGGER et ON sql_drop EXECUTE FUNCTION f();\n\n\
                 ALTER EVENT TRIGGER et DISABLE;",
            ),
            (
                OT::Publication,
                "",
                "pub",
                "CREATE PUBLICATION pub WITH (publish = 'insert');",
            ),
            (
                OT::PublicationTable,
                "s",
                "pub t",
                "ALTER PUBLICATION pub ADD TABLE ONLY s.t;",
            ),
            (
                OT::PublicationTablesInSchema,
                "s",
                "pub s",
                "ALTER PUBLICATION pub ADD TABLES IN SCHEMA s;",
            ),
            (
                OT::TextSearchConfiguration,
                "s",
                "cfg",
                "CREATE TEXT SEARCH CONFIGURATION s.cfg (\n    \
                 PARSER = pg_catalog.\"default\" );\n\n\
                 ALTER TEXT SEARCH CONFIGURATION s.cfg\n    \
                 ADD MAPPING FOR word WITH simple;",
            ),
        ];
        for (desc, namespace, tag, defn) in entries {
            add(&mut dump, desc, namespace, tag, defn);
        }
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert!(assembly.remaining.is_empty(), "{:?}", assembly.remaining);
        assert_eq!(assembly.aggregates[0].comment.as_deref(), Some("sums"));
        // pg_dump names the arguments in the comment's signature
        assert_eq!(assembly.aggregates[1].comment.as_deref(), Some("named"));
        assert_eq!(assembly.casts[0].comment.as_deref(), Some("as text"));
        assert_eq!(
            assembly.event_triggers[0].enabled.as_deref(),
            Some("DISABLED")
        );
        assert_eq!(
            assembly.event_triggers[0].owner.as_deref(),
            Some("postgres")
        );
        let publication = &assembly.publications[0];
        assert_eq!(publication.tables.as_ref().unwrap()[0].name(), "s.t");
        assert_eq!(publication.schemas, Some(vec![String::from("s")]));
        let configuration =
            &assembly.text_search[0].configurations.as_ref().unwrap()[0];
        assert_eq!(
            configuration.mappings.as_ref().unwrap()["word"],
            vec![String::from("simple")]
        );
    }

    /// An entry that carries ALTER ... OWNER TO after its CREATE (as
    /// pglifecycle 1.x wrote them) is modeled whole, and the statement
    /// gives the owner: it is more specific than the TOC owner
    #[test]
    fn owner_statement_in_entry_sets_owner() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        let entries = [
            (
                OT::Function,
                "f()",
                "CREATE FUNCTION s.f() RETURNS integer\n    \
                 LANGUAGE sql AS $$ SELECT 1 $$;\n\n\
                 ALTER FUNCTION s.f() OWNER TO alice;",
            ),
            (
                OT::MaterializedView,
                "mv",
                "CREATE MATERIALIZED VIEW s.mv AS SELECT 1 AS a;\n\n\
                 ALTER TABLE IF EXISTS s.mv OWNER TO postgres;",
            ),
            (
                OT::MaterializedView,
                "mv2",
                "CREATE MATERIALIZED VIEW s.mv2 AS SELECT 1 AS a;\n\n\
                 ALTER MATERIALIZED VIEW s.mv2 OWNER TO \"Bob\";",
            ),
        ];
        for (desc, tag, defn) in entries {
            dump.add_entry(
                desc,
                Some("s"),
                Some(tag),
                Some("postgres"),
                Some(defn),
                None,
                None,
                &[],
            )
            .expect("add_entry failed");
        }
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert!(assembly.remaining.is_empty(), "{:?}", assembly.remaining);
        assert_eq!(assembly.functions[0].owner, "alice");
        assert_eq!(assembly.materialized_views[0].owner, "postgres");
        assert_eq!(assembly.materialized_views[1].owner, "Bob");
    }

    /// An event trigger entry with no owner gives no owner, thus
    /// deploy does not set one
    #[test]
    fn event_trigger_without_entry_owner_has_no_owner() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        dump.add_entry(
            OT::EventTrigger,
            Some(""),
            Some("et"),
            None,
            Some("CREATE EVENT TRIGGER et ON sql_drop EXECUTE FUNCTION f();"),
            None,
            None,
            &[],
        )
        .expect("add_entry failed");
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert_eq!(assembly.event_triggers[0].owner, None);
    }

    /// A comment on a constraint of a domain goes to that constraint: a
    /// CHECK by its name, a NOT VALID CHECK of its own entry, and a NOT
    /// NULL with no name by the name that PostgreSQL makes for it
    #[test]
    fn domain_constraint_comments_attach() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(
            &mut dump,
            OT::Domain,
            "s",
            "d",
            "CREATE DOMAIN s.d AS integer NOT NULL \
             CONSTRAINT d_check CHECK ((VALUE > 0));",
        );
        add(
            &mut dump,
            OT::CheckConstraint,
            "s",
            "d nv",
            "ALTER DOMAIN s.d ADD CONSTRAINT nv CHECK ((VALUE < 9)) \
             NOT VALID;",
        );
        for (name, comment) in
            [("d_check", "a"), ("d_not_null", "b"), ("nv", "c")]
        {
            add(
                &mut dump,
                OT::Comment,
                "s",
                &format!("CONSTRAINT {name} ON DOMAIN d"),
                &format!(
                    "COMMENT ON CONSTRAINT {name} ON DOMAIN s.d \
                     IS '{comment}';"
                ),
            );
        }
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert!(assembly.remaining.is_empty());
        let comments: Vec<_> = assembly.domains[0]
            .check_constraints
            .iter()
            .flatten()
            .map(|c| c.comment.as_deref())
            .collect();
        assert_eq!(comments, [Some("b"), Some("a"), Some("c")]);
    }

    /// A comment the model has no place for keeps its entry, so the
    /// pull fails instead of losing it
    #[test]
    fn unmatched_comment_is_kept_as_remaining() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "s", "CREATE SCHEMA s;");
        add(&mut dump, OT::Table, "s", "t", "CREATE TABLE s.t (id int);");
        add(
            &mut dump,
            OT::Comment,
            "s",
            "RULE r ON t",
            "COMMENT ON RULE r ON s.t IS 'a rule';",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert_eq!(assembly.remaining.len(), 1);
        assert_eq!(assembly.remaining[0].desc, "COMMENT");
    }

    /// A comment on a column of a view or a materialized view goes into
    /// its `columns`, which name each column that the query gives
    #[test]
    fn view_column_comments_go_to_the_view() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "s", "CREATE SCHEMA s;");
        add(
            &mut dump,
            OT::View,
            "s",
            "v",
            "CREATE VIEW s.v AS SELECT t.a, (t.a + 1) AS \"?column?\", \
             t.\"Mixed\" FROM s.t;",
        );
        add(
            &mut dump,
            OT::MaterializedView,
            "s",
            "m",
            "CREATE MATERIALIZED VIEW s.m AS SELECT 1 AS b WITH NO DATA;",
        );
        add(
            &mut dump,
            OT::Comment,
            "s",
            "COLUMN v.Mixed",
            "COMMENT ON COLUMN s.v.\"Mixed\" IS 'view column';",
        );
        add(
            &mut dump,
            OT::Comment,
            "s",
            "COLUMN v.?column?",
            "COMMENT ON COLUMN s.v.\"?column?\" IS 'expression';",
        );
        add(
            &mut dump,
            OT::Comment,
            "s",
            "COLUMN m.b",
            "COMMENT ON COLUMN s.m.b IS 'matview column';",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert!(assembly.remaining.is_empty());
        let detailed =
            |name: &str, comment: &str| models::ViewColumn::Detailed {
                name: name.into(),
                comment: Some(comment.into()),
                security_labels: None,
            };
        assert_eq!(
            assembly.views[0].columns,
            Some(vec![
                models::ViewColumn::Name("a".into()),
                detailed("?column?", "expression"),
                detailed("Mixed", "view column"),
            ])
        );
        assert_eq!(
            assembly.materialized_views[0].columns,
            Some(vec![detailed("b", "matview column")])
        );
    }

    /// A comment on a view column goes to `remaining.yaml` when the
    /// query does not give the name of each column, or no column has
    /// the name. The view then has no `columns`.
    #[test]
    fn unnamed_view_column_comments_remain() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "s", "CREATE SCHEMA s;");
        add(
            &mut dump,
            OT::View,
            "s",
            "v",
            "CREATE VIEW s.v AS SELECT t.a + 1, t.b FROM s.t;",
        );
        add(
            &mut dump,
            OT::View,
            "s",
            "w",
            "CREATE VIEW s.w AS SELECT t.a FROM s.t;",
        );
        add(
            &mut dump,
            OT::Comment,
            "s",
            "COLUMN v.b",
            "COMMENT ON COLUMN s.v.b IS 'unnamed sibling';",
        );
        add(
            &mut dump,
            OT::Comment,
            "s",
            "COLUMN w.z",
            "COMMENT ON COLUMN s.w.z IS 'no such column';",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert_eq!(assembly.remaining.len(), 2);
        assert!(assembly.views.iter().all(|v| v.columns.is_none()));
    }

    /// A comment on a foreign data wrapper or a server goes to the
    /// comment of that object
    #[test]
    fn fdw_and_server_comments_attach() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(
            &mut dump,
            OT::ForeignDataWrapper,
            "",
            "w",
            "CREATE FOREIGN DATA WRAPPER w;",
        );
        add(
            &mut dump,
            OT::Server,
            "",
            "s",
            "CREATE SERVER s FOREIGN DATA WRAPPER w;",
        );
        add(
            &mut dump,
            OT::Comment,
            "",
            "FOREIGN DATA WRAPPER w",
            "COMMENT ON FOREIGN DATA WRAPPER w IS 'a wrapper';",
        );
        add(
            &mut dump,
            OT::Comment,
            "",
            "SERVER s",
            "COMMENT ON SERVER s IS 'a server';",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert!(assembly.remaining.is_empty());
        assert_eq!(
            assembly.foreign_data_wrappers[0].comment.as_deref(),
            Some("a wrapper")
        );
        assert_eq!(assembly.servers[0].comment.as_deref(), Some("a server"));
    }

    #[test]
    fn type_attribute_comment_attaches_to_attribute() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "s", "CREATE SCHEMA s;");
        add(
            &mut dump,
            OT::Type,
            "s",
            "pair",
            "CREATE TYPE s.pair AS (a integer, b text);",
        );
        add(
            &mut dump,
            OT::Comment,
            "s",
            "COLUMN pair.b",
            "COMMENT ON COLUMN s.pair.b IS 'the second';",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert!(assembly.remaining.is_empty(), "{:?}", assembly.remaining);
        let columns = assembly.types[0].columns.as_ref().unwrap();
        assert_eq!(columns[0].comment, None);
        assert_eq!(columns[1].comment.as_deref(), Some("the second"));
    }

    /// A `.` in the schema name does not split the type name
    #[test]
    fn type_attribute_comment_with_dotted_schema() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(
            &mut dump,
            OT::Schema,
            "",
            "tenant.eu",
            "CREATE SCHEMA \"tenant.eu\";",
        );
        add(
            &mut dump,
            OT::Type,
            "tenant.eu",
            "pair",
            "CREATE TYPE \"tenant.eu\".pair AS (a integer, b text);",
        );
        add(
            &mut dump,
            OT::Comment,
            "tenant.eu",
            "COLUMN pair.b",
            "COMMENT ON COLUMN \"tenant.eu\".pair.b IS 'the second';",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert!(assembly.remaining.is_empty(), "{:?}", assembly.remaining);
        let columns = assembly.types[0].columns.as_ref().unwrap();
        assert_eq!(columns[1].comment.as_deref(), Some("the second"));
    }

    /// `"a.b".c` and `a."b.c"` join to the same name: the TOC
    /// namespace picks the recipient, for types and for tables
    #[test]
    fn column_comment_keeps_identifier_boundaries() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "a", "CREATE SCHEMA a;");
        add(&mut dump, OT::Schema, "", "a.b", "CREATE SCHEMA \"a.b\";");
        add(
            &mut dump,
            OT::Type,
            "a.b",
            "c",
            "CREATE TYPE \"a.b\".c AS (x integer);",
        );
        add(
            &mut dump,
            OT::Type,
            "a",
            "b.c",
            "CREATE TYPE a.\"b.c\" AS (x integer);",
        );
        add(
            &mut dump,
            OT::Type,
            "a.b",
            "d",
            "CREATE TYPE \"a.b\".d AS (x integer);",
        );
        add(
            &mut dump,
            OT::Table,
            "a",
            "b.d",
            "CREATE TABLE a.\"b.d\" (x integer);",
        );
        add(
            &mut dump,
            OT::Comment,
            "a",
            "COLUMN \"b.c\".x",
            "COMMENT ON COLUMN a.\"b.c\".x IS 'type a.b.c';",
        );
        add(
            &mut dump,
            OT::Comment,
            "a.b",
            "COLUMN c.x",
            "COMMENT ON COLUMN \"a.b\".c.x IS 'type a.b . c';",
        );
        add(
            &mut dump,
            OT::Comment,
            "a.b",
            "COLUMN d.x",
            "COMMENT ON COLUMN \"a.b\".d.x IS 'type d';",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert!(assembly.remaining.is_empty(), "{:?}", assembly.remaining);
        let comment = |schema: &str, name: &str| {
            let t = assembly
                .types
                .iter()
                .find(|t| t.schema == schema && t.name == name)
                .unwrap();
            t.columns.as_ref().unwrap()[0].comment.clone()
        };
        assert_eq!(comment("a", "b.c").as_deref(), Some("type a.b.c"));
        assert_eq!(comment("a.b", "c").as_deref(), Some("type a.b . c"));
        assert_eq!(comment("a.b", "d").as_deref(), Some("type d"));
        let table = &assembly.tables[0];
        assert_eq!(table.columns.as_ref().unwrap()[0].comment, None);
    }

    #[test]
    fn set_default_attaches_to_existing_column() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "test", "CREATE SCHEMA test;");
        add(
            &mut dump,
            OT::Sequence,
            "test",
            "t_id_seq",
            "CREATE SEQUENCE test.t_id_seq START WITH 1 INCREMENT BY 1 \
             CACHE 1;",
        );
        add(
            &mut dump,
            OT::Table,
            "test",
            "t",
            "CREATE TABLE test.t (id bigint NOT NULL);",
        );
        add(
            &mut dump,
            OT::Default,
            "test",
            "t id",
            "ALTER TABLE ONLY test.t ALTER COLUMN id SET DEFAULT \
             nextval('test.t_id_seq'::regclass);",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        let table = assembly
            .tables
            .iter()
            .find(|t| t.name == "t")
            .expect("t table");
        let column = table
            .columns
            .as_ref()
            .unwrap()
            .iter()
            .find(|c| c.name == "id")
            .expect("id column");
        assert_eq!(
            column.default,
            Some(json!("nextval('test.t_id_seq'::regclass)"))
        );
    }

    #[test]
    fn deferred_default_attaches_after_table_is_ingested() {
        // exercise the deferred-default retry path directly: the SET
        // DEFAULT statement arrives before its table has been ingested
        let mut assembly = Assembly::default();
        assembly.deferred_defaults.push((
            QualifiedName {
                schema: Some("test".into()),
                name: "t".into(),
            },
            "id".into(),
            json!("nextval('test.t_id_seq'::regclass)"),
        ));
        assembly.tables.push(models::Table {
            name: "t".into(),
            schema: "test".into(),
            owner: String::new(),
            column_defaults: None,
            column_settings: None,
            sql: None,
            unlogged: None,
            from_type: None,
            parents: None,
            like_table: None,
            columns: Some(vec![models::Column {
                name: "id".into(),
                data_type: "bigint".into(),
                nullable: Some(false),
                not_null_constraint: None,
                default: None,
                collation: None,
                check_constraint: None,
                generated: None,
                storage: None,
                compression: None,
                statistics: None,
                options: None,
                comment: None,
                security_labels: None,
            }]),
            indexes: None,
            primary_key: None,
            check_constraints: None,
            not_null_constraints: None,
            unique_constraints: None,
            foreign_keys: None,
            exclude_constraints: None,
            constraint_comments: None,
            triggers: None,
            rules: None,
            row_level_security: None,
            replica_identity: None,
            cluster_on: None,
            policies: None,
            partition: None,
            partitions: None,
            access_method: None,
            storage_parameters: None,
            tablespace: None,
            index_tablespace: None,
            server: None,
            options: None,
            comment: None,
            security_labels: None,
        });
        assembly.table_index.insert(("test".into(), "t".into()), 0);
        assembly.apply_deferred_defaults();
        assert_eq!(
            assembly.tables[0].columns.as_ref().unwrap()[0].default,
            Some(json!("nextval('test.t_id_seq'::regclass)"))
        );
    }

    /// An inheritance child has no column entry for a column it
    /// inherits, so pg_dump's standalone `ALTER TABLE ONLY ... SET
    /// DEFAULT` is kept at the table level instead of being dropped
    #[test]
    fn default_on_an_inherited_column_is_kept() {
        let mut table: models::Table = serde_json::from_value(json!({
            "name": "child",
            "schema": "test",
            "owner": "postgres",
            "parents": ["test.parent"],
        }))
        .unwrap();
        set_column_default(&mut table, "recorded_at", json!("now()"));
        // a second statement for the same column replaces the first
        set_column_default(
            &mut table,
            "recorded_at",
            json!("CURRENT_TIMESTAMP"),
        );
        assert_eq!(
            table.column_defaults,
            Some(vec![models::ColumnDefault {
                column: String::from("recorded_at"),
                default: json!("CURRENT_TIMESTAMP"),
            }])
        );
    }

    /// An inheritance child has no column entry for a column it
    /// inherits, so pg_dump's `ALTER TABLE ONLY ... SET STATISTICS`
    /// and `SET STORAGE` on that column are kept at the table level
    #[test]
    fn settings_on_an_inherited_column_are_kept() {
        let mut table: models::Table = serde_json::from_value(json!({
            "name": "child",
            "schema": "test",
            "owner": "postgres",
            "parents": ["test.parent"],
            "columns": [{"name": "d", "data_type": "integer"}],
        }))
        .unwrap();
        for (column, attribute) in [
            ("a", ddl::ColumnAttribute::Statistics(500)),
            ("b", ddl::ColumnAttribute::Storage("EXTERNAL".into())),
            ("a", ddl::ColumnAttribute::Storage("MAIN".into())),
            ("d", ddl::ColumnAttribute::Statistics(100)),
        ] {
            assert!(set_column_attribute(&mut table, column, attribute));
        }
        // compression on an inherited column has no place in the model
        assert!(!set_column_attribute(
            &mut table,
            "a",
            ddl::ColumnAttribute::Compression("lz4".into()),
        ));
        assert_eq!(
            table.column_settings,
            Some(vec![
                models::ColumnSetting {
                    column: String::from("a"),
                    statistics: Some(500),
                    storage: Some(String::from("MAIN")),
                },
                models::ColumnSetting {
                    column: String::from("b"),
                    statistics: None,
                    storage: Some(String::from("EXTERNAL")),
                },
            ])
        );
        assert_eq!(table.columns.unwrap()[0].statistics, Some(100));
    }

    #[test]
    fn ingests_project_settings() {
        let assembly = assembled();
        assert_eq!(assembly.dbname, "fixtures");
    }

    #[test]
    fn ingests_extension_with_comment() {
        let assembly = assembled();
        assert_eq!(assembly.extensions.len(), 1);
        let extension = &assembly.extensions[0];
        assert_eq!(extension.name, "citext");
        assert_eq!(extension.schema.as_deref(), Some("public"));
        assert_eq!(
            extension.comment.as_deref(),
            Some("case-insensitive text")
        );
    }

    #[test]
    fn ingests_schema_objects() {
        let assembly = assembled();
        assert_eq!(assembly.schemas.len(), 1);
        assert_eq!(assembly.schemas[0].owner, "postgres");
        assert_eq!(assembly.domains.len(), 1);
        assert_eq!(assembly.types.len(), 1);
        assert_eq!(
            assembly.types[0].enum_values,
            Some(vec!["unverified".into(), "verified".into()])
        );
        assert_eq!(assembly.views.len(), 1);
        assert_eq!(assembly.functions.len(), 1);
        assert!(assembly.remaining.is_empty());
    }

    /// An operator that a routine's archive entry depends on is named
    /// with its argument types, which pg_dump's tag does not have
    #[test]
    fn routines_name_an_operator_with_its_argument_types() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        let mut entry = |desc, tag, defn, deps: &[i32]| {
            dump.add_entry(
                desc,
                Some("test"),
                Some(tag),
                Some("postgres"),
                Some(defn),
                None,
                None,
                deps,
            )
            .expect("add_entry failed")
        };
        let binary = entry(
            OT::Operator,
            "=~=",
            "CREATE OPERATOR test.=~= (\n    FUNCTION = test.same,\n    \
             LEFTARG = integer,\n    RIGHTARG = integer\n);",
            &[],
        );
        let prefix = entry(
            OT::Operator,
            "!!!",
            "CREATE OPERATOR test.!!! (\n    FUNCTION = int8um,\n    \
             RIGHTARG = bigint\n);",
            &[],
        );
        entry(
            OT::Function,
            "uses(integer, integer)",
            "CREATE FUNCTION test.uses(a integer, b integer) RETURNS \
             boolean LANGUAGE sql RETURN (a OPERATOR(test.=~=) b) AND \
             (OPERATOR(test.!!!) 1::bigint < 0);",
            &[binary, prefix],
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        let parent = |tag: &str| RoutineParent {
            key: "operators",
            schema: String::from("test"),
            tag: tag.to_string(),
        };
        assert_eq!(
            assembly.function_dependencies,
            vec![vec![
                parent("=~=(integer, integer)"),
                parent("!!!(NONE, bigint)")
            ]]
        );
    }

    /// A function or procedure keeps the functions and relations that
    /// its archive entry depends on, named as the entries are tagged,
    /// but not its schema
    #[test]
    fn routines_keep_their_archive_dependencies() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        let mut entry = |desc, namespace, tag, defn, deps: &[i32]| {
            dump.add_entry(
                desc,
                Some(namespace),
                Some(tag),
                Some("postgres"),
                Some(defn),
                None,
                None,
                deps,
            )
            .expect("add_entry failed")
        };
        let schema = entry(OT::Schema, "", "test", "CREATE SCHEMA test;", &[]);
        let table = entry(
            OT::Table,
            "test",
            "t",
            "CREATE TABLE test.t (id integer);",
            &[schema],
        );
        let callee = entry(
            OT::Function,
            "test",
            "z(integer)",
            "CREATE FUNCTION test.z(n integer) RETURNS integer \
             LANGUAGE sql RETURN n;",
            &[schema],
        );
        entry(
            OT::Function,
            "test",
            "a()",
            "CREATE FUNCTION test.a() RETURNS bigint LANGUAGE sql \
             RETURN (SELECT count(*) + test.z(1) FROM test.t);",
            &[schema, callee, table],
        );
        entry(
            OT::Procedure,
            "test",
            "p()",
            "CREATE PROCEDURE test.p() LANGUAGE sql \
             BEGIN ATOMIC SELECT test.z(1); END;",
            &[callee, schema],
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        let parent = |key, tag: &str| RoutineParent {
            key,
            schema: String::from("test"),
            tag: tag.to_string(),
        };
        assert_eq!(
            assembly.function_dependencies,
            vec![
                vec![],
                vec![parent("functions", "z(integer)"), parent("tables", "t")],
            ]
        );
        assert_eq!(
            assembly.procedure_dependencies,
            vec![vec![parent("functions", "z(integer)")]]
        );
    }

    #[test]
    fn merges_table_children() {
        let assembly = assembled();
        let users = assembly
            .tables
            .iter()
            .find(|t| t.name == "users")
            .expect("users table");
        assert!(users.primary_key.is_some());
        assert_eq!(users.indexes.as_ref().map(Vec::len), Some(1));
        assert_eq!(users.comment.as_deref(), Some("User records"));
        let email = users
            .columns
            .iter()
            .flatten()
            .find(|c| c.name == "email")
            .expect("email column");
        assert_eq!(email.comment.as_deref(), Some("Email address"));
        let addresses = assembly
            .tables
            .iter()
            .find(|t| t.name == "addresses")
            .expect("addresses table");
        let fks = addresses.foreign_keys.as_ref().expect("foreign keys");
        assert_eq!(fks[0].name, "addresses_user_id_fkey");
        assert_eq!(fks[0].on_delete.as_deref(), Some("CASCADE"));
    }

    #[test]
    fn merges_partition_children() {
        // the child entry (events_2024) sorts before its parent
        // (events) in this dump; the fold after the entry loop finds
        // the parent all the same
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "test", "CREATE SCHEMA test;");
        add(
            &mut dump,
            OT::Table,
            "test",
            "events_2024",
            "CREATE TABLE test.events_2024 PARTITION OF test.events \
             FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');",
        );
        add(
            &mut dump,
            OT::Table,
            "test",
            "events",
            "CREATE TABLE test.events (id bigint, ts timestamp) \
             PARTITION BY RANGE (ts);",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert_eq!(assembly.tables.len(), 1);
        let events = &assembly.tables[0];
        assert_eq!(events.name, "events");
        let partitions = events.partitions.as_ref().expect("partitions");
        assert_eq!(partitions.len(), 1);
        assert_eq!(partitions[0].name, "events_2024");
        assert_eq!(
            partitions[0].for_values_from,
            Some(serde_json::json!("2024-01-01"))
        );
    }

    #[test]
    fn keeps_partition_of_children_with_own_properties() {
        // a PARTITION OF child is a table like an attached one: entries
        // that follow it (an index, a comment) find it, and one with
        // properties of its own stays a table, attached to its parent
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "test", "CREATE SCHEMA test;");
        add(
            &mut dump,
            OT::Table,
            "test",
            "events",
            "CREATE TABLE test.events (id bigint NOT NULL, ts timestamp) \
             PARTITION BY RANGE (ts);",
        );
        add(
            &mut dump,
            OT::Table,
            "test",
            "events_2024",
            "CREATE TABLE test.events_2024 PARTITION OF test.events \
             FOR VALUES FROM ('2024-01-01') TO ('2025-01-01') \
             WITH (fillfactor=90);",
        );
        add(
            &mut dump,
            OT::Table,
            "test",
            "events_default",
            "CREATE TABLE test.events_default PARTITION OF test.events \
             DEFAULT;",
        );
        add(
            &mut dump,
            OT::Index,
            "test",
            "events_2024_id",
            "CREATE UNIQUE INDEX events_2024_id ON test.events_2024 \
             USING btree (id);",
        );
        add(
            &mut dump,
            OT::Comment,
            "test",
            "TABLE events_default",
            "COMMENT ON TABLE test.events_default IS 'Other events';",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert!(assembly.remaining.is_empty(), "{:?}", assembly.remaining);
        let names: Vec<_> =
            assembly.tables.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(names, ["events", "events_2024"]);
        let child = &assembly.tables[1];
        assert_eq!(child.indexes.as_ref().map(Vec::len), Some(1));
        assert_eq!(
            child
                .storage_parameters
                .as_ref()
                .map(|p| p["fillfactor"].clone()),
            Some(serde_json::json!("90"))
        );
        let columns: Vec<_> = child
            .columns
            .iter()
            .flatten()
            .map(|c| (c.name.as_str(), c.nullable))
            .collect();
        assert_eq!(columns, [("id", Some(false)), ("ts", None)]);
        let partitions = assembly.tables[0].partitions.as_ref().unwrap();
        assert_eq!(partitions[0].name, "events_2024");
        assert_eq!(partitions[0].attached, Some(true));
        assert_eq!(partitions[1].name, "events_default");
        assert_eq!(partitions[1].attached, None);
        assert_eq!(partitions[1].default, Some(true));
        assert_eq!(partitions[1].comment.as_deref(), Some("Other events"));
    }

    #[test]
    fn partition_of_children_get_all_parent_columns() {
        // a column option on a PARTITION OF child changes the inherited
        // column, and a COMMENT ON COLUMN that follows the child finds
        // an inherited column
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "test", "CREATE SCHEMA test;");
        add(
            &mut dump,
            OT::Table,
            "test",
            "p",
            "CREATE TABLE test.p (id integer NOT NULL, note text) \
             PARTITION BY LIST (id);",
        );
        add(
            &mut dump,
            OT::Table,
            "test",
            "c",
            "CREATE TABLE test.c PARTITION OF test.p \
             (id WITH OPTIONS DEFAULT 7) DEFAULT;",
        );
        add(
            &mut dump,
            OT::Table,
            "test",
            "d",
            "CREATE TABLE test.d PARTITION OF test.p FOR VALUES IN (1);",
        );
        add(
            &mut dump,
            OT::Comment,
            "test",
            "COLUMN d.note",
            "COMMENT ON COLUMN test.d.note IS 'A note';",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert!(assembly.remaining.is_empty(), "{:?}", assembly.remaining);
        let names: Vec<_> =
            assembly.tables.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(names, ["p", "c", "d"]);
        let columns = |i: usize| -> Vec<_> {
            assembly.tables[i]
                .columns
                .iter()
                .flatten()
                .map(|c| {
                    (
                        c.name.clone(),
                        c.data_type.clone(),
                        c.default.clone(),
                        c.comment.clone(),
                    )
                })
                .collect()
        };
        let text = |s: &str| String::from(s);
        assert_eq!(
            columns(1),
            [
                (text("id"), text("integer"), Some(json!("7")), None),
                (text("note"), text("text"), None, None),
            ]
        );
        assert_eq!(
            columns(2),
            [
                (text("id"), text("integer"), None, None),
                (text("note"), text("text"), None, Some(text("A note"))),
            ]
        );
    }

    #[test]
    fn partition_of_children_before_their_parents() {
        // a leaf that comes before its parent, a PARTITION OF child
        // too, gets all the columns; the identity stays on the root,
        // because the partitions use its sequence
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "test", "CREATE SCHEMA test;");
        add(
            &mut dump,
            OT::Table,
            "test",
            "l",
            "CREATE TABLE test.l PARTITION OF test.m \
             FOR VALUES IN (1) WITH (fillfactor=90);",
        );
        add(
            &mut dump,
            OT::Table,
            "test",
            "m",
            "CREATE TABLE test.m PARTITION OF test.p \
             FOR VALUES IN (1) PARTITION BY LIST (id);",
        );
        add(
            &mut dump,
            OT::Table,
            "test",
            "p",
            "CREATE TABLE test.p (id integer GENERATED ALWAYS AS \
             IDENTITY (SEQUENCE NAME test.p_seq) NOT NULL, note text, \
             CONSTRAINT positive CHECK (id > 0)) \
             PARTITION BY LIST (id);",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert!(assembly.remaining.is_empty(), "{:?}", assembly.remaining);
        let root = assembly.tables.iter().find(|t| t.name == "p").unwrap();
        assert!(root.columns.as_ref().unwrap()[0].generated.is_some());
        let leaf = assembly.tables.iter().find(|t| t.name == "l").unwrap();
        // ATTACH PARTITION refuses a table without the parent's CHECKs
        let checks: Vec<_> = leaf
            .check_constraints
            .iter()
            .flatten()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(checks, ["positive"]);
        let columns: Vec<_> = leaf
            .columns
            .iter()
            .flatten()
            .map(|c| (c.name.as_str(), c.data_type.as_str(), &c.generated))
            .collect();
        assert_eq!(
            columns,
            [("id", "integer", &None), ("note", "text", &None)]
        );
    }

    #[test]
    fn partition_of_child_column_check_merges_with_parent_check() {
        // PostgreSQL merges a child CHECK with the parent CHECK that
        // has the same name; build must not make a second CHECK
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "test", "CREATE SCHEMA test;");
        add(
            &mut dump,
            OT::Table,
            "test",
            "p",
            "CREATE TABLE test.p (id integer, \
             CONSTRAINT positive CHECK (id > 0)) \
             PARTITION BY LIST (id);",
        );
        add(
            &mut dump,
            OT::Table,
            "test",
            "c",
            "CREATE TABLE test.c PARTITION OF test.p \
             (id WITH OPTIONS CONSTRAINT positive CHECK (id > 0)) \
             FOR VALUES IN (1) WITH (fillfactor=90);",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert!(assembly.remaining.is_empty(), "{:?}", assembly.remaining);
        let child = assembly.tables.iter().find(|t| t.name == "c").unwrap();
        let checks: Vec<_> = child
            .with_table_checks()
            .check_constraints
            .into_iter()
            .flatten()
            .map(|c| c.name)
            .collect();
        assert_eq!(checks, ["positive"]);
    }

    #[test]
    fn keeps_partition_of_children_with_column_security_labels() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "test", "CREATE SCHEMA test;");
        add(
            &mut dump,
            OT::Table,
            "test",
            "p",
            "CREATE TABLE test.p (id integer) PARTITION BY LIST (id);",
        );
        add(
            &mut dump,
            OT::Table,
            "test",
            "d",
            "CREATE TABLE test.d PARTITION OF test.p FOR VALUES IN (1);",
        );
        add(
            &mut dump,
            OT::SecurityLabel,
            "test",
            "COLUMN d.id",
            "SECURITY LABEL FOR dummy ON COLUMN test.d.id IS 'x';",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert!(assembly.remaining.is_empty(), "{:?}", assembly.remaining);
        let child = assembly.tables.iter().find(|t| t.name == "d").unwrap();
        assert!(child.columns.as_ref().unwrap()[0].security_labels.is_some());
    }

    #[test]
    fn folds_attached_partition_children() {
        // pg_dump's real form: the child is a standalone CREATE TABLE
        // and a separate `TABLE ATTACH` entry carries the bounds. The
        // child must be folded into the parent and dropped as a
        // top-level table.
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "test", "CREATE SCHEMA test;");
        add(
            &mut dump,
            OT::Table,
            "test",
            "events",
            "CREATE TABLE test.events (id bigint, ts timestamp) \
             PARTITION BY RANGE (ts);",
        );
        add(
            &mut dump,
            OT::Table,
            "test",
            "events_2024",
            "CREATE TABLE test.events_2024 (id bigint, ts timestamp);",
        );
        add(
            &mut dump,
            OT::Comment,
            "test",
            "TABLE events_2024",
            "COMMENT ON TABLE test.events_2024 IS 'The 2024 slice';",
        );
        add(
            &mut dump,
            OT::TableAttach,
            "test",
            "events_2024",
            "ALTER TABLE ONLY test.events ATTACH PARTITION \
             test.events_2024 FOR VALUES FROM ('2024-01-01') \
             TO ('2025-01-01');",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        // the child no longer stands alone; only the parent remains
        assert_eq!(assembly.tables.len(), 1);
        let events = &assembly.tables[0];
        assert_eq!(events.name, "events");
        let partitions = events.partitions.as_ref().expect("partitions");
        assert_eq!(partitions.len(), 1);
        assert_eq!(partitions[0].name, "events_2024");
        assert_eq!(
            partitions[0].for_values_from,
            Some(serde_json::json!("2024-01-01"))
        );
        assert_eq!(partitions[0].for_values_to, Some(json!("2025-01-01")));
        // a comment on the child carries onto the partition
        assert_eq!(partitions[0].comment.as_deref(), Some("The 2024 slice"));
    }

    #[test]
    fn partition_with_its_own_properties_stays_a_table() {
        // a partition with a replica identity, or anything else of its
        // own, stays a table attached to its parent, where a partition
        // modeled by its bounds alone would lose it
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "test", "CREATE SCHEMA test;");
        add(
            &mut dump,
            OT::Table,
            "test",
            "events",
            "CREATE TABLE test.events (id bigint, ts timestamp) \
             PARTITION BY RANGE (ts);",
        );
        add(
            &mut dump,
            OT::Table,
            "test",
            "events_2024",
            "CREATE TABLE test.events_2024 (id bigint, ts timestamp);\n\
             ALTER TABLE ONLY test.events_2024 REPLICA IDENTITY FULL;",
        );
        add(
            &mut dump,
            OT::TableAttach,
            "test",
            "events_2024",
            "ALTER TABLE ONLY test.events ATTACH PARTITION \
             test.events_2024 FOR VALUES FROM ('2024-01-01') \
             TO ('2025-01-01');",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert!(assembly.remaining.is_empty(), "{:?}", assembly.remaining);
        let table = |name: &str| {
            assembly
                .tables
                .iter()
                .find(|t| t.name == name)
                .unwrap_or_else(|| panic!("no table {name}"))
        };
        assert_eq!(
            table("events_2024").replica_identity,
            Some(models::ReplicaIdentity::Mode(String::from("FULL")))
        );
        let partitions = table("events").partitions.as_ref().unwrap();
        assert_eq!(partitions[0].name, "events_2024");
        assert_eq!(partitions[0].attached, Some(true));
    }

    #[test]
    fn cluster_on_folds_into_its_table() {
        // pg_dump writes CLUSTER ON in the entry of the index or
        // constraint it names; before it was modeled the whole entry,
        // and the primary key with it, went to remaining.yaml
        for (desc, tag, defn, index) in [
            (
                OT::Constraint,
                "t t_pkey",
                "ALTER TABLE ONLY test.t\n    ADD CONSTRAINT t_pkey \
                 PRIMARY KEY (id);\n\n\
                 ALTER TABLE test.t CLUSTER ON t_pkey;",
                "t_pkey",
            ),
            (
                OT::Constraint,
                "t t_pkey",
                "ALTER TABLE test.t ADD CONSTRAINT t_pkey \
                 PRIMARY KEY (id), CLUSTER ON t_pkey;",
                "t_pkey",
            ),
            (
                OT::Index,
                "t_ts",
                "CREATE INDEX t_ts ON test.t USING btree (ts);\n\n\
                 ALTER TABLE test.t CLUSTER ON t_ts;",
                "t_ts",
            ),
        ] {
            let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
            add(&mut dump, OT::Schema, "", "test", "CREATE SCHEMA test;");
            add(
                &mut dump,
                OT::Table,
                "test",
                "t",
                "CREATE TABLE test.t (id bigint NOT NULL, ts timestamp);",
            );
            add(&mut dump, desc, "test", tag, defn);
            let mut assembly = Assembly::default();
            assembly.ingest(&dump).unwrap();
            assert!(assembly.remaining.is_empty(), "{:?}", assembly.remaining);
            assert_eq!(assembly.tables[0].cluster_on.as_deref(), Some(index));
        }
    }

    #[test]
    fn merges_sequence_owned_by() {
        let assembly = assembled();
        assert_eq!(assembly.sequences.len(), 1);
        let sequence = &assembly.sequences[0];
        assert_eq!(sequence.increment_by, Some(1));
        assert_eq!(sequence.owned_by.as_deref(), Some("test.users.id"));
    }

    #[test]
    fn cancels_matching_revokes_and_collects_acls() {
        let assembly = assembled();
        let postgres = &assembly.roles["postgres"];
        assert!(postgres.revocations.is_empty());
        let schemata = &postgres.grants.sections["schemata"];
        assert_eq!(schemata["test"], serde_json::json!(["ALL"]));
        let public = &assembly.roles["PUBLIC"];
        assert!(!public.created);
        let schemata = &public.grants.sections["schemata"];
        assert_eq!(schemata["test"], serde_json::json!(["USAGE"]));
    }

    #[test]
    fn formats_view_queries() {
        let mut assembly = assembled();
        assembly.format_sql(libpgfmt::style::Style::Aweber);
        let query = assembly.views[0].query.as_deref().unwrap();
        assert!(query.contains('\n'), "expected formatted query: {query}");
        assert!(!query.ends_with(';'));
    }

    #[test]
    fn run_with_timeout_returns_fast_results() {
        let value = run_with_timeout(Duration::from_secs(5), || 21 * 2);
        assert_eq!(value, Some(42));
    }

    #[test]
    fn run_with_timeout_abandons_a_hang() {
        // the worker outlives the timeout; the call must return None
        // promptly rather than block on it
        let value = run_with_timeout(Duration::from_millis(20), || {
            std::thread::sleep(Duration::from_secs(30));
            7
        });
        assert_eq!(value, None);
    }

    #[test]
    fn ingests_roles_dump() {
        let mut assembly = Assembly::default();
        assembly
            .ingest_roles(
                "--\n\
                 -- PostgreSQL database cluster dump\n\
                 --\n\
                 \\restrict abc123\n\
                 SET default_transaction_read_only = off;\n\
                 CREATE ROLE app;\n\
                 ALTER ROLE app WITH NOSUPERUSER INHERIT NOCREATEROLE \
                 NOCREATEDB LOGIN PASSWORD 'md5abc' VALID UNTIL \
                 'infinity';\n\
                 CREATE ROLE readonly;\n\
                 ALTER ROLE readonly WITH NOLOGIN;\n\
                 GRANT readonly TO app GRANTED BY postgres;\n\
                 ALTER ROLE app SET search_path TO test, public;\n\
                 ALTER ROLE app SET work_mem TO '64MB';\n\
                 \\unrestrict abc123\n",
            )
            .unwrap();
        let app = &assembly.roles["app"];
        assert!(app.created);
        assert_eq!(app.password.as_deref(), Some("md5abc"));
        assert_eq!(app.valid_until.as_deref(), Some("infinity"));
        assert_eq!(app.options.login, Some(true));
        assert_eq!(app.options.superuser, Some(false));
        assert_eq!(
            app.grants.roles,
            vec![models::Membership::Name(String::from("readonly"))]
        );
        // a multi-element setting keeps its list shape; a scalar stays
        // a string
        assert_eq!(
            app.settings.get("search_path"),
            Some(&Value::Array(vec![
                Value::String("test".into()),
                Value::String("public".into()),
            ]))
        );
        assert_eq!(
            app.settings.get("work_mem"),
            Some(&Value::String("64MB".into()))
        );
        let readonly = &assembly.roles["readonly"];
        assert!(readonly.created);
        assert_eq!(readonly.options.login, Some(false));
    }

    /// pg_dumpall writes a comment or a setting with a newline on more
    /// than one line, and a line of an escape string can start with a
    /// backslash
    #[test]
    fn ingests_role_statements_with_more_than_one_line() {
        let mut assembly = Assembly::default();
        assembly
            .ingest_roles(
                "\\restrict abc123\n\
                 CREATE ROLE app;\n\
                 COMMENT ON ROLE app IS E'one; C:\\\\x\n\\\\two ''q''';\n\
                 ALTER ROLE app SET application_name TO 'a;\nb';\n\
                 \\unrestrict abc123\n",
            )
            .unwrap();
        let app = &assembly.roles["app"];
        assert_eq!(app.comment.as_deref(), Some("one; C:\\x\n\\two 'q'"));
        assert_eq!(
            app.settings.get("application_name"),
            Some(&Value::String("a;\nb".into()))
        );
        assert!(assembly.remaining.is_empty(), "{:?}", assembly.remaining);
    }

    /// `pg_dumpall --globals-only` writes each tablespace after the
    /// roles: its owner and location in the CREATE, its options in an
    /// ALTER, then its grants and its comment
    #[test]
    fn ingests_tablespaces() {
        let mut assembly = Assembly::default();
        assembly
            .ingest_roles(
                "CREATE ROLE \"ts owner\";\n\
                 CREATE ROLE reader;\n\
                 CREATE TABLESPACE \"Fast Space\" OWNER \"ts owner\" \
                 LOCATION '/srv/it''s';\n\
                 ALTER TABLESPACE \"Fast Space\" SET (seq_page_cost=1.5, \
                 effective_io_concurrency=20);\n\
                 GRANT ALL ON TABLESPACE \"Fast Space\" TO reader;\n\
                 COMMENT ON TABLESPACE \"Fast Space\" IS E'it''s fast\n\
                 C:\\\\x';\n\
                 CREATE TABLESPACE plain OWNER postgres LOCATION '/srv/p';\n",
            )
            .unwrap();
        assert!(assembly.remaining.is_empty(), "{:?}", assembly.remaining);
        assert_eq!(
            assembly.tablespaces,
            vec![
                models::Tablespace {
                    name: String::from("Fast Space"),
                    owner: String::from("ts owner"),
                    location: String::from("/srv/it's"),
                    options: serde_json::json!({
                        "seq_page_cost": 1.5,
                        "effective_io_concurrency": 20,
                    })
                    .as_object()
                    .cloned(),
                    comment: Some(String::from("it's fast\nC:\\x")),
                    security_labels: None,
                },
                models::Tablespace {
                    name: String::from("plain"),
                    owner: String::from("postgres"),
                    location: String::from("/srv/p"),
                    options: None,
                    comment: None,
                    security_labels: None,
                },
            ]
        );
        assert_eq!(
            Value::Object(
                assembly.roles["reader"].grants.sections["tablespaces"]
                    .clone()
            ),
            serde_json::json!({"Fast Space": ["ALL"]})
        );
    }

    /// A tablespace statement with no tablespace is kept, so that the
    /// pull fails and no text is lost
    #[test]
    fn keeps_tablespace_statements_with_no_tablespace() {
        let mut assembly = Assembly::default();
        assembly
            .ingest_roles(
                "ALTER TABLESPACE gone SET (seq_page_cost=2);\n\
                 COMMENT ON TABLESPACE gone IS 'x';\n",
            )
            .unwrap();
        assert_eq!(assembly.remaining.len(), 2);
        assert!(assembly.tablespaces.is_empty());
    }

    /// `COMMENT ON ROLE` in the roles dump is captured on the role's
    /// state (rather than dropped with an "Unexpected statement"
    /// warning) and carried through to both the role and user models
    /// on write
    #[test]
    fn comment_on_role_is_captured_and_written() {
        use clap::Parser;
        let mut assembly = Assembly::default();
        assembly
            .ingest_roles(
                "CREATE ROLE app;\n\
                 ALTER ROLE app WITH LOGIN;\n\
                 COMMENT ON ROLE app IS 'application role';\n\
                 CREATE ROLE readonly;\n\
                 ALTER ROLE readonly WITH NOLOGIN;\n\
                 COMMENT ON ROLE readonly IS 'read-only role';\n",
            )
            .unwrap();
        assert_eq!(
            assembly.roles["app"].comment.as_deref(),
            Some("application role")
        );
        assert_eq!(
            assembly.roles["readonly"].comment.as_deref(),
            Some("read-only role")
        );

        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("project");
        let dump = dir.path().join("unused.dump");
        let args = match cli::Cli::try_parse_from([
            "pglifecycle",
            "pull",
            "--dump",
            dump.to_str().unwrap(),
            dest.to_str().unwrap(),
        ])
        .unwrap()
        .action
        {
            cli::Action::Pull(args) => args,
            _ => unreachable!(),
        };
        let files = writer::render(&assembly, &args).unwrap();

        let user = files.get(Path::new("users/app.yaml")).unwrap();
        assert!(user.contains("comment: application role"));
        let role = files.get(Path::new("roles/readonly.yaml")).unwrap();
        assert!(role.contains("comment: read-only role"));
    }

    /// A 1.x build writes each role statement as its own USER, ROLE or
    /// GROUP archive entry, a DROP ... IF EXISTS entry before each
    /// CREATE, and role memberships as ACL entries. pull models all of
    /// them, as it does the same statements of a pg_dumpall dump.
    #[test]
    fn archive_role_entries_are_modeled() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::User, "", "app", "DROP USER IF EXISTS app;");
        add(
            &mut dump,
            OT::User,
            "",
            "app",
            "CREATE USER app WITH NOSUPERUSER CONNECTION LIMIT 5 \
             ENCRYPTED PASSWORD $$md5abc$$;",
        );
        add(
            &mut dump,
            OT::Group,
            "",
            "staff",
            "DROP GROUP IF EXISTS staff;",
        );
        add(
            &mut dump,
            OT::Group,
            "",
            "staff",
            "CREATE GROUP staff WITH NOLOGIN;",
        );
        add(&mut dump, OT::Role, "", "ro", "DROP ROLE IF EXISTS ro;");
        add(
            &mut dump,
            OT::Role,
            "",
            "ro",
            "CREATE ROLE ro WITH NOLOGIN;",
        );
        add(
            &mut dump,
            OT::Role,
            "",
            "app",
            "ALTER ROLE app SET statement_timeout TO $$30s$$;",
        );
        add(&mut dump, OT::Acl, "", "staff", "GRANT staff TO app;");
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();

        assert!(assembly.remaining.is_empty(), "{:?}", assembly.remaining);
        let app = &assembly.roles["app"];
        assert!(app.created);
        // CREATE USER implies LOGIN, so app is a user
        assert_eq!(classify_role("app", app), Some(RoleKind::User));
        assert_eq!(app.options.connection_limit, Some(5));
        assert_eq!(app.password.as_deref(), Some("md5abc"));
        assert_eq!(app.settings["statement_timeout"], "30s");
        assert_eq!(app.grants.roles[0].role(), "staff");
        for name in ["staff", "ro"] {
            let role = &assembly.roles[name];
            assert!(role.created);
            assert_eq!(classify_role(name, role), Some(RoleKind::Role));
        }

        // as from pg_dumpall, the hash is a secret that only
        // --include-password-hashes writes to the project
        use clap::Parser;
        let render = |extra: &[&str]| {
            let mut argv = vec!["pglifecycle", "pull", "--dump", "x", "p"];
            argv.extend(extra);
            let cli::Action::Pull(args) =
                cli::Cli::try_parse_from(argv).unwrap().action
            else {
                unreachable!()
            };
            writer::render(&assembly, &args).unwrap()
                [Path::new("users/app.yaml")]
            .clone()
        };
        assert!(!render(&[]).contains("md5abc"));
        assert!(render(&["--include-password-hashes"]).contains("md5abc"));
    }

    /// An ALTER GROUP ... ADD USER entry of a 1.x archive gives the
    /// membership of the user in the group, as GRANT group TO user does
    #[test]
    fn archive_alter_group_is_a_membership() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Group, "", "g", "CREATE GROUP g;");
        add(&mut dump, OT::User, "", "u", "CREATE USER u;");
        add(&mut dump, OT::Group, "", "g", "ALTER GROUP g ADD USER u;");
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();

        assert!(assembly.remaining.is_empty(), "{:?}", assembly.remaining);
        let grants = &assembly.roles["u"].grants.roles;
        assert_eq!(grants.len(), 1);
        assert_eq!(grants[0].role(), "g");
    }

    /// With --no-roles, pull ignores the USER, ROLE and GROUP entries
    /// of an archive and the role memberships of its ACL entries: it
    /// writes no role and does not keep them in remaining.yaml
    #[test]
    fn no_roles_skips_archive_role_entries() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::User, "", "app", "CREATE USER app;");
        add(&mut dump, OT::Group, "", "staff", "CREATE GROUP staff;");
        add(
            &mut dump,
            OT::Role,
            "",
            "ro",
            "CREATE ROLE ro WITH NOLOGIN;",
        );
        add(
            &mut dump,
            OT::Role,
            "",
            "app",
            "ALTER ROLE app SET statement_timeout TO $$30s$$;",
        );
        add(&mut dump, OT::Acl, "", "staff", "GRANT staff TO app;");
        let mut assembly = Assembly {
            no_roles: true,
            ..Assembly::default()
        };
        assembly.ingest(&dump).unwrap();

        assert!(assembly.roles.is_empty(), "{:?}", assembly.roles);
        assert!(assembly.remaining.is_empty(), "{:?}", assembly.remaining);
    }

    /// role.yml has no valid_until, so a NOLOGIN role that sets it
    /// keeps its statement in remaining.yaml. Without
    /// --include-password-hashes, no file of the project holds a
    /// password hash, remaining.yaml included.
    #[test]
    fn nologin_role_password_hash_is_not_written() {
        const MD5: &str = "md50123456789abcdef0123456789abcdef";
        const SCRAM: &str = "SCRAM-SHA-256$4096:c2FsdA==$a:b";
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        for (name, sql) in [
            (
                "ro",
                format!("CREATE ROLE ro WITH NOLOGIN PASSWORD '{MD5}';"),
            ),
            (
                "old",
                format!(
                    "CREATE ROLE old ENCRYPTED PASSWORD '{MD5}' \
                     VALID UNTIL '2030-01-01';"
                ),
            ),
            // a membership clause keeps the whole entry
            ("m", format!("CREATE USER m IN ROLE ro PASSWORD '{SCRAM}';")),
        ] {
            add(&mut dump, OT::Role, "", name, &sql);
        }
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();

        // a password alone does not keep the statement
        let kept: Vec<_> = assembly
            .remaining
            .iter()
            .filter_map(|r| r.defn.as_deref())
            .collect();
        assert_eq!(kept.len(), 2, "{kept:?}");
        assert!(kept.iter().any(|k| k.contains("CREATE ROLE old")));
        assert!(assembly.roles["ro"].created);
        assert!(assembly.roles["old"].created);

        use clap::Parser;
        let render = |extra: &[&str]| {
            let mut argv = vec!["pglifecycle", "pull", "--dump", "x", "p"];
            argv.extend(extra);
            let cli::Action::Pull(args) =
                cli::Cli::try_parse_from(argv).unwrap().action
            else {
                unreachable!()
            };
            writer::render(&assembly, &args)
                .unwrap()
                .into_values()
                .collect::<String>()
        };
        let files = render(&[]);
        assert!(!files.contains("md5"), "{files}");
        assert!(!files.contains("SCRAM-SHA-256$"), "{files}");
        assert!(files.contains("VALID UNTIL"), "{files}");
        assert!(files.contains("CREATE USER m IN ROLE ro"), "{files}");
        let files = render(&["--include-password-hashes"]);
        assert!(files.contains(MD5));
        assert!(files.contains(SCRAM));
    }

    /// A later ALTER ROLE that changes LOGIN decides whether a VALID
    /// UNTIL statement is kept in remaining.yaml
    #[test]
    fn valid_until_is_kept_by_final_login() {
        let kept = |sql: &str| {
            let mut assembly = Assembly::default();
            assembly.ingest_roles(sql).unwrap();
            assembly
                .remaining
                .iter()
                .filter_map(|r| r.defn.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            kept(
                "CREATE USER app VALID UNTIL '2030-01-01';\n\
                 ALTER ROLE app WITH NOLOGIN;\n"
            ),
            ["CREATE USER app VALID UNTIL '2030-01-01';"]
        );
        assert!(
            kept(
                "CREATE ROLE app VALID UNTIL '2030-01-01';\n\
                 ALTER ROLE app WITH LOGIN;\n"
            )
            .is_empty()
        );
    }

    /// LOGIN roles become users, NOLOGIN roles stay roles, and reserved
    /// pg_* roles are dropped from the project (the bootstrap superuser
    /// is kept)
    #[test]
    fn roles_split_by_login_and_filter_cluster_roles() {
        use clap::Parser;
        let mut assembly = Assembly::default();
        assembly
            .ingest_roles(
                "CREATE ROLE app_login;\n\
                 ALTER ROLE app_login WITH LOGIN;\n\
                 CREATE ROLE app_group;\n\
                 ALTER ROLE app_group WITH NOLOGIN;\n\
                 CREATE ROLE postgres;\n\
                 ALTER ROLE postgres WITH SUPERUSER LOGIN;\n\
                 CREATE ROLE pg_read_all_data;\n\
                 ALTER ROLE pg_read_all_data WITH NOLOGIN;\n",
            )
            .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("project");
        let dump = dir.path().join("unused.dump");
        let args = match cli::Cli::try_parse_from([
            "pglifecycle",
            "pull",
            "--dump",
            dump.to_str().unwrap(),
            dest.to_str().unwrap(),
        ])
        .unwrap()
        .action
        {
            cli::Action::Pull(args) => args,
            _ => unreachable!(),
        };
        let files = writer::render(&assembly, &args).unwrap();

        assert!(files.contains_key(Path::new("users/app_login.yaml")));
        assert!(files.contains_key(Path::new("roles/app_group.yaml")));
        // the bootstrap superuser is a LOGIN role, so it is kept as a
        // user; only the uncreatable pg_* reserved roles are filtered
        assert!(files.contains_key(Path::new("users/postgres.yaml")));
        assert!(!files.contains_key(Path::new("roles/pg_read_all_data.yaml")));
    }

    /// Role settings survive the full pull → write → load → build
    /// path: emitted in the schema's array-of-objects shape (so the
    /// project validates and loads), then rendered back as
    /// `ALTER ROLE ... SET` entries in the build archive. pg_dumpall
    /// writes each element of a list setting as its own string
    /// constant, and the build writes them back in the same form.
    #[test]
    fn role_settings_round_trip_through_build() {
        use clap::Parser;
        let mut assembly = Assembly {
            dbname: String::from("settings"),
            ..Assembly::default()
        };
        assembly
            .ingest_roles(
                "CREATE ROLE app;\n\
                 ALTER ROLE app SET search_path TO '$user', 'my schema', \
                 'public';\n\
                 ALTER ROLE app SET temp_tablespaces TO 'a,b';\n\
                 ALTER ROLE app SET application_name TO 'x, y';\n\
                 ALTER ROLE app SET work_mem TO '64MB';\n",
            )
            .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("project");
        let dump = dir.path().join("unused.dump");
        let args = match cli::Cli::try_parse_from([
            "pglifecycle",
            "pull",
            "--dump",
            dump.to_str().unwrap(),
            dest.to_str().unwrap(),
        ])
        .unwrap()
        .action
        {
            cli::Action::Pull(args) => args,
            _ => unreachable!(),
        };
        let files = writer::render(&assembly, &args).unwrap();
        writer::write_bootstrap(&files, &args).unwrap();

        // load validates each file against its schema, so a successful
        // load proves the emitted settings shape matches role.yml
        let project = crate::project::load(&dest).unwrap();
        let role = project
            .inventory
            .iter()
            .find_map(|item| match &item.definition {
                models::Definition::Role(role) if role.name == "app" => {
                    Some(role)
                }
                _ => None,
            })
            .expect("app role");
        assert_eq!(
            role.settings,
            Some(
                [
                    serde_json::json!({"application_name": "x, y"}),
                    serde_json::json!({
                        "search_path": ["$user", "my schema", "public"]
                    }),
                    serde_json::json!({"temp_tablespaces": ["a,b"]}),
                    serde_json::json!({"work_mem": "64MB"}),
                ]
                .into_iter()
                .map(|s| serde_json::from_value(s).unwrap())
                .collect()
            )
        );

        let archive = dir.path().join("settings.dump");
        crate::build::build(&project, &archive).unwrap();
        let built = libpgdump::load(&archive).unwrap();
        let settings: Vec<&str> = built
            .entries()
            .iter()
            .filter_map(|e| e.defn.as_deref())
            .filter(|defn| defn.starts_with("ALTER ROLE"))
            .collect();
        assert_eq!(
            settings,
            vec![
                "ALTER ROLE app SET application_name TO 'x, y';\n",
                "ALTER ROLE app SET search_path TO '$user', 'my schema', \
                 'public';\n",
                "ALTER ROLE app SET temp_tablespaces TO 'a,b';\n",
                "ALTER ROLE app SET work_mem TO '64MB';\n",
            ]
        );
    }

    /// The connection limit, the template state and the settings of
    /// the database, and the settings of a role in the database,
    /// survive pull → write → load → build: pg_dump writes them in the
    /// DATABASE PROPERTIES entry, pull writes them in project.yaml, and
    /// build writes the entry again for the database of the project.
    /// Another statement in the entry is not modeled, thus the entry
    /// is also kept
    #[test]
    fn database_settings_round_trip_through_build() {
        use clap::Parser;
        let mut dump = libpgdump::new("app", "UTF8", "18.0").unwrap();
        add(
            &mut dump,
            OT::DatabaseProperties,
            "",
            "app",
            "ALTER DATABASE app CONNECTION LIMIT = 5;\n\
             ALTER DATABASE app IS_TEMPLATE = true;\n\
             ALTER DATABASE app SET work_mem TO '64MB';\n\
             ALTER DATABASE app SET search_path TO '$user', 'my schema';\n\
             ALTER DATABASE app SET \"TimeZone\" TO 'UTC';\n\
             ALTER ROLE \"App User\" IN DATABASE app SET \
             statement_timeout TO '5s';\n",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert!(assembly.remaining.is_empty());
        assert_eq!(assembly.connection_limit, Some(5));
        assert_eq!(assembly.is_template, Some(true));
        assert_eq!(
            Value::Object(assembly.settings.clone()),
            serde_json::json!({
                "work_mem": "64MB",
                "search_path": ["$user", "my schema"],
                "TimeZone": "UTC",
            })
        );

        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("project");
        let unused = dir.path().join("unused.dump");
        let args = match cli::Cli::try_parse_from([
            "pglifecycle",
            "pull",
            "--dump",
            unused.to_str().unwrap(),
            dest.to_str().unwrap(),
        ])
        .unwrap()
        .action
        {
            cli::Action::Pull(args) => args,
            _ => unreachable!(),
        };
        let files = writer::render(&assembly, &args).unwrap();
        writer::write_bootstrap(&files, &args).unwrap();
        assert_eq!(
            std::fs::read_to_string(dest.join("project.yaml")).unwrap(),
            "---\nname: app\nconnection_limit: 5\nis_template: true\n\
             settings:\n- TimeZone: UTC\n\
             - search_path:\n  - $user\n  - my schema\n\
             - work_mem: 64MB\nrole_settings:\n  App User:\n\
             \x20 - statement_timeout: 5s\n"
        );

        // load validates project.yaml against its schema
        let project = crate::project::load(&dest).unwrap();
        let archive = dir.path().join("app.dump");
        crate::build::build(&project, &archive).unwrap();
        let built = libpgdump::load(&archive).unwrap();
        let entry = built
            .entries()
            .iter()
            .find(|e| e.desc == OT::DatabaseProperties)
            .expect("DATABASE PROPERTIES entry");
        assert_eq!(entry.tag.as_deref(), Some("app"));
        assert_eq!(entry.drop_stmt, None);
        assert_eq!(
            entry.defn.as_deref(),
            Some(
                "ALTER DATABASE app CONNECTION LIMIT = 5;\n\
                 ALTER DATABASE app IS_TEMPLATE = true;\n\
                 ALTER DATABASE app SET \"TimeZone\" TO 'UTC';\n\
                 ALTER DATABASE app SET search_path TO '$user', \
                 'my schema';\n\
                 ALTER DATABASE app SET work_mem TO '64MB';\n\
                 ALTER ROLE \"App User\" IN DATABASE app SET \
                 statement_timeout TO '5s';\n"
            )
        );

        let mut dump = libpgdump::new("app", "UTF8", "18.0").unwrap();
        add(
            &mut dump,
            OT::DatabaseProperties,
            "",
            "app",
            "ALTER DATABASE app SET TABLESPACE a;\n\
             ALTER DATABASE app SET work_mem TO '64MB';\n\
             ALTER DATABASE app RESET work_mem;\n",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        // the entry is in remaining one time, not one time for each
        // property that pull cannot model
        assert_eq!(assembly.remaining.len(), 1);
        assert_eq!(assembly.remaining[0].desc, "DATABASE PROPERTIES");
        assert_eq!(assembly.settings.len(), 1);
    }

    /// The comment of the database survives pull → write → load →
    /// build: pg_dump writes it in a COMMENT entry that names the
    /// database, pull writes it in project.yaml, and build writes the
    /// entry again for the database of the project
    #[test]
    fn database_comment_round_trip_through_build() {
        use clap::Parser;
        let mut dump = libpgdump::new("App DB", "UTF8", "18.0").unwrap();
        add(
            &mut dump,
            OT::Comment,
            "",
            "DATABASE \"App DB\"",
            "COMMENT ON DATABASE \"App DB\" IS 'it''s\nhere';\n",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert!(assembly.remaining.is_empty());
        assert_eq!(assembly.comment.as_deref(), Some("it's\nhere"));

        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("project");
        let unused = dir.path().join("unused.dump");
        let args = match cli::Cli::try_parse_from([
            "pglifecycle",
            "pull",
            "--dump",
            unused.to_str().unwrap(),
            dest.to_str().unwrap(),
        ])
        .unwrap()
        .action
        {
            cli::Action::Pull(args) => args,
            _ => unreachable!(),
        };
        let files = writer::render(&assembly, &args).unwrap();
        writer::write_bootstrap(&files, &args).unwrap();
        assert_eq!(
            std::fs::read_to_string(dest.join("project.yaml")).unwrap(),
            "---\nname: App DB\ncomment: |-\n  it's\n  here\n"
        );

        // load validates project.yaml against its schema
        let project = crate::project::load(&dest).unwrap();
        assert_eq!(project.settings.comment.as_deref(), Some("it's\nhere"));
        let archive = dir.path().join("app.dump");
        crate::build::build(&project, &archive).unwrap();
        let built = libpgdump::load(&archive).unwrap();
        let entry = built
            .entries()
            .iter()
            .find(|e| e.desc == OT::Comment)
            .expect("COMMENT entry");
        assert_eq!(entry.tag.as_deref(), Some("DATABASE \"App DB\""));
        assert_eq!(entry.drop_stmt, None);
        assert_eq!(
            entry.defn.as_deref(),
            Some("COMMENT ON DATABASE \"App DB\" IS $$it's\nhere$$;\n")
        );
    }

    /// Security labels survive pull → write → load → build: each
    /// SECURITY LABEL entry goes to the `security_labels` of its
    /// object, and build writes it back as a SECURITY LABEL entry
    #[test]
    fn security_labels_round_trip_through_build() {
        use clap::Parser;
        let mut dump = libpgdump::new("App DB", "UTF8", "18.0").unwrap();
        add(&mut dump, OT::Schema, "", "s", "CREATE SCHEMA s;");
        add(
            &mut dump,
            OT::Table,
            "s",
            "t",
            "CREATE TABLE s.t (id integer, secret text);",
        );
        add(
            &mut dump,
            OT::Function,
            "s",
            "f(integer)",
            "CREATE FUNCTION s.f(a integer) RETURNS integer LANGUAGE sql \
             AS $$SELECT a$$;",
        );
        add(
            &mut dump,
            OT::View,
            "s",
            "v",
            "CREATE VIEW s.v AS SELECT 1 AS c;",
        );
        add(
            &mut dump,
            OT::MaterializedView,
            "s",
            "m",
            "CREATE MATERIALIZED VIEW s.m AS SELECT 1 AS c WITH NO DATA;",
        );
        add(
            &mut dump,
            OT::EventTrigger,
            "",
            "et",
            "CREATE EVENT TRIGGER et ON sql_drop EXECUTE FUNCTION s.g();",
        );
        let labels = [
            ("DATABASE \"App DB\"", "", "DATABASE \"App DB\""),
            ("SCHEMA s", "", "SCHEMA s"),
            ("TABLE t", "s", "TABLE s.t"),
            ("COLUMN t.secret", "s", "COLUMN s.t.secret"),
            ("FUNCTION f(integer)", "s", "FUNCTION s.f(integer)"),
            ("VIEW v", "s", "COLUMN s.v.c"),
            ("MATERIALIZED VIEW m", "s", "COLUMN s.m.c"),
            ("EVENT TRIGGER et", "", "EVENT TRIGGER et"),
        ];
        for (tag, namespace, on) in labels {
            add(
                &mut dump,
                OT::SecurityLabel,
                namespace,
                tag,
                &format!(
                    "SECURITY LABEL FOR dummy ON {on} IS 'classified';\n\
                     SECURITY LABEL FOR \"Other\" ON {on} IS 'it''s';\n"
                ),
            );
        }
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assembly
            .ingest_roles(
                "CREATE ROLE app;\n\
                 ALTER ROLE app WITH LOGIN;\n\
                 SECURITY LABEL FOR dummy ON ROLE app IS 'classified';\n",
            )
            .unwrap();
        assert!(assembly.remaining.is_empty());
        let expected: models::SecurityLabels = [
            ("Other".to_string(), "it's".to_string()),
            ("dummy".to_string(), "classified".to_string()),
        ]
        .into();
        assert_eq!(assembly.security_labels.as_ref(), Some(&expected));
        assert_eq!(
            assembly.schemas[0].security_labels,
            Some(expected.clone())
        );
        let table = &assembly.tables[0];
        assert_eq!(table.security_labels, Some(expected.clone()));
        let columns = table.columns.as_deref().unwrap();
        assert_eq!(columns[0].security_labels, None);
        assert_eq!(columns[1].security_labels, Some(expected.clone()));
        assert_eq!(
            assembly.functions[0].security_labels,
            Some(expected.clone())
        );
        let columns = Some(vec![models::ViewColumn::Detailed {
            name: "c".into(),
            comment: None,
            security_labels: Some(expected.clone()),
        }]);
        assert_eq!(assembly.views[0].columns, columns);
        assert_eq!(assembly.materialized_views[0].columns, columns);
        assert_eq!(
            assembly.event_triggers[0].security_labels,
            Some(expected.clone())
        );

        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("project");
        let unused = dir.path().join("unused.dump");
        let args = match cli::Cli::try_parse_from([
            "pglifecycle",
            "pull",
            "--dump",
            unused.to_str().unwrap(),
            dest.to_str().unwrap(),
        ])
        .unwrap()
        .action
        {
            cli::Action::Pull(args) => args,
            _ => unreachable!(),
        };
        let files = writer::render(&assembly, &args).unwrap();
        let user = files.get(Path::new("users/app.yaml")).unwrap();
        assert!(user.contains("security_labels:\n  dummy: classified\n"));
        writer::write_bootstrap(&files, &args).unwrap();

        // load validates each file against its schema
        let project = crate::project::load(&dest).unwrap();
        assert_eq!(project.settings.security_labels, Some(expected.clone()));
        let archive = dir.path().join("app.dump");
        crate::build::build(&project, &archive).unwrap();
        let built = libpgdump::load(&archive).unwrap();
        let mut defns: Vec<(String, String)> = built
            .entries()
            .iter()
            .filter(|e| e.desc == OT::SecurityLabel)
            .map(|e| {
                (
                    e.tag.clone().unwrap_or_default(),
                    e.defn.clone().unwrap_or_default(),
                )
            })
            .collect();
        defns.sort();
        let entry = |tag: &str, on: &str| {
            (
                tag.to_string(),
                format!(
                    "SECURITY LABEL FOR \"Other\" ON {on} IS $$it's$$;\n\
                     SECURITY LABEL FOR dummy ON {on} IS $$classified$$;\n"
                ),
            )
        };
        assert_eq!(
            defns,
            vec![
                entry("DATABASE \"App DB\"", "DATABASE \"App DB\""),
                // pg_restore moves the labels of an event trigger to
                // its last pass only by this tag
                entry("EVENT TRIGGER et", "EVENT TRIGGER et"),
                (
                    String::from("app"),
                    String::from(
                        "SECURITY LABEL FOR dummy ON ROLE app IS \
                         $$classified$$;\n"
                    )
                ),
                // the label names the function by its signature, so
                // that it identifies one overload
                entry("f", "FUNCTION s.f(IN a integer)"),
                entry("m.c", "COLUMN s.m.c"),
                entry("s", "SCHEMA s"),
                entry("t", "TABLE s.t"),
                entry("t.secret", "COLUMN s.t.secret"),
                entry("v.c", "COLUMN s.v.c"),
            ]
        );
    }

    /// A security label on an object that the model has no place for
    /// keeps its entry, as a comment does
    #[test]
    fn unmatched_security_label_is_kept_as_remaining() {
        let mut dump = libpgdump::new("fixtures", "UTF8", "18.0").unwrap();
        add(
            &mut dump,
            OT::SecurityLabel,
            "",
            "LARGE OBJECT 1",
            "SECURITY LABEL FOR dummy ON LARGE OBJECT 1 IS 'x';",
        );
        let mut assembly = Assembly::default();
        assembly.ingest(&dump).unwrap();
        assert_eq!(assembly.remaining.len(), 1);
        assert_eq!(assembly.remaining[0].desc, "SECURITY LABEL");
    }

    /// Role membership grants survive the full pull → write → load →
    /// build path: captured from the pg_dumpall roles dump into the
    /// grantee's `grants: {roles: [...]}`, then rendered back as
    /// `GRANT role TO grantee` ACL entries in the build archive —
    /// including grants on reserved pg_* roles, which are filtered
    /// from the project as files but remain valid membership targets
    #[test]
    fn role_membership_round_trips_through_build() {
        use clap::Parser;
        let mut assembly = Assembly {
            dbname: String::from("memberships"),
            ..Assembly::default()
        };
        assembly
            .ingest_roles(
                "CREATE ROLE developers;\n\
                 ALTER ROLE developers WITH NOLOGIN;\n\
                 CREATE ROLE alice;\n\
                 ALTER ROLE alice WITH LOGIN;\n\
                 GRANT developers TO alice GRANTED BY postgres;\n\
                 GRANT pg_read_all_data TO alice GRANTED BY postgres;\n",
            )
            .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("project");
        let dump = dir.path().join("unused.dump");
        let args = match cli::Cli::try_parse_from([
            "pglifecycle",
            "pull",
            "--dump",
            dump.to_str().unwrap(),
            dest.to_str().unwrap(),
        ])
        .unwrap()
        .action
        {
            cli::Action::Pull(args) => args,
            _ => unreachable!(),
        };
        let files = writer::render(&assembly, &args).unwrap();
        writer::write_bootstrap(&files, &args).unwrap();

        let project = crate::project::load(&dest).unwrap();
        let alice = project
            .inventory
            .iter()
            .find_map(|item| match &item.definition {
                models::Definition::User(user) if user.name == "alice" => {
                    Some(user)
                }
                _ => None,
            })
            .expect("alice user");
        assert_eq!(
            alice.grants.as_ref().and_then(|g| g.roles.clone()),
            Some(vec![
                models::Membership::Name(String::from("developers")),
                models::Membership::Name(String::from("pg_read_all_data")),
            ])
        );

        let archive = dir.path().join("memberships.dump");
        crate::build::build(&project, &archive).unwrap();
        let built = libpgdump::load(&archive).unwrap();
        let grants: Vec<&str> = built
            .entries()
            .iter()
            .filter_map(|e| e.defn.as_deref())
            .filter(|defn| defn.starts_with("GRANT"))
            .collect();
        // the grant of a role that is not in the project depends only
        // on alice, thus libpgdump sorts it directly after alice, with
        // the roles
        assert_eq!(
            grants,
            vec![
                "GRANT pg_read_all_data TO alice;\n",
                "GRANT developers TO alice;\n",
            ]
        );
    }

    /// A dump with the ENCODING and STDSTRINGS entries that `encoding`
    /// and `stdstrings` give
    fn session_dump(encoding: &str, stdstrings: &str) -> libpgdump::Dump {
        let mut dump = libpgdump::new("fixtures", encoding, "18.0").unwrap();
        let entry = dump
            .entries()
            .iter()
            .find(|e| e.desc == OT::StdStrings)
            .map(|e| e.dump_id)
            .unwrap();
        dump.get_entry_mut(entry).unwrap().defn = Some(format!(
            "SET standard_conforming_strings = '{stdstrings}';\n"
        ));
        dump
    }

    /// A `--dump` file of the user
    fn file() -> Source<'static> {
        Source::File(Path::new("mydb.dump"))
    }

    #[test]
    fn check_session_accepts_utf8_with_standard_strings() {
        for source in [file(), Source::Connection] {
            let dump = session_dump("UTF8", "on");
            assert_eq!(check_session(&dump, &source), Ok(()));
            // the spelling of the build of a project
            let dump = session_dump("UTF-8", "on");
            assert_eq!(check_session(&dump, &source), Ok(()));
        }
    }

    #[test]
    fn check_session_refuses_another_encoding() {
        let error =
            check_session(&session_dump("LATIN1", "on"), &file()).unwrap_err();
        assert!(
            error.contains("LATIN1 encoding")
                && error.contains(
                    "PGOPTIONS='-c standard_conforming_strings=on' \
                     pg_dump -E UTF8 -Fc --schema-only -d DBNAME -f FILE"
                ),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn check_session_refuses_standard_strings_off() {
        let error =
            check_session(&session_dump("UTF8", "off"), &file()).unwrap_err();
        assert!(
            error.contains("standard_conforming_strings off")
                && error.contains(
                    "PGOPTIONS='-c standard_conforming_strings=on' \
                     pg_dump -E UTF8 -Fc --schema-only -d DBNAME -f FILE"
                )
                && error.contains("options value"),
            "unexpected error: {error}"
        );
    }

    /// For a live connection, PGOPTIONS already has the setting on.
    /// Only an options value of the connection string or of a service
    /// can replace it, thus the error tells the user to change that
    /// value.
    #[test]
    fn check_session_names_the_options_of_a_connection() {
        let dump = session_dump("UTF8", "off");
        let error = check_session(&dump, &Source::Connection).unwrap_err();
        assert!(
            error.contains("standard_conforming_strings off")
                && error.contains("--dbname")
                && error.contains("pg_service.conf")
                && error.contains(
                    "add -c standard_conforming_strings=on to the end of \
                     that options value"
                )
                && !error.contains("Make the dump again"),
            "unexpected error: {error}"
        );
        let dump = session_dump("LATIN1", "on");
        let error = check_session(&dump, &Source::Connection).unwrap_err();
        assert!(
            error.contains("LATIN1 encoding")
                && !error.contains("Make the dump again"),
            "unexpected error: {error}"
        );
    }

    /// The error names a dump file of the user, and not the temporary
    /// file of a live connection
    #[test]
    fn load_failure_names_only_the_file_of_the_user() {
        assert_eq!(
            file().load_failure("bad"),
            "failed to load dump mydb.dump: bad"
        );
        assert_eq!(
            Source::Connection.load_failure("bad"),
            "failed to load the dump of the database: bad"
        );
    }

    #[test]
    fn is_utf8_ignores_case_and_punctuation() {
        assert!(is_utf8("UTF8"));
        assert!(is_utf8("utf-8"));
        assert!(is_utf8("Unicode"));
        assert!(!is_utf8("LATIN1"));
        assert!(!is_utf8("SQL_ASCII"));
    }

    #[test]
    fn encoding_in_finds_the_value_among_other_bytes() {
        let mut bytes = b"PGDMP\x01\xe9\xff".to_vec();
        bytes.extend_from_slice(b"SET client_encoding = 'LATIN1';\n\xe9");
        assert_eq!(encoding_in(&bytes).as_deref(), Some("LATIN1"));
        assert_eq!(encoding_in(b"PGDMP\xe9 no entry"), None);
        assert_eq!(encoding_in(b"SET client_encoding = '"), None);
    }
}
