//! clap definitions mirroring the Python cli.py interface

use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "pglifecycle",
    about = "PostgreSQL Schema Management",
    version
)]
pub struct Cli {
    /// Log to the specified filename. If not specified, log output is sent
    /// to STDOUT
    #[arg(short = 'L', long, global = true, help_heading = "Logging Options")]
    pub log_file: Option<PathBuf>,

    /// Increase output verbosity
    #[arg(short, long, global = true, help_heading = "Logging Options")]
    pub verbose: bool,

    /// Extra verbose debug logging
    #[arg(long, global = true, help_heading = "Logging Options")]
    pub debug: bool,

    #[command(subcommand)]
    pub action: Action,
}

#[derive(Subcommand)]
pub enum Action {
    /// Generate a pg_restore -Fc compatible archive of the project
    Build(Build),
    /// Create a skeleton project
    Create(Create),
    /// Generate the DDL to make a database match the project
    Deploy(Deploy),
    /// Create or update a project from a database or dump
    Pull(Pull),
}

impl Action {
    pub fn name(&self) -> &'static str {
        match self {
            Action::Build(_) => "build",
            Action::Create(_) => "create",
            Action::Deploy(_) => "deploy",
            Action::Pull(_) => "pull",
        }
    }
}

#[derive(Args)]
pub struct Build {
    /// The path to the pglifecycle project
    #[arg(value_name = "PROJECT")]
    pub project: PathBuf,

    /// The path to save the build artifact to
    #[arg(value_name = "DEST")]
    pub destination: PathBuf,
}

#[derive(Args)]
pub struct Create {
    /// Write to destination path even if it already exists
    #[arg(long)]
    pub force: bool,

    /// Override the default project name
    #[arg(long)]
    pub name: Option<String>,

    /// Do not create .gitkeep files
    #[arg(long)]
    pub no_gitkeep: bool,

    /// Specify the superuser name
    #[arg(long, default_value = "postgres")]
    pub superuser: String,

    /// Prefix each generated file with editor mode headers
    /// (`# -*- mode: pglifecycle -*-` and `# pglifecycle: <kind>`)
    #[arg(long)]
    pub include_mode_headers: bool,

    /// The path to create the skeleton project in
    #[arg(value_name = "DEST")]
    pub destination: PathBuf,
}

#[derive(Args)]
#[command(disable_help_flag = true)]
pub struct Deploy {
    /// Print help
    #[arg(long, action = clap::ArgAction::Help)]
    help: Option<bool>,

    /// Compare against a pre-existing pg_dump file instead of
    /// connecting to a database
    #[arg(short = 'D', long)]
    pub dump: Option<PathBuf>,

    /// Write the DDL script to a file instead of STDOUT
    #[arg(short = 'o', long)]
    pub output: Option<PathBuf>,

    /// With --dump, resolve the column types of each CREATE TABLE AS
    /// entry on the server of the connection options, as pull does
    #[arg(long, requires = "dump")]
    pub resolve_create_as: bool,

    /// Execute the script against the database in a single transaction
    /// via psql instead of only printing it
    #[arg(long, conflicts_with = "dump")]
    pub apply: bool,

    /// Include destructive statements (DROP, drop+recreate fallbacks)
    /// in the script
    #[arg(long)]
    pub allow_drop: bool,

    /// Drop indexes that the database has and the project does not.
    /// Without it, deploy keeps them, such as an index made at runtime
    #[arg(long)]
    pub allow_drop_indexes: bool,

    /// Drop or detach partitions that the database has and the project
    /// does not, with --allow-drop. Without it, deploy keeps them, such
    /// as a dated partition made at runtime
    #[arg(long)]
    pub allow_drop_partitions: bool,

    /// do not include privileges (grant/revoke)
    #[arg(short = 'x', long)]
    pub no_privileges: bool,

    /// do not set the owners of objects
    #[arg(short = 'O', long)]
    pub no_owner: bool,

    /// File to record DDL that fails to parse or format, and the
    /// statement in flight if interrupted (for reproducing hangs)
    #[arg(long, default_value = "pglifecycle-errors.log")]
    pub error_file: PathBuf,

    /// Exclude tables matching PATTERN (also matches views,
    /// materialized views, and sequences); repeatable. Conflicts with
    /// --dump
    #[arg(
        short = 'T',
        long = "exclude-table",
        value_name = "PATTERN",
        conflicts_with = "dump"
    )]
    pub exclude_table: Vec<String>,

    /// Exclude schemas matching PATTERN; repeatable. Conflicts with --dump
    #[arg(
        short = 'N',
        long = "exclude-schema",
        value_name = "PATTERN",
        conflicts_with = "dump"
    )]
    pub exclude_schema: Vec<String>,

    /// Exclude extensions matching PATTERN; repeatable. Conflicts with
    /// --dump
    #[arg(
        long = "exclude-extension",
        value_name = "PATTERN",
        conflicts_with = "dump"
    )]
    pub exclude_extension: Vec<String>,

    #[command(flatten)]
    pub connection: Connection,

    /// The path to the pglifecycle project
    #[arg(value_name = "PROJECT")]
    pub project: PathBuf,
}

/// PostgreSQL connection options shared by commands that talk to a
/// database; mirrors the client tools. pglifecycle gives the client
/// tools only the options that are set, thus libpq selects the other
/// values from its environment variables, a service and its defaults
#[derive(Args)]
pub struct Connection {
    /// database name to connect to (default: libpq selects it from
    /// PGDATABASE, a service or its default)
    #[arg(short, long, help_heading = "Connection Options")]
    pub dbname: Option<String>,

    /// database server host or socket directory (default: libpq
    /// selects it from PGHOST, a service or its default)
    #[arg(short = 'h', long, help_heading = "Connection Options")]
    pub host: Option<String>,

    /// database server port number (default: libpq selects it from
    /// PGPORT, a service or its default)
    #[arg(short, long, help_heading = "Connection Options")]
    pub port: Option<u16>,

    /// The PostgreSQL username to operate as (default: libpq selects it
    /// from PGUSER, a service or the operating system user)
    #[arg(short = 'U', long, help_heading = "Connection Options")]
    pub username: Option<String>,

    /// never prompt for password
    #[arg(short = 'w', long, help_heading = "Connection Options")]
    pub no_password: bool,

    /// prompt for a password up front (otherwise the prompt appears
    /// only when the server asks for one and PGPASSWORD or a pgpass
    /// file did not supply it)
    #[arg(short = 'W', long, help_heading = "Connection Options")]
    pub password: bool,

    /// Role to assume when connecting to a database
    #[arg(long, help_heading = "Connection Options")]
    pub role: Option<String>,
}

#[derive(Args)]
#[command(disable_help_flag = true)]
pub struct Pull {
    /// Print help
    #[arg(long, action = clap::ArgAction::Help)]
    help: Option<bool>,

    /// Use a pre-existing pg_dump file instead of connecting to a database
    #[arg(short = 'D', long)]
    pub dump: Option<PathBuf>,

    /// Do not extract cluster roles, users and tablespaces
    /// (pg_dumpall). They are extracted by default when connecting to
    /// a live database; pg_dumpall is always skipped with --dump (no
    /// live connection). Also ignore the ROLE, USER and GROUP entries
    /// of the archive
    #[arg(long)]
    pub no_roles: bool,

    /// Include role password hashes in extracted users (pg_dumpall runs
    /// with --no-role-passwords by default, omitting them), and the
    /// passwords of user mappings and subscription connections. These
    /// are written to the project, so only enable for trusted repos
    #[arg(long)]
    pub include_password_hashes: bool,

    /// Prefix each generated file with editor mode headers
    /// (`# -*- mode: pglifecycle -*-` and `# pglifecycle: <kind>`)
    #[arg(long)]
    pub include_mode_headers: bool,

    /// Specify a file with files to skip writing
    #[arg(short, long)]
    pub ignore: Option<PathBuf>,

    /// With --dump, resolve the column types of each CREATE TABLE AS
    /// entry on the server of the connection options. The server only
    /// describes the query; the query does not run
    #[arg(long, requires = "dump")]
    pub resolve_create_as: bool,

    /// Write to destination path even if it already exists
    #[arg(long)]
    pub force: bool,

    /// Merge into an existing project, rewriting only changed files
    #[arg(long, conflicts_with = "force")]
    pub update: bool,

    /// With --update, delete project files whose objects no longer
    /// exist in the database
    #[arg(long, requires = "update")]
    pub prune: bool,

    /// Create a .gitkeep file in empty directories
    #[arg(long, conflicts_with = "remove_empty_dirs")]
    pub gitkeep: bool,

    /// Remove empty directories after generation
    #[arg(long)]
    pub remove_empty_dirs: bool,

    /// Deprecated: unparsed dump items are always written to
    /// remaining.yaml. Accepted for compatibility and ignored.
    #[arg(long, hide = true)]
    pub save_remaining: bool,

    /// Accept a project that does not reproduce the source database.
    /// Without this, pull fails when any dump entry could not be
    /// modeled; the entries are written to remaining.yaml either way
    #[arg(long)]
    pub allow_unsupported: bool,

    /// File to record DDL that fails to parse or format, and the
    /// statement in flight if interrupted (for reproducing hangs)
    #[arg(long, default_value = "pglifecycle-errors.log")]
    pub error_file: PathBuf,

    /// Exclude tables matching PATTERN (also matches views,
    /// materialized views, and sequences); repeatable. Conflicts with
    /// --dump
    #[arg(
        short = 'T',
        long = "exclude-table",
        value_name = "PATTERN",
        conflicts_with = "dump"
    )]
    pub exclude_table: Vec<String>,

    /// Exclude schemas matching PATTERN; repeatable. Conflicts with --dump
    #[arg(
        short = 'N',
        long = "exclude-schema",
        value_name = "PATTERN",
        conflicts_with = "dump"
    )]
    pub exclude_schema: Vec<String>,

    /// Exclude extensions matching PATTERN; repeatable. Conflicts with
    /// --dump
    #[arg(
        long = "exclude-extension",
        value_name = "PATTERN",
        conflicts_with = "dump"
    )]
    pub exclude_extension: Vec<String>,

    /// libpgfmt style for view queries and function bodies: pg_dump,
    /// river, mozilla, aweber, dbt, gitlab, kickstarter, or mattmc3. Note
    /// that `deploy` always compares using the default (pg_dump), so a
    /// non-default style here makes `deploy` report formatting-only
    /// differences
    #[arg(long, value_name = "STYLE", default_value = "pg_dump",
          value_parser = parse_style)]
    pub style: libpgfmt::style::Style,

    #[command(flatten)]
    pub connection: Connection,

    /// skip restoration of object ownership
    #[arg(short = 'O', long, help_heading = "DDL Options")]
    pub no_owner: bool,

    /// do not include privileges (grant/revoke)
    #[arg(short = 'x', long, help_heading = "DDL Options")]
    pub no_privileges: bool,

    /// do not include security label assignments
    #[arg(long, help_heading = "DDL Options")]
    pub no_security_labels: bool,

    /// do not include tablespace assignments or tablespaces
    #[arg(long, help_heading = "DDL Options")]
    pub no_tablespaces: bool,

    /// Destination directory for the project
    #[arg(value_name = "DEST")]
    pub destination: PathBuf,
}

/// Parse a libpgfmt style name for `--style`, surfacing the supported
/// names on error.
fn parse_style(value: &str) -> Result<libpgfmt::style::Style, String> {
    value.parse()
}
