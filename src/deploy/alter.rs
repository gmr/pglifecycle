//! In-place ALTER renderers for objects that exist in both the
//! project and the database but differ. Each resolver returns either
//! the statements that reconcile the database in place or
//! [`Resolution::Replace`], the gated drop+recreate fallback the
//! caller assembles from the build archive's entries.
//!
//! Trigger and constraint drops are not gated: they lose no data and
//! the repo is authoritative. Data-destructive statements (DROP
//! COLUMN, ALTER COLUMN TYPE) are gated by `--allow-drop`. The drop of
//! an index that the project does not have is gated by
//! `--allow-drop-indexes`: such an index is often made at runtime, and
//! one such as HNSW is slow to make again. A changed index is dropped
//! and made again without a gate.
//!
//! The resolver of a type that moves to definition comparison (see
//! `diff::compare`) goes in its own file under `alter/`, for example
//! `alter/publication.rs`, so that work on separate types does not
//! change the same lines.

pub(crate) mod access_method;
pub(crate) mod collation;
pub(crate) mod conversion;
pub(crate) mod default_privileges;
pub(crate) mod event_trigger;
mod publication;
pub(crate) mod statistics;
mod subscription;
pub(crate) mod text_search;

use serde_json::{Map, Value};

use crate::build;
use crate::deploy::diff::{
    canonical_collation, canonical_domain, canonical_type, identity_type,
    result_type,
};
use crate::models::{
    CheckConstraint, Column, ColumnDefault, ColumnGenerated, ColumnNotNull,
    ColumnSetting, Definition, Domain, DomainConstraint, ExcludeConstraint,
    Extension, ForeignDataWrapper, ForeignKey, Function, GeneratedKind, Index,
    MaterializedView, NotNullConstraint, Policy, ReplicaIdentity, Rule,
    Schema, Sequence, SequenceOptions, Server, Table, TablePartition, Trigger,
    Type, UserMapping, View, ViewColumn,
};
use crate::project::{routine_base_name, split_sql_name};
use crate::utils::{
    dollar_quote, make_object_name, postgres_value, quote_ident,
    quote_routine_name, raw_value, user_mapping_subject,
};

mod procedure;

pub(crate) mod aggregate;
pub(crate) mod cast;
pub(crate) mod names;
pub(crate) mod operator;
pub(crate) mod operator_class;
pub(crate) mod security_label;
pub(crate) mod transform;

/// One reconciliation statement
pub(crate) struct Alter {
    pub sql: String,
    pub destructive: bool,
    /// The object the statement reconciles, when it is a child of the
    /// object being altered that the script names on its own (a
    /// policy, or the table's row security)
    pub label: Option<String>,
    /// Withholding this statement can leave the database allowing
    /// access that the project does not
    pub fails_open: bool,
    /// The statement drops an index that the project does not have;
    /// deploy keeps the index unless `--allow-drop-indexes` is given
    pub index_removal: bool,
    /// The schema that the statement names and that must exist before
    /// it runs (ALTER DEFAULT PRIVILEGES IN SCHEMA)
    pub schema: Option<String>,
    /// The column that the statement links a sequence to (OWNED BY),
    /// which needs the owner of the table; deploy runs it after each
    /// owner change
    pub links: Option<String>,
    /// The statement unlinks a sequence from a column (OWNED BY NONE).
    /// A drop of the column or of its table drops the sequence, thus
    /// deploy runs it before all other statements
    pub unlinks: bool,
    /// The primary key or unique constraint that the statement drops.
    /// A foreign key of another table can reference it, thus deploy
    /// drops such a foreign key first and adds it again after the
    /// statements of the table
    pub drops_key: Option<String>,
    /// The statement adds a column with a default. These are the same
    /// change as two statements: the ADD COLUMN with no default, and
    /// the SET DEFAULT. deploy uses them when the default calls a new
    /// function with a SQL-standard body that comes later, as that
    /// function can read the column
    pub default: Option<(String, String)>,
    /// The statement needs the in-place statements of other objects;
    /// deploy runs it after all in-place statements
    pub deferred: bool,
}

impl Alter {
    pub(crate) fn new(sql: String) -> Self {
        Self {
            sql,
            destructive: false,
            label: None,
            fails_open: false,
            index_removal: false,
            schema: None,
            links: None,
            unlinks: false,
            drops_key: None,
            default: None,
            deferred: false,
        }
    }

    pub(crate) fn index_removal(sql: String) -> Self {
        Self {
            index_removal: true,
            ..Self::new(sql)
        }
    }

    pub(crate) fn destructive(sql: String) -> Self {
        Self {
            destructive: true,
            ..Self::new(sql)
        }
    }

    pub(crate) fn labeled(self, label: &str) -> Self {
        Self {
            label: Some(label.to_string()),
            ..self
        }
    }
}

/// The outcome of resolving a changed object
pub(crate) enum Resolution {
    /// Reconcile in place with these statements
    Statements(Vec<Alter>),
    /// Re-issue the object's CREATE as `CREATE OR REPLACE` (functions
    /// and views); non-destructive, the caller rewrites the entry's
    /// leading verb. `CREATE OR REPLACE` keeps the existing comment, so
    /// `comment` carries the `COMMENT ON` statement to run afterward
    /// when it changed (including the `IS NULL` form on removal); `None`
    /// means the comment is unchanged.
    /// `then` holds statements to run after it, which reconcile the
    /// object's children (a view's rules).
    OrReplace {
        comment: Option<String>,
        then: Vec<Alter>,
    },
    /// No in-place form exists (or is implemented yet): drop and
    /// recreate from the repo definition, gated behind --allow-drop
    Replace,
    /// [`Resolution::Replace`], after `before`, the statements that the
    /// drop and the create need first. `drop` drops the object in place
    /// of the DROP statement of the archive entry.
    Rebuild { before: Vec<Alter>, drop: String },
}

impl Resolution {
    /// True when the statements change the object in place
    pub(crate) fn in_place(&self) -> bool {
        matches!(self, Resolution::Statements(_))
    }

    /// True when deploy drops the object and makes it again.
    /// [`Resolution::OrReplace`] is a third case: neither in place nor
    /// a replacement
    pub(crate) fn replaces(&self) -> bool {
        matches!(self, Resolution::Replace | Resolution::Rebuild { .. })
    }
}

/// The indexes of partitioned tables, as (schema, name), that deploy
/// drops and makes again with the indexes of their partitions.
/// PostgreSQL cannot drop a partition's index while it is attached,
/// and dropping the partitioned table's index drops its partitions'
/// indexes too, so a change to any index of the group rebuilds all of
/// it.
pub(crate) type IndexGroups = std::collections::BTreeSet<(String, String)>;

/// The index groups that the changed tables rebuild: each index of a
/// partitioned table that is changed or removed, and the parent of each
/// partition index that is changed or removed. A change to the comment
/// only is made in place, so it rebuilds nothing.
pub(crate) fn rebuilt_index_groups<'a>(
    tables: impl Iterator<Item = (&'a Table, &'a Table)>,
) -> IndexGroups {
    let mut groups = IndexGroups::new();
    for (repo, db) in tables {
        for existing in db.indexes.iter().flatten() {
            let unchanged = repo
                .indexes
                .iter()
                .flatten()
                .find(|index| index.name == existing.name)
                .is_some_and(|wanted| {
                    same_but_comment(
                        &wanted.canonical(),
                        &existing.canonical(),
                    )
                });
            if unchanged {
                continue;
            }
            if let Some(parent) = &existing.parent {
                groups.insert(parent_index(parent, &db.schema));
            }
            if existing.recurse == Some(false) {
                groups.insert((db.schema.clone(), existing.name.clone()));
            }
        }
    }
    groups
}

/// The (schema, name) of a partition index's parent; a parent without a
/// schema is in the partition's
pub(crate) fn parent_index(parent: &str, schema: &str) -> (String, String) {
    match split_sql_name(parent) {
        (parent_schema, name) if parent_schema.is_empty() => {
            (schema.to_string(), name)
        }
        key => key,
    }
}

/// Two indexes that differ at most in their comment
fn same_but_comment(a: &Index, b: &Index) -> bool {
    let without = |index: &Index| Index {
        comment: None,
        ..index.clone()
    };
    without(a) == without(b)
}

/// Resolve a changed object into in-place statements where supported
#[cfg(test)]
pub(crate) fn resolve(repo: &Definition, database: &Definition) -> Resolution {
    resolve_with(
        repo,
        database,
        &IndexGroups::new(),
        &operator_class::Families::new(),
    )
}

/// [`resolve`], with the index groups that the plan rebuilds and the
/// members that the database keeps for each operator class in its
/// family. The security labels change after the other statements (see
/// [`security_label`]); a drop and a create makes them again from the
/// entries of the build.
pub(crate) fn resolve_with(
    repo: &Definition,
    database: &Definition,
    groups: &IndexGroups,
    families: &operator_class::Families,
) -> Resolution {
    let labels = security_label::alters(repo, database);
    if labels.is_empty() {
        return resolve_object(repo, database, groups, families);
    }
    let repo = security_label::without(repo);
    let database = security_label::without(database);
    let resolution = if super::diff::same(&repo, &database) {
        Resolution::Statements(Vec::new())
    } else {
        resolve_object(&repo, &database, groups, families)
    };
    match resolution {
        Resolution::Statements(mut alters) => {
            alters.extend(labels);
            Resolution::Statements(alters)
        }
        Resolution::OrReplace { comment, mut then } => {
            then.extend(labels);
            Resolution::OrReplace { comment, then }
        }
        other => other,
    }
}

/// [`resolve_with`] for all but the security labels
fn resolve_object(
    repo: &Definition,
    database: &Definition,
    groups: &IndexGroups,
    families: &operator_class::Families,
) -> Resolution {
    match (repo, database) {
        (Definition::Table(repo), Definition::Table(db)) => {
            table_in(repo, db, groups)
        }
        (Definition::Sequence(repo), Definition::Sequence(db)) => {
            sequence(repo, db)
        }
        (Definition::Domain(repo), Definition::Domain(db)) => domain(repo, db),
        (Definition::Type(repo), Definition::Type(db)) => user_type(repo, db),
        (Definition::Extension(repo), Definition::Extension(db)) => {
            extension(repo, db)
        }
        (Definition::Schema(repo), Definition::Schema(db)) => schema(repo, db),
        // CREATE OR REPLACE handles function bodies and view queries in
        // place; a change that it refuses (see `replaceable`) drops the
        // function first
        (Definition::Function(repo), Definition::Function(db)) => {
            if replaceable(repo, db) {
                Resolution::OrReplace {
                    comment: comment_delta(
                        "FUNCTION",
                        &function_target(repo),
                        &repo.comment,
                        &db.comment,
                    ),
                    then: Vec::new(),
                }
            } else {
                Resolution::Replace
            }
        }
        (Definition::View(repo), Definition::View(db)) => view(repo, db),
        (
            Definition::MaterializedView(repo),
            Definition::MaterializedView(db),
        ) => materialized_view(repo, db),
        (Definition::Procedure(repo), Definition::Procedure(db)) => {
            procedure::procedure(repo, db)
        }
        (
            Definition::ForeignDataWrapper(repo),
            Definition::ForeignDataWrapper(db),
        ) => fdw(repo, db),
        (Definition::Server(repo), Definition::Server(db)) => server(repo, db),
        (Definition::UserMapping(repo), Definition::UserMapping(db)) => {
            user_mapping(repo, db)
        }
        (Definition::Publication(repo), Definition::Publication(db)) => {
            publication::publication(repo, db)
        }
        (Definition::Subscription(repo), Definition::Subscription(db)) => {
            subscription::subscription(repo, db)
        }
        (
            Definition::DefaultPrivileges(repo),
            Definition::DefaultPrivileges(db),
        ) => default_privileges::default_privileges(repo, db),
        (Definition::Aggregate(repo), Definition::Aggregate(db)) => {
            aggregate::aggregate(repo, db)
        }
        (Definition::Cast(repo), Definition::Cast(db)) => cast::cast(repo, db),
        (Definition::Operator(repo), Definition::Operator(db)) => {
            operator::operator(repo, db)
        }
        (Definition::OperatorClass(repo), Definition::OperatorClass(db)) => {
            operator_class::operator_class(repo, db, families)
        }
        (Definition::OperatorFamily(repo), Definition::OperatorFamily(db)) => {
            operator_class::operator_family(repo, db)
        }
        (Definition::Transform(repo), Definition::Transform(db)) => {
            transform::transform(repo, db)
        }
        (Definition::Statistics(repo), Definition::Statistics(db)) => {
            statistics::statistics(repo, db)
        }
        (Definition::EventTrigger(repo), Definition::EventTrigger(db)) => {
            event_trigger::event_trigger(repo, db)
        }
        (Definition::Collation(repo), Definition::Collation(db)) => {
            collation::collation(repo, db)
        }
        (Definition::Conversion(repo), Definition::Conversion(db)) => {
            conversion::conversion(repo, db)
        }
        (Definition::AccessMethod(repo), Definition::AccessMethod(db)) => {
            access_method::access_method(repo, db)
        }
        (Definition::TextSearch(repo), Definition::TextSearch(db)) => {
            text_search::text_search(repo, db)
        }
        _ => Resolution::Replace,
    }
}

/// The name that `COMMENT ON FUNCTION` gives a function. A name that
/// carries its argument types keeps them, and a name with no argument
/// types, such as `f(x)` with parameters, is one identifier
fn function_target(function: &Function) -> String {
    let bare = routine_base_name(&function.name, &function.parameters);
    let name = if bare == function.name {
        quote_ident(bare)
    } else {
        quote_routine_name(&function.name)
    };
    format!("{}.{name}", quote_ident(&function.schema))
}

pub(super) fn qualified(schema: &str, name: &str) -> String {
    format!("{}.{}", quote_ident(schema), quote_ident(name))
}

/// Whether `CREATE OR REPLACE FUNCTION` can change `db` into `repo`.
/// PostgreSQL 18 (`ProcedureCreate` in src/backend/catalog/pg_proc.c)
/// refuses to change the kind (a window function is a different kind),
/// the return type or whether it returns a set, the output row of `OUT`
/// and `INOUT` parameters when the function returns `record` (also
/// `RETURNS TABLE` with more than one column), or the name of an input parameter that has a name,
/// and to remove a default. It also refuses to change the type of
/// a default, which is the type of its parameter except for a
/// polymorphic parameter; deploy does not compare that type.
fn replaceable(repo: &Function, db: &Function) -> bool {
    let window = |function: &Function| function.window.unwrap_or(false);
    let inputs = |function: &Function| {
        function
            .parameters
            .iter()
            .flatten()
            .filter(|p| !matches!(p.mode.as_str(), "OUT" | "TABLE"))
            .map(|p| (p.name.clone(), p.default.is_some()))
            .collect::<Vec<_>>()
    };
    let (repo_inputs, db_inputs) = (inputs(repo), inputs(db));
    let defaults = |inputs: &[(Option<String>, bool)]| {
        inputs.iter().filter(|(_, default)| *default).count()
    };
    window(repo) == window(db)
        && returns_equal(repo, db)
        && (!returns_record(repo)
            || out_parameters(repo) == out_parameters(db))
        && repo_inputs.iter().zip(&db_inputs).all(|(r, d)| {
            d.0.as_deref().is_none_or(str::is_empty) || r.0 == d.0
        })
        && defaults(&repo_inputs) >= defaults(&db_inputs)
}

/// True when two functions' return types are the same modulo type
/// aliasing (`int4` vs `integer`) and typmods, which PostgreSQL does
/// not keep in a return type. The name of the column of a
/// `TABLE(...)` with one column is not in the return type.
fn returns_equal(repo: &Function, db: &Function) -> bool {
    match (&repo.returns, &db.returns) {
        (Some(r), Some(d)) => result_type(r) == result_type(d),
        (r, d) => r == d,
    }
}

/// True when a function returns `record`, `SETOF record`, or
/// `TABLE(...)` with more than one column. PostgreSQL compares the
/// output row only for these functions. A function with no return type
/// in the project returns the type that its `OUT` parameters give, so
/// it is compared too.
fn returns_record(function: &Function) -> bool {
    function.returns.as_deref().is_none_or(|returns| {
        let returns = result_type(returns);
        returns == "record"
            || returns == "setof record"
            || returns.starts_with("table(")
    })
}

/// The `OUT`/`INOUT`/`TABLE`-mode parameters that make up a function's
/// output signature, with types canonicalized so an alias does not
/// spuriously diff. `CREATE OR REPLACE FUNCTION` cannot change this
/// signature of a function that returns `record`, so callers must fall
/// back to a drop+recreate when it differs.
fn out_parameters(function: &Function) -> Vec<(String, String, String)> {
    function
        .parameters
        .iter()
        .flatten()
        .filter(|p| matches!(p.mode.as_str(), "OUT" | "INOUT" | "TABLE"))
        .map(|p| {
            (
                p.mode.clone(),
                p.name.clone().unwrap_or_default(),
                identity_type(&p.data_type),
            )
        })
        .collect()
}

/// CREATE OR REPLACE VIEW only succeeds when the new query's output
/// columns stay compatible with the existing view: same names in the
/// same order, with new columns added only at the end. A rename,
/// reorder, or removal must fall back to the gated drop+recreate path.
/// Column types can also force a drop, but the project model does not
/// carry view column types, so only the name-level guard is applied
/// here.
fn view(repo: &View, db: &View) -> Resolution {
    let name = qualified(&repo.schema, &repo.name);
    let mut then = Vec::new();
    if view_columns_compatible(repo, db)
        && triggers(
            &name,
            repo.triggers.as_deref().unwrap_or_default(),
            db.triggers.as_deref().unwrap_or_default(),
            &mut then,
        )
    {
        rules(
            &name,
            repo.rules.as_deref().unwrap_or_default(),
            db.rules.as_deref().unwrap_or_default(),
            &mut then,
        );
        column_comments(
            &name,
            repo.columns.as_deref(),
            db.columns.as_deref(),
            &mut then,
        );
        Resolution::OrReplace {
            comment: comment_delta("VIEW", &name, &repo.comment, &db.comment),
            then,
        }
    } else {
        Resolution::Replace
    }
}

/// A materialized view has no in-place form, except for its comment
/// and the comments on its columns
fn materialized_view(
    repo: &MaterializedView,
    db: &MaterializedView,
) -> Resolution {
    let without = |view: &MaterializedView| {
        Definition::MaterializedView(MaterializedView {
            comment: None,
            columns: view.columns.as_ref().map(|columns| {
                columns
                    .iter()
                    .map(|c| ViewColumn::Name(view_column_name(c).into()))
                    .collect()
            }),
            ..view.clone()
        })
    };
    if !super::diff::same(&without(repo), &without(db)) {
        return Resolution::Replace;
    }
    let name = qualified(&repo.schema, &repo.name);
    let mut alters = Vec::new();
    column_comments(
        &name,
        repo.columns.as_deref(),
        db.columns.as_deref(),
        &mut alters,
    );
    push_comment(
        &mut alters,
        "MATERIALIZED VIEW",
        &name,
        &repo.comment,
        &db.comment,
    );
    Resolution::Statements(alters)
}

/// The comments in the `columns` of a view or a materialized view that
/// the project changes. A comment that the project removes is cleared.
fn column_comments(
    relation: &str,
    repo: Option<&[ViewColumn]>,
    db: Option<&[ViewColumn]>,
    alters: &mut Vec<Alter>,
) {
    let comments = |columns: Option<&[ViewColumn]>| {
        columns
            .unwrap_or_default()
            .iter()
            .filter_map(|column| match column {
                ViewColumn::Detailed {
                    name,
                    comment: Some(comment),
                    ..
                } => Some((name.clone(), comment.clone())),
                _ => None,
            })
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let (wanted, existing) = (comments(repo), comments(db));
    let target = |column: &str| format!("{relation}.{}", quote_ident(column));
    for (column, comment) in &wanted {
        if existing.get(column) != Some(comment) {
            alters.push(Alter::new(comment_on(
                "COLUMN",
                &target(column),
                Some(comment),
            )));
        }
    }
    for column in existing.keys().filter(|c| !wanted.contains_key(*c)) {
        alters.push(Alter::new(comment_on("COLUMN", &target(column), None)));
    }
}

pub(super) fn view_column_name(column: &ViewColumn) -> &str {
    match column {
        ViewColumn::Name(name) => name,
        ViewColumn::Detailed { name, .. } => name,
    }
}

/// The `columns` of a view or a materialized view in the form deploy
/// compares: an entry with no comment and no labels is a name, the
/// names that the query gives follow a short list, and a list that
/// gives only the names that the query gives is no list
pub(crate) fn canonical_view_columns(
    columns: Option<&[ViewColumn]>,
    query: Option<&str>,
) -> Option<Vec<ViewColumn>> {
    let mut columns: Vec<ViewColumn> = columns?
        .iter()
        .map(|column| match column {
            ViewColumn::Detailed {
                name,
                comment: None,
                security_labels: None,
            } => ViewColumn::Name(name.clone()),
            column => column.clone(),
        })
        .collect();
    let Some(queried) = query.and_then(crate::ddl::query_column_names) else {
        return Some(columns);
    };
    columns.extend(
        queried
            .iter()
            .skip(columns.len())
            .map(|name| ViewColumn::Name(name.clone())),
    );
    let only_names = columns.iter().all(|c| matches!(c, ViewColumn::Name(_)));
    let names: Vec<&str> = columns.iter().map(view_column_name).collect();
    (!only_names || names != queried).then_some(columns)
}

/// True when `repo`'s columns are the `db` columns optionally followed
/// by additional columns (the only mutation CREATE OR REPLACE VIEW
/// permits). The names come from the column list of each view, else
/// from its query (see [`crate::ddl::query_column_names`]). Unknown names on either
/// side are treated as compatible, so the caller keeps the existing OR
/// REPLACE behavior rather than forcing an unnecessary drop.
fn view_columns_compatible(repo: &View, db: &View) -> bool {
    let (Some(repo_cols), Some(db_cols)) =
        (view_column_names(repo), view_column_names(db))
    else {
        return true;
    };
    if repo_cols.len() < db_cols.len() {
        return false;
    }
    repo_cols.iter().zip(db_cols.iter()).all(|(r, d)| r == d)
}

/// The names of the output columns of a view: its column list, then
/// the names that its query gives to the columns after the list. With
/// a column list and a query whose names are not known, only the list
fn view_column_names(view: &View) -> Option<Vec<String>> {
    let listed: Option<Vec<String>> = view.columns.as_ref().map(|columns| {
        columns
            .iter()
            .map(|column| view_column_name(column).to_string())
            .collect()
    });
    let queried = view
        .query
        .as_deref()
        .and_then(crate::ddl::query_column_names);
    match (listed, queried) {
        (Some(mut listed), Some(queried)) => {
            listed.extend(queried.into_iter().skip(listed.len()));
            Some(listed)
        }
        (Some(listed), None) => Some(listed),
        (None, queried) => queried,
    }
}

#[cfg(test)]
fn table(repo: &Table, db: &Table) -> Resolution {
    table_in(repo, db, &IndexGroups::new())
}

/// A changed table, with the index groups that the plan rebuilds
fn table_in(repo: &Table, db: &Table, groups: &IndexGroups) -> Resolution {
    // Validating a NOT NULL on a local column changes how it is
    // written, not only its state, so it is found before the two sides
    // are made canonical: afterwards the repo's copy has moved onto the
    // column while the database's NOT VALID copy has not
    let name = qualified(&repo.schema, &repo.name);
    let mut validations = Vec::new();
    let db = &validate_local_not_nulls(&name, repo, db, &mut validations);
    // reconcile canonical forms; see Table::canonical
    let (repo, db) = (&repo.canonical(), &db.canonical());
    // foreign tables (a `server` on either side) reconcile through a
    // dedicated path: only OPTIONS and the comment are alterable in
    // place, everything else rebuilds
    if repo.server.is_some() || db.server.is_some() {
        return foreign_table(repo, db);
    }
    // properties only expressible by rebuilding the table
    if repo.sql != db.sql
        || repo.unlogged != db.unlogged
        || repo.from_type != db.from_type
        || repo.parents != db.parents
        || repo.like_table != db.like_table
        || repo.partition != db.partition
        || repo.access_method != db.access_method
        || repo.storage_parameters != db.storage_parameters
        || repo.tablespace != db.tablespace
        || repo.index_tablespace != db.index_tablespace
        || repo.server != db.server
        || repo.options != db.options
    {
        return Resolution::Replace;
    }
    let mut alters = validations;
    key_drops(&name, repo, db, &mut alters);
    if !columns(&name, repo, db, &mut alters)
        || !constraints(&name, repo, db, &mut alters)
        || !triggers(
            &name,
            repo.triggers.as_deref().unwrap_or_default(),
            db.triggers.as_deref().unwrap_or_default(),
            &mut alters,
        )
    {
        return Resolution::Replace;
    }
    column_settings(&name, repo, db, &mut alters);
    indexes(&name, repo, db, groups, &mut alters);
    // after the columns and the indexes, which PARTITION OF copies
    if !partitions(&name, repo, db, &mut alters) {
        return Resolution::Replace;
    }
    rules(
        &name,
        repo.rules.as_deref().unwrap_or_default(),
        db.rules.as_deref().unwrap_or_default(),
        &mut alters,
    );
    // after the indexes and the key constraints, which a USING INDEX
    // identity and CLUSTER ON name. A rebuilt index or key loses its
    // mark, so the mark is set again although both sides name the same
    // index. The mark on a key whose add is gated is gated with it:
    // without the add, the key does not exist.
    let identity_index = match &repo.replica_identity {
        Some(ReplicaIdentity::Index { index }) => Some(index),
        _ => None,
    };
    if repo.replica_identity != db.replica_identity
        || index_rebuilt(identity_index, repo, db, groups)
    {
        let sql = build::render_replica_identity(
            repo.replica_identity.as_ref(),
            &name,
            |_| true,
        )
        .unwrap_or_else(|| {
            format!("ALTER TABLE ONLY {name} REPLICA IDENTITY DEFAULT")
        });
        alters.push(Alter {
            destructive: identity_index
                .is_some_and(|index| replaced_keys(repo, db).contains(index)),
            ..Alter::new(format!("{sql};\n"))
        });
    }
    if repo.cluster_on != db.cluster_on
        || index_rebuilt(repo.cluster_on.as_ref(), repo, db, groups)
    {
        let sql = match &repo.cluster_on {
            Some(index) => build::render_cluster_on(&name, index),
            None => format!("ALTER TABLE {name} SET WITHOUT CLUSTER"),
        };
        alters.push(Alter {
            destructive: repo
                .cluster_on
                .as_ref()
                .is_some_and(|index| replaced_keys(repo, db).contains(index)),
            ..Alter::new(format!("{sql};\n"))
        });
    }
    constraint_comments(&name, repo, db, &mut alters);
    row_security(&name, repo, db, &mut alters);
    policies(&name, repo, db, &mut alters);
    push_comment(&mut alters, "TABLE", &name, &repo.comment, &db.comment);
    Resolution::Statements(alters)
}

/// Partition reconciliation for a partitioned table. A new partition
/// that the project gives by its bounds only is made with CREATE TABLE
/// ... PARTITION OF. A new partition that is a table of its own
/// (`attached: true`) is attached by the plan, after its table and
/// indexes (see `deploy::plan`). A partition that the project does not
/// have is dropped when it is only bounds in the database, and
/// detached when it is a table of its own: the project then has the
/// table, as diff removes from `db` each such partition whose table
/// the project does not have, and the plan drops that table. Both
/// lose data of the partitioned table, thus they are destructive.
/// Other changes to a partition, for example its bounds, need the
/// table made again: the result is then false.
fn partitions(
    name: &str,
    repo: &Table,
    db: &Table,
    alters: &mut Vec<Alter>,
) -> bool {
    let key = |p: &TablePartition| (p.schema.clone(), p.name.clone());
    let wanted = repo.partitions.as_deref().unwrap_or_default();
    let existing = db.partitions.as_deref().unwrap_or_default();
    let find = |list: &[TablePartition], p: &TablePartition| {
        list.iter().find(|other| key(other) == key(p)).cloned()
    };
    let without_comment = |p: &TablePartition| TablePartition {
        comment: None,
        ..p.clone()
    };
    for old in existing {
        let partition = qualified(&old.schema, &old.name);
        match find(wanted, old) {
            Some(new) if without_comment(&new) != without_comment(old) => {
                return false;
            }
            Some(new) => {
                push_comment(
                    alters,
                    "TABLE",
                    &partition,
                    &new.comment,
                    &old.comment,
                );
            }
            None if old.attached == Some(true) => {
                alters.push(Alter::destructive(format!(
                    "ALTER TABLE {name} DETACH PARTITION {partition};\n"
                )));
            }
            None => {
                alters.push(Alter::destructive(format!(
                    "DROP TABLE {partition};\n"
                )));
            }
        }
    }
    for new in wanted {
        if new.attached == Some(true) || find(existing, new).is_some() {
            continue;
        }
        let partition = qualified(&new.schema, &new.name);
        alters.push(Alter::new(format!(
            "CREATE TABLE {partition} PARTITION OF {name} {};\n",
            build::render_partition_for_values(new)
        )));
        if new.comment.is_some() {
            push_comment(alters, "TABLE", &partition, &new.comment, &None);
        }
    }
    true
}

/// True when deploy drops and makes again `index`, an index, primary
/// key or unique constraint that the repo's USING INDEX replica
/// identity or `cluster_on` names: [`indexes`] rebuilds a changed
/// index, the dependents of a function drop one from the database
/// side, [`indexes`] rebuilds an index of a rebuilt group in `groups`,
/// and [`key_drops`] drops a changed key. PostgreSQL clears the
/// identity and the CLUSTER mark when it drops the index.
fn index_rebuilt(
    index: Option<&String>,
    repo: &Table,
    db: &Table,
    groups: &IndexGroups,
) -> bool {
    let Some(index) = index else {
        return false;
    };
    let find = |table: &Table| {
        table
            .indexes
            .iter()
            .flatten()
            .find(|i| &i.name == index)
            .cloned()
    };
    let in_rebuilt_group = find(db).is_some_and(|i| {
        groups.contains(&(db.schema.clone(), i.name.clone()))
            || i.parent.as_deref().is_some_and(|parent| {
                groups.contains(&parent_index(parent, &db.schema))
            })
    });
    in_rebuilt_group
        || matches!((find(repo), find(db)), (Some(r), d) if d.as_ref() != Some(&r))
        || dropped_keys(repo, db).contains(index)
}

/// Rule reconciliation for a table or view. A changed rule is
/// replaced in place with CREATE OR REPLACE RULE, which keeps its
/// state and comment, so those are set only when they differ. A
/// removed rule is dropped, gated: a DO INSTEAD NOTHING rule can block
/// writes, and a project pulled before rules were modeled has none, so
/// the gate stops a deploy from stripping every rule.
fn rules(
    relation: &str,
    wanted: &[Rule],
    existing: &[Rule],
    alters: &mut Vec<Alter>,
) {
    let body = |rule: &Rule| Rule {
        enabled: None,
        comment: None,
        ..rule.clone()
    };
    for old in existing {
        if !wanted.iter().any(|r| r.name == old.name) {
            alters.push(Alter::destructive(format!(
                "DROP RULE IF EXISTS {} ON {relation};\n",
                quote_ident(&old.name)
            )));
        }
    }
    for rule in wanted {
        let old = existing.iter().find(|r| r.name == rule.name);
        if old.map(body) != Some(body(rule)) {
            alters.push(Alter::new(format!(
                "{};\n",
                build::render_rule(rule, relation, true)
            )));
        }
        let state = |r: &Rule| {
            r.enabled
                .as_deref()
                .map(str::to_uppercase)
                .filter(|s| s != "ORIGIN")
        };
        if old.and_then(state) != state(rule) {
            let sql = build::render_rule_state(rule, relation).unwrap_or_else(
                || {
                    format!(
                        "ALTER TABLE {relation} ENABLE RULE {}",
                        quote_ident(&rule.name)
                    )
                },
            );
            alters.push(Alter::new(format!("{sql};\n")));
        }
        let comment = old.and_then(|r| r.comment.clone());
        push_comment(
            alters,
            "RULE",
            &format!("{} ON {relation}", quote_ident(&rule.name)),
            &rule.comment,
            &comment,
        );
    }
}

/// Comments on the table's other constraints, after the statements
/// that reconcile the constraints themselves. A constraint those
/// statements add loses any comment it had, so its comment is set
/// again. A comment the repo removes is cleared only while the
/// constraint stays; a dropped constraint takes its comment with it.
fn constraint_comments(
    table: &str,
    repo: &Table,
    db: &Table,
    alters: &mut Vec<Alter>,
) {
    let wanted = repo.constraint_comments.clone().unwrap_or_default();
    let existing = db.constraint_comments.clone().unwrap_or_default();
    // a constraint that the plan adds, or drops and adds again, has no
    // comment
    let marker = |name: &str| format!("ADD CONSTRAINT {} ", quote_ident(name));
    let added = |name: &str| {
        alters.iter().any(|a| {
            a.sql.contains(&marker(name))
                || a.drops_key.as_deref() == Some(name)
        })
    };
    // the comment on a key that a gated add replaces is gated with the
    // add: without the add, the constraint does not exist
    let gated = |name: &str| {
        alters
            .iter()
            .any(|a| a.destructive && a.sql.contains(&marker(name)))
    };
    let mut comments = Vec::new();
    for (name, comment) in &wanted {
        if existing.get(name) != Some(comment) || added(name) {
            comments.push(Alter {
                destructive: gated(name),
                ..Alter::new(comment_on(
                    "CONSTRAINT",
                    &format!("{} ON {table}", quote_ident(name)),
                    Some(comment),
                ))
            });
        }
    }
    let kept = constraint_names(repo);
    for name in existing.keys() {
        if !wanted.contains_key(name) && kept.contains(name) && !added(name) {
            comments.push(Alter::new(comment_on(
                "CONSTRAINT",
                &format!("{} ON {table}", quote_ident(name)),
                None,
            )));
        }
    }
    alters.extend(comments);
}

/// The names of a table's primary key, unique, check, foreign key and
/// NOT NULL constraints, with the ones PostgreSQL generates where the
/// model records none
fn constraint_names(table: &Table) -> std::collections::BTreeSet<String> {
    let mut names = std::collections::BTreeSet::new();
    if let Some(pk) = &table.primary_key {
        names.insert(key_name(&table.name, pk, "pkey"));
    }
    for unique in table.unique_constraints.iter().flatten() {
        names.insert(key_name(&table.name, unique, "key"));
    }
    names.extend(
        table
            .check_constraints
            .iter()
            .flatten()
            .map(|c| c.name.clone()),
    );
    names.extend(table.foreign_keys.iter().flatten().map(|f| f.name.clone()));
    names.extend(table.not_null_names().into_values());
    names
}

/// The names of the primary key and unique constraints of the database
/// table that the project changes or removes
fn dropped_keys(repo: &Table, db: &Table) -> Vec<String> {
    let mut names = Vec::new();
    if repo.primary_key != db.primary_key
        && let Some(pk) = &db.primary_key
    {
        names.push(key_name(&db.name, pk, "pkey"));
    }
    let repo_unique = repo.unique_constraints.as_deref().unwrap_or_default();
    for unique in db.unique_constraints.iter().flatten() {
        if !repo_unique.contains(unique) {
            names.push(key_name(&db.name, unique, "key"));
        }
    }
    names
}

/// The names of the primary key and unique constraints of the project
/// whose add replaces one that [`key_drops`] drops. The add is gated
/// with the drop: without the drop it fails
fn replaced_keys(
    repo: &Table,
    db: &Table,
) -> std::collections::BTreeSet<String> {
    let mut names = std::collections::BTreeSet::new();
    if repo.primary_key != db.primary_key
        && db.primary_key.is_some()
        && let Some(pk) = &repo.primary_key
    {
        names.insert(key_name(&repo.name, pk, "pkey"));
    }
    let dropped = dropped_keys(repo, db);
    let db_unique = db.unique_constraints.as_deref().unwrap_or_default();
    for unique in repo.unique_constraints.iter().flatten() {
        // a dropped constraint with the same columns is also
        // replaced: without its drop, the add makes a duplicate
        let name = key_name(&repo.name, unique, "key");
        if !db_unique.contains(unique)
            && (dropped.contains(&name)
                || db_unique.iter().any(|existing| {
                    existing.columns() == unique.columns()
                        && dropped
                            .contains(&key_name(&db.name, existing, "key"))
                }))
        {
            names.insert(name);
        }
    }
    names
}

/// Drop each primary key and unique constraint that the project changes
/// or removes, before the statements of the columns: PostgreSQL refuses
/// DROP NOT NULL on a column of a primary key. [`constraints`] adds a
/// changed constraint again in place. The drop is destructive.
fn key_drops(table: &str, repo: &Table, db: &Table, alters: &mut Vec<Alter>) {
    for name in dropped_keys(repo, db) {
        alters.push(Alter {
            drops_key: Some(name.clone()),
            ..Alter::destructive(format!(
                "ALTER TABLE {table} DROP CONSTRAINT {};\n",
                quote_ident(&name)
            ))
        });
    }
}

/// The name of a primary key (`suffix` "pkey") or unique constraint
/// (`suffix` "key") of the table `table`: the name that the model
/// records, else the name that PostgreSQL generates
fn key_name(
    table: &str,
    constraint: &crate::models::ConstraintColumns,
    suffix: &str,
) -> String {
    use crate::models::ConstraintColumns;
    let generated = |columns: &[String]| {
        make_object_name(table, Some(&columns.join("_")), suffix)
    };
    match constraint {
        ConstraintColumns::Detailed {
            name: Some(name), ..
        } => name.clone(),
        _ if suffix == "pkey" => make_object_name(table, None, suffix),
        ConstraintColumns::Name(column) => {
            generated(std::slice::from_ref(column))
        }
        ConstraintColumns::Columns(columns) => generated(columns),
        // the key columns and then the INCLUDE columns
        ConstraintColumns::Detailed {
            columns, include, ..
        } => {
            let mut columns = columns.clone();
            columns.extend(include.iter().flatten().cloned());
            generated(&columns)
        }
    }
}

/// Row security reconciliation. A statement that turns protection on
/// is always included; one that turns it off opens the table's rows
/// to more roles, so it is gated. Withholding it leaves the database
/// the stricter of the two, so it does not fail open.
///
/// The database side has no state when the repo leaves row security
/// unmanaged (see [`Table::without_unmanaged_security`]).
fn row_security(
    table: &str,
    repo: &Table,
    db: &Table,
    alters: &mut Vec<Alter>,
) {
    let Some(wanted) = &repo.row_level_security else {
        return;
    };
    let existing = db.row_level_security.clone().unwrap_or_default();
    let label = format!("ROW SECURITY {}.{}", repo.schema, repo.name);
    if wanted.enabled != existing.enabled {
        let sql = format!(
            "ALTER TABLE {table} {} ROW LEVEL SECURITY;\n",
            if wanted.enabled { "ENABLE" } else { "DISABLE" }
        );
        alters.push(if wanted.enabled {
            Alter::new(sql).labeled(&label)
        } else {
            Alter::destructive(sql).labeled(&label)
        });
    }
    let forced = wanted.forced == Some(true);
    if forced != (existing.forced == Some(true)) {
        let sql = format!(
            "ALTER TABLE ONLY {table} {} ROW LEVEL SECURITY;\n",
            if forced { "FORCE" } else { "NO FORCE" }
        );
        alters.push(if forced {
            Alter::new(sql).labeled(&label)
        } else {
            Alter::destructive(sql).labeled(&label)
        });
    }
}

/// Policy reconciliation, one labeled statement per policy.
///
/// Included: a new policy, which the repo adds explicitly; the drop of
/// a permissive policy; a role change that narrows access (fewer roles
/// on a permissive policy, more on a restrictive one); and a comment.
/// Gated, as reconciliation that can open access: the drop of a
/// restrictive policy and every other change. Whether a changed
/// expression allows more rows or fewer cannot be decided in general.
/// A withheld change is marked to fail open unless it provably opens
/// access, since the old policy stays and can allow more than the
/// project does.
fn policies(table: &str, repo: &Table, db: &Table, alters: &mut Vec<Alter>) {
    let wanted = repo.policies.as_deref().unwrap_or_default();
    let existing = db.policies.as_deref().unwrap_or_default();
    let label = |policy: &Policy| {
        format!("POLICY {}.{} {}", repo.schema, repo.name, policy.name)
    };
    let target =
        |policy: &Policy| format!("{} ON {table}", quote_ident(&policy.name));
    let drop = |policy: &Policy| {
        format!("DROP POLICY IF EXISTS {};\n", target(policy))
    };
    let create = |policy: &Policy| {
        let mut sql = format!("{};\n", build::render_policy(policy, table));
        if let Some(comment) = &policy.comment {
            sql.push_str(&comment_on(
                "POLICY",
                &target(policy),
                Some(comment),
            ));
        }
        sql
    };
    for old in existing {
        if !wanted.iter().any(|p| p.name == old.name) {
            let sql = drop(old);
            alters.push(if old.restrictive == Some(true) {
                Alter::destructive(sql).labeled(&label(old))
            } else {
                Alter::new(sql).labeled(&label(old))
            });
        }
    }
    for new in wanted {
        let Some(old) = existing.iter().find(|p| p.name == new.name) else {
            alters.push(Alter::new(create(new)).labeled(&label(new)));
            continue;
        };
        let without_comment = |p: &Policy| Policy {
            comment: None,
            ..p.clone()
        };
        if without_comment(new) == without_comment(old) {
            if new.comment != old.comment {
                alters.push(
                    Alter::new(comment_on(
                        "POLICY",
                        &target(new),
                        new.comment.as_deref(),
                    ))
                    .labeled(&label(new)),
                );
            }
            continue;
        }
        let only_roles = Policy {
            roles: old.roles.clone(),
            ..without_comment(new)
        } == without_comment(old);
        let restrictive = new.restrictive == Some(true);
        let fewer = fewer_roles(new.roles.as_deref(), old.roles.as_deref());
        let more = fewer_roles(old.roles.as_deref(), new.roles.as_deref());
        // a permissive policy grants access to its roles and a
        // restrictive one limits them, so fewer roles narrows the first
        // and more roles narrows the second
        let narrows = only_roles && if restrictive { more } else { fewer };
        let opens = (only_roles && if restrictive { fewer } else { more })
            || Policy {
                restrictive: old.restrictive,
                ..without_comment(new)
            } == without_comment(old)
                && !restrictive;
        let mut sql = if narrows {
            let roles = match new.roles.as_deref() {
                Some(roles) => {
                    roles.iter().map(|r| user_mapping_subject(r)).collect()
                }
                None => vec![String::from("PUBLIC")],
            };
            format!("ALTER POLICY {} TO {};\n", target(new), roles.join(", "))
        } else {
            format!("{}{}", drop(old), create(new))
        };
        if narrows && new.comment != old.comment {
            sql.push_str(&comment_on(
                "POLICY",
                &target(new),
                new.comment.as_deref(),
            ));
        }
        // withholding a change that provably opens access leaves the
        // database stricter; any other withheld change can leave it
        // more open than the project
        alters.push(if narrows {
            Alter::new(sql).labeled(&label(new))
        } else {
            Alter {
                fails_open: !opens,
                ..Alter::destructive(sql).labeled(&label(new))
            }
        });
    }
}

/// Whether the `wanted` roles are a strict subset of the `existing`
/// ones; no roles means PUBLIC, which includes every role
fn fewer_roles(
    wanted: Option<&[String]>,
    existing: Option<&[String]>,
) -> bool {
    match (wanted, existing) {
        (Some(wanted), None) => !wanted.is_empty(),
        (Some(wanted), Some(existing)) => {
            wanted.len() < existing.len()
                && wanted.iter().all(|r| existing.contains(r))
        }
        (None, _) => false,
    }
}

/// `VALIDATE CONSTRAINT` each NOT VALID table-level NOT NULL on one of
/// the table's own columns where the repo has the same constraint,
/// valid; return the database side as it will be once validated.
///
/// A valid NOT NULL on a local column is written on the column, so the
/// repo's copy is compared there, against a database copy that is
/// still table-level because it is NOT VALID. Left to the comparison,
/// that pair reads as a new constraint plus a dropped one, and the ADD
/// collides with the name the existing constraint already holds.
fn validate_local_not_nulls(
    table: &str,
    repo: &Table,
    db: &Table,
    alters: &mut Vec<Alter>,
) -> Table {
    let wanted = repo.canonical();
    let db_names = db.not_null_names();
    let mut db = db.clone();
    for not_null in db.not_null_constraints.iter_mut().flatten() {
        if not_null.not_valid != Some(true) {
            continue;
        }
        let matches = wanted
            .columns
            .iter()
            .flatten()
            .find(|c| c.name == not_null.column)
            .is_some_and(|c| {
                let constraint =
                    c.not_null_constraint.clone().unwrap_or(ColumnNotNull {
                        name: None,
                        no_inherit: None,
                    });
                c.nullable == Some(false)
                    && constraint.name == not_null.name
                    && constraint.no_inherit == not_null.no_inherit
            });
        if matches {
            let name = db_names[&not_null.column].clone();
            alters.push(Alter::new(format!(
                "ALTER TABLE {table} VALIDATE CONSTRAINT {};\n",
                quote_ident(&name)
            )));
            not_null.not_valid = None;
        }
    }
    db
}

/// Column reconciliation; returns false where only a rebuild works
/// (reordered columns, collation/generation changes)
fn columns(
    table: &str,
    repo: &Table,
    db: &Table,
    alters: &mut Vec<Alter>,
) -> bool {
    let repo_columns = repo.columns.as_deref().unwrap_or_default();
    let db_columns = db.columns.as_deref().unwrap_or_default();
    // column position cannot be altered in place: the columns present
    // on both sides must appear in the same relative order
    let in_db: Vec<&str> = repo_columns
        .iter()
        .map(|c| c.name.as_str())
        .filter(|name| db_columns.iter().any(|c| c.name == *name))
        .collect();
    let in_repo: Vec<&str> = db_columns
        .iter()
        .map(|c| c.name.as_str())
        .filter(|name| repo_columns.iter().any(|c| c.name == *name))
        .collect();
    if in_db != in_repo {
        return false;
    }
    let repo_names = repo.not_null_names();
    let db_names = db.not_null_names();
    let partitioned = repo.partition.is_some();
    // the columns of a primary key that [`key_drops`] drops
    let dropped_pk = match &db.primary_key {
        Some(pk) if repo.primary_key != db.primary_key => pk.columns(),
        _ => &[],
    };
    for column in repo_columns {
        match db_columns.iter().find(|c| c.name == column.name) {
            None => alters.push(add_column(table, column)),
            Some(existing) => {
                let names = (&repo_names, &db_names);
                if !alter_column(
                    table,
                    names,
                    partitioned,
                    dropped_pk.contains(&column.name),
                    column,
                    existing,
                    alters,
                ) {
                    return false;
                }
            }
        }
    }
    for column in db_columns {
        if !repo_columns.iter().any(|c| c.name == column.name) {
            alters.push(Alter::destructive(format!(
                "ALTER TABLE {table} DROP COLUMN {};\n",
                quote_ident(&column.name)
            )));
        }
    }
    true
}

/// The ADD COLUMN of a new column. Its default can also come in a SET
/// DEFAULT after the ADD COLUMN (see [`Alter::default`]). Without
/// ONLY, the SET DEFAULT also changes the inheritance children, as the
/// ADD COLUMN does
fn add_column(table: &str, column: &Column) -> Alter {
    let add = |column: &Column| {
        format!(
            "ALTER TABLE {table} ADD COLUMN {};\n",
            build::render_table_column(column)
        )
    };
    let default = column.default.as_ref().map(|default| {
        let bare = Column {
            default: None,
            ..column.clone()
        };
        (
            add(&bare),
            format!(
                "ALTER TABLE {table} ALTER COLUMN {} SET DEFAULT {};\n",
                quote_ident(&column.name),
                build::render_default(default)
            ),
        )
    });
    Alter {
        default,
        ..Alter::new(add(column))
    }
}

/// The DROP NOT NULL statements of an inheritance child whose parents
/// change a NOT NULL to NO INHERIT. ALTER CONSTRAINT ... NO INHERIT
/// keeps the inherited NOT NULL of the child as a NOT NULL of its own.
/// Thus a child that has no NOT NULL of its own in the database and in
/// the project drops it. While another parent still gives the NOT
/// NULL, PostgreSQL refuses the drop, thus the child drops it only when
/// each parent that gives it in the database changes it to NO INHERIT.
/// `parents` holds the project table and the database table of each
/// parent that the database has. Each statement is deferred: it must
/// run after the statements of all of these parents.
pub(crate) fn no_inherit_children(
    repo: &Table,
    db: &Table,
    parents: &[(&Table, &Table)],
) -> Vec<Alter> {
    // the NOT NULL of `column` that `table` gives to its children
    let inherited = |table: &Table, column: &str| {
        table.columns.iter().flatten().any(|c| {
            c.name == column
                && c.nullable == Some(false)
                && !no_inherit(&c.not_null_constraint)
        })
    };
    let parents: Vec<(Table, Table)> = parents
        .iter()
        .map(|(repo, db)| (repo.canonical(), db.canonical()))
        .collect();
    let (wanted, existing) = (repo.not_null_names(), db.not_null_names());
    let mut columns: Vec<&str> = parents
        .iter()
        .flat_map(|(_, db)| db.columns.iter().flatten())
        .map(|column| column.name.as_str())
        .collect();
    columns.sort_unstable();
    columns.dedup();
    columns
        .into_iter()
        .filter(|column| {
            !wanted.contains_key(*column) && !existing.contains_key(*column)
        })
        .filter(|column| {
            let mut givers = parents
                .iter()
                .filter(|(_, db)| inherited(db, column))
                .peekable();
            givers.peek().is_some()
                && givers.all(|(repo, _)| {
                    repo.columns.iter().flatten().any(|c| {
                        c.name == *column
                            && c.nullable == Some(false)
                            && no_inherit(&c.not_null_constraint)
                    })
                })
        })
        .map(|column| Alter {
            deferred: true,
            ..Alter::new(format!(
                "ALTER TABLE {} ALTER COLUMN {} DROP NOT NULL;\n",
                qualified(&repo.schema, &repo.name),
                quote_ident(column)
            ))
        })
        .collect()
}

/// Whether a column's NOT NULL constraint is NO INHERIT
fn no_inherit(not_null: &Option<ColumnNotNull>) -> bool {
    not_null.as_ref().and_then(|c| c.no_inherit) == Some(true)
}

/// `ONLY ` when `partitioned`, for a statement that must not change the
/// partitions, which the project models with all of their columns
fn only_if(partitioned: bool) -> &'static str {
    if partitioned { "ONLY " } else { "" }
}

/// The NOT NULL names of the repository table and of the database
/// table, as [`Table::not_null_names`] gives them
type NotNullNames<'a> = (
    &'a std::collections::BTreeMap<String, String>,
    &'a std::collections::BTreeMap<String, String>,
);

/// Reconcile one column in place; returns false where only a rebuild
/// works. A partition models each of its columns, thus on a
/// `partitioned` table SET EXPRESSION and DROP NOT NULL use ONLY: else
/// PostgreSQL also changes each partition (checked on PostgreSQL 18).
/// On an inheritance child, the project models neither of them, so
/// they recurse there. `in_dropped_pk` tells that the column is in a
/// primary key that [`key_drops`] drops: its DROP NOT NULL is gated
/// with the drop, because PostgreSQL refuses it while the key exists.
fn alter_column(
    table: &str,
    not_null_names: NotNullNames,
    partitioned: bool,
    in_dropped_pk: bool,
    repo: &Column,
    db: &Column,
    alters: &mut Vec<Alter>,
) -> bool {
    // collation, expression generation, and inline check changes
    // require a rebuild. An identity reconciles in place at the end of
    // this function: falling back to a rebuild there would drop and
    // recreate the table, and its rows, to change a sequence option.
    let identities = is_identity_or_none(&repo.generated)
        && is_identity_or_none(&db.generated);
    // a generated column whose expression alone changed is changed in
    // place (PostgreSQL 17+); a change of kind, or to or from a plain
    // column, needs a rebuild
    let expression =
        match (generated_expression(repo), generated_expression(db)) {
            (Some(wanted), Some(existing)) if wanted.1 == existing.1 => {
                (wanted.0 != existing.0).then_some(wanted.0)
            }
            (None, None) => None,
            _ => return false,
        };
    if repo.collation != db.collation
        || (!identities
            && expression.is_none()
            && generated_expression(repo).is_none()
            && repo.generated != db.generated)
        || repo.check_constraint != db.check_constraint
    {
        return false;
    }
    let column = quote_ident(&repo.name);
    let only = only_if(partitioned);
    if let Some(expression) = expression {
        alters.push(Alter::new(format!(
            "ALTER TABLE {only}{table} ALTER COLUMN {column} SET EXPRESSION \
             AS ({expression});\n"
        )));
    }
    // DROP IDENTITY goes first: PostgreSQL rejects SET DEFAULT and DROP
    // NOT NULL on a column that is still an identity. The statements
    // that depend on the drop are gated with it, so a script without
    // --allow-drop does not keep them and fail.
    let drops_identity =
        identities && repo.generated.is_none() && db.generated.is_some();
    let dependent = |sql: String| {
        if drops_identity {
            Alter::destructive(sql)
        } else {
            Alter::new(sql)
        }
    };
    if drops_identity {
        // Gated even though it keeps every row: the sequence and its
        // position go with it, so adding the identity back restarts the
        // numbering and collides with existing keys. A project pulled
        // before identity columns were modeled has none on any column,
        // so this is also what keeps a deploy of such a project from
        // stripping every identity in the database.
        alters.push(Alter::destructive(format!(
            "ALTER TABLE {table} ALTER COLUMN {column} DROP IDENTITY;\n"
        )));
    }
    if canonical_type(&repo.data_type) != canonical_type(&db.data_type) {
        // a type change may rewrite the table (and can fail outright
        // without a USING clause), so it is gated
        alters.push(Alter::destructive(format!(
            "ALTER TABLE {table} ALTER COLUMN {column} TYPE {};\n",
            repo.data_type
        )));
    }
    // ONLY, as pg_dump writes it: each inheritance child and partition
    // has a default of its own in the project, which PostgreSQL also
    // changes without ONLY
    if repo.default != db.default {
        alters.push(dependent(match &repo.default {
            Some(default) => format!(
                "ALTER TABLE ONLY {table} ALTER COLUMN {column} SET DEFAULT \
                 {};\n",
                build::render_default(default)
            ),
            None => format!(
                "ALTER TABLE ONLY {table} ALTER COLUMN {column} DROP \
                 DEFAULT;\n"
            ),
        }));
    }
    // NOT NULL is a named constraint from PostgreSQL 18 on, so a
    // rename or a NO INHERIT change reconciles even when nullability
    // itself is unchanged. DROP is always the plain ALTER COLUMN form,
    // which needs no name; ADD carries CONSTRAINT only when the model
    // records a name to restore
    let repo_not_null = repo.nullable == Some(false);
    let db_not_null = db.nullable == Some(false);
    if repo_not_null != db_not_null {
        if db_not_null {
            let sql = format!(
                "ALTER TABLE {only}{table} ALTER COLUMN {column} DROP NOT \
                 NULL;\n"
            );
            alters.push(if in_dropped_pk {
                Alter::destructive(sql)
            } else {
                dependent(sql)
            });
        }
        if repo_not_null {
            alters.push(Alter::new(match repo.not_null_constraint.as_ref() {
                Some(not_null) => format!(
                    "ALTER TABLE {table} ADD {}NOT NULL {column}{};\n",
                    match &not_null.name {
                        Some(name) =>
                            format!("CONSTRAINT {} ", quote_ident(name)),
                        None => String::new(),
                    },
                    if not_null.no_inherit == Some(true) {
                        " NO INHERIT"
                    } else {
                        ""
                    }
                ),
                None => format!(
                    "ALTER TABLE {table} ALTER COLUMN {column} SET NOT \
                         NULL;\n"
                ),
            }));
        }
    } else if repo_not_null
        && repo.not_null_constraint != db.not_null_constraint
    {
        // both sides are NOT NULL and only the constraint's name or its
        // inheritance differs. Reconcile it in place: DROP NOT NULL is
        // rejected outright on a primary-key column, and pg_dump does
        // write a named NOT NULL there
        // the model carries a name only where it differs from the one
        // PostgreSQL generates
        let repo_name = &not_null_names.0[&repo.name];
        let db_name = &not_null_names.1[&db.name];
        if repo_name != db_name {
            alters.push(Alter::new(format!(
                "ALTER TABLE {table} RENAME CONSTRAINT {} TO {};\n",
                quote_ident(db_name),
                quote_ident(repo_name)
            )));
        }
        let repo_no_inherit = no_inherit(&repo.not_null_constraint);
        if repo_no_inherit != no_inherit(&db.not_null_constraint) {
            alters.push(Alter::new(format!(
                "ALTER TABLE {table} ALTER CONSTRAINT {} {}INHERIT;\n",
                quote_ident(repo_name),
                if repo_no_inherit { "NO " } else { "" }
            )));
        }
    }
    column_attributes(table, &column, repo, db, alters);
    // last, because ADD GENERATED needs the column NOT NULL and free of
    // a default, which the statements above may be what establishes
    if identities && !identity(table, &column, repo, db, alters) {
        return false;
    }
    push_comment(
        alters,
        "COLUMN",
        &format!("{table}.{column}"),
        &repo.comment,
        &db.comment,
    );
    true
}

/// The statistics target and the storage of inherited columns, keyed
/// on the column and set in place with `ALTER TABLE ONLY`, as pg_dump
/// writes them. A setting the repo no longer states goes back to its
/// default: -1 for the statistics target, and DEFAULT, the storage of
/// the column's type, for the storage.
fn column_settings(
    table: &str,
    repo: &Table,
    db: &Table,
    alters: &mut Vec<Alter>,
) {
    let wanted = repo.column_settings.as_deref().unwrap_or_default();
    let existing = db.column_settings.as_deref().unwrap_or_default();
    let find = |settings: &[ColumnSetting], column: &str| {
        settings.iter().find(|s| s.column == column).cloned()
    };
    let columns = existing.iter().chain(wanted).map(|s| s.column.as_str());
    let mut seen = std::collections::BTreeSet::new();
    for column in columns.filter(|column| seen.insert(*column)) {
        let empty = ColumnSetting {
            column: column.to_string(),
            statistics: None,
            storage: None,
        };
        let repo = find(wanted, column).unwrap_or_else(|| empty.clone());
        let db = find(existing, column).unwrap_or(empty);
        let prefix = format!(
            "ALTER TABLE ONLY {table} ALTER COLUMN {}",
            quote_ident(column)
        );
        // compare the effective values: an absent setting is the
        // default, as an explicit -1 or DEFAULT is
        let statistics = repo.statistics.unwrap_or(-1);
        if statistics != db.statistics.unwrap_or(-1) {
            alters.push(Alter::new(format!(
                "{prefix} SET STATISTICS {statistics};\n"
            )));
        }
        let storage = repo.storage.as_deref().unwrap_or("DEFAULT");
        if storage != db.storage.as_deref().unwrap_or("DEFAULT") {
            alters.push(Alter::new(format!(
                "{prefix} SET STORAGE {storage};\n"
            )));
        }
    }
}

/// Whether the settings of the inherited columns differ, compared by
/// column as [`column_settings`] compares them: the order of the
/// entries is not a difference
fn column_settings_differ(repo: &Table, db: &Table) -> bool {
    let mut alters = Vec::new();
    column_settings("", repo, db, &mut alters);
    !alters.is_empty()
}

/// Whether a column's generation is absent or an identity, the two
/// states [`identity`] reconciles in place. A pulled identity carries
/// only its behavior; an older project file names a separate sequence
/// instead.
/// STATISTICS, STORAGE, COMPRESSION and attribute options, each set in
/// place. None of them rewrites existing rows: a new compression or
/// storage applies to values written later. An attribute the repo no
/// longer states goes back to its default (DEFAULT, or -1 for the
/// statistics target, and RESET for an option). ALTER TABLE ONLY, as
/// pg_dump writes them: without ONLY, PostgreSQL also sets STATISTICS
/// and STORAGE on each inheritance child and partition, which have
/// values of their own.
fn column_attributes(
    table: &str,
    column: &str,
    repo: &Column,
    db: &Column,
    alters: &mut Vec<Alter>,
) {
    let prefix = format!("ALTER TABLE ONLY {table} ALTER COLUMN {column}");
    if repo.statistics != db.statistics {
        alters.push(Alter::new(format!(
            "{prefix} SET STATISTICS {};\n",
            repo.statistics.unwrap_or(-1)
        )));
    }
    if repo.storage != db.storage {
        alters.push(Alter::new(format!(
            "{prefix} SET STORAGE {};\n",
            repo.storage.as_deref().unwrap_or("DEFAULT")
        )));
    }
    if repo.compression != db.compression {
        alters.push(Alter::new(format!(
            "{prefix} SET COMPRESSION {};\n",
            repo.compression.as_deref().unwrap_or("DEFAULT")
        )));
    }
    let wanted = repo.options.clone().unwrap_or_default();
    let existing = db.options.clone().unwrap_or_default();
    let reset: Vec<&String> = existing
        .keys()
        .filter(|k| !wanted.contains_key(*k))
        .collect();
    if !reset.is_empty() {
        let keys: Vec<&str> = reset.iter().map(|k| k.as_str()).collect();
        alters.push(Alter::new(format!(
            "{prefix} RESET ({});\n",
            keys.join(", ")
        )));
    }
    let set: Vec<String> = wanted
        .iter()
        .filter(|(k, v)| existing.get(*k) != Some(*v))
        .map(|(k, v)| format!("{k}={}", raw_value(v)))
        .collect();
    if !set.is_empty() {
        alters
            .push(Alter::new(format!("{prefix} SET ({});\n", set.join(", "))));
    }
}

/// The expression of a generated column, without the parentheses that
/// enclose all of it, and its kind. A kind the project leaves out is
/// stored, as the build renders it. `None` for a plain or identity
/// column.
fn generated_expression(column: &Column) -> Option<(&str, GeneratedKind)> {
    let generated = column.generated.as_ref()?;
    let expression = generated.expression.as_deref()?;
    Some((
        crate::utils::strip_outer_parens(expression),
        generated.kind.unwrap_or(GeneratedKind::Stored),
    ))
}

fn is_identity_or_none(generated: &Option<ColumnGenerated>) -> bool {
    generated.as_ref().is_none_or(|g| {
        g.expression.is_none()
            && (g.sequence_behavior.is_some() || g.sequence.is_some())
    })
}

/// Reconcile an identity column in place: add it, drop it, or change
/// its behavior and sequence options. Returns false only for a change
/// of sequence name, which ALTER COLUMN cannot express.
fn identity(
    table: &str,
    column: &str,
    repo: &Column,
    db: &Column,
    alters: &mut Vec<Alter>,
) -> bool {
    let default = SequenceOptions::default();
    match (&repo.generated, &db.generated) {
        (None, None) => true,
        (Some(repo), None) => {
            alters.push(Alter::new(format!(
                "ALTER TABLE {table} ALTER COLUMN {column} ADD {};\n",
                build::render_identity(repo)
            )));
            true
        }
        // alter_column emits the DROP IDENTITY ahead of the default
        // and nullability statements, which PostgreSQL rejects on an
        // identity column
        (None, Some(_)) => true,
        (Some(repo), Some(db)) => {
            let repo_options =
                repo.sequence_options.as_ref().unwrap_or(&default);
            let db_options = db.sequence_options.as_ref().unwrap_or(&default);
            if repo_options.name != db_options.name {
                return false;
            }
            let mut sets = Vec::new();
            if let Some(behavior) = &repo.sequence_behavior
                && repo.sequence_behavior != db.sequence_behavior
            {
                sets.push(format!("SET GENERATED {behavior}"));
            }
            sets.extend(sequence_option_changes(repo_options, db_options));
            if !sets.is_empty() {
                alters.push(Alter::new(format!(
                    "ALTER TABLE {table} ALTER COLUMN {column} {};\n",
                    sets.join(" ")
                )));
            }
            true
        }
    }
}

/// `SET` clauses taking a sequence from `db` to `repo`. An option the
/// repo leaves out is PostgreSQL's default, so it is set back to that
/// explicitly rather than skipped; START WITH changes only the value a
/// RESTART uses, so no existing key is renumbered.
fn sequence_option_changes(
    repo: &SequenceOptions,
    db: &SequenceOptions,
) -> Vec<String> {
    let mut sets = Vec::new();
    let ascending = repo.increment_by.is_none_or(|by| by > 0);
    if repo.start_with != db.start_with {
        let start = repo.start_with.unwrap_or(if ascending {
            repo.min_value.unwrap_or(1)
        } else {
            repo.max_value.unwrap_or(-1)
        });
        sets.push(format!("SET START WITH {start}"));
    }
    if repo.increment_by != db.increment_by {
        sets.push(format!(
            "SET INCREMENT BY {}",
            repo.increment_by.unwrap_or(1)
        ));
    }
    if repo.min_value != db.min_value {
        sets.push(match repo.min_value {
            Some(min) => format!("SET MINVALUE {min}"),
            None => String::from("SET NO MINVALUE"),
        });
    }
    if repo.max_value != db.max_value {
        sets.push(match repo.max_value {
            Some(max) => format!("SET MAXVALUE {max}"),
            None => String::from("SET NO MAXVALUE"),
        });
    }
    if repo.cache != db.cache {
        sets.push(format!("SET CACHE {}", repo.cache.unwrap_or(1)));
    }
    if repo.cycle != db.cycle {
        sets.push(if repo.cycle == Some(true) {
            String::from("SET CYCLE")
        } else {
            String::from("SET NO CYCLE")
        });
    }
    sets
}

/// Constraint reconciliation. Check constraints and foreign keys are
/// named in the model and reconcile as DROP/ADD pairs; primary keys
/// and unique constraints are unnamed, so only additions are
/// expressible — removals and changes fall back to a rebuild
fn constraints(
    table: &str,
    repo: &Table,
    db: &Table,
    alters: &mut Vec<Alter>,
) -> bool {
    let replaced = replaced_keys(repo, db);
    let add_key = |kind: &str, key, suffix: &str| Alter {
        destructive: replaced.contains(&key_name(&repo.name, key, suffix)),
        ..Alter::new(format!(
            "ALTER TABLE {table} ADD {};\n",
            build::render_constraint(
                kind,
                key,
                build::key_tablespace(repo, kind)
            )
        ))
    };
    if repo.primary_key != db.primary_key
        && let Some(pk) = &repo.primary_key
    {
        alters.push(add_key("PRIMARY KEY", pk, "pkey"));
    }
    let db_unique = db.unique_constraints.as_deref().unwrap_or_default();
    for unique in repo.unique_constraints.iter().flatten() {
        if !db_unique.contains(unique) {
            alters.push(add_key("UNIQUE", unique, "key"));
        }
    }
    let repo_checks = repo.check_constraints.as_deref().unwrap_or_default();
    let db_checks = validations(
        table,
        db.check_constraints.as_deref().unwrap_or_default(),
        repo_checks,
        |check: &CheckConstraint| check.name.clone(),
        |check| check.not_valid == Some(true),
        |check| CheckConstraint {
            not_valid: None,
            ..check.clone()
        },
        |check| check.name.clone(),
        alters,
    );
    named_pairs(
        alters,
        &db_checks,
        repo_checks,
        |check: &CheckConstraint| check.name.clone(),
        |check| {
            format!(
                "ALTER TABLE {table} DROP CONSTRAINT {};\n",
                quote_ident(&check.name)
            )
        },
        |check| {
            format!(
                "ALTER TABLE {table} ADD {};\n",
                build::render_check_constraint(check)
            )
        },
    );
    // Table-level NOT NULL (PostgreSQL 18+) keys on the column, not
    // the constraint name: a column carries at most one, and the name
    // is absent from the model whenever PostgreSQL generated it. DROP
    // goes through ALTER COLUMN for the same reason — it needs no name
    let repo_not_null =
        repo.not_null_constraints.as_deref().unwrap_or_default();
    let db_not_null_names = db.not_null_names();
    let only = only_if(repo.partition.is_some());
    let db_not_null = validations(
        table,
        db.not_null_constraints.as_deref().unwrap_or_default(),
        repo_not_null,
        |not_null: &NotNullConstraint| not_null.column.clone(),
        |not_null| not_null.not_valid == Some(true),
        |not_null| NotNullConstraint {
            not_valid: None,
            ..not_null.clone()
        },
        // an unnamed one carries the name PostgreSQL generates
        |not_null| db_not_null_names[&not_null.column].clone(),
        alters,
    );
    named_pairs(
        alters,
        &db_not_null,
        repo_not_null,
        |not_null: &NotNullConstraint| not_null.column.clone(),
        |not_null| {
            format!(
                "ALTER TABLE {only}{table} ALTER COLUMN {} DROP NOT NULL;\n",
                quote_ident(&not_null.column)
            )
        },
        |not_null| {
            format!(
                "ALTER TABLE {table} ADD {};\n",
                build::render_not_null_constraint(not_null)
            )
        },
    );
    // Defaults on inherited columns, keyed on the column: a column
    // carries at most one default, and `ALTER TABLE ONLY` keeps the
    // change off this table's own descendants, as pg_dump writes it
    named_pairs(
        alters,
        db.column_defaults.as_deref().unwrap_or_default(),
        repo.column_defaults.as_deref().unwrap_or_default(),
        |column_default: &ColumnDefault| column_default.column.clone(),
        |column_default| {
            format!(
                "ALTER TABLE ONLY {table} ALTER COLUMN {} DROP DEFAULT;\n",
                quote_ident(&column_default.column)
            )
        },
        |column_default| {
            format!(
                "ALTER TABLE ONLY {table} ALTER COLUMN {} \
                 SET DEFAULT {};\n",
                quote_ident(&column_default.column),
                build::render_default(&column_default.default)
            )
        },
    );
    let repo_fks = repo.foreign_keys.as_deref().unwrap_or_default();
    let db_fks = validations(
        table,
        db.foreign_keys.as_deref().unwrap_or_default(),
        repo_fks,
        |fk: &ForeignKey| fk.name.clone(),
        |fk| fk.not_valid == Some(true),
        |fk| ForeignKey {
            not_valid: None,
            ..fk.clone()
        },
        |fk| fk.name.clone(),
        alters,
    );
    named_pairs(
        alters,
        &db_fks,
        repo_fks,
        |fk: &ForeignKey| fk.name.clone(),
        |fk| {
            format!(
                "ALTER TABLE {table} DROP CONSTRAINT {};\n",
                quote_ident(&fk.name)
            )
        },
        |fk| {
            format!(
                "ALTER TABLE {table} ADD CONSTRAINT {} {};\n",
                quote_ident(&fk.name),
                build::render_foreign_key(fk)
            )
        },
    );
    exclude_constraints(table, repo, db, alters);
    true
}

/// Exclusion constraint reconciliation. The constraints pair without
/// their comments, so a changed comment alone is set with COMMENT ON
/// CONSTRAINT instead of rebuilding the index behind the constraint.
fn exclude_constraints(
    table: &str,
    repo: &Table,
    db: &Table,
    alters: &mut Vec<Alter>,
) {
    let without_comment = |list: &Option<Vec<ExcludeConstraint>>| {
        list.iter()
            .flatten()
            .map(|c| ExcludeConstraint {
                comment: None,
                ..c.clone()
            })
            .collect::<Vec<_>>()
    };
    let wanted = without_comment(&repo.exclude_constraints);
    let existing = without_comment(&db.exclude_constraints);
    named_pairs(
        alters,
        &existing,
        &wanted,
        |c: &ExcludeConstraint| c.name.clone(),
        |c| {
            format!(
                "ALTER TABLE {table} DROP CONSTRAINT {};\n",
                quote_ident(&c.name)
            )
        },
        |c| {
            format!(
                "ALTER TABLE {table} ADD {};\n",
                build::render_exclude_constraint(c)
            )
        },
    );
    // the comment of each repo constraint, against what the database
    // will have once the pairing above has run: a re-added constraint
    // has none
    for constraint in repo.exclude_constraints.iter().flatten() {
        let bare = ExcludeConstraint {
            comment: None,
            ..constraint.clone()
        };
        let current = match db
            .exclude_constraints
            .iter()
            .flatten()
            .find(|c| c.name == constraint.name)
        {
            Some(c) if existing.contains(&bare) => c.comment.clone(),
            _ => None,
        };
        let target = format!("{} ON {table}", quote_ident(&constraint.name));
        push_comment(
            alters,
            "CONSTRAINT",
            &target,
            &constraint.comment,
            &current,
        );
    }
}

/// Emit `VALIDATE CONSTRAINT` for each database constraint that is NOT
/// VALID where the repo's is otherwise identical and valid, and return
/// the database side with those counted as matching, so the pairing
/// that follows leaves them alone.
///
/// Dropping and re-adding would reach the same state, but a NOT VALID
/// constraint exists so a large table need not be scanned and locked
/// all at once. The ADD rescans the whole table under a heavier lock
/// than VALIDATE takes, which is the cost the NOT VALID was avoiding.
#[allow(clippy::too_many_arguments)]
fn validations<T: Clone + PartialEq>(
    table: &str,
    db: &[T],
    repo: &[T],
    key: impl Fn(&T) -> String,
    is_not_valid: impl Fn(&T) -> bool,
    as_valid: impl Fn(&T) -> T,
    name: impl Fn(&T) -> String,
    alters: &mut Vec<Alter>,
) -> Vec<T> {
    db.iter()
        .map(|existing| {
            let target = is_not_valid(existing)
                .then(|| repo.iter().find(|r| key(r) == key(existing)))
                .flatten()
                .filter(|r| !is_not_valid(r) && **r == as_valid(existing));
            match target {
                Some(target) => {
                    alters.push(Alter::new(format!(
                        "ALTER TABLE {table} VALIDATE CONSTRAINT {};\n",
                        quote_ident(&name(existing))
                    )));
                    target.clone()
                }
                None => existing.clone(),
            }
        })
        .collect()
}

/// Reconcile named child objects: drop database-side entries that are
/// missing or different in the repo, then add the repo-side entries
/// the database is missing (a changed entry produces both)
fn named_pairs<T: PartialEq>(
    alters: &mut Vec<Alter>,
    database: &[T],
    repo: &[T],
    name: impl Fn(&T) -> String,
    drop: impl Fn(&T) -> String,
    add: impl Fn(&T) -> String,
) {
    for existing in database {
        match repo.iter().find(|t| name(t) == name(existing)) {
            Some(wanted) if wanted == existing => {}
            _ => alters.push(Alter::new(drop(existing))),
        }
    }
    for wanted in repo {
        match database.iter().find(|t| name(t) == name(wanted)) {
            Some(existing) if existing == wanted => {}
            _ => alters.push(Alter::new(add(wanted))),
        }
    }
}

/// Index reconciliation. An index of a rebuilt group (see
/// [`IndexGroups`]) is made again: the partitioned table's index is
/// dropped, which drops its partitions' indexes with it. A change to
/// the comment only is a COMMENT ON.
fn indexes(
    table: &str,
    repo: &Table,
    db: &Table,
    groups: &IndexGroups,
    alters: &mut Vec<Alter>,
) {
    let schema = quote_ident(&repo.schema);
    let repo_indexes = repo.indexes.as_deref().unwrap_or_default();
    let db_indexes = db.indexes.as_deref().unwrap_or_default();
    let is_group = |index: &Index| {
        groups.contains(&(db.schema.clone(), index.name.clone()))
    };
    let in_group = |index: &Index| {
        index.parent.as_deref().is_some_and(|parent| {
            groups.contains(&parent_index(parent, &db.schema))
        })
    };
    let target =
        |index: &Index| format!("{schema}.{}", quote_ident(&index.name));
    let drop = |existing: &Index| {
        format!("DROP INDEX IF EXISTS {};\n", target(existing))
    };
    for existing in db_indexes {
        let wanted = repo_indexes.iter().find(|i| i.name == existing.name);
        if wanted.is_none() && existing.parent.is_none() {
            alters.push(Alter::index_removal(drop(existing)));
        } else if is_group(existing) {
            alters.push(Alter::new(drop(existing)));
        } else if in_group(existing) {
            // dropped with the partitioned table's index
        } else {
            match wanted {
                Some(wanted) if wanted == existing => {}
                Some(wanted) if same_but_comment(wanted, existing) => {
                    alters.push(Alter::new(comment_on(
                        "INDEX",
                        &target(wanted),
                        wanted.comment.as_deref(),
                    )));
                }
                _ => alters.push(Alter::new(drop(existing))),
            }
        }
    }
    for wanted in repo_indexes {
        let kept = db_indexes
            .iter()
            .find(|i| i.name == wanted.name)
            .is_some_and(|existing| {
                !is_group(existing)
                    && !in_group(existing)
                    && same_but_comment(wanted, existing)
            });
        if kept {
            continue;
        }
        let mut sql =
            format!("{};\n", build::render_index(wanted, table).join(" "));
        // an index of a partition that belongs to an index of the
        // partitioned table; the partitioned table's changes come
        // first, so its index exists
        if let Some(parent) = &wanted.parent {
            let (parent_schema, name) = parent_index(parent, &repo.schema);
            sql.push_str(&format!(
                "ALTER INDEX {} ATTACH PARTITION {};\n",
                qualified(&parent_schema, &name),
                target(wanted)
            ));
        }
        if let Some(comment) = &wanted.comment {
            sql.push_str(&comment_on("INDEX", &target(wanted), Some(comment)));
        }
        alters.push(Alter::new(sql));
    }
}

/// Trigger reconciliation for a table or view; triggers without names
/// cannot be matched or dropped, so a difference involving one falls
/// back to a rebuild
fn triggers(
    table: &str,
    repo_triggers: &[Trigger],
    db_triggers: &[Trigger],
    alters: &mut Vec<Alter>,
) -> bool {
    if repo_triggers == db_triggers {
        return true;
    }
    if repo_triggers
        .iter()
        .chain(db_triggers)
        .any(|t| t.name.is_none())
    {
        return false;
    }
    named_pairs(
        alters,
        db_triggers,
        repo_triggers,
        |trigger: &Trigger| trigger.name.clone().unwrap_or_default(),
        |trigger| {
            format!(
                "DROP TRIGGER IF EXISTS {} ON {table};\n",
                quote_ident(trigger.name.as_deref().unwrap_or_default())
            )
        },
        |trigger| {
            let mut sql = format!(
                "{};\n",
                build::render_trigger(trigger, table).0.join(" ")
            );
            if let Some(comment) = &trigger.comment {
                let name = format!(
                    "{} ON {table}",
                    quote_ident(trigger.name.as_deref().unwrap_or_default())
                );
                sql.push_str(&comment_on("TRIGGER", &name, Some(comment)));
            }
            sql
        },
    );
    true
}

/// The size in bytes of a sequence type. A sequence with no type is a
/// bigint sequence.
pub(crate) fn sequence_width(data_type: Option<&str>) -> u8 {
    match data_type.map(names::name).as_deref() {
        Some("smallint" | "int2") => 2,
        Some("integer" | "int" | "int4") => 4,
        _ => 8,
    }
}

/// The sequence in the form deploy compares: its type in the form of
/// [`canonical_type`], and no type for `bigint`, because pg_dump writes
/// no AS for a bigint sequence
pub(crate) fn canonical_sequence(sequence: &Sequence) -> Sequence {
    Sequence {
        data_type: sequence
            .data_type
            .as_deref()
            .map(canonical_type)
            .filter(|data_type| data_type != "bigint"),
        ..sequence.clone()
    }
}

/// Sequence reconciliation: a single ALTER SEQUENCE of the changed
/// options, plus a comment delta. Every sequence property is
/// alterable in place, so this never falls back to a rebuild. A
/// narrower type is a statement of its own, and it is destructive: the
/// values of the sequence or of its column can be out of its range.
/// The two sides compare in the form of [`canonical_sequence`].
fn sequence(repo: &Sequence, db: &Sequence) -> Resolution {
    let (repo, db) = (&canonical_sequence(repo), &canonical_sequence(db));
    if repo.sql != db.sql {
        return Resolution::Replace;
    }
    let name = qualified(&repo.schema, &repo.name);
    let mut alters = Vec::new();
    let mut clauses: Vec<String> = Vec::new();
    // a type change resets a minimum or maximum that is a limit of the
    // old type, so the project minimum and maximum are set again
    let retyped = repo.data_type != db.data_type;
    if retyped {
        let clause =
            format!("AS {}", repo.data_type.as_deref().unwrap_or("bigint"));
        if sequence_width(repo.data_type.as_deref())
            < sequence_width(db.data_type.as_deref())
        {
            alters.push(Alter::destructive(format!(
                "ALTER SEQUENCE {name} {clause};\n"
            )));
        } else {
            clauses.push(clause);
        }
    }
    if repo.increment_by != db.increment_by
        && let Some(increment) = repo.increment_by
    {
        clauses.push(format!("INCREMENT BY {increment}"));
    }
    if repo.min_value != db.min_value || retyped && repo.min_value.is_some() {
        clauses.push(match repo.min_value {
            Some(min) => format!("MINVALUE {min}"),
            None => "NO MINVALUE".into(),
        });
    }
    if repo.max_value != db.max_value || retyped && repo.max_value.is_some() {
        clauses.push(match repo.max_value {
            Some(max) => format!("MAXVALUE {max}"),
            None => "NO MAXVALUE".into(),
        });
    }
    if repo.start_with != db.start_with
        && let Some(start) = repo.start_with
    {
        clauses.push(format!("START WITH {start}"));
    }
    if repo.cache != db.cache
        && let Some(cache) = repo.cache
    {
        clauses.push(format!("CACHE {cache}"));
    }
    if repo.cycle != db.cycle {
        clauses.push(if repo.cycle == Some(true) {
            "CYCLE".into()
        } else {
            "NO CYCLE".into()
        });
    }
    // OWNED BY NONE comes before the drop of the old column and before
    // an owner change, and a link after each owner change. The same
    // column with other quotes is no change
    let mut link = None;
    if repo.owned_by.as_deref().map(names::name)
        != db.owned_by.as_deref().map(names::name)
    {
        if db.owned_by.is_some() {
            alters.push(Alter {
                unlinks: true,
                ..Alter::new(format!("ALTER SEQUENCE {name} OWNED BY NONE;\n"))
            });
        }
        if let Some(owner) = &repo.owned_by {
            link = Some(Alter {
                links: Some(owner.clone()),
                ..Alter::new(format!(
                    "ALTER SEQUENCE {name} OWNED BY {owner};\n"
                ))
            });
        }
    }
    if !clauses.is_empty() {
        alters.push(Alter::new(format!(
            "ALTER SEQUENCE {name} {};\n",
            clauses.join(" ")
        )));
    }
    alters.extend(link);
    push_comment(&mut alters, "SEQUENCE", &name, &repo.comment, &db.comment);
    Resolution::Statements(alters)
}

/// Domain reconciliation: SET/DROP DEFAULT, RENAME CONSTRAINT and ADD
/// CONSTRAINT of the checks (see [`domain_check_changes`]), VALIDATE
/// CONSTRAINT of a NOT VALID check that the project has as valid, the
/// NOT NULL and a comment delta in place. A base-type, collation, or other constraint
/// change rebuilds. The two sides compare in the form of
/// [`canonical_domain`].
fn domain(repo: &Domain, db: &Domain) -> Resolution {
    let (mut repo, mut db) = (canonical_domain(repo), canonical_domain(db));
    // the constraints compare with no comments; the comments change in
    // place after the constraints
    let wanted = take_constraint_comments(&mut repo);
    let mut existing = take_constraint_comments(&mut db);
    let repo = &repo;
    // a NOT VALID check that the project has as valid, and otherwise
    // the same, is validated, and then it is the same on the two sides
    let mut validated = Vec::new();
    for check in db.check_constraints.iter_mut().flatten() {
        let valid = DomainConstraint {
            not_valid: None,
            ..check.clone()
        };
        if check.not_valid == Some(true)
            && repo.check_constraints.iter().flatten().any(|c| *c == valid)
        {
            validated.extend(check.name.clone());
            *check = valid;
        }
    }
    let db = &db;
    // the name of the NOT NULL, if the domain has one
    let not_null = |domain: &Domain| {
        domain
            .check_constraints
            .iter()
            .flatten()
            .find(|c| c.is_not_null())
            .map(|c| c.name.clone())
    };
    let data_type_changed = match (&repo.data_type, &db.data_type) {
        (Some(r), Some(d)) => canonical_type(r) != canonical_type(d),
        (r, d) => r != d,
    };
    let collation =
        |domain: &Domain| domain.collation.as_deref().map(canonical_collation);
    let Some((renames, added)) = domain_check_changes(repo, db) else {
        return Resolution::Replace;
    };
    if repo.sql != db.sql
        || data_type_changed
        || collation(repo) != collation(db)
    {
        return Resolution::Replace;
    }
    let name = qualified(&repo.schema, &repo.name);
    let mut alters: Vec<Alter> = renames
        .iter()
        .map(|(old, new)| {
            Alter::new(format!(
                "ALTER DOMAIN {name} RENAME CONSTRAINT {} TO {};\n",
                quote_ident(old),
                quote_ident(new)
            ))
        })
        .collect();
    // a renamed constraint keeps its comment
    for (old, new) in &renames {
        if let Some(comment) = existing.remove(old) {
            existing.insert(new.clone(), comment);
        }
    }
    for check in validated {
        alters.push(Alter::new(format!(
            "ALTER DOMAIN {name} VALIDATE CONSTRAINT {};\n",
            quote_ident(&check)
        )));
    }
    for check in added {
        if let (Some(check_name), Some(expression)) =
            (&check.name, &check.expression)
        {
            let not_valid = if check.not_valid == Some(true) {
                " NOT VALID"
            } else {
                ""
            };
            alters.push(Alter::new(format!(
                "ALTER DOMAIN {name} ADD CONSTRAINT {} \
                 CHECK ({expression}){not_valid};\n",
                quote_ident(check_name)
            )));
        }
    }
    if repo.default != db.default {
        alters.push(Alter::new(match &repo.default {
            Some(default) => {
                format!("ALTER DOMAIN {name} SET DEFAULT {default};\n")
            }
            None => format!("ALTER DOMAIN {name} DROP DEFAULT;\n"),
        }));
    }
    // a NOT NULL with no name has the name that PostgreSQL makes. The
    // other constraints are the same on the two sides
    let constraint = |c: Option<String>| {
        quote_ident(&c.unwrap_or_else(|| repo.not_null_name()))
    };
    match (not_null(repo), not_null(db)) {
        (Some(None), None) => alters
            .push(Alter::new(format!("ALTER DOMAIN {name} SET NOT NULL;\n"))),
        (Some(c), None) => alters.push(Alter::new(format!(
            "ALTER DOMAIN {name} ADD CONSTRAINT {} NOT NULL;\n",
            constraint(c)
        ))),
        (None, Some(_)) => alters
            .push(Alter::new(format!("ALTER DOMAIN {name} DROP NOT NULL;\n"))),
        (Some(r), Some(d)) if r != d => {
            let d = d.unwrap_or_else(|| db.not_null_name());
            if let Some(comment) = existing.remove(&d) {
                existing.insert(
                    r.clone().unwrap_or(repo.not_null_name()),
                    comment,
                );
            }
            alters.push(Alter::new(format!(
                "ALTER DOMAIN {name} RENAME CONSTRAINT {} TO {};\n",
                quote_ident(&d),
                constraint(r)
            )))
        }
        _ => {}
    }
    push_comment(&mut alters, "DOMAIN", &name, &repo.comment, &db.comment);
    // a comment that the project removes is cleared only while the
    // constraint stays; a dropped constraint takes its comment with it
    let target = |c: &str| format!("{} ON DOMAIN {name}", quote_ident(c));
    for (c, comment) in &wanted {
        if existing.get(c) != Some(comment) {
            alters.push(Alter::new(comment_on(
                "CONSTRAINT",
                &target(c),
                Some(comment),
            )));
        }
    }
    let not_null_name = repo.not_null_name();
    let kept = |c: &str| {
        repo.check_constraints
            .iter()
            .flatten()
            .any(|k| k.name.as_deref().unwrap_or(&not_null_name) == c)
    };
    for c in existing.keys() {
        if !wanted.contains_key(c) && kept(c) {
            alters.push(Alter::new(comment_on(
                "CONSTRAINT",
                &target(c),
                None,
            )));
        }
    }
    Resolution::Statements(alters)
}

/// Take the comments on the constraints of `domain`, by the name of each
/// constraint. A NOT NULL with no name has the name that PostgreSQL
/// makes for it (see [`Domain::not_null_name`])
fn take_constraint_comments(
    domain: &mut Domain,
) -> std::collections::BTreeMap<String, String> {
    let not_null = domain.not_null_name();
    domain
        .check_constraints
        .iter_mut()
        .flatten()
        .filter_map(|c| {
            let comment = c.comment.take()?;
            Some((c.name.clone().unwrap_or_else(|| not_null.clone()), comment))
        })
        .collect()
}

/// The renames, in an order where each new name is free, and then the
/// checks to add (see [`domain_check_changes`])
type DomainCheckChanges<'a> =
    (Vec<(String, String)>, Vec<&'a DomainConstraint>);

/// The changes of the checks from `db` to `repo`, when each one is in
/// place. In the form of [`canonical_domain`], each CHECK has a name.
/// A check of `db` that `repo` has with another name only is renamed:
/// a new CHECK with no name before others moves the names that
/// PostgreSQL gives them. Each added check is a CHECK with a name, and
/// ALTER DOMAIN ... ADD CONSTRAINT adds it. A removed or changed
/// check, or names that no order of renames can give, give None, which
/// rebuilds the domain. The NOT NULL is not a check here; [`domain`]
/// changes it in place
fn domain_check_changes<'a>(
    repo: &'a Domain,
    db: &Domain,
) -> Option<DomainCheckChanges<'a>> {
    fn checks(domain: &Domain) -> Vec<&DomainConstraint> {
        domain
            .check_constraints
            .iter()
            .flatten()
            .filter(|c| !c.is_not_null())
            .collect()
    }
    let (wanted, existing) = (checks(repo), checks(db));
    let mut removed: Vec<&DomainConstraint> = existing
        .iter()
        .copied()
        .filter(|check| !wanted.contains(check))
        .collect();
    let unnamed = |check: &DomainConstraint| DomainConstraint {
        name: None,
        ..check.clone()
    };
    let mut renames = Vec::new();
    let mut added = Vec::new();
    for check in wanted.into_iter().filter(|c| !existing.contains(c)) {
        let same = removed.iter().position(|old| {
            old.name.is_some() && unnamed(old) == unnamed(check)
        });
        match (same, &check.name) {
            (Some(index), Some(name)) => {
                let old = removed.remove(index).name.clone()?;
                renames.push((old, name.clone()));
            }
            _ => added.push(check),
        }
    }
    let named = |check: &&DomainConstraint| {
        check.name.is_some()
            && check.expression.is_some()
            && check.nullable.is_none()
    };
    if !removed.is_empty() || !added.iter().all(named) {
        return None;
    }
    // a rename goes when no other check has its new name
    let mut names: std::collections::BTreeSet<String> =
        existing.iter().filter_map(|c| c.name.clone()).collect();
    let mut ordered = Vec::new();
    while !renames.is_empty() {
        let next = renames.iter().position(|(_, new)| !names.contains(new))?;
        let (old, new) = renames.remove(next);
        names.remove(&old);
        names.insert(new.clone());
        ordered.push((old, new));
    }
    Some((ordered, added))
}

/// Enum reconciliation: append-only value additions via ALTER TYPE
/// ADD VALUE. Any other change (reordering, insertion, removal, or a
/// non-enum type kind) rebuilds.
/// A type that changes only in its comments takes `COMMENT ON`
/// statements, also for a composite type attribute; else see
/// [`enum_type`]
fn user_type(repo: &Type, db: &Type) -> Resolution {
    let without = |t: &Type| {
        let mut t = t.clone();
        t.comment = None;
        for column in t.columns.iter_mut().flatten() {
            column.comment = None;
        }
        Definition::Type(t)
    };
    if !super::diff::same(&without(repo), &without(db)) {
        return enum_type(repo, db);
    }
    let name = qualified(&repo.schema, &repo.name);
    let mut alters = Vec::new();
    push_comment(&mut alters, "TYPE", &name, &repo.comment, &db.comment);
    for (r, d) in repo
        .columns
        .iter()
        .flatten()
        .zip(db.columns.iter().flatten())
    {
        push_comment(
            &mut alters,
            "COLUMN",
            &format!("{name}.{}", quote_ident(&r.name)),
            &r.comment,
            &d.comment,
        );
    }
    Resolution::Statements(alters)
}

fn enum_type(repo: &Type, db: &Type) -> Resolution {
    let (Some(repo_values), Some(db_values)) =
        (&repo.enum_values, &db.enum_values)
    else {
        return Resolution::Replace;
    };
    // the database values must be an unchanged prefix of the repo's;
    // only trailing additions can be expressed with ADD VALUE
    if !repo_values.starts_with(db_values) {
        return Resolution::Replace;
    }
    let name = qualified(&repo.schema, &repo.name);
    let mut alters: Vec<Alter> = repo_values[db_values.len()..]
        .iter()
        .map(|value| {
            Alter::new(format!(
                "ALTER TYPE {name} ADD VALUE {};\n",
                string_literal(value)
            ))
        })
        .collect();
    push_comment(&mut alters, "TYPE", &name, &repo.comment, &db.comment);
    Resolution::Statements(alters)
}

/// Extension reconciliation: ALTER EXTENSION ... UPDATE/SET SCHEMA.
fn extension(repo: &Extension, db: &Extension) -> Resolution {
    let name = quote_ident(&repo.name);
    let mut alters = Vec::new();
    if repo.version != db.version
        && let Some(version) = &repo.version
    {
        alters.push(Alter::new(format!(
            "ALTER EXTENSION {name} UPDATE TO {};\n",
            string_literal(version)
        )));
    }
    if repo.schema != db.schema
        && let Some(schema) = &repo.schema
    {
        alters.push(Alter::new(format!(
            "ALTER EXTENSION {name} SET SCHEMA {};\n",
            quote_ident(schema)
        )));
    }
    push_comment(&mut alters, "EXTENSION", &name, &repo.comment, &db.comment);
    Resolution::Statements(alters)
}

/// Schema reconciliation: only a comment delta is expressible in
/// place; an owner/authorization change rebuilds.
fn schema(repo: &Schema, db: &Schema) -> Resolution {
    if repo.authorization != db.authorization {
        return Resolution::Replace;
    }
    let mut alters = Vec::new();
    push_comment(
        &mut alters,
        "SCHEMA",
        &quote_ident(&repo.name),
        &repo.comment,
        &db.comment,
    );
    Resolution::Statements(alters)
}

/// Foreign-table reconciliation: only OPTIONS and the comment are
/// alterable in place. A different server or any column/structural
/// change rebuilds (gated behind --allow-drop). Foreign-table comments
/// use the FOREIGN TABLE object type, matching the build.
fn foreign_table(repo: &Table, db: &Table) -> Resolution {
    if repo.server != db.server
        || canonicalize_columns(&repo.columns)
            != canonicalize_columns(&db.columns)
        || repo.sql != db.sql
        || repo.parents != db.parents
        || repo.check_constraints != db.check_constraints
        || repo.not_null_constraints != db.not_null_constraints
        || repo.column_defaults != db.column_defaults
        || column_settings_differ(repo, db)
    {
        return Resolution::Replace;
    }
    let name = qualified(&repo.schema, &repo.name);
    let mut alters = Vec::new();
    push_options(
        &mut alters,
        &format!("ALTER FOREIGN TABLE {name}"),
        &repo.options,
        &db.options,
    );
    push_comment(
        &mut alters,
        "FOREIGN TABLE",
        &name,
        &repo.comment,
        &db.comment,
    );
    Resolution::Statements(alters)
}

/// A copy of `columns` with each data type canonicalized, so an alias
/// (`int4` vs `integer`) does not force an unnecessary rebuild
fn canonicalize_columns(columns: &Option<Vec<Column>>) -> Vec<Column> {
    columns
        .iter()
        .flatten()
        .cloned()
        .map(|mut column| {
            column.data_type = canonical_type(&column.data_type);
            column
        })
        .collect()
}

/// Foreign-data-wrapper reconciliation: handler, validator, connection
/// function, OPTIONS, and comment are all alterable in place.
fn fdw(repo: &ForeignDataWrapper, db: &ForeignDataWrapper) -> Resolution {
    let name = quote_ident(&repo.name);
    let mut alters = Vec::new();
    let functions = [
        ("HANDLER", &repo.handler, &db.handler),
        ("VALIDATOR", &repo.validator, &db.validator),
        ("CONNECTION", &repo.connection, &db.connection),
    ];
    for (keyword, wanted, existing) in functions {
        if wanted != existing {
            let clause = match wanted {
                Some(function) => format!("{keyword} {function}"),
                None => format!("NO {keyword}"),
            };
            alters.push(Alter::new(format!(
                "ALTER FOREIGN DATA WRAPPER {name} {clause};\n"
            )));
        }
    }
    push_options(
        &mut alters,
        &format!("ALTER FOREIGN DATA WRAPPER {name}"),
        &repo.options,
        &db.options,
    );
    push_comment(
        &mut alters,
        "FOREIGN DATA WRAPPER",
        &name,
        &repo.comment,
        &db.comment,
    );
    Resolution::Statements(alters)
}

/// Server reconciliation: VERSION, OPTIONS, and comment alter in place.
/// The owning foreign-data wrapper and the server TYPE cannot be
/// altered, and VERSION cannot be cleared, so those changes rebuild.
fn server(repo: &Server, db: &Server) -> Resolution {
    if repo.foreign_data_wrapper != db.foreign_data_wrapper
        || repo.server_type != db.server_type
        || (repo.version.is_none() && db.version.is_some())
    {
        return Resolution::Replace;
    }
    let name = quote_ident(&repo.name);
    let mut alters = Vec::new();
    if repo.version != db.version
        && let Some(version) = &repo.version
    {
        alters.push(Alter::new(format!(
            "ALTER SERVER {name} VERSION {};\n",
            string_literal(version)
        )));
    }
    push_options(
        &mut alters,
        &format!("ALTER SERVER {name}"),
        &repo.options,
        &db.options,
    );
    push_comment(&mut alters, "SERVER", &name, &repo.comment, &db.comment);
    Resolution::Statements(alters)
}

/// User-mapping reconciliation: each (user, server) mapping is a
/// distinct database object, so a mapping the repo adds is created, one
/// it drops is dropped, and a shared one's OPTIONS are altered in place.
fn user_mapping(repo: &UserMapping, db: &UserMapping) -> Resolution {
    let user = user_mapping_subject(&repo.name);
    let mut alters = Vec::new();
    for server in &repo.servers {
        let name = quote_ident(&server.name);
        match db.servers.iter().find(|s| s.name == server.name) {
            None => {
                let mut sql =
                    format!("CREATE USER MAPPING FOR {user} SERVER {name}");
                if let Some(clause) = options_clause(&server.options) {
                    sql.push_str(&format!(" OPTIONS ({clause})"));
                }
                sql.push_str(";\n");
                alters.push(Alter::new(sql));
            }
            Some(existing) => {
                // a redacted pull omits the password, so a project that
                // does not carry one must not drop the live credential
                let db_options =
                    keep_redacted_password(&server.options, &existing.options);
                push_options(
                    &mut alters,
                    &format!("ALTER USER MAPPING FOR {user} SERVER {name}"),
                    &server.options,
                    &db_options,
                );
            }
        }
    }
    for server in &db.servers {
        if !repo.servers.iter().any(|s| s.name == server.name) {
            alters.push(Alter::new(format!(
                "DROP USER MAPPING IF EXISTS FOR {user} SERVER {};\n",
                quote_ident(&server.name)
            )));
        }
    }
    Resolution::Statements(alters)
}

/// An `OPTIONS (...)` body reconciling `repo` against `db`: `ADD` for
/// keys only in the repo, `SET` for changed values, `DROP` for keys
/// only in the database. `None` when the option sets are equal. The
/// option set is not data, so a removed option is not gated.
fn options_delta(
    repo: &Option<Map<String, Value>>,
    db: &Option<Map<String, Value>>,
) -> Option<String> {
    let empty = Map::new();
    let repo = repo.as_ref().unwrap_or(&empty);
    let db = db.as_ref().unwrap_or(&empty);
    if repo == db {
        return None;
    }
    let mut parts = Vec::new();
    for (key, value) in repo {
        match db.get(key) {
            None => parts.push(format!("ADD {key} {}", postgres_value(value))),
            Some(existing) if existing != value => {
                parts.push(format!("SET {key} {}", postgres_value(value)))
            }
            _ => {}
        }
    }
    for key in db.keys() {
        if !repo.contains_key(key) {
            parts.push(format!("DROP {key}"));
        }
    }
    (!parts.is_empty()).then(|| parts.join(", "))
}

/// The database options with a `password` removed when the project does
/// not carry one (a redacted pull omits it), so the delta neither drops
/// nor changes a credential the project cannot see.
fn keep_redacted_password(
    repo: &Option<Map<String, Value>>,
    db: &Option<Map<String, Value>>,
) -> Option<Map<String, Value>> {
    let repo_has_password =
        repo.as_ref().is_some_and(|m| m.contains_key("password"));
    if repo_has_password {
        return db.clone();
    }
    let mut db = db.clone().unwrap_or_default();
    db.remove("password");
    (!db.is_empty()).then_some(db)
}

/// A `key 'value'` option list for a freshly created object (no diff)
fn options_clause(options: &Option<Map<String, Value>>) -> Option<String> {
    let options = options.as_ref().filter(|o| !o.is_empty())?;
    Some(
        options
            .iter()
            .map(|(key, value)| format!("{key} {}", postgres_value(value)))
            .collect::<Vec<_>>()
            .join(", "),
    )
}

/// A single-quoted SQL string literal with embedded quotes doubled
fn string_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// The `COMMENT ON` statement to reconcile a comment that changed
/// between the repo and database, or `None` when it is unchanged. Used
/// for `CREATE OR REPLACE` objects, which preserve the existing comment
/// and so need it re-stated (or cleared with `IS NULL`) separately.
fn comment_delta(
    desc: &str,
    name: &str,
    repo: &Option<String>,
    db: &Option<String>,
) -> Option<String> {
    (repo != db).then(|| comment_on(desc, name, repo.as_deref()))
}

/// `COMMENT ON <desc> <name> IS ...` matching the build's comment
/// entry text shape; a removed comment becomes `IS NULL`
pub(super) fn comment_on(
    desc: &str,
    name: &str,
    comment: Option<&str>,
) -> String {
    match comment {
        Some(comment) => {
            format!("COMMENT ON {desc} {name} IS {};\n", dollar_quote(comment))
        }
        None => format!("COMMENT ON {desc} {name} IS NULL;\n"),
    }
}

/// Push a `COMMENT ON` alter for `desc`/`name` when `repo` and `db`
/// comments differ. Shared by every resolver whose only comment
/// handling is this exact comparison.
fn push_comment(
    alters: &mut Vec<Alter>,
    desc: &str,
    name: &str,
    repo: &Option<String>,
    db: &Option<String>,
) {
    if repo != db {
        alters.push(Alter::new(comment_on(desc, name, repo.as_deref())));
    }
}

/// `text` as SQL comment lines. A quoted name can contain a newline, so
/// each line is commented out; else a part of the text can run.
fn sql_comment(text: &str) -> String {
    text.lines().map(|line| format!("-- {line}\n")).collect()
}

/// Push an `ALTER ... OPTIONS (...)` alter when `repo` and `db`
/// options differ. `prefix` is the full `ALTER <TYPE> <target>` clause
/// preceding `OPTIONS`.
fn push_options(
    alters: &mut Vec<Alter>,
    prefix: &str,
    repo: &Option<Map<String, Value>>,
    db: &Option<Map<String, Value>>,
) {
    if let Some(clause) = options_delta(repo, db) {
        alters.push(Alter::new(format!("{prefix} OPTIONS ({clause});\n")));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models;

    fn parse_table(value: serde_json::Value) -> Table {
        serde_json::from_value(value).expect("table deserializes")
    }

    fn base_table() -> serde_json::Value {
        serde_json::json!({
            "name": "users",
            "schema": "test",
            "owner": "postgres",
            "columns": [
                {"name": "id", "data_type": "uuid", "nullable": false},
                {"name": "email", "data_type": "text", "nullable": false},
            ],
        })
    }

    fn statements(resolution: Resolution) -> Vec<Alter> {
        match resolution {
            Resolution::Statements(alters) => alters,
            _ => panic!("expected in-place statements"),
        }
    }

    fn sql(alters: &[Alter]) -> Vec<&str> {
        alters.iter().map(|a| a.sql.as_str()).collect()
    }

    #[test]
    fn added_column_renders_add_column() {
        let mut repo = base_table();
        repo["columns"].as_array_mut().unwrap().push(
            serde_json::json!({"name": "nickname", "data_type": "text"}),
        );
        let alters =
            statements(table(&parse_table(repo), &parse_table(base_table())));
        assert_eq!(
            sql(&alters),
            vec!["ALTER TABLE test.users ADD COLUMN nickname text;\n"]
        );
        assert!(!alters[0].destructive);
        assert!(alters[0].default.is_none());
    }

    /// A new column with a default can also be added as two
    /// statements: the ADD COLUMN with no default, then SET DEFAULT
    #[test]
    fn added_column_with_a_default_splits() {
        let mut repo = base_table();
        repo["columns"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "name": "n", "data_type": "integer", "nullable": false,
                "default": "test.f()",
            }));
        let alters =
            statements(table(&parse_table(repo), &parse_table(base_table())));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users ADD COLUMN n integer NOT NULL \
                 DEFAULT test.f();\n"
            ]
        );
        assert_eq!(
            alters[0].default,
            Some((
                "ALTER TABLE test.users ADD COLUMN n integer NOT NULL;\n"
                    .to_string(),
                "ALTER TABLE test.users ALTER COLUMN n SET DEFAULT \
                 test.f();\n"
                    .to_string(),
            ))
        );
    }

    #[test]
    fn removed_column_is_destructive() {
        let mut db = base_table();
        db["columns"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({"name": "legacy", "data_type": "text"}));
        let alters =
            statements(table(&parse_table(base_table()), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec!["ALTER TABLE test.users DROP COLUMN legacy;\n"]
        );
        assert!(alters[0].destructive);
    }

    #[test]
    fn type_change_is_destructive() {
        let mut repo = base_table();
        repo["columns"][1]["data_type"] = "character varying".into();
        let alters =
            statements(table(&parse_table(repo), &parse_table(base_table())));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users ALTER COLUMN email TYPE character \
                 varying;\n"
            ]
        );
        assert!(alters[0].destructive);
    }

    #[test]
    fn aliased_type_is_not_a_change() {
        let mut repo = base_table();
        repo["columns"][1]["data_type"] = "varchar".into();
        let mut db = base_table();
        db["columns"][1]["data_type"] = "character varying".into();
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert!(alters.is_empty(), "alias must not diff: {:?}", sql(&alters));
    }

    /// A default is set with ALTER TABLE ONLY, which does not change the
    /// default of an inheritance child or a partition. On a table that
    /// is not partitioned, DROP NOT NULL recurses: an inheritance child
    /// models no NOT NULL that it inherits
    #[test]
    fn default_and_nullability_toggle() {
        let mut repo = base_table();
        repo["columns"][1]["default"] = "'unknown'::text".into();
        repo["columns"][1]["nullable"] = true.into();
        let alters =
            statements(table(&parse_table(repo), &parse_table(base_table())));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE ONLY test.users ALTER COLUMN email SET DEFAULT \
                 'unknown'::text;\n",
                "ALTER TABLE test.users ALTER COLUMN email DROP NOT NULL;\n",
            ]
        );
        assert!(alters.iter().all(|a| !a.destructive));
    }

    /// A partition models each of its columns, so on a partitioned
    /// table DROP DEFAULT, DROP NOT NULL, SET EXPRESSION and SET
    /// STATISTICS use ONLY. SET NOT NULL must change each partition
    /// too, which PostgreSQL requires
    #[test]
    fn partitioned_table_keeps_its_partitions() {
        let partitioned = |mut table: serde_json::Value| {
            table["partition"] =
                serde_json::json!({"type": "RANGE", "columns": ["id"]});
            table["columns"]
                .as_array_mut()
                .unwrap()
                .push(serde_json::json!({
                    "name": "doubled",
                    "data_type": "integer",
                    "generated": {"expression": "(id * 2)"},
                }));
            table
        };
        let mut repo = partitioned(base_table());
        repo["columns"][0]["nullable"] = true.into();
        repo["columns"][1]["nullable"] = false.into();
        repo["columns"][1]["statistics"] = 50.into();
        repo["columns"][2]["generated"]["expression"] = "(id * 3)".into();
        let mut db = partitioned(base_table());
        db["columns"][1]["default"] = "'unknown'::text".into();
        db["columns"][1]["nullable"] = true.into();
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE ONLY test.users ALTER COLUMN id DROP NOT NULL;\n",
                "ALTER TABLE ONLY test.users ALTER COLUMN email DROP \
                 DEFAULT;\n",
                "ALTER TABLE test.users ALTER COLUMN email SET NOT NULL;\n",
                "ALTER TABLE ONLY test.users ALTER COLUMN email SET \
                 STATISTICS 50;\n",
                "ALTER TABLE ONLY test.users ALTER COLUMN doubled SET \
                 EXPRESSION AS (id * 3);\n",
            ]
        );
    }

    /// A partitioned table with partitions, as JSON values
    fn parted(partitions: serde_json::Value) -> Table {
        let mut table = base_table();
        table["partition"] =
            serde_json::json!({"type": "RANGE", "columns": ["id"]});
        table["partitions"] = partitions;
        parse_table(table)
    }

    fn bounds(name: &str, from: i64, to: i64) -> serde_json::Value {
        serde_json::json!({"name": name, "schema": "test",
                           "for_values_from": from, "for_values_to": to})
    }

    /// A new partition does not make the partitioned table again: one
    /// given by its bounds is made with PARTITION OF, and the plan
    /// attaches one that is a table of its own
    #[test]
    fn new_partition_is_made_in_place() {
        let mut second = bounds("users_2", 10, 20);
        second["comment"] = "the second".into();
        let mut third = bounds("users_3", 20, 30);
        third["attached"] = true.into();
        let repo = parted(serde_json::json!([
            bounds("users_1", 0, 10),
            second,
            third,
        ]));
        let db = parted(serde_json::json!([bounds("users_1", 0, 10)]));
        let alters = statements(table(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec![
                "CREATE TABLE test.users_2 PARTITION OF test.users FOR \
                 VALUES FROM (10) TO (20);\n",
                "COMMENT ON TABLE test.users_2 IS $$the second$$;\n",
            ]
        );
        assert!(alters.iter().all(|a| !a.destructive));
    }

    /// A partition that the project does not have is dropped when it is
    /// only bounds, and detached when it is a table of its own. Both
    /// are destructive. A change to the bounds makes the table again,
    /// and a change to the comment is made in place
    #[test]
    fn removed_partition_is_dropped_or_detached() {
        let mut attached = bounds("users_3", 20, 30);
        attached["attached"] = true.into();
        let repo = parted(serde_json::json!([bounds("users_1", 0, 10)]));
        let db = parted(serde_json::json!([
            bounds("users_1", 0, 10),
            bounds("users_2", 10, 20),
            attached,
        ]));
        let alters = statements(table(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec![
                "DROP TABLE test.users_2;\n",
                "ALTER TABLE test.users DETACH PARTITION test.users_3;\n",
            ]
        );
        assert!(alters.iter().all(|a| a.destructive));

        let db = parted(serde_json::json!([bounds("users_1", 0, 5)]));
        assert!(matches!(table(&repo, &db), Resolution::Replace));

        let mut commented = bounds("users_1", 0, 10);
        commented["comment"] = "old".into();
        let db = parted(serde_json::json!([commented]));
        let alters = statements(table(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec!["COMMENT ON TABLE test.users_1 IS NULL;\n"]
        );
    }

    #[test]
    fn reordered_columns_require_replace() {
        let mut repo = base_table();
        repo["columns"].as_array_mut().unwrap().reverse();
        assert!(matches!(
            table(&parse_table(repo), &parse_table(base_table())),
            Resolution::Replace
        ));
    }

    #[test]
    fn primary_key_addition_and_removal() {
        let mut repo = base_table();
        repo["primary_key"] = serde_json::json!(["id"]);
        let alters =
            statements(table(&parse_table(repo), &parse_table(base_table())));
        assert_eq!(
            sql(&alters),
            vec!["ALTER TABLE test.users ADD PRIMARY KEY (id);\n"]
        );
        // a removal drops the constraint by the name that PostgreSQL
        // generates; the drop is destructive
        let mut db = base_table();
        db["primary_key"] = serde_json::json!(["id"]);
        let alters =
            statements(table(&parse_table(base_table()), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec!["ALTER TABLE test.users DROP CONSTRAINT users_pkey;\n"]
        );
        assert!(alters[0].destructive);
        assert_eq!(alters[0].drops_key.as_deref(), Some("users_pkey"));
    }

    /// The primary key is dropped before the DROP NOT NULL of its
    /// column, which PostgreSQL refuses while the key has the column
    #[test]
    fn primary_key_drop_precedes_drop_not_null() {
        let mut repo = base_table();
        repo["columns"][0] = serde_json::json!(
            {"name": "id", "data_type": "uuid"});
        let mut db = base_table();
        db["primary_key"] = serde_json::json!(["id"]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users DROP CONSTRAINT users_pkey;\n",
                "ALTER TABLE test.users ALTER COLUMN id DROP NOT NULL;\n",
            ]
        );
        // gated with the drop: without it, PostgreSQL refuses it
        assert!(alters[0].destructive && alters[1].destructive);
    }

    /// A changed primary key is dropped and added again in place, not
    /// by a rebuild of the table. The add is gated with the drop, and
    /// the comment of the constraint is set again
    #[test]
    fn primary_key_change_in_place() {
        let mut repo = base_table();
        repo["primary_key"] = serde_json::json!(["id", "email"]);
        repo["constraint_comments"] = serde_json::json!({"users_pkey": "k"});
        let mut db = base_table();
        db["primary_key"] = serde_json::json!(["id"]);
        db["constraint_comments"] = serde_json::json!({"users_pkey": "k"});
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users DROP CONSTRAINT users_pkey;\n",
                "ALTER TABLE test.users ADD PRIMARY KEY (id, email);\n",
                "COMMENT ON CONSTRAINT users_pkey ON test.users IS $$k$$;\n",
            ]
        );
        assert!(alters[0].destructive && alters[1].destructive);
        assert_eq!(alters[0].drops_key.as_deref(), Some("users_pkey"));
    }

    /// A key re-added for a deferral-only change keeps the index
    /// tablespace of the table, as `build` renders it
    #[test]
    fn deferral_change_keeps_index_tablespace() {
        let mut repo = base_table();
        repo["index_tablespace"] = serde_json::json!("fastdisk");
        repo["primary_key"] =
            serde_json::json!({"columns": ["id"], "deferrable": true});
        let mut db = base_table();
        db["index_tablespace"] = serde_json::json!("fastdisk");
        db["primary_key"] = serde_json::json!(["id"]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users DROP CONSTRAINT users_pkey;\n",
                "ALTER TABLE test.users ADD PRIMARY KEY (id) \
                 USING INDEX TABLESPACE fastdisk DEFERRABLE;\n",
            ]
        );
    }

    /// The comment on a replacement primary key with a new name is
    /// gated with the add: without the add, the constraint does not
    /// exist
    #[test]
    fn replacement_key_comment_is_gated_with_its_add() {
        let mut repo = base_table();
        repo["primary_key"] =
            serde_json::json!({"name": "users_new_pkey", "columns": ["id"]});
        repo["constraint_comments"] =
            serde_json::json!({"users_new_pkey": "k"});
        let mut db = base_table();
        db["primary_key"] = serde_json::json!(["id"]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users DROP CONSTRAINT users_pkey;\n",
                "ALTER TABLE test.users ADD CONSTRAINT users_new_pkey \
                 PRIMARY KEY (id);\n",
                "COMMENT ON CONSTRAINT users_new_pkey ON test.users \
                 IS $$k$$;\n",
            ]
        );
        let gated: Vec<bool> = alters.iter().map(|a| a.destructive).collect();
        assert_eq!(gated, vec![true, true, true]);
    }

    /// A changed unique constraint is dropped and added again in place.
    /// An add with a new name does not need the drop, thus it is not
    /// gated; an add with the name of the dropped one is
    #[test]
    fn unique_constraint_change_in_place() {
        let mut repo = base_table();
        repo["unique_constraints"] = serde_json::json!([
            ["email", "id"],
            {"columns": ["id"], "include": ["email"]},
        ]);
        let mut db = base_table();
        db["unique_constraints"] = serde_json::json!([
            ["email"],
            {"name": "users_id_email_key", "columns": ["id"]},
        ]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users DROP CONSTRAINT users_email_key;\n",
                "ALTER TABLE test.users DROP CONSTRAINT \
                 users_id_email_key;\n",
                "ALTER TABLE test.users ADD UNIQUE (email, id);\n",
                "ALTER TABLE test.users ADD UNIQUE (id) INCLUDE (email);\n",
            ]
        );
        let gated: Vec<bool> = alters.iter().map(|a| a.destructive).collect();
        assert_eq!(gated, vec![true, true, false, true]);
    }

    /// A unique constraint with a new name on the same columns is gated
    /// with the drop of the old one: without the drop, the add makes a
    /// duplicate constraint
    #[test]
    fn renamed_unique_constraint_add_is_gated() {
        let mut repo = base_table();
        repo["unique_constraints"] = serde_json::json!([
            {"name": "users_email_uq", "columns": ["email"]},
        ]);
        let mut db = base_table();
        db["unique_constraints"] = serde_json::json!([["email"]]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users DROP CONSTRAINT users_email_key;\n",
                "ALTER TABLE test.users ADD CONSTRAINT users_email_uq \
                 UNIQUE (email);\n",
            ]
        );
        let gated: Vec<bool> = alters.iter().map(|a| a.destructive).collect();
        assert_eq!(gated, vec![true, true]);
    }

    #[test]
    fn check_constraints_reconcile_as_pairs() {
        let mut repo = base_table();
        repo["check_constraints"] = serde_json::json!([
            {"name": "email_has_at", "expression": "email ~ '@'"},
        ]);
        let mut db = base_table();
        db["check_constraints"] = serde_json::json!([
            {"name": "email_has_at", "expression": "email <> ''"},
        ]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users DROP CONSTRAINT email_has_at;\n",
                "ALTER TABLE test.users ADD CONSTRAINT email_has_at CHECK \
                 ((email ~ '@'));\n",
            ]
        );
    }

    /// A change of enforcement alone drops and re-adds the check; the
    /// re-add must keep NOT ENFORCED, or deploy never converges
    #[test]
    fn not_enforced_check_keeps_its_clause() {
        let mut repo = base_table();
        repo["check_constraints"] = serde_json::json!([
            {"name": "email_has_at", "expression": "email ~ '@'",
             "enforced": false},
        ]);
        let mut db = base_table();
        db["check_constraints"] = serde_json::json!([
            {"name": "email_has_at", "expression": "email ~ '@'"},
        ]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users DROP CONSTRAINT email_has_at;\n",
                "ALTER TABLE test.users ADD CONSTRAINT email_has_at CHECK \
                 ((email ~ '@')) NOT ENFORCED;\n",
            ]
        );
    }

    /// Validating a NOT VALID constraint keeps it and runs VALIDATE,
    /// rather than dropping and re-adding it, which rescans the whole
    /// table under a heavier lock than VALIDATE takes
    #[test]
    fn not_valid_constraints_validate_in_place() {
        let tables = |not_valid: Option<bool>| {
            let mut t = base_table();
            t["columns"] = serde_json::json!([
                {"name": "id", "data_type": "uuid", "nullable": false},
                {"name": "email", "data_type": "text"},
                {"name": "owner", "data_type": "uuid"},
            ]);
            t["check_constraints"] = serde_json::json!([
                {"name": "email_has_at", "expression": "email ~ '@'",
                 "not_valid": not_valid},
            ]);
            t["foreign_keys"] = serde_json::json!([
                {"name": "users_owner", "columns": ["owner"],
                 "references": {"name": "test.users", "columns": ["id"]},
                 "not_valid": not_valid},
            ]);
            // a local column's NOT NULL: table-level only while NOT VALID
            if not_valid == Some(true) {
                t["not_null_constraints"] = serde_json::json!([
                    {"name": "users_email_nn", "column": "email",
                     "not_valid": true},
                ]);
            } else {
                t["columns"][1]["nullable"] = serde_json::json!(false);
                t["columns"][1]["not_null_constraint"] =
                    serde_json::json!({"name": "users_email_nn"});
            }
            // null not_valid means absent, as a pull writes it
            let mut value = t;
            for key in ["check_constraints", "foreign_keys"] {
                for c in value[key].as_array_mut().unwrap() {
                    if c["not_valid"].is_null() {
                        c.as_object_mut().unwrap().remove("not_valid");
                    }
                }
            }
            parse_table(value)
        };
        let alters = statements(table(&tables(None), &tables(Some(true))));
        let mut got = sql(&alters);
        got.sort_unstable();
        assert_eq!(
            got,
            vec![
                "ALTER TABLE test.users VALIDATE CONSTRAINT email_has_at;\n",
                "ALTER TABLE test.users VALIDATE CONSTRAINT users_email_nn;\n",
                "ALTER TABLE test.users VALIDATE CONSTRAINT users_owner;\n",
            ]
        );
        assert!(alters.iter().all(|a| !a.destructive));
    }

    /// A valid table-level NOT NULL on a local column is the constraint
    /// the database reports on the column, written the other way, so
    /// the two are not a change
    #[test]
    fn local_not_null_written_either_way_is_not_a_change() {
        let mut repo = base_table();
        repo["columns"] = serde_json::json!([
            {"name": "id", "data_type": "uuid", "nullable": false},
            {"name": "email", "data_type": "text"},
        ]);
        repo["not_null_constraints"] = serde_json::json!([
            {"name": "users_email_nn", "column": "email"},
        ]);
        let mut db = base_table();
        db["columns"] = serde_json::json!([
            {"name": "id", "data_type": "uuid", "nullable": false},
            {"name": "email", "data_type": "text", "nullable": false,
             "not_null_constraint": {"name": "users_email_nn"}},
        ]);
        assert!(
            statements(table(&parse_table(repo), &parse_table(db))).is_empty()
        );
    }

    /// `base_table` with its `id` column's generation set, or cleared
    /// when `generated` is null
    fn with_id_generation(generated: serde_json::Value) -> Table {
        let mut t = base_table();
        let mut id = serde_json::json!(
            {"name": "id", "data_type": "integer", "nullable": false}
        );
        if !generated.is_null() {
            id["generated"] = generated;
        }
        t["columns"] = serde_json::json!([id]);
        parse_table(t)
    }

    /// An identity changes in place. Before this, any difference in
    /// `generated` rebuilt the table, which drops its rows to change a
    /// sequence option.
    #[test]
    fn identity_changes_in_place() {
        let repo = with_id_generation(serde_json::json!({
            "sequence_behavior": "BY DEFAULT",
            "sequence_options": {"start_with": 100, "increment_by": 5,
                                 "cycle": true},
        }));
        let db = with_id_generation(
            serde_json::json!({"sequence_behavior": "ALWAYS"}),
        );
        let alters = statements(table(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users ALTER COLUMN id SET GENERATED BY \
                 DEFAULT SET START WITH 100 SET INCREMENT BY 5 SET CYCLE;\n"
            ]
        );
        assert!(!alters[0].destructive);
    }

    /// An option the repo leaves out is PostgreSQL's default, so it is
    /// set back explicitly rather than left as the database has it
    #[test]
    fn identity_resets_an_omitted_option_to_its_default() {
        let repo = with_id_generation(
            serde_json::json!({"sequence_behavior": "ALWAYS"}),
        );
        let db = with_id_generation(serde_json::json!({
            "sequence_behavior": "ALWAYS",
            "sequence_options": {"start_with": 100, "max_value": 900,
                                 "cache": 20, "cycle": true},
        }));
        assert_eq!(
            sql(&statements(table(&repo, &db))),
            vec![
                "ALTER TABLE test.users ALTER COLUMN id SET START WITH 1 SET \
                 NO MAXVALUE SET CACHE 1 SET NO CYCLE;\n"
            ]
        );
    }

    #[test]
    fn identity_is_added_in_place() {
        let repo = with_id_generation(serde_json::json!({
            "sequence_behavior": "ALWAYS",
            "sequence_options": {"start_with": 10},
        }));
        let db = with_id_generation(serde_json::Value::Null);
        let alters = statements(table(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users ALTER COLUMN id ADD GENERATED ALWAYS \
                 AS IDENTITY (START WITH 10);\n"
            ]
        );
        assert!(!alters[0].destructive);
    }

    /// Dropping an identity keeps every row but loses the sequence and
    /// its position, so it is gated. It is also what a project pulled
    /// before identity columns were modeled asks for on every one of
    /// them, and the gate is what stops a deploy of such a project from
    /// stripping them all.
    #[test]
    fn identity_drop_is_gated() {
        let repo = with_id_generation(serde_json::Value::Null);
        let db = with_id_generation(
            serde_json::json!({"sequence_behavior": "ALWAYS"}),
        );
        let alters = statements(table(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec!["ALTER TABLE test.users ALTER COLUMN id DROP IDENTITY;\n"]
        );
        assert!(alters[0].destructive);
    }

    /// PostgreSQL rejects SET DEFAULT and DROP NOT NULL on an identity
    /// column, so the drop comes first, and both are gated with it
    #[test]
    fn identity_drop_precedes_default_and_nullability() {
        let mut repo = with_id_generation(serde_json::Value::Null);
        let column = &mut repo.columns.as_mut().unwrap()[0];
        column.nullable = None;
        column.default =
            Some(serde_json::json!("nextval('test.users_id'::regclass)"));
        let db = with_id_generation(
            serde_json::json!({"sequence_behavior": "ALWAYS"}),
        );
        let alters = statements(table(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users ALTER COLUMN id DROP IDENTITY;\n",
                "ALTER TABLE ONLY test.users ALTER COLUMN id SET DEFAULT \
                 nextval('test.users_id'::regclass);\n",
                "ALTER TABLE test.users ALTER COLUMN id DROP NOT NULL;\n",
            ]
        );
        assert!(alters.iter().all(|alter| alter.destructive));
    }

    /// An older project file names a separately managed sequence in
    /// `sequence` and never renders it, so it matches a pulled identity
    /// with the same behavior
    #[test]
    fn legacy_identity_sequence_name_is_not_a_change() {
        let repo = with_id_generation(serde_json::json!({
            "sequence": "users_id",
            "sequence_behavior": "ALWAYS",
        }));
        let db = with_id_generation(
            serde_json::json!({"sequence_behavior": "ALWAYS"}),
        );
        assert!(statements(table(&repo, &db)).is_empty());
    }

    /// A column of the primary key is NOT NULL without `nullable:
    /// false`, so a primary key added to a table makes the column NOT
    /// NULL, and a table that has it is unchanged
    #[test]
    fn primary_key_column_is_not_null() {
        let mut repo = base_table();
        repo["columns"][0]["nullable"] = serde_json::Value::Null;
        repo["primary_key"] = serde_json::json!(["id"]);
        let mut db = base_table();
        db["primary_key"] = serde_json::json!(["id"]);
        let repo = parse_table(repo);
        assert!(statements(table(&repo, &parse_table(db))).is_empty());
        let mut db = base_table();
        db["columns"][0]["nullable"] = serde_json::Value::Null;
        let alters = statements(table(&repo, &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users ALTER COLUMN id SET NOT NULL;\n",
                "ALTER TABLE test.users ADD PRIMARY KEY (id);\n",
            ]
        );
    }

    /// A NOT NULL rename reconciles even though nullability itself is
    /// unchanged: from PostgreSQL 18 the constraint is named, so the
    /// name is part of the state deploy has to converge. It renames in
    /// place rather than dropping and re-adding, because DROP NOT NULL
    /// is rejected on a primary-key column. The database side carries
    /// no name, so it holds PostgreSQL's generated one
    #[test]
    fn column_not_null_rename_reconciles() {
        let mut repo = base_table();
        repo["columns"] = serde_json::json!([
            {"name": "email", "data_type": "text", "nullable": false,
             "not_null_constraint": {"name": "email_nn"}},
        ]);
        let mut db = base_table();
        db["columns"] = serde_json::json!([
            {"name": "email", "data_type": "text", "nullable": false},
        ]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users RENAME CONSTRAINT \
                 users_email_not_null TO email_nn;\n",
            ]
        );
    }

    /// The name PostgreSQL generates for a long column is cut to 63
    /// bytes, and the rename goes to that name
    #[test]
    fn column_not_null_rename_to_a_cut_name() {
        let column = "c".repeat(60);
        let mut repo = base_table();
        repo["columns"] = serde_json::json!([
            {"name": column, "data_type": "text", "nullable": false},
        ]);
        let mut db = base_table();
        db["columns"] = serde_json::json!([
            {"name": column, "data_type": "text", "nullable": false,
             "not_null_constraint": {"name": "c_nn"}},
        ]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![format!(
                "ALTER TABLE test.users RENAME CONSTRAINT c_nn TO \
                 users_{}_not_null;\n",
                "c".repeat(48)
            )]
        );
    }

    /// Two long columns cut to the same name, and PostgreSQL adds a
    /// number to the second. Unnamed in the repository, each compares
    /// with the name that PostgreSQL gave it.
    #[test]
    fn column_not_null_names_with_a_number() {
        let (c1, c2) = (
            format!("{}_1", "c".repeat(60)),
            format!("{}_2", "c".repeat(60)),
        );
        let mut repo = base_table();
        repo["columns"] = serde_json::json!([
            {"name": c1, "data_type": "text", "nullable": false},
            {"name": c2, "data_type": "text", "nullable": false},
        ]);
        let mut db = base_table();
        db["columns"] = serde_json::json!([
            {"name": c1, "data_type": "text", "nullable": false},
            {"name": c2, "data_type": "text", "nullable": false,
             "not_null_constraint": {
                 "name": format!("users_{}_not_null1", "c".repeat(47))}},
        ]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(sql(&alters), Vec::<String>::new());
    }

    /// In a LATIN1 database, PostgreSQL does not cut the primary key
    /// name of a table of 31 `é` (36 bytes there, 67 in UTF-8). The
    /// database side goes through the statements that pg_dump writes,
    /// as in deploy, and compares equal to the unnamed primary key.
    #[test]
    fn latin1_primary_key_name_is_no_change() {
        let e31 = "\u{e9}".repeat(31);
        let mut parser = crate::ddl::Parser::new().unwrap();
        let mut parsed = parser
            .parse(&format!(
                "CREATE TABLE test.\"{e31}\" (\n    \
                 id integer NOT NULL\n);\n\
                 ALTER TABLE ONLY test.\"{e31}\"\n    \
                 ADD CONSTRAINT \"{e31}_pkey\" PRIMARY KEY (id);"
            ))
            .unwrap()
            .into_iter();
        let Some(crate::ddl::Statement::CreateTable(mut db)) = parsed.next()
        else {
            panic!("expected CreateTable")
        };
        let Some(crate::ddl::Statement::AddConstraint {
            name,
            constraint,
            ..
        }) = parsed.next()
        else {
            panic!("expected AddConstraint")
        };
        crate::ddl::apply_constraint(&mut db, name, constraint);
        db.owner = "postgres".into();
        let repo = parse_table(serde_json::json!({
            "name": e31,
            "schema": "test",
            "owner": "postgres",
            "columns": [
                {"name": "id", "data_type": "integer", "nullable": false},
            ],
            "primary_key": ["id"],
        }));
        assert_eq!(sql(&statements(table(&repo, &db))), Vec::<&str>::new());
    }

    /// A NO INHERIT change alone reconciles through ALTER CONSTRAINT,
    /// under the name the repository records
    #[test]
    fn column_not_null_no_inherit_reconciles() {
        let mut repo = base_table();
        repo["columns"] = serde_json::json!([
            {"name": "email", "data_type": "text", "nullable": false,
             "not_null_constraint": {"name": "email_nn",
                                     "no_inherit": true}},
        ]);
        let mut db = base_table();
        db["columns"] = serde_json::json!([
            {"name": "email", "data_type": "text", "nullable": false,
             "not_null_constraint": {"name": "email_nn"}},
        ]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users ALTER CONSTRAINT email_nn NO \
                 INHERIT;\n",
            ]
        );
    }

    /// A NOT NULL that changes to NO INHERIT stays on each child as a
    /// NOT NULL of its own. A child drops it when it has no NOT NULL of
    /// its own in the project and in the database, and when no other
    /// parent still gives it
    #[test]
    fn no_inherit_drops_the_not_null_of_the_children() {
        let parent = |name: &str, not_null: Option<bool>| {
            let mut table = base_table();
            table["name"] = serde_json::json!(name);
            table["columns"] = match not_null {
                Some(no_inherit) => serde_json::json!([
                    {"name": "email", "data_type": "text",
                     "nullable": false,
                     "not_null_constraint": {"no_inherit": no_inherit}},
                ]),
                None => serde_json::json!([
                    {"name": "email", "data_type": "text"},
                ]),
            };
            parse_table(table)
        };
        let child = |name: &str, not_null: bool| {
            let columns = if not_null {
                serde_json::json!([
                    {"name": "email", "data_type": "text",
                     "nullable": false},
                ])
            } else {
                serde_json::json!([{"name": "x", "data_type": "text"}])
            };
            parse_table(serde_json::json!({
                "name": name, "schema": "test", "owner": "postgres",
                "parents": ["test.users"], "columns": columns,
            }))
        };
        let (changed, inherit) =
            (parent("users", Some(true)), parent("users", Some(false)));
        let drops =
            |repo: &Table, db: &Table, parents: &[(&Table, &Table)]| {
                no_inherit_children(repo, db, parents)
                    .into_iter()
                    .map(|alter| alter.sql)
                    .collect::<Vec<_>>()
            };
        let (plain, own) = (child("plain", false), child("own", true));
        assert_eq!(
            drops(&plain, &plain, &[(&changed, &inherit)]),
            vec!["ALTER TABLE test.plain ALTER COLUMN email DROP NOT NULL;\n"]
        );
        // a NOT NULL of its own in the project or in the database
        assert!(drops(&own, &own, &[(&changed, &inherit)]).is_empty());
        assert!(drops(&plain, &own, &[(&changed, &inherit)]).is_empty());
        assert!(drops(&own, &plain, &[(&changed, &inherit)]).is_empty());
        // no change, or a change to INHERIT
        for (repo, db) in [(&changed, &changed), (&inherit, &changed)] {
            assert!(drops(&plain, &plain, &[(repo, db)]).is_empty());
        }
        assert!(drops(&plain, &plain, &[(&inherit, &inherit)]).is_empty());
        // another parent still gives the NOT NULL
        let other = parent("other", Some(false));
        assert!(
            drops(&plain, &plain, &[(&changed, &inherit), (&other, &other)])
                .is_empty()
        );
        // both parents change it, or the other one does not give it:
        // one drop
        let other_changed = parent("other", Some(true));
        let no_not_null = parent("other", None);
        for other in [(&other_changed, &other), (&no_not_null, &no_not_null)] {
            assert_eq!(
                drops(&plain, &plain, &[(&changed, &inherit), other]),
                vec![
                    "ALTER TABLE test.plain ALTER COLUMN email DROP NOT \
                     NULL;\n"
                ]
            );
        }
        assert!(
            no_inherit_children(&plain, &plain, &[(&changed, &inherit)])
                .iter()
                .all(|alter| alter.deferred)
        );
    }

    /// Adding NOT NULL where the database has none still goes through
    /// ADD ... NOT NULL, carrying the name and NO INHERIT
    #[test]
    fn column_not_null_added_with_name() {
        let mut repo = base_table();
        repo["columns"] = serde_json::json!([
            {"name": "email", "data_type": "text", "nullable": false,
             "not_null_constraint": {"name": "email_nn",
                                     "no_inherit": true}},
        ]);
        let mut db = base_table();
        db["columns"] = serde_json::json!([
            {"name": "email", "data_type": "text"},
        ]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users ADD CONSTRAINT email_nn NOT NULL \
                 email NO INHERIT;\n",
            ]
        );
    }

    /// A default on an inherited column reconciles through
    /// `ALTER TABLE ONLY`, keyed on the column: changed defaults
    /// re-SET, and one the repo dropped is DROPped
    #[test]
    fn column_defaults_reconcile_by_column() {
        let mut repo = base_table();
        repo["column_defaults"] = serde_json::json!([
            {"column": "recorded_at", "default": "CURRENT_TIMESTAMP"},
        ]);
        let mut db = base_table();
        db["column_defaults"] = serde_json::json!([
            {"column": "recorded_at", "default": "now()"},
            {"column": "detail", "default": "'none'::text"},
        ]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE ONLY test.users ALTER COLUMN recorded_at \
                 DROP DEFAULT;\n",
                "ALTER TABLE ONLY test.users ALTER COLUMN detail \
                 DROP DEFAULT;\n",
                "ALTER TABLE ONLY test.users ALTER COLUMN recorded_at \
                 SET DEFAULT CURRENT_TIMESTAMP;\n",
            ]
        );
    }

    /// Table-level NOT NULL keys on the column rather than the
    /// constraint name, so an unnamed one still reconciles; DROP needs
    /// no name, and ADD carries one only when the model holds it
    #[test]
    fn not_null_constraints_reconcile_by_column() {
        let mut repo = base_table();
        repo["not_null_constraints"] = serde_json::json!([
            {"name": "sku_nn", "column": "sku", "no_inherit": true},
            {"column": "qty"},
        ]);
        let mut db = base_table();
        db["not_null_constraints"] = serde_json::json!([
            {"column": "sku"},
        ]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users ALTER COLUMN sku DROP NOT NULL;\n",
                "ALTER TABLE test.users ADD CONSTRAINT sku_nn NOT NULL sku \
                 NO INHERIT;\n",
                "ALTER TABLE test.users ADD NOT NULL qty;\n",
            ]
        );
    }

    #[test]
    fn foreign_keys_reconcile_as_pairs() {
        let mut repo = base_table();
        repo["foreign_keys"] = serde_json::json!([{
            "name": "users_org_fk",
            "columns": ["org_id"],
            "references": {"name": "test.orgs", "columns": ["id"]},
            "on_delete": "CASCADE",
        }]);
        let alters =
            statements(table(&parse_table(repo), &parse_table(base_table())));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users ADD CONSTRAINT users_org_fk FOREIGN \
                 KEY (org_id) REFERENCES test.orgs (id) ON DELETE CASCADE;\n"
            ]
        );
    }

    #[test]
    fn a_removed_index_is_gated_by_allow_drop_indexes() {
        let mut repo = base_table();
        repo["indexes"] = serde_json::json!([{
            "name": "users_email_idx",
            "unique": true,
            "columns": [{"name": "email"}],
        }]);
        let mut db = base_table();
        db["indexes"] = serde_json::json!([{
            "name": "users_legacy_idx",
            "columns": [{"name": "id"}],
        }]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "DROP INDEX IF EXISTS test.users_legacy_idx;\n",
                "CREATE UNIQUE INDEX users_email_idx ON test.users USING \
                 btree ( email );\n",
            ]
        );
        assert!(alters.iter().all(|a| !a.destructive));
        // only the drop of the index that the project does not have
        assert_eq!(
            alters.iter().map(|a| a.index_removal).collect::<Vec<_>>(),
            vec![true, false]
        );
    }

    #[test]
    fn a_changed_generated_expression_is_set_in_place() {
        let generated = |expression: &str, kind: Option<&str>| {
            let mut column = serde_json::json!({
                "name": "revoked",
                "data_type": "boolean",
                "generated": {"expression": expression},
            });
            if let Some(kind) = kind {
                column["generated"]["kind"] = kind.into();
            }
            column
        };
        let with = |column| {
            let mut table = base_table();
            table["columns"] = serde_json::json!([column]);
            parse_table(table)
        };
        // no enclosing parentheses and no kind: the same column
        let alters = statements(table(
            &with(generated("revoked_at IS NOT NULL", None)),
            &with(generated("(revoked_at IS NOT NULL)", Some("stored"))),
        ));
        assert!(sql(&alters).is_empty(), "{:?}", sql(&alters));
        // another expression: SET EXPRESSION, not a rebuild
        let alters = statements(table(
            &with(generated("(revoked_at IS NULL)", Some("stored"))),
            &with(generated("(revoked_at IS NOT NULL)", Some("stored"))),
        ));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users ALTER COLUMN revoked SET EXPRESSION \
                 AS (revoked_at IS NULL);\n"
            ]
        );
        assert!(alters.iter().all(|a| !a.destructive));
    }

    #[test]
    fn recreated_index_emits_its_comment() {
        let mut repo = base_table();
        repo["indexes"] = serde_json::json!([{
            "name": "users_email_idx",
            "columns": [{"name": "email"}],
            "comment": "lookup by email",
        }]);
        let mut db = base_table();
        db["indexes"] = serde_json::json!([{
            "name": "users_email_idx",
            "columns": [{"name": "id"}],
        }]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "DROP INDEX IF EXISTS test.users_email_idx;\n",
                "CREATE INDEX users_email_idx ON test.users USING btree ( \
                 email );\nCOMMENT ON INDEX test.users_email_idx IS \
                 $$lookup by email$$;\n",
            ]
        );
        // a changed index is made again without a gate
        assert!(alters.iter().all(|a| !a.index_removal));
    }

    #[test]
    fn triggers_reconcile_by_name() {
        let mut repo = base_table();
        repo["triggers"] = serde_json::json!([{
            "name": "set_last_modified",
            "when": "BEFORE",
            "events": ["UPDATE"],
            "for_each": "ROW",
            "function": "test.set_last_modified()",
        }]);
        let alters =
            statements(table(&parse_table(repo), &parse_table(base_table())));
        assert_eq!(
            sql(&alters),
            vec![
                "CREATE TRIGGER set_last_modified BEFORE UPDATE ON \
                 test.users FOR EACH ROW EXECUTE FUNCTION \
                 test.set_last_modified();\n"
            ]
        );
    }

    #[test]
    fn recreated_trigger_emits_its_comment() {
        let mut repo = base_table();
        repo["triggers"] = serde_json::json!([{
            "name": "set_last_modified",
            "when": "BEFORE",
            "events": ["UPDATE"],
            "for_each": "ROW",
            "function": "test.set_last_modified()",
            "comment": "stamp updates",
        }]);
        let mut db = base_table();
        db["triggers"] = serde_json::json!([{
            "name": "set_last_modified",
            "when": "BEFORE",
            "events": ["INSERT"],
            "for_each": "ROW",
            "function": "test.set_last_modified()",
        }]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "DROP TRIGGER IF EXISTS set_last_modified ON test.users;\n",
                "CREATE TRIGGER set_last_modified BEFORE UPDATE ON \
                 test.users FOR EACH ROW EXECUTE FUNCTION \
                 test.set_last_modified();\n\
                 COMMENT ON TRIGGER set_last_modified ON test.users IS \
                 $$stamp updates$$;\n",
            ]
        );
    }

    #[test]
    fn comment_changes_render_comment_on() {
        let mut repo = base_table();
        repo["comment"] = "User records".into();
        repo["columns"][1]["comment"] = "Email address".into();
        let alters = statements(table(
            &parse_table(repo.clone()),
            &parse_table(base_table()),
        ));
        assert_eq!(
            sql(&alters),
            vec![
                "COMMENT ON COLUMN test.users.email IS $$Email address$$;\n",
                "COMMENT ON TABLE test.users IS $$User records$$;\n",
            ]
        );
        let alters =
            statements(table(&parse_table(base_table()), &parse_table(repo)));
        assert_eq!(
            sql(&alters),
            vec![
                "COMMENT ON COLUMN test.users.email IS NULL;\n",
                "COMMENT ON TABLE test.users IS NULL;\n",
            ]
        );
    }

    #[test]
    fn storage_parameter_changes_require_replace() {
        let mut repo = base_table();
        repo["storage_parameters"] = serde_json::json!({"fillfactor": 70});
        assert!(matches!(
            table(&parse_table(repo), &parse_table(base_table())),
            Resolution::Replace
        ));
    }

    #[test]
    fn unsupported_definitions_replace() {
        // a materialized view has no in-place form, except for its
        // comments
        let mview = |query: &str| -> models::MaterializedView {
            serde_json::from_value(serde_json::json!({
                "name": "m", "schema": "test", "owner": "postgres",
                "query": query,
            }))
            .unwrap()
        };
        assert!(matches!(
            resolve(
                &Definition::MaterializedView(mview("SELECT 2")),
                &Definition::MaterializedView(mview("SELECT 1"))
            ),
            Resolution::Replace
        ));
    }

    #[test]
    fn function_body_change_uses_or_replace() {
        let f = |body: &str| -> Definition {
            Definition::Function(
                serde_json::from_value(serde_json::json!({
                    "name": "f", "schema": "test", "owner": "postgres",
                    "returns": "integer", "language": "sql",
                    "definition": body,
                }))
                .unwrap(),
            )
        };
        assert!(matches!(
            resolve(&f("SELECT 2"), &f("SELECT 1")),
            Resolution::OrReplace { .. }
        ));
    }

    #[test]
    fn function_return_type_change_replaces() {
        let f = |returns: &str| -> Definition {
            Definition::Function(
                serde_json::from_value(serde_json::json!({
                    "name": "f", "schema": "test", "owner": "postgres",
                    "returns": returns, "language": "sql",
                    "definition": "SELECT 1",
                }))
                .unwrap(),
            )
        };
        assert!(matches!(
            resolve(&f("bigint"), &f("integer")),
            Resolution::Replace
        ));
    }

    #[test]
    fn function_with_an_argument_list_name_uses_or_replace() {
        // `f(int4, varchar)` with no parameters is the function that
        // pull writes as `f` with two parameters
        let f = |name: &str, parameters: bool, body: &str| -> Definition {
            let mut value = serde_json::json!({
                "name": name, "schema": "test", "owner": "postgres",
                "returns": "integer", "language": "sql",
                "definition": body,
            });
            if parameters {
                value["parameters"] = serde_json::json!([
                    {"mode": "IN", "data_type": "integer"},
                    {"mode": "IN", "data_type": "character varying"},
                ]);
            }
            Definition::Function(serde_json::from_value(value).unwrap())
        };
        assert!(matches!(
            resolve(
                &f("f(int4, varchar)", false, "SELECT 2"),
                &f("f", true, "SELECT 1")
            ),
            Resolution::OrReplace { .. }
        ));
    }

    #[test]
    fn function_returns_alias_uses_or_replace() {
        let f = |returns: &str| -> Definition {
            Definition::Function(
                serde_json::from_value(serde_json::json!({
                    "name": "f", "schema": "test", "owner": "postgres",
                    "returns": returns, "language": "sql",
                    "definition": "SELECT 1",
                }))
                .unwrap(),
            )
        };
        // a repo `returns: int4` against the server's `integer` must
        // not force a drop+recreate
        assert!(matches!(
            resolve(&f("int4"), &f("integer")),
            Resolution::OrReplace { .. }
        ));
    }

    #[test]
    fn function_out_parameter_change_replaces() {
        let f = |data_type: &str| -> Definition {
            Definition::Function(
                serde_json::from_value(serde_json::json!({
                    "name": "f", "schema": "test", "owner": "postgres",
                    "returns": "record", "language": "sql",
                    "definition": "SELECT 1",
                    "parameters": [
                        {"mode": "OUT", "name": "x", "data_type": data_type},
                    ],
                }))
                .unwrap(),
            )
        };
        // CREATE OR REPLACE FUNCTION cannot change the output
        // signature, so a changed OUT parameter must fall back to a
        // gated drop+recreate rather than OrReplace
        assert!(matches!(
            resolve(&f("bigint"), &f("integer")),
            Resolution::Replace
        ));
    }

    /// A `TABLE(...)` return type with one column is `SETOF` the type
    /// of that column in PostgreSQL, and OR REPLACE can rename that
    /// column. It cannot rename a column when there are more.
    #[test]
    fn function_table_column_rename_replaces_only_for_a_row() {
        let f = |returns: &str| -> Definition {
            Definition::Function(
                serde_json::from_value(serde_json::json!({
                    "name": "f", "schema": "test", "owner": "postgres",
                    "returns": returns, "language": "sql",
                    "definition": "SELECT 1",
                }))
                .unwrap(),
            )
        };
        let replaces = |repo: &str, db: &str| {
            matches!(resolve(&f(repo), &f(db)), Resolution::Replace)
        };
        assert!(!replaces("TABLE(b integer)", "TABLE(a integer)"));
        assert!(!replaces("SETOF integer", "TABLE(a int4)"));
        assert!(replaces("TABLE(a bigint)", "TABLE(a integer)"));
        assert!(replaces(
            "TABLE(a integer, c text)",
            "TABLE(a integer, b text)"
        ));
    }

    #[test]
    fn function_out_parameter_alias_uses_or_replace() {
        let f = |data_type: &str| -> Definition {
            Definition::Function(
                serde_json::from_value(serde_json::json!({
                    "name": "f", "schema": "test", "owner": "postgres",
                    "returns": "record", "language": "sql",
                    "definition": "SELECT 1",
                    "parameters": [
                        {"mode": "OUT", "name": "x", "data_type": data_type},
                    ],
                }))
                .unwrap(),
            )
        };
        // an aliased OUT parameter type must not force a rebuild
        assert!(matches!(
            resolve(&f("int4"), &f("integer")),
            Resolution::OrReplace { .. }
        ));
    }

    /// The changes that PostgreSQL 18 refuses in CREATE OR REPLACE
    /// FUNCTION (`ProcedureCreate` in src/backend/catalog/pg_proc.c)
    /// drop the function and make it again. The changes that it does
    /// use OR REPLACE.
    #[test]
    fn function_changes_that_or_replace_refuses_replace() {
        let f = |parameters: serde_json::Value, extra: serde_json::Value| {
            let mut value = serde_json::json!({
                "name": "f", "schema": "test", "owner": "postgres",
                "returns": "integer", "language": "sql",
                "definition": "SELECT 1", "parameters": parameters,
            });
            value
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            Definition::Function(serde_json::from_value(value).unwrap())
        };
        let plain = |parameters| f(parameters, serde_json::json!({}));
        let param = |mode: &str, name: Option<&str>, default: Option<&str>| {
            let mut p = serde_json::json!({
                "mode": mode, "data_type": "integer",
            });
            if let Some(name) = name {
                p["name"] = name.into();
            }
            if let Some(default) = default {
                p["default"] = default.into();
            }
            p
        };
        let replaces = |repo: &Definition, db: &Definition| {
            matches!(resolve(repo, db), Resolution::Replace)
        };
        let ab = |b_default| {
            plain(serde_json::json!([
                param("IN", Some("a"), None),
                param("IN", Some("b"), b_default),
            ]))
        };
        // a removed default
        assert!(replaces(&ab(None), &ab(Some("0"))));
        // an added or changed default
        assert!(!replaces(&ab(Some("0")), &ab(None)));
        assert!(!replaces(&ab(Some("1")), &ab(Some("0"))));
        // a renamed input parameter, and a name removed
        let named =
            |a: Option<&str>| plain(serde_json::json!([param("IN", a, None)]));
        assert!(replaces(&named(Some("x")), &named(Some("a"))));
        assert!(replaces(&named(None), &named(Some("a"))));
        // a name for a parameter that had none
        assert!(!replaces(&named(Some("a")), &named(None)));
        // an INOUT parameter is in the output row
        let row = |mode: &str| {
            f(
                serde_json::json!([
                    param(mode, Some("a"), None),
                    param("OUT", Some("b"), None),
                    param("OUT", Some("c"), None),
                ]),
                serde_json::json!({"returns": "record"}),
            )
        };
        assert!(replaces(&row("IN"), &row("INOUT")));
        // PostgreSQL compares the output row only for a function that
        // returns record, so an INOUT parameter that becomes IN, or a
        // renamed OUT parameter, in a function that returns integer
        // uses OR REPLACE
        let single = |mode: &str| {
            plain(serde_json::json!([param(mode, Some("a"), None)]))
        };
        assert!(!replaces(&single("IN"), &single("INOUT")));
        let out = |name: &str| {
            plain(serde_json::json!([
                param("IN", Some("a"), None),
                param("OUT", Some(name), None),
            ]))
        };
        assert!(!replaces(&out("c"), &out("b")));
        // a function that becomes a window function, or a set
        let window =
            f(serde_json::json!([]), serde_json::json!({"window": true}));
        assert!(replaces(&window, &plain(serde_json::json!([]))));
        let set = f(
            serde_json::json!([]),
            serde_json::json!({"returns": "SETOF integer"}),
        );
        assert!(replaces(&set, &plain(serde_json::json!([]))));
    }

    #[test]
    fn view_change_uses_or_replace() {
        let v = |query: &str| -> Definition {
            Definition::View(
                serde_json::from_value(serde_json::json!({
                    "name": "v", "schema": "test", "owner": "postgres",
                    "query": query,
                }))
                .unwrap(),
            )
        };
        assert!(matches!(
            resolve(&v("SELECT 2"), &v("SELECT 1")),
            Resolution::OrReplace { .. }
        ));
    }

    fn or_replace_comment(resolution: Resolution) -> Option<String> {
        match resolution {
            Resolution::OrReplace { comment, .. } => comment,
            _ => panic!("expected OR REPLACE"),
        }
    }

    #[test]
    fn function_comment_removal_clears_it() {
        let f = |comment: Option<&str>| -> Definition {
            let mut value = serde_json::json!({
                "name": "f(integer)", "schema": "test", "owner": "postgres",
                "returns": "integer", "language": "sql",
                "definition": "SELECT 1",
            });
            if let Some(comment) = comment {
                value["comment"] = comment.into();
            }
            Definition::Function(serde_json::from_value(value).unwrap())
        };
        // removal emits IS NULL so a re-deploy converges
        assert_eq!(
            or_replace_comment(resolve(&f(None), &f(Some("old")))),
            Some("COMMENT ON FUNCTION test.f(integer) IS NULL;\n".into())
        );
        // a set comment is re-stated, an unchanged one is left alone
        assert_eq!(
            or_replace_comment(resolve(&f(Some("new")), &f(Some("old")))),
            Some("COMMENT ON FUNCTION test.f(integer) IS $$new$$;\n".into())
        );
        assert_eq!(
            or_replace_comment(resolve(&f(Some("same")), &f(Some("same")))),
            None
        );
    }

    /// A "(" in the name of a function with parameters is part of the
    /// name, which is one identifier
    #[test]
    fn function_comment_names_a_name_with_parentheses() {
        let f = |name: &str, comment: &str| -> Definition {
            Definition::Function(
                serde_json::from_value(serde_json::json!({
                    "name": name, "schema": "test", "owner": "postgres",
                    "parameters": [{"mode": "IN", "data_type": "integer"}],
                    "returns": "integer", "language": "sql",
                    "definition": "SELECT 1", "comment": comment,
                }))
                .unwrap(),
            )
        };
        assert_eq!(
            or_replace_comment(resolve(&f("f(x)", "new"), &f("f(x)", "old"))),
            Some("COMMENT ON FUNCTION test.\"f(x)\" IS $$new$$;\n".into())
        );
        assert_eq!(
            or_replace_comment(resolve(
                &f("g\"(y", "new"),
                &f("g\"(y", "old")
            )),
            Some("COMMENT ON FUNCTION test.\"g\"\"(y\" IS $$new$$;\n".into())
        );
    }

    #[test]
    fn view_comment_removal_clears_it() {
        let v = |comment: Option<&str>| -> Definition {
            let mut value = serde_json::json!({
                "name": "v", "schema": "test", "owner": "postgres",
                "query": "SELECT 1",
            });
            if let Some(comment) = comment {
                value["comment"] = comment.into();
            }
            Definition::View(serde_json::from_value(value).unwrap())
        };
        assert_eq!(
            or_replace_comment(resolve(&v(None), &v(Some("old")))),
            Some("COMMENT ON VIEW test.v IS NULL;\n".into())
        );
    }

    /// The triggers of a view reconcile by name, as a table's do
    #[test]
    fn view_triggers_reconcile_by_name() {
        let v = |events: serde_json::Value| -> Definition {
            Definition::View(
                serde_json::from_value(serde_json::json!({
                    "name": "v", "schema": "test", "owner": "postgres",
                    "query": "SELECT 1",
                    "triggers": [{
                        "name": "v_ins", "when": "INSTEAD OF",
                        "events": events, "for_each": "ROW",
                        "function": "test.v_ins",
                    }],
                }))
                .unwrap(),
            )
        };
        let Resolution::OrReplace { then, .. } = resolve(
            &v(serde_json::json!(["INSERT"])),
            &v(serde_json::json!(["UPDATE"])),
        ) else {
            panic!("expected OR REPLACE");
        };
        assert_eq!(
            sql(&then),
            vec![
                "DROP TRIGGER IF EXISTS v_ins ON test.v;\n",
                "CREATE TRIGGER v_ins INSTEAD OF INSERT ON test.v FOR EACH \
                 ROW EXECUTE FUNCTION test.v_ins();\n",
            ]
        );
    }

    #[test]
    fn view_column_comments_follow_the_project() {
        let v = |columns: serde_json::Value| -> Definition {
            Definition::View(
                serde_json::from_value(serde_json::json!({
                    "name": "v", "schema": "test", "owner": "postgres",
                    "query": "SELECT 1 AS a, 2 AS b, 3 AS c",
                    "columns": columns,
                }))
                .unwrap(),
            )
        };
        let Resolution::OrReplace { then, .. } = resolve(
            &v(serde_json::json!([
                {"name": "a", "comment": "new"},
                {"name": "b", "comment": "kept"},
                "c",
            ])),
            &v(serde_json::json!([
                {"name": "a", "comment": "old"},
                {"name": "b", "comment": "kept"},
                {"name": "c", "comment": "gone"},
            ])),
        ) else {
            panic!("expected OrReplace");
        };
        let sql: Vec<_> = then.iter().map(|a| a.sql.as_str()).collect();
        assert_eq!(
            sql,
            [
                "COMMENT ON COLUMN test.v.a IS $$new$$;\n",
                "COMMENT ON COLUMN test.v.c IS NULL;\n",
            ]
        );
        assert!(then.iter().all(|a| !a.destructive));
    }

    #[test]
    fn materialized_view_comments_change_in_place() {
        let m = |comment: &str, column: &str| -> Definition {
            Definition::MaterializedView(
                serde_json::from_value(serde_json::json!({
                    "name": "m", "schema": "test", "owner": "postgres",
                    "query": "SELECT 1 AS a",
                    "comment": comment,
                    "columns": [{"name": "a", "comment": column}],
                }))
                .unwrap(),
            )
        };
        let Resolution::Statements(alters) =
            resolve(&m("new", "new a"), &m("old", "old a"))
        else {
            panic!("expected Statements");
        };
        let sql: Vec<_> = alters.iter().map(|a| a.sql.as_str()).collect();
        assert_eq!(
            sql,
            [
                "COMMENT ON COLUMN test.m.a IS $$new a$$;\n",
                "COMMENT ON MATERIALIZED VIEW test.m IS $$new$$;\n",
            ]
        );
    }

    /// A `columns` list that gives only the names that the query gives
    /// is the same as no list; a list that renames a column is not
    #[test]
    fn view_columns_that_repeat_the_query_are_no_change() {
        let v = |columns: serde_json::Value| -> Definition {
            Definition::View(
                serde_json::from_value(serde_json::json!({
                    "name": "v", "schema": "test", "owner": "postgres",
                    "query": "SELECT t.a, (t.a + 1) AS \"?column?\" FROM t",
                    "columns": columns,
                }))
                .unwrap(),
            )
        };
        let same = super::super::diff::same;
        let none = serde_json::Value::Null;
        assert!(same(
            &v(serde_json::json!(["a", {"name": "?column?"}])),
            &v(none.clone())
        ));
        assert!(same(&v(serde_json::json!(["a"])), &v(none.clone())));
        assert!(!same(&v(serde_json::json!(["a", "b"])), &v(none.clone())));
        assert!(!same(
            &v(serde_json::json!([{"name": "a", "comment": "x"}])),
            &v(none)
        ));
    }

    /// A materialized view whose column comments change and whose list
    /// only repeats the query changes in place
    #[test]
    fn materialized_view_column_list_is_not_a_rebuild() {
        let m = |columns: serde_json::Value| -> Definition {
            Definition::MaterializedView(
                serde_json::from_value(serde_json::json!({
                    "name": "m", "schema": "test", "owner": "postgres",
                    "query": "SELECT t.a, t.b FROM t",
                    "columns": columns,
                }))
                .unwrap(),
            )
        };
        let Resolution::Statements(alters) = resolve(
            &m(serde_json::json!(["a", {"name": "b", "comment": "new"}])),
            &m(serde_json::Value::Null),
        ) else {
            panic!("expected Statements");
        };
        let sql: Vec<_> = alters.iter().map(|a| a.sql.as_str()).collect();
        assert_eq!(sql, ["COMMENT ON COLUMN test.m.b IS $$new$$;\n"]);
    }

    fn view_with_columns(columns: serde_json::Value) -> Definition {
        Definition::View(
            serde_json::from_value(serde_json::json!({
                "name": "v", "schema": "test", "owner": "postgres",
                "query": "SELECT 1", "columns": columns,
            }))
            .unwrap(),
        )
    }

    #[test]
    fn view_appended_column_uses_or_replace() {
        assert!(matches!(
            resolve(
                &view_with_columns(serde_json::json!(["a", "b"])),
                &view_with_columns(serde_json::json!(["a"])),
            ),
            Resolution::OrReplace { .. }
        ));
    }

    #[test]
    fn view_renamed_column_replaces() {
        assert!(matches!(
            resolve(
                &view_with_columns(serde_json::json!(["a", "c"])),
                &view_with_columns(serde_json::json!(["a", "b"])),
            ),
            Resolution::Replace
        ));
    }

    #[test]
    fn view_reordered_column_replaces() {
        assert!(matches!(
            resolve(
                &view_with_columns(serde_json::json!(["b", "a"])),
                &view_with_columns(serde_json::json!(["a", "b"])),
            ),
            Resolution::Replace
        ));
    }

    #[test]
    fn view_removed_column_replaces() {
        assert!(matches!(
            resolve(
                &view_with_columns(serde_json::json!(["a"])),
                &view_with_columns(serde_json::json!(["a", "b"])),
            ),
            Resolution::Replace
        ));
    }

    fn view_query(query: &str) -> Definition {
        Definition::View(
            serde_json::from_value(serde_json::json!({
                "name": "v", "schema": "test", "owner": "postgres",
                "query": query,
            }))
            .unwrap(),
        )
    }

    /// With no column list, the names come from the query, as
    /// pg_get_viewdef writes it: a renamed, removed or reordered column
    /// drops the view, a column added at the end does not
    #[test]
    fn view_query_column_names_resolve_the_change() {
        let replaces = |repo: &str, db: &str| {
            matches!(
                resolve(&view_query(repo), &view_query(db)),
                Resolution::Replace
            )
        };
        assert!(replaces(
            " SELECT 1 AS a,\n    2 AS b",
            " SELECT 1 AS x, 2 AS b"
        ));
        assert!(replaces(" SELECT n FROM t", " SELECT n, m FROM t"));
        assert!(replaces(" SELECT t.m, n FROM t", " SELECT n, m FROM t"));
        assert!(replaces(
            " SELECT 1 AS a UNION SELECT 2 AS b",
            " SELECT 1 AS b"
        ));
        assert!(replaces(" SELECT \"N\" FROM t", " SELECT n FROM t"));
        assert!(!replaces(
            " SELECT n, now() AS m FROM t",
            " SELECT t.n FROM t"
        ));
        assert!(!replaces(" SELECT N FROM t;", " SELECT n FROM t"));
        // PostgreSQL folds only the ASCII letters to lowercase
        assert!(!replaces(" SELECT 1 AS GRÖßE", " SELECT 1 AS \"grÖße\""));
        assert!(!replaces(
            " SELECT DISTINCT n x FROM t",
            " SELECT n AS x FROM t"
        ));
        // a name that is not known keeps CREATE OR REPLACE
        for unknown in [
            " SELECT * FROM t",
            " SELECT n + 1 FROM t",
            " SELECT a[1] FROM t",
            " (SELECT n FROM t)",
            " VALUES (1)",
            " SELECT (",
        ] {
            assert!(!replaces(unknown, " SELECT x FROM t"), "{unknown}");
            assert!(!replaces(" SELECT x FROM t", unknown), "{unknown}");
        }
    }

    fn parse_sequence(value: serde_json::Value) -> Sequence {
        serde_json::from_value(value).expect("sequence deserializes")
    }

    #[test]
    fn sequence_options_render_one_alter() {
        let base = serde_json::json!({
            "name": "s", "schema": "test", "owner": "postgres",
            "increment_by": 1, "cache": 1,
        });
        let mut repo = base.clone();
        repo["increment_by"] = 2.into();
        repo["max_value"] = 100.into();
        repo["cycle"] = true.into();
        let alters =
            statements(sequence(&parse_sequence(repo), &parse_sequence(base)));
        assert_eq!(
            sql(&alters),
            vec!["ALTER SEQUENCE test.s INCREMENT BY 2 MAXVALUE 100 CYCLE;\n"]
        );
        assert!(alters.iter().all(|a| !a.destructive));
    }

    /// A sequence with no type is a bigint sequence
    #[test]
    fn sequence_with_no_type_is_bigint() {
        let repo = serde_json::json!({
            "name": "s", "schema": "test", "owner": "postgres",
        });
        let mut db = repo.clone();
        db["data_type"] = "integer".into();
        let alters =
            statements(sequence(&parse_sequence(repo), &parse_sequence(db)));
        assert_eq!(sql(&alters), vec!["ALTER SEQUENCE test.s AS bigint;\n"]);
    }

    /// pg_dump writes no AS for a bigint sequence, so a project that
    /// writes `bigint`, or an alias of it, has the type of the database
    #[test]
    fn sequence_bigint_is_no_type() {
        let typed = |data_type: Option<&str>| {
            parse_sequence(serde_json::json!({
                "name": "s", "schema": "test", "owner": "postgres",
                "data_type": data_type,
            }))
        };
        for data_type in ["bigint", "BIGINT", "int8"] {
            for (repo, db) in
                [(Some(data_type), None), (None, Some(data_type))]
            {
                let alters = statements(sequence(&typed(repo), &typed(db)));
                assert!(
                    alters.is_empty(),
                    "{repo:?} {db:?}: {:?}",
                    sql(&alters)
                );
            }
        }
        let alters = statements(sequence(
            &typed(Some("int4")),
            &typed(Some("integer")),
        ));
        assert!(alters.is_empty(), "{:?}", sql(&alters));
    }

    /// A link to the same column with other quotes is no change: an
    /// unlink would detach the sequence from the owner change of its
    /// table
    #[test]
    fn sequence_link_with_other_quotes_is_no_change() {
        let linked = |owned_by: &str| {
            parse_sequence(serde_json::json!({
                "name": "s", "schema": "test", "owner": "postgres",
                "owned_by": owned_by,
            }))
        };
        let alters = statements(sequence(
            &linked("test.\"t\".id"),
            &linked("test.t.id"),
        ));
        assert!(alters.is_empty(), "{:?}", sql(&alters));
    }

    /// A sequence type that is narrower can make the sequence too
    /// small for its values or for its column: the change is
    /// destructive. A wider type is not.
    #[test]
    fn narrower_sequence_type_is_destructive() {
        let typed = |data_type: Option<&str>| {
            parse_sequence(serde_json::json!({
                "name": "s", "schema": "test", "owner": "postgres",
                "data_type": data_type, "increment_by": 1,
            }))
        };
        let changes = [
            (None, Some("integer"), true),
            (Some("integer"), Some("smallint"), true),
            (None, Some("smallint"), true),
            (Some("integer"), None, false),
            (Some("smallint"), Some("integer"), false),
        ];
        for (db, repo, destructive) in changes {
            let alters = statements(sequence(&typed(repo), &typed(db)));
            assert_eq!(alters.len(), 1, "{db:?} to {repo:?}");
            assert_eq!(
                alters[0].destructive, destructive,
                "{db:?} to {repo:?}"
            );
        }
        // the other options do not wait for --allow-drop
        let mut repo = typed(Some("integer"));
        repo.increment_by = Some(2);
        let alters = statements(sequence(&repo, &typed(None)));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER SEQUENCE test.s AS integer;\n",
                "ALTER SEQUENCE test.s INCREMENT BY 2;\n",
            ]
        );
        assert!(alters[0].destructive);
        assert!(!alters[1].destructive);
    }

    /// A type change resets a minimum or maximum that is a limit of the
    /// old type: the project minimum and maximum are set again, also
    /// when they are the same as the database ones
    #[test]
    fn sequence_type_change_sets_min_and_max_again() {
        let db = parse_sequence(serde_json::json!({
            "name": "s", "schema": "test", "owner": "postgres",
            "data_type": "smallint", "increment_by": 1,
            "min_value": -32768, "max_value": 32767,
        }));
        let mut repo = db.clone();
        repo.data_type = Some("integer".into());
        repo.max_value = None;
        let alters = statements(sequence(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER SEQUENCE test.s AS integer MINVALUE -32768 \
                 NO MAXVALUE;\n"
            ]
        );
    }

    #[test]
    fn enum_append_adds_values() {
        let db: Type = serde_json::from_value(serde_json::json!({
            "name": "state", "schema": "test", "owner": "postgres",
            "type": "enum", "enum": ["a", "b"],
        }))
        .unwrap();
        let mut repo = db.clone();
        repo.enum_values = Some(vec!["a".into(), "b".into(), "c".into()]);
        let alters = statements(enum_type(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec!["ALTER TYPE test.state ADD VALUE 'c';\n"]
        );
    }

    #[test]
    fn enum_append_escapes_single_quotes() {
        let db: Type = serde_json::from_value(serde_json::json!({
            "name": "state", "schema": "test", "owner": "postgres",
            "type": "enum", "enum": ["a"],
        }))
        .unwrap();
        let mut repo = db.clone();
        repo.enum_values = Some(vec!["a".into(), "can't".into()]);
        let alters = statements(enum_type(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec!["ALTER TYPE test.state ADD VALUE 'can''t';\n"]
        );
    }

    #[test]
    fn enum_reorder_replaces() {
        let db: Type = serde_json::from_value(serde_json::json!({
            "name": "state", "schema": "test", "owner": "postgres",
            "type": "enum", "enum": ["a", "b"],
        }))
        .unwrap();
        let mut repo = db.clone();
        repo.enum_values = Some(vec!["b".into(), "a".into()]);
        assert!(matches!(enum_type(&repo, &db), Resolution::Replace));
    }

    #[test]
    fn composite_attribute_comments_change_in_place() {
        let db: Type = serde_json::from_value(serde_json::json!({
            "name": "pair", "schema": "test", "owner": "postgres",
            "type": "composite", "columns": [
                {"name": "a", "data_type": "integer"},
                {"name": "b", "data_type": "text", "comment": "old"},
            ],
        }))
        .unwrap();
        let mut repo = db.clone();
        let columns = repo.columns.as_mut().unwrap();
        columns[0].comment = Some("first".into());
        columns[1].comment = None;
        let resolve_type = |repo: &Type, db: &Type| -> Resolution {
            resolve(
                &Definition::Type(repo.clone()),
                &Definition::Type(db.clone()),
            )
        };
        let alters = statements(resolve_type(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec![
                "COMMENT ON COLUMN test.pair.a IS $$first$$;\n",
                "COMMENT ON COLUMN test.pair.b IS NULL;\n",
            ]
        );
        assert!(alters.iter().all(|a| !a.destructive));
        // a change other than a comment still rebuilds the type
        repo.columns.as_mut().unwrap()[1].data_type = "varchar".into();
        assert!(matches!(resolve_type(&repo, &db), Resolution::Replace));
    }

    #[test]
    fn extension_version_change_updates() {
        let db: Extension = serde_json::from_value(serde_json::json!({
            "name": "citext", "version": "1.0",
        }))
        .unwrap();
        let mut repo = db.clone();
        repo.version = Some("1.6".into());
        let alters = statements(extension(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec!["ALTER EXTENSION citext UPDATE TO '1.6';\n"]
        );
    }

    #[test]
    fn domain_default_changes_in_place_base_type_replaces() {
        let db: Domain = serde_json::from_value(serde_json::json!({
            "name": "d", "schema": "test", "owner": "postgres",
            "data_type": "text",
        }))
        .unwrap();
        let mut repo = db.clone();
        repo.default = Some("'x'".into());
        let alters = statements(domain(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec!["ALTER DOMAIN test.d SET DEFAULT 'x';\n"]
        );
        let mut retyped = db.clone();
        retyped.data_type = Some("citext".into());
        assert!(matches!(domain(&retyped, &db), Resolution::Replace));
    }

    /// A check that only the project has is added in place, with the
    /// name that PostgreSQL gives it when it has no name; a changed or
    /// removed check rebuilds the domain
    #[test]
    fn domain_new_check_is_added_in_place() {
        let check = |name: Option<&str>, expression: &str| DomainConstraint {
            name: name.map(String::from),
            nullable: None,
            expression: Some(expression.to_string()),
            not_valid: None,
            comment: None,
        };
        let db: Domain = serde_json::from_value(serde_json::json!({
            "name": "d", "schema": "test", "owner": "postgres",
            "data_type": "integer",
            "check_constraints": [
                {"name": "d_a", "expression": "(VALUE > 0)"},
            ],
        }))
        .unwrap();
        let mut repo = db.clone();
        repo.check_constraints
            .as_mut()
            .unwrap()
            .push(check(Some("d_b"), "(VALUE < 9)"));
        assert_eq!(
            sql(&statements(domain(&repo, &db))),
            vec![
                "ALTER DOMAIN test.d ADD CONSTRAINT d_b CHECK ((VALUE < 9));\n"
            ]
        );
        let mut unnamed = db.clone();
        unnamed
            .check_constraints
            .as_mut()
            .unwrap()
            .push(check(None, "(VALUE < 9)"));
        assert_eq!(
            sql(&statements(domain(&unnamed, &db))),
            vec![
                "ALTER DOMAIN test.d ADD CONSTRAINT d_check CHECK ((VALUE < 9));\n"
            ]
        );
        let mut changed = db.clone();
        changed.check_constraints =
            Some(vec![check(Some("d_a"), "(VALUE > 1)")]);
        assert!(matches!(domain(&changed, &db), Resolution::Replace));
        assert!(matches!(domain(&db, &repo), Resolution::Replace));
    }

    /// A NOT VALID check that only the project has is added NOT VALID.
    /// A check that is NOT VALID in the database and valid in the
    /// project is validated in place. `not_valid: false` is the same as
    /// no `not_valid`
    #[test]
    fn domain_not_valid_checks() {
        let with = |constraints: serde_json::Value| -> Domain {
            serde_json::from_value(serde_json::json!({
                "name": "d", "schema": "test", "owner": "postgres",
                "data_type": "integer", "check_constraints": constraints,
            }))
            .unwrap()
        };
        let none = with(serde_json::json!([]));
        let not_valid = with(serde_json::json!([
            {"name": "d_a", "expression": "(VALUE > 0)", "not_valid": true},
        ]));
        let valid = with(serde_json::json!([
            {"name": "d_a", "expression": "(VALUE > 0)", "not_valid": false},
        ]));
        assert_eq!(
            sql(&statements(domain(&not_valid, &none))),
            vec![
                "ALTER DOMAIN test.d ADD CONSTRAINT d_a CHECK ((VALUE > 0)) \
                 NOT VALID;\n"
            ]
        );
        assert_eq!(
            sql(&statements(domain(&valid, &not_valid))),
            vec!["ALTER DOMAIN test.d VALIDATE CONSTRAINT d_a;\n"]
        );
        assert!(matches!(
            domain(&not_valid, &not_valid),
            Resolution::Statements(ref alters) if alters.is_empty()
        ));
        assert!(matches!(domain(&not_valid, &valid), Resolution::Replace));
    }

    /// A comment on a constraint of a domain changes in place, with no
    /// rebuild and no DROP or ADD of the constraint. A constraint with
    /// no name has the name that PostgreSQL makes for it. A renamed
    /// constraint keeps its comment, and an added one gets its comment
    #[test]
    fn domain_constraint_comments_change_in_place() {
        let with = |constraints: serde_json::Value| -> Domain {
            serde_json::from_value(serde_json::json!({
                "name": "d", "schema": "test", "owner": "postgres",
                "data_type": "integer", "check_constraints": constraints,
            }))
            .unwrap()
        };
        let db = with(serde_json::json!([
            {"nullable": false, "comment": "nn"},
            {"name": "a", "expression": "(VALUE > 0)", "comment": "old"},
            {"name": "b", "expression": "(VALUE < 9)", "comment": "gone"},
        ]));
        let repo = with(serde_json::json!([
            {"nullable": false, "comment": "nn"},
            {"name": "a", "expression": "(VALUE > 0)", "comment": "new"},
            {"name": "b", "expression": "(VALUE < 9)"},
            {"expression": "(VALUE <> 5)", "comment": "added"},
        ]));
        assert_eq!(
            sql(&statements(domain(&repo, &db))),
            vec![
                "ALTER DOMAIN test.d ADD CONSTRAINT d_check \
                 CHECK ((VALUE <> 5));\n",
                "COMMENT ON CONSTRAINT a ON DOMAIN test.d IS $$new$$;\n",
                "COMMENT ON CONSTRAINT d_check ON DOMAIN test.d \
                 IS $$added$$;\n",
                "COMMENT ON CONSTRAINT b ON DOMAIN test.d IS NULL;\n",
            ]
        );
        let not_null = with(serde_json::json!([
            {"nullable": false, "comment": "x"},
        ]));
        let renamed = with(serde_json::json!([
            {"name": "nn", "nullable": false, "comment": "x"},
        ]));
        assert_eq!(
            sql(&statements(domain(&renamed, &not_null))),
            vec!["ALTER DOMAIN test.d RENAME CONSTRAINT d_not_null TO nn;\n"]
        );
        assert_eq!(
            sql(&statements(domain(
                &with(serde_json::json!([
                    {"nullable": false},
                ])),
                &not_null
            ))),
            vec![
                "COMMENT ON CONSTRAINT d_not_null ON DOMAIN test.d IS NULL;\n"
            ]
        );
    }

    /// A CHECK with no name compares with the name that PostgreSQL
    /// gives it: `<domain>_check`, with a number when the name is in use,
    /// cut to 63 bytes. The checks compare in the order of their names,
    /// as pg_dump writes them
    #[test]
    fn domain_checks_compare_by_name() {
        let with = |name: &str, constraints: serde_json::Value| -> Domain {
            serde_json::from_value(serde_json::json!({
                "name": name, "schema": "test", "owner": "postgres",
                "data_type": "integer", "check_constraints": constraints,
            }))
            .unwrap()
        };
        // the names and the order that PostgreSQL 18 and pg_dump gave
        let long =
            "a_long_gate_domain_name_that_cuts_the_generated_check_name_xx";
        let repo = with(
            long,
            serde_json::json!([
                {"name": "zz", "expression": "VALUE < 1000"},
                {"expression": "VALUE > 0"},
                {"expression": "VALUE <> 5"},
            ]),
        );
        let db = with(
            long,
            serde_json::json!([
                {
                    "name": "a_long_gate_domain_name_that_cuts_the_generated_check_na_check1",
                    "expression": "(VALUE <> 5)",
                },
                {
                    "name": "a_long_gate_domain_name_that_cuts_the_generated_check_nam_check",
                    "expression": "(VALUE > 0)",
                },
                {"name": "zz", "expression": "(VALUE < 1000)"},
            ]),
        );
        assert!(matches!(
            domain(&repo, &db),
            Resolution::Statements(ref alters) if alters.is_empty()
        ));
        // a named check takes `d_check`, thus the check with no name
        // gets `d_check1`
        let repo = with(
            "d",
            serde_json::json!([
                {"expression": "VALUE > 0"},
                {"name": "d_check", "expression": "VALUE < 10"},
            ]),
        );
        let db = with(
            "d",
            serde_json::json!([
                {"name": "d_check", "expression": "(VALUE < 10)"},
                {"name": "d_check1", "expression": "(VALUE > 0)"},
            ]),
        );
        assert!(matches!(
            domain(&repo, &db),
            Resolution::Statements(ref alters) if alters.is_empty()
        ));
        // a changed check with no name is still a change
        let mut changed = repo.clone();
        changed.check_constraints.as_mut().unwrap()[0].expression =
            Some("VALUE > 1".into());
        assert!(matches!(domain(&changed, &db), Resolution::Replace));
    }

    /// A new CHECK with no name before the others moves their names.
    /// The checks that only have another name are renamed in place,
    /// from the last name to the first, then the new check is added.
    /// Two checks that change names with each other rebuild the domain
    #[test]
    fn domain_checks_with_new_names_are_renamed() {
        let with = |constraints: serde_json::Value| -> Domain {
            serde_json::from_value(serde_json::json!({
                "name": "d", "schema": "test", "owner": "postgres",
                "data_type": "integer", "check_constraints": constraints,
            }))
            .unwrap()
        };
        let db = with(serde_json::json!([
            {"name": "d_check", "expression": "(VALUE > 0)"},
            {"name": "d_check1", "expression": "(VALUE < 10)"},
        ]));
        let repo = with(serde_json::json!([
            {"expression": "VALUE <> 5"},
            {"expression": "VALUE > 0"},
            {"expression": "VALUE < 10"},
        ]));
        assert_eq!(
            sql(&statements(domain(&repo, &db))),
            vec![
                "ALTER DOMAIN test.d RENAME CONSTRAINT d_check1 TO d_check2;\n",
                "ALTER DOMAIN test.d RENAME CONSTRAINT d_check TO d_check1;\n",
                "ALTER DOMAIN test.d ADD CONSTRAINT d_check CHECK ((VALUE <> 5));\n",
            ]
        );
        let swapped = with(serde_json::json!([
            {"expression": "VALUE < 10"},
            {"expression": "VALUE > 0"},
        ]));
        assert!(matches!(domain(&swapped, &db), Resolution::Replace));
    }

    /// The type of a cast in a domain default or CHECK constraint
    /// compares in the form that PostgreSQL writes, so only a real
    /// change of the default is set, in place
    #[test]
    fn domain_cast_types_compare_in_standard_form() {
        let db: Domain = serde_json::from_value(serde_json::json!({
            "name": "d", "schema": "test", "owner": "postgres",
            "data_type": "integer", "default": "(1)::smallint",
            "check_constraints": [
                {"name": "d_check", "expression": "((VALUE)::bigint > 0)"},
            ],
        }))
        .unwrap();
        let mut repo = db.clone();
        repo.default = Some("(1)::INT2".into());
        repo.check_constraints.as_mut().unwrap()[0].expression =
            Some("((VALUE)::INT8 > 0)".into());
        assert!(matches!(
            domain(&repo, &db),
            Resolution::Statements(ref alters) if alters.is_empty()
        ));
        repo.default = Some("(2)::INT2".into());
        assert_eq!(
            sql(&statements(domain(&repo, &db))),
            vec!["ALTER DOMAIN test.d SET DEFAULT (2)::smallint;\n"]
        );
        repo.check_constraints.as_mut().unwrap()[0].expression =
            Some("((VALUE)::INT4 > 0)".into());
        assert!(matches!(domain(&repo, &db), Resolution::Replace));
    }

    #[test]
    fn domain_type_alias_is_not_replace() {
        let db: Domain = serde_json::from_value(serde_json::json!({
            "name": "d", "schema": "test", "owner": "postgres",
            "data_type": "integer",
        }))
        .unwrap();
        let mut repo = db.clone();
        repo.data_type = Some("int4".into());
        assert!(matches!(
            domain(&repo, &db),
            Resolution::Statements(ref alters) if alters.is_empty()
        ));
    }

    #[test]
    fn domain_collation_compares_as_postgresql_finds_it() {
        let db: Domain = serde_json::from_value(serde_json::json!({
            "name": "d", "schema": "test", "owner": "postgres",
            "data_type": "text", "collation": "pg_catalog.\"C\"",
        }))
        .unwrap();
        let mut repo = db.clone();
        repo.collation = Some("\"C\"".into());
        assert!(matches!(
            domain(&repo, &db),
            Resolution::Statements(ref alters) if alters.is_empty()
        ));
        repo.collation = Some("\"POSIX\"".into());
        assert!(matches!(domain(&repo, &db), Resolution::Replace));
    }

    /// A domain NOT NULL is added, renamed and removed in place. A NOT
    /// NULL with no name has the name that PostgreSQL makes, also when
    /// PostgreSQL cuts it
    #[test]
    fn domain_not_null_changes_in_place() {
        let with = |constraints: serde_json::Value| -> Domain {
            serde_json::from_value(serde_json::json!({
                "name": "d", "schema": "test", "owner": "postgres",
                "data_type": "integer", "check_constraints": constraints,
            }))
            .unwrap()
        };
        let check =
            serde_json::json!({"name": "c", "expression": "VALUE > 0"});
        let none = with(serde_json::json!([check]));
        let unnamed = with(serde_json::json!([check, {"nullable": false}]));
        let generated = with(
            serde_json::json!([{"name": "d_not_null", "nullable": false}]),
        );
        let named =
            with(serde_json::json!([{"name": "nn", "nullable": false}]));
        let cases = [
            (&unnamed, &none, "ALTER DOMAIN test.d SET NOT NULL;\n"),
            (
                &named,
                &generated,
                "ALTER DOMAIN test.d RENAME CONSTRAINT d_not_null TO nn;\n",
            ),
            (
                &generated,
                &named,
                "ALTER DOMAIN test.d RENAME CONSTRAINT nn TO d_not_null;\n",
            ),
            (&none, &unnamed, "ALTER DOMAIN test.d DROP NOT NULL;\n"),
        ];
        for (repo, db, expected) in cases {
            assert_eq!(sql(&statements(domain(repo, db))), vec![expected]);
        }
        let mut added = named.clone();
        added.name = "e".into();
        let mut base = added.clone();
        base.check_constraints = None;
        assert_eq!(
            sql(&statements(domain(&added, &base))),
            vec!["ALTER DOMAIN test.e ADD CONSTRAINT nn NOT NULL;\n"]
        );
        // the NOT NULL comes first, as pg_dump writes it
        let reordered = with(serde_json::json!([{"nullable": false}, check]));
        assert!(matches!(
            domain(&unnamed, &reordered),
            Resolution::Statements(ref alters) if alters.is_empty()
        ));
        // a new named check is added in place, next to the NOT NULL
        assert_eq!(
            sql(&statements(domain(&unnamed, &generated))),
            vec![
                "ALTER DOMAIN test.d ADD CONSTRAINT c CHECK ((VALUE > 0));\n"
            ]
        );
        // a changed check falls back
        let changed = with(serde_json::json!([
            {"name": "c", "expression": "VALUE > 1"}, {"nullable": false},
        ]));
        assert!(matches!(domain(&unnamed, &changed), Resolution::Replace));
        let long = "d".repeat(60);
        let mut cut = with(serde_json::json!([{
            "name": format!("{}_not_null", "d".repeat(54)),
            "nullable": false,
        }]));
        cut.name = long.clone();
        let mut repo = with(serde_json::json!([{"nullable": false}]));
        repo.name = long;
        assert!(matches!(
            domain(&repo, &cut),
            Resolution::Statements(ref alters) if alters.is_empty()
        ));
        // a CHECK has the name that PostgreSQL makes first, thus the NOT
        // NULL with no name has the next name, `d_not_null1`
        let taken = serde_json::json!({
            "name": "d_not_null", "expression": "VALUE > 0",
        });
        let unnamed = with(serde_json::json!([taken, {"nullable": false}]));
        let numbered = with(serde_json::json!([
            {"name": "d_not_null1", "nullable": false}, taken,
        ]));
        let named = with(serde_json::json!([
            {"name": "nn", "nullable": false}, taken,
        ]));
        assert!(matches!(
            domain(&unnamed, &numbered),
            Resolution::Statements(ref alters) if alters.is_empty()
        ));
        assert_eq!(
            sql(&statements(domain(&unnamed, &named))),
            vec!["ALTER DOMAIN test.d RENAME CONSTRAINT nn TO d_not_null1;\n"]
        );
    }

    /// A table in the forms that a person writes, with a changed
    /// comment: only the comment is set, and the table and its index
    /// are not made again
    #[test]
    fn written_forms_change_only_the_comment() {
        let mut db = base_table();
        db["storage_parameters"] = serde_json::json!(
            {"fillfactor": "90", "autovacuum_enabled": "false"}
        );
        db["columns"][1]["collation"] = "pg_catalog.\"C\"".into();
        db["indexes"] = serde_json::json!([{
            "name": "users_email",
            "columns": [
                {"expression": "(email)::character varying(20)"},
                {"name": "email", "collation": "\"POSIX\""},
            ],
            "storage_parameters": {"fillfactor": "80"},
        }]);
        let mut repo = db.clone();
        repo["storage_parameters"] =
            serde_json::json!({"fillfactor": 90, "autovacuum_enabled": false});
        repo["columns"][1]["collation"] = "\"C\"".into();
        repo["indexes"][0]["columns"][0]["expression"] =
            "(email)::varchar(20)".into();
        repo["indexes"][0]["columns"][1]["collation"] =
            "pg_catalog.\"POSIX\"".into();
        repo["indexes"][0]["storage_parameters"] =
            serde_json::json!({"fillfactor": 80});
        repo["comment"] = "Users".into();
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec!["COMMENT ON TABLE test.users IS $$Users$$;\n"]
        );
    }

    #[test]
    fn schema_comment_changes_in_place() {
        let db: Schema = serde_json::from_value(serde_json::json!({
            "name": "test", "owner": "postgres",
        }))
        .unwrap();
        let mut repo = db.clone();
        repo.comment = Some("App schema".into());
        let alters = statements(schema(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec!["COMMENT ON SCHEMA test IS $$App schema$$;\n"]
        );
    }

    fn parse_fdw(value: serde_json::Value) -> ForeignDataWrapper {
        serde_json::from_value(value).expect("fdw deserializes")
    }

    #[test]
    fn fdw_handler_options_and_comment_alter_in_place() {
        let db = parse_fdw(serde_json::json!({
            "name": "wh", "owner": "postgres",
            "options": {"debug": "false"},
        }));
        let mut repo = db.clone();
        repo.handler = Some("postgres_fdw_handler".into());
        repo.options = Some(
            serde_json::from_value(serde_json::json!({"debug": "true"}))
                .unwrap(),
        );
        repo.comment = Some("warehouse".into());
        let alters = statements(fdw(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER FOREIGN DATA WRAPPER wh HANDLER \
                 postgres_fdw_handler;\n",
                "ALTER FOREIGN DATA WRAPPER wh OPTIONS (SET debug 'true');\n",
                "COMMENT ON FOREIGN DATA WRAPPER wh IS $$warehouse$$;\n",
            ]
        );
        assert!(alters.iter().all(|a| !a.destructive));
    }

    #[test]
    fn fdw_handler_removal_emits_no_handler() {
        let db = parse_fdw(serde_json::json!({
            "name": "wh", "owner": "postgres",
            "handler": "h", "validator": "v",
        }));
        let mut repo = db.clone();
        repo.handler = None;
        repo.validator = None;
        let alters = statements(fdw(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER FOREIGN DATA WRAPPER wh NO HANDLER;\n",
                "ALTER FOREIGN DATA WRAPPER wh NO VALIDATOR;\n",
            ]
        );
    }

    #[test]
    fn fdw_connection_function_alters_in_place() {
        let db = parse_fdw(serde_json::json!({
            "name": "wc", "owner": "postgres",
        }));
        let mut repo = db.clone();
        repo.connection = Some("public.postgres_fdw_connection".into());
        assert_eq!(
            sql(&statements(fdw(&repo, &db))),
            vec![
                "ALTER FOREIGN DATA WRAPPER wc CONNECTION \
                 public.postgres_fdw_connection;\n"
            ]
        );
        assert_eq!(
            sql(&statements(fdw(&db, &repo))),
            vec!["ALTER FOREIGN DATA WRAPPER wc NO CONNECTION;\n"]
        );
    }

    fn parse_server(value: serde_json::Value) -> Server {
        serde_json::from_value(value).expect("server deserializes")
    }

    #[test]
    fn server_version_and_options_alter_in_place() {
        let db = parse_server(serde_json::json!({
            "name": "wh", "foreign_data_wrapper": "postgres_fdw",
            "version": "14", "options": {"host": "old", "port": "5432"},
        }));
        let mut repo = db.clone();
        repo.version = Some("17".into());
        repo.options = Some(
            serde_json::from_value(
                serde_json::json!({"host": "new", "dbname": "w"}),
            )
            .unwrap(),
        );
        let alters = statements(server(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER SERVER wh VERSION '17';\n",
                "ALTER SERVER wh OPTIONS (SET host 'new', ADD dbname 'w', \
                 DROP port);\n",
            ]
        );
    }

    #[test]
    fn server_type_change_replaces() {
        let db = parse_server(serde_json::json!({
            "name": "wh", "foreign_data_wrapper": "postgres_fdw",
            "type": "oracle",
        }));
        let mut repo = db.clone();
        repo.server_type = Some("mysql".into());
        assert!(matches!(server(&repo, &db), Resolution::Replace));
    }

    fn parse_user_mapping(value: serde_json::Value) -> UserMapping {
        serde_json::from_value(value).expect("user mapping deserializes")
    }

    #[test]
    fn user_mapping_adds_alters_and_drops_per_server() {
        let db = parse_user_mapping(serde_json::json!({
            "name": "app",
            "servers": [
                {"name": "keep", "options": {"user": "old"}},
                {"name": "gone", "options": {"user": "x"}},
            ],
        }));
        let repo = parse_user_mapping(serde_json::json!({
            "name": "app",
            "servers": [
                {"name": "keep", "options": {"user": "new"}},
                {"name": "fresh", "options": {"user": "y"}},
            ],
        }));
        let alters = statements(user_mapping(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER USER MAPPING FOR app SERVER keep OPTIONS \
                 (SET user 'new');\n",
                "CREATE USER MAPPING FOR app SERVER fresh OPTIONS \
                 (user 'y');\n",
                "DROP USER MAPPING IF EXISTS FOR app SERVER gone;\n",
            ]
        );
        assert!(alters.iter().all(|a| !a.destructive));
    }

    #[test]
    fn user_mapping_public_subject_is_unquoted() {
        let db = parse_user_mapping(serde_json::json!({
            "name": "PUBLIC",
            "servers": [{"name": "gone", "options": {"user": "x"}}],
        }));
        let repo = parse_user_mapping(serde_json::json!({
            "name": "PUBLIC",
            "servers": [{"name": "fresh", "options": {"user": "y"}}],
        }));
        let alters = statements(user_mapping(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec![
                "CREATE USER MAPPING FOR PUBLIC SERVER fresh OPTIONS \
                 (user 'y');\n",
                "DROP USER MAPPING IF EXISTS FOR PUBLIC SERVER gone;\n",
            ]
        );
    }

    #[test]
    fn user_mapping_keeps_redacted_password() {
        // the project (redacted pull) carries only `user`; the database
        // mapping also has a password — deploy must not drop it
        let db = parse_user_mapping(serde_json::json!({
            "name": "app",
            "servers": [{
                "name": "wh",
                "options": {"user": "remote", "password": "secret"},
            }],
        }));
        let repo = parse_user_mapping(serde_json::json!({
            "name": "app",
            "servers": [{"name": "wh", "options": {"user": "remote"}}],
        }));
        let alters = statements(user_mapping(&repo, &db));
        assert!(
            alters.is_empty(),
            "a redacted password must not diff: {:?}",
            sql(&alters)
        );
    }

    fn foreign_table_value(
        options: serde_json::Value,
        comment: Option<&str>,
    ) -> serde_json::Value {
        let mut value = serde_json::json!({
            "name": "remote", "schema": "test", "owner": "postgres",
            "columns": [{"name": "id", "data_type": "integer"}],
            "server": "wh", "options": options,
        });
        if let Some(comment) = comment {
            value["comment"] = comment.into();
        }
        value
    }

    #[test]
    fn foreign_table_options_alter_in_place() {
        let repo = parse_table(foreign_table_value(
            serde_json::json!({"schema_name": "public", "table_name": "t"}),
            Some("remote orders"),
        ));
        let db = parse_table(foreign_table_value(
            serde_json::json!({"schema_name": "public", "table_name": "old"}),
            None,
        ));
        let alters = statements(table(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER FOREIGN TABLE test.remote OPTIONS (SET table_name \
                 't');\n",
                "COMMENT ON FOREIGN TABLE test.remote IS $$remote orders$$;\n",
            ]
        );
        assert!(alters.iter().all(|a| !a.destructive));
    }

    #[test]
    fn foreign_table_column_type_alias_is_not_replace() {
        let repo = parse_table(foreign_table_value(
            serde_json::json!({"table_name": "t"}),
            None,
        ));
        let mut db = repo.clone();
        db.columns = Some(vec![Column {
            name: "id".into(),
            data_type: "int4".into(),
            nullable: None,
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
        }]);
        assert!(matches!(table(&repo, &db), Resolution::Statements(_)));
    }

    #[test]
    fn foreign_table_column_settings_order_is_not_replace() {
        let mut repo =
            foreign_table_value(serde_json::json!({"table_name": "t"}), None);
        let mut db = repo.clone();
        repo["column_settings"] = serde_json::json!([
            {"column": "a", "statistics": 500},
            {"column": "b", "storage": "EXTERNAL"},
        ]);
        db["column_settings"] = serde_json::json!([
            {"column": "b", "storage": "EXTERNAL"},
            {"column": "a", "statistics": 500},
        ]);
        let (repo, mut db) = (parse_table(repo), parse_table(db));
        assert!(matches!(table(&repo, &db), Resolution::Statements(_)));
        db.column_settings.as_mut().unwrap()[1].statistics = Some(100);
        assert!(matches!(table(&repo, &db), Resolution::Replace));
    }

    #[test]
    fn foreign_table_server_change_replaces() {
        let repo = parse_table(foreign_table_value(
            serde_json::json!({"table_name": "t"}),
            None,
        ));
        let mut db = repo.clone();
        db.server = Some("other".into());
        assert!(matches!(table(&repo, &db), Resolution::Replace));
    }

    fn with_security(
        state: serde_json::Value,
        policies: serde_json::Value,
    ) -> Table {
        let mut table = base_table();
        if !state.is_null() {
            table["row_level_security"] = state;
        }
        if !policies.is_null() {
            table["policies"] = policies;
        }
        parse_table(table)
    }

    fn gated(alters: &[Alter]) -> Vec<bool> {
        alters.iter().map(|a| a.destructive).collect()
    }

    #[test]
    fn enabling_row_security_is_included_and_disabling_is_gated() {
        let off = with_security(
            serde_json::json!({"enabled": false}),
            serde_json::Value::Null,
        );
        let on = with_security(
            serde_json::json!({"enabled": true, "forced": true}),
            serde_json::Value::Null,
        );
        let alters = statements(table(&on, &off));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users ENABLE ROW LEVEL SECURITY;\n",
                "ALTER TABLE ONLY test.users FORCE ROW LEVEL SECURITY;\n",
            ]
        );
        assert_eq!(gated(&alters), vec![false, false]);
        assert_eq!(
            alters[0].label.as_deref(),
            Some("ROW SECURITY test.users")
        );
        let alters = statements(table(&off, &on));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE test.users DISABLE ROW LEVEL SECURITY;\n",
                "ALTER TABLE ONLY test.users NO FORCE ROW LEVEL SECURITY;\n",
            ]
        );
        assert_eq!(gated(&alters), vec![true, true]);
        // the stricter state is kept when these are withheld
        assert!(alters.iter().all(|a| !a.fails_open));
    }

    #[test]
    fn policies_reconcile_one_labeled_statement_each() {
        let on = serde_json::json!({"enabled": true});
        let db = with_security(
            on.clone(),
            serde_json::json!([
                {"name": "open", "using": "true"},
                {"name": "only_mine", "restrictive": true,
                 "using": "(owner = CURRENT_USER)"},
                {"name": "wide", "using": "true"},
                {"name": "edited", "using": "(a = 1)"},
            ]),
        );
        let repo = with_security(
            on,
            serde_json::json!([
                {"name": "wide", "roles": ["alice"], "using": "true"},
                {"name": "edited", "using": "(a = 2)", "comment": "c"},
                {"name": "fresh", "command": "select", "using": "true"},
            ]),
        );
        let alters = statements(table(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec![
                "DROP POLICY IF EXISTS only_mine ON test.users;\n",
                "DROP POLICY IF EXISTS open ON test.users;\n",
                "DROP POLICY IF EXISTS edited ON test.users;\n\
                 CREATE POLICY edited ON test.users USING ((a = 2));\n\
                 COMMENT ON POLICY edited ON test.users IS $$c$$;\n",
                "CREATE POLICY fresh ON test.users FOR SELECT USING (true);\n",
                "ALTER POLICY wide ON test.users TO alice;\n",
            ]
        );
        // dropping a permissive policy and narrowing one tighten access;
        // dropping a restrictive one and editing an expression can open it
        assert_eq!(gated(&alters), vec![true, false, true, false, false]);
        let fails_open: Vec<bool> =
            alters.iter().map(|a| a.fails_open).collect();
        assert_eq!(fails_open, vec![false, false, true, false, false]);
        assert_eq!(alters[1].label.as_deref(), Some("POLICY test.users open"));
    }

    #[test]
    fn widening_roles_is_gated() {
        let on = serde_json::json!({"enabled": true});
        let db = with_security(
            on.clone(),
            serde_json::json!([{"name": "p", "roles": ["alice"]}]),
        );
        let repo = with_security(
            on,
            serde_json::json!([{"name": "p", "roles": ["alice", "bob"]}]),
        );
        let alters = statements(table(&repo, &db));
        assert_eq!(gated(&alters), vec![true]);
        // withheld, the database keeps the narrower policy
        assert!(!alters[0].fails_open);
    }

    #[test]
    fn widening_a_restrictive_policy_is_included() {
        let on = serde_json::json!({"enabled": true});
        let db = with_security(
            on.clone(),
            serde_json::json!([
                {"name": "p", "restrictive": true, "roles": ["alice"]}
            ]),
        );
        let repo = with_security(
            on,
            serde_json::json!([{"name": "p", "restrictive": true}]),
        );
        let alters = statements(table(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec!["ALTER POLICY p ON test.users TO PUBLIC;\n"]
        );
        assert_eq!(gated(&alters), vec![false]);
    }

    #[test]
    fn making_a_policy_restrictive_fails_open_when_withheld() {
        let on = serde_json::json!({"enabled": true});
        let db = with_security(on.clone(), serde_json::json!([{"name": "p"}]));
        let repo = with_security(
            on,
            serde_json::json!([{"name": "p", "restrictive": true}]),
        );
        let alters = statements(table(&repo, &db));
        assert_eq!(gated(&alters), vec![true]);
        assert!(alters[0].fails_open);
        // and the reverse opens access, so withholding it does not
        let alters = statements(table(&db, &repo));
        assert!(!alters[0].fails_open);
    }

    #[test]
    fn policy_comment_alone_is_altered_in_place() {
        let on = serde_json::json!({"enabled": true});
        let db = with_security(
            on.clone(),
            serde_json::json!([{"name": "p", "comment": "old"}]),
        );
        let repo = with_security(on, serde_json::json!([{"name": "p"}]));
        let alters = statements(table(&repo, &db));
        assert_eq!(
            sql(&alters),
            vec!["COMMENT ON POLICY p ON test.users IS NULL;\n"]
        );
        assert_eq!(gated(&alters), vec![false]);
    }

    #[test]
    fn written_defaults_and_order_are_not_a_change() {
        let on = serde_json::json!({"enabled": true, "forced": false});
        let repo = with_security(
            on,
            serde_json::json!([
                {"name": "b", "command": "ALL", "roles": ["public"],
                 "restrictive": false},
                {"name": "a"},
            ]),
        );
        let db = with_security(
            serde_json::json!({"enabled": true}),
            serde_json::json!([{"name": "a"}, {"name": "b"}]),
        );
        assert!(sql(&statements(table(&repo, &db))).is_empty());
    }

    fn with_key(key: &str, value: serde_json::Value) -> Table {
        let mut table = base_table();
        table[key] = value;
        parse_table(table)
    }

    #[test]
    fn exclude_constraint_comment_alone_is_set_in_place() {
        let constraint = |comment: Option<&str>| {
            let mut c = serde_json::json!({
                "name": "no_overlap", "method": "gist",
                "elements": [{"name": "email", "operator": "="}],
            });
            if let Some(comment) = comment {
                c["comment"] = serde_json::json!(comment);
            }
            serde_json::json!([c])
        };
        let db = with_key("exclude_constraints", constraint(Some("old")));
        let repo = with_key("exclude_constraints", constraint(Some("new")));
        assert_eq!(
            sql(&statements(table(&repo, &db))),
            vec![
                "COMMENT ON CONSTRAINT no_overlap ON test.users IS $$new$$;\n"
            ]
        );
        // a changed element rebuilds the constraint, and the comment is
        // set on the new one
        let mut changed = constraint(Some("new"));
        changed[0]["elements"][0]["operator"] = serde_json::json!("<>");
        let repo = with_key("exclude_constraints", changed);
        assert_eq!(
            sql(&statements(table(&repo, &db))),
            vec![
                "ALTER TABLE test.users DROP CONSTRAINT no_overlap;\n",
                "ALTER TABLE test.users ADD CONSTRAINT no_overlap EXCLUDE \
                 USING gist (email WITH <>);\n",
                "COMMENT ON CONSTRAINT no_overlap ON test.users IS $$new$$;\n",
            ]
        );
    }

    #[test]
    fn replica_identity_is_altered_in_place() {
        let full = with_key("replica_identity", serde_json::json!("FULL"));
        let index = with_key(
            "replica_identity",
            serde_json::json!({"index": "users_email"}),
        );
        let default = parse_table(base_table());
        assert_eq!(
            sql(&statements(table(&index, &full))),
            vec![
                "ALTER TABLE ONLY test.users REPLICA IDENTITY USING INDEX \
                 users_email;\n"
            ]
        );
        assert_eq!(
            sql(&statements(table(&default, &full))),
            vec!["ALTER TABLE ONLY test.users REPLICA IDENTITY DEFAULT;\n"]
        );
        // DEFAULT written out is the default
        let written =
            with_key("replica_identity", serde_json::json!("default"));
        assert!(sql(&statements(table(&written, &default))).is_empty());
    }

    #[test]
    fn rebuilt_identity_index_sets_the_identity_again() {
        let indexed = |unique: bool| {
            let mut table = base_table();
            table["indexes"] = serde_json::json!([{
                "name": "users_email", "unique": unique,
                "columns": [{"name": "email"}],
            }]);
            table["replica_identity"] =
                serde_json::json!({"index": "users_email"});
            parse_table(table)
        };
        let (repo, db) = (indexed(true), indexed(false));
        let alters = statements(table(&repo, &db));
        let rendered = sql(&alters);
        assert_eq!(rendered.len(), 3, "{rendered:?}");
        assert!(rendered[0].starts_with("DROP INDEX"));
        assert!(rendered[1].starts_with("CREATE UNIQUE INDEX"));
        assert_eq!(
            rendered[2],
            "ALTER TABLE ONLY test.users REPLICA IDENTITY USING INDEX \
             users_email;\n"
        );
        // an unchanged identity index is left alone
        assert!(sql(&statements(table(&repo, &repo))).is_empty());
        // an identity index that the database does not have, for
        // example after the dependents of a function drop it
        let mut missing = repo.clone();
        missing.indexes = None;
        assert_eq!(
            sql(&statements(table(&repo, &missing))).last(),
            Some(
                &"ALTER TABLE ONLY test.users REPLICA IDENTITY USING INDEX \
                  users_email;\n"
            )
        );
    }

    /// PostgreSQL clears the identity when deploy drops and adds again
    /// the key that the identity names, so the identity is set again.
    /// The add of the key is gated with its drop, and the identity is
    /// gated with the add: without the add, the key does not exist.
    #[test]
    fn rebuilt_identity_key_sets_the_identity_again() {
        let keyed = |columns: serde_json::Value| {
            let mut table = base_table();
            table["primary_key"] = columns;
            table["replica_identity"] =
                serde_json::json!({"index": "users_pkey"});
            parse_table(table)
        };
        let db = keyed(serde_json::json!(["id"]));
        let repo = keyed(serde_json::json!(["id", "email"]));
        let alters = statements(table(&repo, &db));
        let identity = alters.last().expect("the replica identity");
        assert_eq!(
            identity.sql,
            "ALTER TABLE ONLY test.users REPLICA IDENTITY USING INDEX \
             users_pkey;\n"
        );
        assert!(identity.destructive);
    }

    #[test]
    fn cluster_on_is_altered_in_place() {
        let on = |index: &str| {
            let mut table = base_table();
            table["primary_key"] = serde_json::json!(["id"]);
            table["cluster_on"] = serde_json::json!(index);
            parse_table(table)
        };
        let mut none = base_table();
        none["primary_key"] = serde_json::json!(["id"]);
        let none = parse_table(none);
        assert_eq!(
            sql(&statements(table(&on("users_pkey"), &none))),
            vec!["ALTER TABLE test.users CLUSTER ON users_pkey;\n"]
        );
        assert_eq!(
            sql(&statements(table(&none, &on("users_pkey")))),
            vec!["ALTER TABLE test.users SET WITHOUT CLUSTER;\n"]
        );
        assert!(
            sql(&statements(table(&on("users_pkey"), &on("users_pkey"))))
                .is_empty()
        );
        // a changed key is dropped and added again, which clears the
        // mark, so the mark is set again
        let mut changed = base_table();
        changed["primary_key"] = serde_json::json!(["id", "email"]);
        changed["cluster_on"] = serde_json::json!("users_pkey");
        let rendered =
            sql(&statements(table(&parse_table(changed), &on("users_pkey"))))
                .join("");
        assert!(
            rendered
                .ends_with("ALTER TABLE test.users CLUSTER ON users_pkey;\n"),
            "{rendered}"
        );
        // the mark on a new key whose add is gated is gated with it
        let mut renamed = base_table();
        renamed["primary_key"] = serde_json::json!({
            "name": "users_new_pkey", "columns": ["id"],
        });
        renamed["cluster_on"] = serde_json::json!("users_new_pkey");
        let alters =
            statements(table(&parse_table(renamed), &on("users_pkey")));
        let cluster = alters.last().expect("the CLUSTER ON");
        assert_eq!(
            cluster.sql,
            "ALTER TABLE test.users CLUSTER ON users_new_pkey;\n"
        );
        assert!(cluster.destructive);
        // the mark on an index that exists is not gated
        assert!(
            statements(table(&on("users_pkey"), &none))
                .iter()
                .all(|alter| !alter.destructive)
        );
    }

    /// A CHECK expression with no outer parentheses, which PostgreSQL
    /// adds, is not a change; another expression is
    #[test]
    fn check_without_outer_parentheses_is_unchanged() {
        let check = |expression: &str| {
            serde_json::json!([
                {"name": "positive", "expression": expression},
                {"name": "small", "expression": expression,
                 "not_valid": true},
            ])
        };
        let db = with_key("check_constraints", check("(ee > 0)"));
        let repo = with_key("check_constraints", check("ee > 0"));
        assert!(sql(&statements(table(&repo, &db))).is_empty());
        let repo = with_key("check_constraints", check("ee > 1"));
        assert!(!sql(&statements(table(&repo, &db))).is_empty());
        let domain_with = |expression: &str| -> Domain {
            serde_json::from_value(serde_json::json!({
                "name": "d", "schema": "test", "owner": "postgres",
                "data_type": "integer",
                "check_constraints": [
                    {"name": "d_check", "expression": expression},
                ],
            }))
            .unwrap()
        };
        let db = domain_with("(VALUE > 0)");
        assert!(matches!(
            domain(&domain_with("VALUE > 0"), &db),
            Resolution::Statements(ref alters) if alters.is_empty()
        ));
        assert!(matches!(
            domain(&domain_with("VALUE > 1"), &db),
            Resolution::Replace
        ));
    }

    /// An index with the values that pg_dump does not write, or with
    /// no method, compares equal to the index that pull writes; another
    /// method or order is a change
    #[test]
    fn index_defaults_compare_as_pg_dump_writes_them() {
        let db = with_key(
            "indexes",
            serde_json::json!([{
                "name": "users_email_idx", "method": "btree",
                "columns": [{"name": "email"},
                            {"name": "id", "direction": "DESC"}],
            }]),
        );
        let index = |method: Option<&str>, placement: &str| {
            let mut index = serde_json::json!({
                "name": "users_email_idx",
                "unique": false, "recurse": true,
                "nulls_not_distinct": false, "storage_parameters": {},
                "columns": [
                    {"name": "email", "direction": "ASC",
                     "null_placement": placement},
                    {"name": "id", "direction": "DESC",
                     "null_placement": "FIRST"},
                ],
            });
            if let Some(method) = method {
                index["method"] = serde_json::json!(method);
            }
            with_key("indexes", serde_json::json!([index]))
        };
        assert!(sql(&statements(table(&index(None, "LAST"), &db))).is_empty());
        assert_eq!(
            sql(&statements(table(&index(Some("hash"), "LAST"), &db))),
            vec![
                "DROP INDEX IF EXISTS test.users_email_idx;\n",
                "CREATE INDEX users_email_idx ON test.users USING hash ( \
                 email, id DESC );\n",
            ]
        );
        assert_eq!(
            sql(&statements(table(&index(None, "FIRST"), &db))),
            vec![
                "DROP INDEX IF EXISTS test.users_email_idx;\n",
                "CREATE INDEX users_email_idx ON test.users USING btree ( \
                 email NULLS FIRST, id DESC );\n",
            ]
        );
    }

    #[test]
    fn exclude_constraint_without_method_is_btree() {
        let constraint = |method: Option<&str>| {
            let mut c = serde_json::json!({
                "name": "no_overlap",
                "elements": [{"name": "email", "operator": "="}],
            });
            if let Some(method) = method {
                c["method"] = serde_json::json!(method);
            }
            serde_json::json!([c])
        };
        let db = with_key("exclude_constraints", constraint(Some("btree")));
        let repo = with_key("exclude_constraints", constraint(None));
        assert!(sql(&statements(table(&repo, &db))).is_empty());
    }

    #[test]
    fn column_attributes_are_set_in_place() {
        let mut repo = base_table();
        repo["columns"][1]["storage"] = serde_json::json!("EXTERNAL");
        repo["columns"][1]["compression"] = serde_json::json!("lz4");
        repo["columns"][1]["options"] =
            serde_json::json!({"n_distinct": "100"});
        let mut db = base_table();
        db["columns"][1]["statistics"] = serde_json::json!(500);
        db["columns"][1]["options"] =
            serde_json::json!({"n_distinct_inherited": "-1"});
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE ONLY test.users ALTER COLUMN email SET \
                 STATISTICS -1;\n",
                "ALTER TABLE ONLY test.users ALTER COLUMN email SET STORAGE \
                 EXTERNAL;\n",
                "ALTER TABLE ONLY test.users ALTER COLUMN email SET \
                 COMPRESSION lz4;\n",
                "ALTER TABLE ONLY test.users ALTER COLUMN email RESET \
                 (n_distinct_inherited);\n",
                "ALTER TABLE ONLY test.users ALTER COLUMN email SET \
                 (n_distinct=100);\n",
            ]
        );
        assert!(alters.iter().all(|a| !a.destructive));
    }

    /// The settings of an inherited column reconcile per column through
    /// `ALTER TABLE ONLY`; a setting the repo removed goes back to its
    /// default, and a setting with no value, or with the default value,
    /// is the same as none
    #[test]
    fn column_settings_reconcile_by_column() {
        let mut repo = base_table();
        repo["column_settings"] = serde_json::json!([
            {"column": "a", "statistics": 500},
            {"column": "b", "storage": "EXTERNAL"},
            {"column": "c"},
            {"column": "e", "statistics": -1, "storage": "DEFAULT"},
        ]);
        let mut db = base_table();
        db["column_settings"] = serde_json::json!([
            {"column": "a", "statistics": 100, "storage": "MAIN"},
            {"column": "d", "statistics": 50},
        ]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "ALTER TABLE ONLY test.users ALTER COLUMN a SET \
                 STATISTICS 500;\n",
                "ALTER TABLE ONLY test.users ALTER COLUMN a SET STORAGE \
                 DEFAULT;\n",
                "ALTER TABLE ONLY test.users ALTER COLUMN d SET \
                 STATISTICS -1;\n",
                "ALTER TABLE ONLY test.users ALTER COLUMN b SET STORAGE \
                 EXTERNAL;\n",
            ]
        );
        assert!(alters.iter().all(|a| !a.destructive));
    }

    /// A re-added constraint loses its comment, so the comment is set
    /// again even though it has not changed; one the repo removes is
    /// cleared while the constraint stays
    #[test]
    fn constraint_comments_follow_their_constraints() {
        let check = |expression: &str| serde_json::json!([{"name": "positive", "expression": expression}]);
        let mut repo = base_table();
        repo["check_constraints"] = check("id > 0");
        repo["constraint_comments"] = serde_json::json!({"positive": "kept"});
        let mut db = base_table();
        db["check_constraints"] = check("id >= 0");
        db["constraint_comments"] =
            serde_json::json!({"positive": "kept", "users_pkey": "old"});
        db["primary_key"] = serde_json::json!(["id"]);
        repo["primary_key"] = serde_json::json!(["id"]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        let sql = sql(&alters);
        assert!(sql.contains(
            &"COMMENT ON CONSTRAINT positive ON test.users IS $$kept$$;\n"
        ));
        assert!(sql.contains(
            &"COMMENT ON CONSTRAINT users_pkey ON test.users IS NULL;\n"
        ));
    }

    #[test]
    fn rules_are_replaced_in_place() {
        let rule = |instead: bool, enabled: Option<&str>| {
            let mut r = serde_json::json!({"name": "r", "event": "DELETE"});
            if instead {
                r["instead"] = serde_json::json!(true);
            }
            if let Some(enabled) = enabled {
                r["enabled"] = serde_json::json!(enabled);
            }
            serde_json::json!([r])
        };
        let mut repo = base_table();
        repo["rules"] = rule(true, None);
        let mut db = base_table();
        db["rules"] = rule(false, Some("DISABLED"));
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec![
                "CREATE OR REPLACE RULE r AS ON DELETE TO test.users DO \
                 INSTEAD NOTHING;\n",
                "ALTER TABLE test.users ENABLE RULE r;\n",
            ]
        );
    }

    #[test]
    fn rule_drops_are_gated() {
        let repo = base_table();
        let mut db = base_table();
        db["rules"] = serde_json::json!([
            {"name": "r", "event": "DELETE", "instead": true}
        ]);
        let alters = statements(table(&parse_table(repo), &parse_table(db)));
        assert_eq!(
            sql(&alters),
            vec!["DROP RULE IF EXISTS r ON test.users;\n"]
        );
        assert!(alters.iter().all(|a| a.destructive));
    }

    /// A partitioned table and one partition, each with one index, the
    /// partition's attached to the partitioned table's
    fn partitioned(order: Option<&str>) -> (Table, Table) {
        let column = match order {
            Some(order) => {
                serde_json::json!({"name": "at", "direction": order})
            }
            None => serde_json::json!({"name": "at"}),
        };
        let parent = parse_table(serde_json::json!({
            "name": "p", "schema": "g", "owner": "postgres",
            "columns": [{"name": "at", "data_type": "date"}],
            "indexes": [{"name": "p_at", "recurse": false,
                         "method": "btree", "columns": [column]}],
        }));
        let child = parse_table(serde_json::json!({
            "name": "p1", "schema": "g", "owner": "postgres",
            "columns": [{"name": "at", "data_type": "date"}],
            "indexes": [{"name": "p1_at", "parent": "g.p_at",
                         "method": "btree", "columns": [column]}],
        }));
        (parent, child)
    }

    /// A partition index with no method is the btree index that pull
    /// writes, so its group is not rebuilt
    #[test]
    fn a_partition_index_with_no_method_rebuilds_no_group() {
        let (db_parent, db_child) = partitioned(None);
        let (mut repo_parent, mut repo_child) = partitioned(None);
        for table in [&mut repo_parent, &mut repo_child] {
            table.indexes.as_mut().unwrap()[0].method = None;
        }
        let groups = rebuilt_index_groups(
            [(&repo_parent, &db_parent), (&repo_child, &db_child)].into_iter(),
        );
        assert!(groups.is_empty());
    }

    #[test]
    fn a_changed_partition_index_rebuilds_its_group() {
        let (repo_parent, repo_child) = partitioned(None);
        let (db_parent, db_child) = partitioned(Some("DESC"));
        let groups = rebuilt_index_groups(
            [(&repo_parent, &db_parent), (&repo_child, &db_child)].into_iter(),
        );
        assert_eq!(
            groups.into_iter().collect::<Vec<_>>(),
            vec![(String::from("g"), String::from("p_at"))]
        );
        let groups = rebuilt_index_groups(
            [(&repo_parent, &db_parent), (&repo_child, &db_child)].into_iter(),
        );
        // the partitioned table's index is dropped and made again
        let parent = statements(table_in(&repo_parent, &db_parent, &groups));
        assert_eq!(
            sql(&parent),
            vec![
                "DROP INDEX IF EXISTS g.p_at;\n",
                "CREATE INDEX p_at ON ONLY g.p USING btree ( at );\n",
            ]
        );
        // the partition's is not dropped, as the parent's drop drops
        // it, but it is made and attached again
        let child = statements(table_in(&repo_child, &db_child, &groups));
        assert_eq!(
            sql(&child),
            vec![
                "CREATE INDEX p1_at ON g.p1 USING btree ( at );\n\
                 ALTER INDEX g.p_at ATTACH PARTITION g.p1_at;\n",
            ]
        );
    }

    /// A partition index that a rebuilt group makes again loses its
    /// CLUSTER mark, so the partition marks it again. Only the parent's
    /// index changes: the marked partition index is the same on both
    /// sides, so only the rebuilt group causes the mark.
    #[test]
    fn a_rebuilt_group_marks_the_clustered_index_again() {
        let (repo_parent, mut repo_child) = partitioned(None);
        let (db_parent, _) = partitioned(Some("DESC"));
        let (_, mut db_child) = partitioned(None);
        for table in [&mut repo_child, &mut db_child] {
            table.cluster_on = Some(String::from("p1_at"));
        }
        let groups = rebuilt_index_groups(
            [(&repo_parent, &db_parent), (&repo_child, &db_child)].into_iter(),
        );
        let child = statements(table_in(&repo_child, &db_child, &groups));
        assert_eq!(
            sql(&child).last(),
            Some(&"ALTER TABLE g.p1 CLUSTER ON p1_at;\n")
        );
    }

    #[test]
    fn an_index_comment_changes_in_place() {
        let (repo_parent, mut repo_child) = partitioned(None);
        let (db_parent, db_child) = partitioned(None);
        repo_child.indexes.as_mut().unwrap()[0].comment =
            Some(String::from("By day"));
        let groups = rebuilt_index_groups(
            [(&repo_parent, &db_parent), (&repo_child, &db_child)].into_iter(),
        );
        assert!(groups.is_empty());
        let child = statements(table_in(&repo_child, &db_child, &groups));
        assert_eq!(
            sql(&child),
            vec!["COMMENT ON INDEX g.p1_at IS $$By day$$;\n"]
        );
    }
}
