//! DDL parsing: tree-sitter-postgres CST → models (replaces
//! tokenizer.py)
//!
//! The grammar is generated from PostgreSQL's gram.y, so node kinds
//! mirror grammar productions (`CreateStmt`, `columnDef`,
//! `ConstraintElem`, ...) and carry no named fields — extraction walks
//! the tree by kind via the [`NodeExt`] helpers.

mod acl;
mod foreign;
mod function;
mod misc;
mod object;
mod policy;
mod split;
mod table;
mod trigger;
mod view;

pub use misc::TextSearchObject;
pub use split::split_statements;
pub(crate) use table::apply_constraint;
pub(crate) use view::query_column_names;

use tree_sitter::Node;

use crate::models;

/// A single parsed DDL statement, mapped onto the project models
#[derive(Clone, Debug, PartialEq)]
pub enum Statement {
    CreateTable(Box<models::Table>),
    /// CREATE TABLE ... PARTITION OF `parent` FOR VALUES ... — folded
    /// into the parent table's `partitions` list during pull assembly
    /// rather than modeled as a standalone table
    CreateTablePartition {
        parent: QualifiedName,
        partition: models::TablePartition,
    },
    /// CREATE INDEX — `table` is the qualified relation name
    CreateIndex {
        table: QualifiedName,
        index: models::Index,
    },
    /// ALTER TABLE ... ADD CONSTRAINT
    AddConstraint {
        table: QualifiedName,
        name: Option<String>,
        constraint: TableConstraint,
    },
    /// ALTER TABLE ONLY `parent` ATTACH PARTITION `child` FOR VALUES ...
    /// — pg_dump emits partition children as a plain CREATE TABLE plus
    /// this separate ATTACH rather than inline `PARTITION OF`; the pull
    /// assembly folds the already-ingested child into the parent's
    /// `partitions` and drops the standalone child table
    AttachPartition {
        parent: QualifiedName,
        partition: models::TablePartition,
    },
    /// ALTER INDEX parent ATTACH PARTITION child: the index of a
    /// partition belongs to the index of its partitioned table
    AttachIndex {
        parent: QualifiedName,
        child: QualifiedName,
    },
    /// ALTER TABLE ... ALTER COLUMN ... SET DEFAULT — pg_dump emits
    /// column defaults this way (e.g. `nextval(...)` for SERIAL) rather
    /// than inline on the CREATE TABLE column; folded onto the matching
    /// column of the already-ingested table during pull assembly
    /// ALTER TABLE ... ALTER COLUMN ... SET STORAGE / COMPRESSION /
    /// STATISTICS / (options), which pg_dump writes after CREATE TABLE
    SetColumnAttribute {
        table: QualifiedName,
        column: String,
        attribute: ColumnAttribute,
    },
    SetColumnDefault {
        table: QualifiedName,
        column: String,
        default: serde_json::Value,
    },
    /// ALTER TABLE ... ALTER COLUMN ... ADD GENERATED ... AS IDENTITY —
    /// how pg_dump writes an identity column, as a SEQUENCE entry of its
    /// own after the table; folded onto the table's column during pull
    AddIdentity {
        table: QualifiedName,
        column: String,
        generated: models::ColumnGenerated,
    },
    CreateSchema(models::Schema),
    CreateDomain(models::Domain),
    /// ALTER DOMAIN ... ADD CONSTRAINT ... CHECK, which pg_dump writes
    /// as its own entry when the CHECK calls a function that needs the
    /// domain
    AddDomainCheck {
        domain: QualifiedName,
        check: models::DomainConstraint,
    },
    CreateType(Box<models::Type>),
    CreateSequence(models::Sequence),
    /// ALTER SEQUENCE — only the options present in the statement are
    /// set; the assembly merges them into the owning sequence
    AlterSequence(models::Sequence),
    CreateView(models::View),
    CreateMaterializedView(models::MaterializedView),
    CreateFunction(Box<models::Function>),
    CreateProcedure(Box<models::Procedure>),
    CreateOperator(Box<models::Operator>),
    CreateForeignDataWrapper(models::ForeignDataWrapper),
    CreateServer(models::Server),
    CreateUserMapping(models::UserMapping),
    CreateTrigger {
        table: QualifiedName,
        trigger: models::Trigger,
    },
    CreateAggregate(Box<models::Aggregate>),
    CreateCast(models::Cast),
    CreateCollation(models::Collation),
    CreateConversion(models::Conversion),
    CreateLanguage(models::Language),
    CreateAccessMethod(models::AccessMethod),
    CreateTablespace(models::Tablespace),
    /// ALTER TABLESPACE ... SET (options): pg_dumpall writes the
    /// options of a tablespace so, after its CREATE
    AlterTablespace {
        name: String,
        options: serde_json::Map<String, serde_json::Value>,
    },
    CreateOperatorFamily(models::OperatorFamily),
    /// ALTER OPERATOR FAMILY ... ADD: members that belong to the family
    /// and to none of its classes
    AlterOperatorFamily {
        family: QualifiedName,
        method: String,
        operators: Vec<models::OperatorClassOperator>,
        functions: Vec<models::OperatorClassFunction>,
    },
    CreateOperatorClass(Box<models::OperatorClass>),
    CreateEventTrigger(models::EventTrigger),
    /// ALTER EVENT TRIGGER ... ENABLE/DISABLE; `enabled` is `None` for
    /// the default state
    AlterEventTrigger {
        name: String,
        enabled: Option<String>,
    },
    CreatePublication(models::Publication),
    CreateSubscription(models::Subscription),
    CreateTransform(models::Transform),
    /// ALTER PUBLICATION ... ADD TABLE / ADD TABLES IN SCHEMA
    AddToPublication {
        name: String,
        tables: Vec<models::PublicationTable>,
        schemas: Vec<String>,
    },
    CreateTextSearch {
        schema: String,
        object: misc::TextSearchObject,
    },
    /// ALTER TEXT SEARCH CONFIGURATION ... ADD MAPPING FOR `tokens`
    /// WITH `dictionaries`
    AddTextSearchMapping {
        configuration: QualifiedName,
        tokens: Vec<String>,
        dictionaries: Vec<String>,
    },
    CreateStatistics(models::Statistics),
    /// ALTER STATISTICS ... SET STATISTICS `target`
    AlterStatistics {
        name: QualifiedName,
        target: i64,
    },
    /// CREATE RULE on a table or view
    CreateRule {
        relation: QualifiedName,
        rule: models::Rule,
    },
    /// ALTER TABLE ... ENABLE [REPLICA | ALWAYS] / DISABLE RULE;
    /// `enabled` is `None` for the default state
    RuleState {
        relation: QualifiedName,
        name: String,
        enabled: Option<String>,
    },
    CreatePolicy {
        table: QualifiedName,
        policy: models::Policy,
    },
    /// ALTER TABLE ... REPLICA IDENTITY; `None` for DEFAULT
    ReplicaIdentity {
        table: QualifiedName,
        identity: Option<models::ReplicaIdentity>,
    },
    /// ALTER TABLE ... CLUSTER ON index; `None` for SET WITHOUT
    /// CLUSTER
    ClusterOn {
        table: QualifiedName,
        index: Option<String>,
    },
    /// ALTER TABLE ... [ENABLE | DISABLE | [NO] FORCE] ROW LEVEL
    /// SECURITY; each statement sets one of the two
    RowSecurity {
        table: QualifiedName,
        enabled: Option<bool>,
        forced: Option<bool>,
    },
    /// COMMENT ON `on` `target` IS `comment`
    Comment {
        on: String,
        target: QualifiedName,
        comment: String,
    },
    /// SECURITY LABEL FOR `provider` ON `on` `target` IS `label`; no
    /// `label` is IS NULL, which removes the label
    SecurityLabel {
        on: String,
        target: QualifiedName,
        provider: String,
        label: Option<String>,
    },
    /// ALTER DEFAULT PRIVILEGES. An empty `roles` means the role running
    /// the statement, and an empty `schemas` every schema.
    DefaultPrivileges {
        roles: Vec<String>,
        schemas: Vec<String>,
        revoke: bool,
        object_type: String,
        privileges: Vec<String>,
        grantees: Vec<String>,
        with_grant_option: bool,
    },
    /// GRANT/REVOKE privileges ON objects TO/FROM roles
    Acl(Acl),
    /// GRANT `roles` TO `members` (or REVOKE ... FROM)
    RoleMembership {
        revoke: bool,
        roles: Vec<String>,
        members: Vec<String>,
        options: MembershipGrant,
    },
    CreateRole(RoleDef),
    /// ALTER ROLE ... WITH options — the assembly merges these into
    /// the role created by CREATE ROLE
    AlterRole(RoleDef),
    /// ALTER ROLE `role` SET `name` TO `value` — `value` is a string
    /// or a list, as for a routine's setting
    AlterRoleSetting {
        role: String,
        name: String,
        value: serde_json::Value,
    },
    /// ALTER DATABASE db SET `name` TO `value`, or, when `role` is
    /// set, ALTER ROLE `role` IN DATABASE db SET `name` TO `value`.
    /// pg_dump writes them for the dumped database only, thus the
    /// database name is not kept
    DatabaseSetting {
        role: Option<String>,
        name: String,
        value: serde_json::Value,
    },
    /// ALTER DATABASE db CONNECTION LIMIT n IS_TEMPLATE b, with the
    /// properties that the statement has. As for a setting, the
    /// database name is not kept
    DatabaseProperties {
        connection_limit: Option<i64>,
        is_template: Option<bool>,
    },
    /// ALTER ... OWNER TO `role`, of any object kind; pull takes it
    /// as the owner of the object its entry creates
    Owner(String),
    /// Parsed successfully but not (yet) a supported statement type
    Unsupported(String),
}

/// A parsed GRANT or REVOKE statement
#[derive(Clone, Debug, PartialEq)]
pub struct Acl {
    pub revoke: bool,
    pub privileges: Vec<Privilege>,
    pub target: AclTarget,
    /// Formatted object names: `schema.name` for schema-qualified
    /// kinds, `schema.fn(args)` for functions, bare names otherwise
    pub objects: Vec<String>,
    /// The grantee roles
    pub roles: Vec<String>,
    pub with_grant_option: bool,
    /// `REVOKE GRANT OPTION FOR`: the statement takes away only the
    /// right to grant the privileges
    pub grant_option_for: bool,
    /// The object as the statement writes it, after ON (for example
    /// `TABLE test.users`)
    pub on: String,
}

/// One granted/revoked privilege, with columns for column grants
#[derive(Clone, Debug, PartialEq)]
pub struct Privilege {
    /// Uppercased privilege name (`SELECT`, `USAGE`, `ALL`, ...)
    pub name: String,
    pub columns: Option<Vec<String>>,
}

/// The object kind a GRANT/REVOKE applies to; variants map onto the
/// [`crate::models::Acls`] sections
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum AclTarget {
    Database,
    Domain,
    ForeignDataWrapper,
    ForeignServer,
    Function,
    Language,
    LargeObject,
    Schema,
    Sequence,
    Table,
    Tablespace,
    Type,
}

/// A CREATE ROLE / ALTER ROLE definition; user-only attributes
/// (password, valid_until) ride along so the assembly can classify
/// the role as a user, group, or role
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RoleDef {
    pub name: String,
    pub options: models::RoleOptions,
    pub password: Option<String>,
    pub valid_until: Option<String>,
}

/// A table constraint from inline DDL or ALTER TABLE ... ADD
#[derive(Clone, Debug, PartialEq)]
pub enum TableConstraint {
    PrimaryKey(models::ConstraintColumns),
    Unique(models::ConstraintColumns),
    /// A CHECK constraint; its `name` is filled in when it is applied
    /// to a table, from the name the statement carries
    Check(models::CheckConstraint),
    ForeignKey(models::ForeignKey),
    /// `NOT NULL <column>` as a table constraint (PostgreSQL 18+),
    /// which pg_dump emits only for a column the table inherits rather
    /// than declares
    NotNull(models::NotNullConstraint),
    /// An EXCLUDE constraint; its `name` is filled in when it is
    /// applied to a table
    Exclude(models::ExcludeConstraint),
}

/// One column attribute an ALTER COLUMN ... SET sets
#[derive(Clone, Debug, PartialEq)]
pub enum ColumnAttribute {
    Storage(String),
    Compression(String),
    Statistics(i64),
    Options(serde_json::Map<String, serde_json::Value>),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct QualifiedName {
    pub schema: Option<String>,
    pub name: String,
}

impl std::fmt::Display for QualifiedName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.schema {
            Some(schema) => write!(f, "{schema}.{}", self.name),
            None => f.write_str(&self.name),
        }
    }
}

pub struct Parser {
    inner: tree_sitter::Parser,
}

impl Parser {
    pub fn new() -> Result<Self, String> {
        let mut inner = tree_sitter::Parser::new();
        inner
            .set_language(&tree_sitter_postgres::LANGUAGE.into())
            .map_err(|e| format!("failed to load postgres grammar: {e}"))?;
        Ok(Self { inner })
    }

    /// Parse a blob of one or more SQL statements
    pub fn parse(&mut self, sql: &str) -> Result<Vec<Statement>, String> {
        let tree = self
            .inner
            .parse(sql, None)
            .ok_or_else(|| String::from("tree-sitter returned no tree"))?;
        let root = tree.root_node();
        if root.has_error() {
            return Err(format!(
                "syntax error parsing: {}",
                truncate(sql, 120)
            ));
        }
        let mut statements = Vec::new();
        for stmt in root.find_all("stmt") {
            let Some(node) = stmt.named_child(0) else {
                continue;
            };
            statements.extend(dispatch(&node, sql)?);
        }
        Ok(statements)
    }
}

fn dispatch(node: &Node, src: &str) -> Result<Vec<Statement>, String> {
    match node.kind() {
        "CreateStmt" => Ok(vec![table::create_table(node, src)?]),
        "IndexStmt" => Ok(vec![table::create_index(node, src)?]),
        "AlterTableStmt" => table::alter_table(node, src),
        "CreateSchemaStmt" => Ok(vec![object::create_schema(node, src)?]),
        "CreateDomainStmt" => Ok(vec![object::create_domain(node, src)?]),
        "AlterDomainStmt" => Ok(vec![object::alter_domain(node, src)]),
        "DefineStmt" if let Some(statement) = misc::define(node, src) => {
            Ok(vec![statement?])
        }
        "DefineStmt" if node.has("kw_type") => {
            Ok(vec![object::create_type(node, src)?])
        }
        "CreateSeqStmt" | "AlterSeqStmt" => {
            Ok(vec![object::create_sequence(node, src)?])
        }
        "ViewStmt" => Ok(vec![view::create_view(node, src)?]),
        "CreateMatViewStmt" => {
            Ok(vec![view::create_materialized_view(node, src)?])
        }
        "CreateFunctionStmt" => {
            Ok(vec![function::create_function(node, src)?])
        }
        "CreateForeignTableStmt" => {
            Ok(vec![foreign::create_foreign_table(node, src)?])
        }
        "CreateFdwStmt" => Ok(vec![foreign::create_fdw(node, src)?]),
        "CreateForeignServerStmt" => {
            Ok(vec![foreign::create_server(node, src)?])
        }
        "CreateUserMappingStmt" => {
            Ok(vec![foreign::create_user_mapping(node, src)?])
        }
        "CreateTrigStmt" => Ok(vec![trigger::create_trigger(node, src)?]),
        "CreateCastStmt" => Ok(vec![misc::create_cast(node, src)?]),
        "CreateConversionStmt" => {
            Ok(vec![misc::create_conversion(node, src)?])
        }
        "CreatePLangStmt" => Ok(vec![misc::create_language(node, src)?]),
        "CreateAmStmt" => Ok(vec![misc::create_access_method(node, src)?]),
        "CreateTableSpaceStmt" => {
            Ok(vec![misc::create_tablespace(node, src)?])
        }
        "AlterTblSpcStmt" => Ok(vec![misc::alter_tablespace(node, src)?]),
        "CreateOpFamilyStmt" => {
            Ok(vec![misc::create_operator_family(node, src)?])
        }
        "AlterOpFamilyStmt" => {
            Ok(vec![misc::alter_operator_family(node, src)?])
        }
        "CreateOpClassStmt" => {
            Ok(vec![misc::create_operator_class(node, src)?])
        }
        "CreateEventTrigStmt" => {
            Ok(vec![misc::create_event_trigger(node, src)?])
        }
        "AlterEventTrigStmt" => {
            Ok(vec![misc::alter_event_trigger(node, src)?])
        }
        "CreatePublicationStmt" => {
            Ok(vec![misc::create_publication(node, src)?])
        }
        "CreateTransformStmt" => Ok(vec![misc::create_transform(node, src)?]),
        "CreateSubscriptionStmt" => {
            Ok(vec![misc::create_subscription(node, src)?])
        }
        "AlterPublicationStmt" => {
            Ok(vec![misc::alter_publication(node, src)?])
        }
        "AlterTSConfigurationStmt" => {
            Ok(vec![misc::alter_text_search_configuration(node, src)?])
        }
        "CreateStatsStmt" => Ok(vec![misc::create_statistics(node, src)?]),
        "AlterStatsStmt" => Ok(vec![misc::alter_statistics(node, src)?]),
        "RuleStmt" => Ok(vec![misc::create_rule(node, src)?]),
        "CreatePolicyStmt" => Ok(vec![policy::create_policy(node, src)?]),
        "CommentStmt" => Ok(vec![object::comment(node, src)?]),
        "SecLabelStmt" => Ok(vec![object::security_label(node, src)?]),
        "GrantStmt" => Ok(vec![acl::grant(node, src, false)?]),
        "AlterDefaultPrivilegesStmt" => {
            Ok(vec![acl::default_privileges(node, src)?])
        }
        "RevokeStmt" => Ok(vec![acl::grant(node, src, true)?]),
        "GrantRoleStmt" => Ok(vec![acl::grant_role(node, src, false)?]),
        "RevokeRoleStmt" => Ok(vec![acl::grant_role(node, src, true)?]),
        "AlterGroupStmt" => Ok(vec![acl::alter_group(node, src)]),
        "CreateRoleStmt" | "CreateUserStmt" | "CreateGroupStmt"
        | "AlterRoleStmt" => Ok(vec![acl::role(node, src)?]),
        // A 1.x build writes DROP ROLE / USER / GROUP IF EXISTS before
        // each CREATE. It holds no state for the model.
        "DropRoleStmt" => Ok(Vec::new()),
        "AlterRoleSetStmt" => Ok(vec![acl::role_setting(node, src)?]),
        "AlterDatabaseSetStmt" => Ok(vec![acl::database_setting(node, src)?]),
        "AlterDatabaseStmt" => Ok(vec![acl::database_properties(node, src)]),
        "AlterOwnerStmt" => Ok(owner(node, src).into_iter().collect()),
        other => Ok(vec![Statement::Unsupported(other.to_string())]),
    }
}

/// The role of an `OWNER TO` clause, as a [`Statement::Owner`]
pub(crate) fn owner(node: &Node, src: &str) -> Option<Statement> {
    node.child_of_kind("RoleSpec")
        .map(|role| Statement::Owner(unquote(role.text(src))))
}

/// Extract a possibly-qualified name from an `any_name` / `func_name`
/// node (ColId head + attrs); multi-part names keep everything before
/// the final part as the schema
pub(crate) fn any_name(node: &Node, src: &str) -> QualifiedName {
    let mut parts: Vec<String> = Vec::new();
    if let Some(head) = node
        .child_of_kind("ColId")
        .or_else(|| node.child_of_kind("type_function_name"))
    {
        parts.push(unquote(head.text(src)));
    }
    for attr in node.find_all("attr_name") {
        parts.push(unquote(attr.text(src)));
    }
    match parts.len() {
        0 => {
            log::warn!(
                "No name parts found in {} node: {:?}",
                node.kind(),
                truncate(node.text(src), 64)
            );
            QualifiedName::default()
        }
        1 => QualifiedName {
            schema: None,
            name: parts.remove(0),
        },
        _ => {
            let name = parts.pop().unwrap_or_default();
            QualifiedName {
                schema: Some(parts.join(".")),
                name,
            }
        }
    }
}

pub(crate) fn truncate(value: &str, len: usize) -> &str {
    match value.char_indices().nth(len) {
        Some((offset, _)) => &value[..offset],
        None => value,
    }
}

/// Walk-by-kind helpers for the fieldless CST
pub(crate) trait NodeExt<'tree> {
    /// The first descendant of `kind`, depth-first
    fn find(&self, kind: &str) -> Option<Node<'tree>>;
    /// All descendants of `kind`, not descending into matches (so
    /// left-recursive list productions flatten naturally)
    fn find_all(&self, kind: &str) -> Vec<Node<'tree>>;
    /// The first direct child of `kind`
    fn child_of_kind(&self, kind: &str) -> Option<Node<'tree>>;
    /// Whether any descendant of `kind` exists
    fn has(&self, kind: &str) -> bool {
        self.find(kind).is_some()
    }
    /// The source text for this node
    fn text<'src>(&self, src: &'src str) -> &'src str;
}

impl<'tree> NodeExt<'tree> for Node<'tree> {
    fn find(&self, kind: &str) -> Option<Node<'tree>> {
        let mut cursor = self.walk();
        for child in self.children(&mut cursor) {
            if child.kind() == kind {
                return Some(child);
            }
        }
        let mut cursor = self.walk();
        for child in self.children(&mut cursor) {
            if let Some(found) = child.find(kind) {
                return Some(found);
            }
        }
        None
    }

    fn find_all(&self, kind: &str) -> Vec<Node<'tree>> {
        let mut results = Vec::new();
        collect(self, kind, &mut results);
        results
    }

    fn child_of_kind(&self, kind: &str) -> Option<Node<'tree>> {
        let mut cursor = self.walk();
        self.children(&mut cursor).find(|c| c.kind() == kind)
    }

    fn text<'src>(&self, src: &'src str) -> &'src str {
        &src[self.start_byte()..self.end_byte()]
    }
}

fn collect<'tree>(
    node: &Node<'tree>,
    kind: &str,
    results: &mut Vec<Node<'tree>>,
) {
    let mut cursor = node.walk();
    for child in node.children(&mut cursor) {
        if child.kind() == kind {
            results.push(child);
        } else {
            collect(&child, kind, results);
        }
    }
}

/// Extract (schema, name) from a `qualified_name` node
pub(crate) fn qualified_name(
    node: &Node,
    src: &str,
) -> Result<QualifiedName, String> {
    let head = node
        .child_of_kind("ColId")
        .map(|n| unquote(n.text(src)))
        .ok_or_else(|| {
            format!(
                "qualified_name missing ColId: {}",
                truncate(node.text(src), 80)
            )
        })?;
    Ok(match node.find("attr_name") {
        Some(attr) => QualifiedName {
            schema: Some(head),
            name: unquote(attr.text(src)),
        },
        None => QualifiedName {
            schema: None,
            name: head,
        },
    })
}

/// Strip identifier quoting: `"Name"` → `Name`, `""` escapes collapse
pub(crate) fn unquote(value: &str) -> String {
    if value.len() >= 2 && value.starts_with('"') && value.ends_with('"') {
        value[1..value.len() - 1].replace("\"\"", "\"")
    } else {
        // PostgreSQL folds unquoted identifiers to lowercase; quoted
        // ones (handled above) keep their case as written
        value.to_lowercase()
    }
}

/// Collect a node's `columnElem` descendants as unquoted, case-folded
/// column names (`columnList`, `opt_c_include`, etc. all wrap a flat or
/// left-recursive list of `columnElem`)
pub(crate) fn column_elems(node: &Node, src: &str) -> Vec<String> {
    node.find_all("columnElem")
        .iter()
        .map(|c| unquote(c.text(src)))
        .collect()
}

/// The names of the columns that an expression refers to, each one time.
/// A reference with a table (`t.a`) gives the column name. None when the
/// expression does not parse.
pub(crate) fn expression_columns(
    expression: &str,
) -> Option<std::collections::BTreeSet<String>> {
    let sql = format!("SELECT ({expression});");
    let mut parser = tree_sitter::Parser::new();
    parser
        .set_language(&tree_sitter_postgres::LANGUAGE.into())
        .ok()?;
    let tree = parser.parse(&sql, None)?;
    let root = tree.root_node();
    if root.has_error() {
        return None;
    }
    root.find_all("columnref")
        .iter()
        .map(|column| {
            // the last name after a dot, else the first name
            let last = column.child_of_kind("indirection").and_then(|list| {
                list.find_all("attr_name").last().map(|n| n.text(&sql))
            });
            let name = match last {
                Some(name) => name,
                None => column.child_of_kind("ColId")?.text(&sql),
            };
            Some(unquote(name))
        })
        .collect()
}

/// The SQL without the PASSWORD clauses of its role statements, so that
/// a password hash does not get into the project. None when the SQL
/// has the word PASSWORD but does not parse, thus it is not safe to
/// keep.
pub(crate) fn without_role_passwords(sql: &str) -> Option<String> {
    if !sql.to_ascii_uppercase().contains("PASSWORD") {
        return Some(sql.to_string());
    }
    let mut parser = tree_sitter::Parser::new();
    parser
        .set_language(&tree_sitter_postgres::LANGUAGE.into())
        .ok()?;
    let tree = parser.parse(sql, None)?;
    let root = tree.root_node();
    if root.has_error() {
        return None;
    }
    let mut out = sql.to_string();
    // remove from the end, so the earlier byte offsets stay correct
    for elem in root.find_all("AlterOptRoleElem").iter().rev() {
        if elem.has("kw_password") {
            // keep a newline before PASSWORD, as it can end a
            // `--` comment
            let start =
                out[..elem.start_byte()].trim_end_matches([' ', '\t']).len();
            let end = elem.end_byte();
            // keep one space when a token follows with no space
            // between, as in `PASSWORD 'x'VALID UNTIL`
            let next = out[end..].chars().next();
            let gap = match next {
                Some(c) if !c.is_whitespace() && c != ';' => " ",
                _ => "",
            };
            out.replace_range(start..end, gap);
        }
    }
    Some(out)
}

/// Like [`unquote`], but preserves the pseudo-role keyword `PUBLIC` as
/// the canonical uppercase literal. Use only for role references
/// (grantees, USER MAPPING subjects) where `PUBLIC` is a keyword rather
/// than a folded identifier; the rest of the codebase keys the
/// pseudo-role on the uppercase form (see `utils::user_mapping_subject`).
pub(crate) fn unquote_role(value: &str) -> String {
    if value.eq_ignore_ascii_case("PUBLIC") {
        String::from("PUBLIC")
    } else {
        unquote(value)
    }
}

#[cfg(test)]
mod unquote_tests {
    use super::unquote;

    #[test]
    fn unquoted_identifier_is_case_folded() {
        assert_eq!(unquote("MyTable"), "mytable");
    }

    #[test]
    fn quoted_identifier_keeps_case() {
        assert_eq!(unquote("\"MyTable\""), "MyTable");
    }

    #[test]
    fn quoted_identifier_unescapes_doubled_quotes() {
        assert_eq!(unquote("\"My\"\"Table\""), "My\"Table");
    }

    #[test]
    fn unquoted_public_identifier_is_case_folded() {
        assert_eq!(unquote("PUBLIC"), "public");
        assert_eq!(unquote("public"), "public");
    }

    #[test]
    fn unquote_role_preserves_public_keyword() {
        use super::unquote_role;
        assert_eq!(unquote_role("PUBLIC"), "PUBLIC");
        assert_eq!(unquote_role("public"), "PUBLIC");
        assert_eq!(unquote_role("app_user"), "app_user");
        assert_eq!(unquote_role("\"MyRole\""), "MyRole");
    }
}

#[cfg(test)]
mod role_password_tests {
    use super::without_role_passwords;

    #[test]
    fn password_removal_keeps_next_token_separate() {
        let sql = "CREATE ROLE r PASSWORD 'md5abc'VALID UNTIL '2030-01-01';";
        let out = without_role_passwords(sql).unwrap();
        assert_eq!(out, "CREATE ROLE r VALID UNTIL '2030-01-01';");
        assert!(!out.contains("md5"));
        // the output is valid SQL
        let mut parser = tree_sitter::Parser::new();
        parser
            .set_language(&tree_sitter_postgres::LANGUAGE.into())
            .unwrap();
        assert!(!parser.parse(&out, None).unwrap().root_node().has_error());
    }

    #[test]
    fn password_removal_keeps_comment_newline() {
        let sql = "CREATE ROLE r NOLOGIN -- note\n\
                   PASSWORD 'md5abc' VALID UNTIL '2030-01-01';";
        let out = without_role_passwords(sql).unwrap();
        assert_eq!(
            out,
            "CREATE ROLE r NOLOGIN -- note\n VALID UNTIL '2030-01-01';"
        );
        assert!(!out.contains("md5"));
    }
}

/// The options a `GRANT role TO member WITH ...` clause carried, as
/// three-state flags (absent, TRUE, FALSE)
#[derive(Clone, Debug, Default, PartialEq)]
pub struct MembershipGrant {
    pub admin: Option<bool>,
    pub inherit: Option<bool>,
    pub set: Option<bool>,
}

impl MembershipGrant {
    /// The project's form of this membership, keeping only the options
    /// that change what the membership does. `member_inherits` is the
    /// member role's own INHERIT attribute, which an omitted INHERIT
    /// option defers to — so an explicit `INHERIT TRUE` matters only
    /// for a NOINHERIT member.
    pub fn membership(
        &self,
        role: &str,
        member_inherits: bool,
    ) -> models::Membership {
        let options = models::MembershipOptions {
            role: role.to_string(),
            admin: self.admin.filter(|&admin| admin),
            inherit: self
                .inherit
                .filter(|&inherit| !inherit || !member_inherits),
            set: self.set.filter(|&set| !set),
        };
        if options.admin.is_none()
            && options.inherit.is_none()
            && options.set.is_none()
        {
            models::Membership::Name(options.role)
        } else {
            models::Membership::Detailed(options)
        }
    }
}
