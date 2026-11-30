//! GRANT/REVOKE and role statements (for ACL entries and
//! --extract-roles)

use tree_sitter::Node;

use crate::ddl::function::setting;
use crate::ddl::object::string_value;
use crate::ddl::{
    Acl, AclTarget, MembershipGrant, NodeExt, Privilege, RoleDef, Statement,
    any_name, column_elems, qualified_name, truncate, unquote, unquote_role,
};
use crate::models::RoleOptions;

/// GRANT or REVOKE privileges ON objects TO/FROM roles
pub(crate) fn grant(
    node: &Node,
    src: &str,
    revoke: bool,
) -> Result<Statement, String> {
    let target = node.find("privilege_target").ok_or_else(|| {
        format!(
            "{} without a target",
            if revoke { "REVOKE" } else { "GRANT" }
        )
    })?;
    if target.has("kw_all") {
        // GRANT ... ON ALL TABLES IN SCHEMA — never emitted by pg_dump
        return Ok(Statement::Unsupported(format!(
            "{}: ALL ... IN SCHEMA",
            node.kind()
        )));
    }
    let Some(kind) = target_kind(&target) else {
        return Ok(Statement::Unsupported(format!(
            "{}: {}",
            node.kind(),
            truncate(target.text(src), 80)
        )));
    };
    Ok(Statement::Acl(Acl {
        revoke,
        privileges: privileges(node, src),
        target: kind,
        objects: object_names(&target, kind, src),
        roles: role_specs(node, src),
        with_grant_option: node.has("opt_grant_grant_option"),
        grant_option_for: revoke && node.child_of_kind("kw_option").is_some(),
        on: target.text(src).to_string(),
    }))
}

/// ALTER DEFAULT PRIVILEGES [FOR ROLE ...] [IN SCHEMA ...] GRANT or
/// REVOKE, one declaration per role, schema and grantee
pub(crate) fn default_privileges(
    node: &Node,
    src: &str,
) -> Result<Statement, String> {
    let action = node.child_of_kind("DefACLAction").ok_or_else(|| {
        String::from("ALTER DEFAULT PRIVILEGES without GRANT or REVOKE")
    })?;
    // REVOKE GRANT OPTION FOR keeps the privilege and takes away only
    // the right to grant it, which the model cannot say
    if action.child_of_kind("kw_revoke").is_some()
        && action.child_of_kind("kw_option").is_some()
    {
        return Ok(Statement::Unsupported(String::from(
            "ALTER DEFAULT PRIVILEGES REVOKE GRANT OPTION FOR",
        )));
    }
    let mut roles = Vec::new();
    let mut schemas = Vec::new();
    for option in node.find_all("DefACLOption") {
        if option.child_of_kind("kw_schema").is_some() {
            schemas.extend(
                option.find_all("name").iter().map(|n| unquote(n.text(src))),
            );
        } else {
            roles.extend(
                option
                    .find_all("RoleSpec")
                    .iter()
                    .map(|r| unquote_role(r.text(src))),
            );
        }
    }
    let object_type = action
        .child_of_kind("defacl_privilege_target")
        .map(|n| n.text(src).to_uppercase())
        .ok_or_else(|| {
            String::from("ALTER DEFAULT PRIVILEGES without an object type")
        })?;
    Ok(Statement::DefaultPrivileges {
        roles,
        schemas,
        revoke: action.child_of_kind("kw_revoke").is_some(),
        object_type,
        privileges: privileges(&action, src)
            .into_iter()
            .map(|p| p.name)
            .collect(),
        grantees: role_specs(&action, src),
        with_grant_option: action
            .child_of_kind("opt_grant_grant_option")
            .is_some(),
    })
}

/// GRANT role TO role / REVOKE role FROM role
pub(crate) fn grant_role(
    node: &Node,
    src: &str,
    revoke: bool,
) -> Result<Statement, String> {
    // REVOKE <option> OPTION FOR role FROM member drops only that
    // option, leaving the membership in place. Its role and member
    // lists parse identically to a plain REVOKE, so treating it as one
    // would revoke the membership itself
    if node.child_of_kind("kw_for").is_some() {
        return Ok(Statement::Unsupported(format!(
            "{}: {}",
            node.kind(),
            truncate(node.text(src), 80)
        )));
    }
    // The grantor has nowhere to go in the model, and PostgreSQL 16
    // and later always writes one, so it is dropped silently
    if let Some(granted_by) = node.child_of_kind("opt_granted_by") {
        log::debug!(
            "Dropping role membership grantor {:?}",
            truncate(granted_by.text(src), 64)
        );
    }
    let options = node
        .child_of_kind("grant_role_opt_list")
        .map(|list| membership_options(list.text(src)))
        .unwrap_or_default();
    let roles = node
        .find_all("privilege")
        .iter()
        .map(|n| unquote(n.text(src)))
        .collect();
    let members = members(node, src);
    Ok(Statement::RoleMembership {
        revoke,
        roles,
        members,
        options,
    })
}

/// Parse `ALTER GROUP group ADD USER members` (or `DROP USER`) as the
/// role membership statement of `GRANT group TO members` (or `REVOKE
/// group FROM members`)
pub(crate) fn alter_group(node: &Node, src: &str) -> Statement {
    Statement::RoleMembership {
        revoke: node
            .child_of_kind("add_drop")
            .is_some_and(|n| n.child_of_kind("kw_drop").is_some()),
        roles: node
            .child_of_kind("RoleSpec")
            .map(|n| unquote(n.text(src)))
            .into_iter()
            .collect(),
        members: members(node, src),
        options: MembershipGrant::default(),
    }
}

/// The member roles in the `role_list` of a membership statement
fn members(node: &Node, src: &str) -> Vec<String> {
    node.find("role_list")
        .map(|n| {
            n.find_all("RoleSpec")
                .iter()
                .map(|r| unquote(r.text(src)))
                .collect()
        })
        .unwrap_or_default()
}

/// Parse a `GRANT role TO member WITH ...` option list. The grammar
/// keeps the clause as written, so `ADMIN OPTION` (the historical
/// spelling) and `ADMIN TRUE` (PostgreSQL 16 and later) both appear
fn membership_options(text: &str) -> MembershipGrant {
    let mut grant = MembershipGrant::default();
    for option in text.split(',').map(str::trim) {
        let mut words = option.split_whitespace();
        let (Some(keyword), value) = (words.next(), words.next()) else {
            continue;
        };
        let value = match value {
            // WITH ADMIN OPTION, WITH INHERIT, ...
            None | Some("OPTION") | Some("option") => Some(true),
            Some(value) if value.eq_ignore_ascii_case("true") => Some(true),
            Some(value) if value.eq_ignore_ascii_case("false") => Some(false),
            _ => None,
        };
        match (keyword.to_ascii_uppercase().as_str(), value) {
            ("ADMIN", value) => grant.admin = value,
            ("INHERIT", value) => grant.inherit = value,
            ("SET", value) => grant.set = value,
            _ => log::warn!(
                "Unsupported role membership option {:?} in {:?}",
                truncate(option, 64),
                truncate(text, 80)
            ),
        }
    }
    grant
}

/// CREATE ROLE / USER / GROUP and ALTER ROLE ... [WITH] options.
/// CREATE USER is CREATE ROLE with LOGIN as the default, and CREATE
/// GROUP is CREATE ROLE.
pub(crate) fn role(node: &Node, src: &str) -> Result<Statement, String> {
    let name = node
        .find("RoleSpec")
        .map(|n| unquote(n.text(src)))
        .ok_or_else(|| format!("{} without a role name", node.kind()))?;
    // USER, ROLE, ADMIN and IN ROLE / IN GROUP set memberships, which
    // the role model does not hold; keep the entry unsupported
    let membership = node
        .find_all("AlterOptRoleElem")
        .iter()
        .any(|elem| elem.has("kw_user"))
        || node.find_all("CreateOptRoleElem").iter().any(|elem| {
            elem.has("kw_admin") || elem.has("kw_role") || elem.has("kw_in")
        });
    if membership {
        return Ok(Statement::Unsupported(format!(
            "{} with a membership clause",
            node.kind()
        )));
    }
    let mut def = RoleDef {
        name,
        ..RoleDef::default()
    };
    for elem in node.find_all("AlterOptRoleElem") {
        role_option(&elem, src, &mut def);
    }
    if node.kind() == "CreateUserStmt" {
        def.options.login.get_or_insert(true);
    }
    Ok(if node.kind() == "AlterRoleStmt" {
        Statement::AlterRole(def)
    } else {
        Statement::CreateRole(def)
    })
}

/// ALTER ROLE name [IN DATABASE db] SET setting
pub(crate) fn role_setting(
    node: &Node,
    src: &str,
) -> Result<Statement, String> {
    let role = node
        .find("RoleSpec")
        .map(|n| unquote(n.text(src)))
        .ok_or_else(|| String::from("ALTER ROLE SET without a role name"))?;
    let (name, value) = setting(node, src).ok_or_else(|| {
        format!(
            "unsupported ALTER ROLE SET: {}",
            truncate(node.text(src), 80)
        )
    })?;
    if node.has("opt_in_database") {
        return Ok(Statement::DatabaseSetting {
            role: Some(role),
            name,
            value,
        });
    }
    Ok(Statement::AlterRoleSetting { role, name, value })
}

/// ALTER DATABASE db SET setting. A RESET has no value, and pg_dump
/// does not write one, thus it is not supported
pub(crate) fn database_setting(
    node: &Node,
    src: &str,
) -> Result<Statement, String> {
    Ok(match setting(node, src) {
        Some((name, value)) => Statement::DatabaseSetting {
            role: None,
            name,
            value,
        },
        None => Statement::Unsupported("AlterDatabaseSetStmt: RESET".into()),
    })
}

/// ALTER DATABASE db [WITH] CONNECTION LIMIT n IS_TEMPLATE b, the
/// properties that pg_dump writes in the DATABASE PROPERTIES entry. A
/// statement with another property is not supported. pg_dump cannot
/// connect to a database with ALLOW_CONNECTIONS false, thus it never
/// writes that property
pub(crate) fn database_properties(node: &Node, src: &str) -> Statement {
    let unsupported = || Statement::Unsupported(node.kind().to_string());
    let Some(list) = node.child_of_kind("createdb_opt_list") else {
        return unsupported();
    };
    let (mut connection_limit, mut is_template) = (None, None);
    for item in list.find_all("createdb_opt_item") {
        let Some(name) = item.child_of_kind("createdb_opt_name") else {
            return unsupported();
        };
        let value = item
            .child_of_kind("NumericOnly")
            .or_else(|| item.child_of_kind("opt_boolean_or_string"))
            .map(|v| v.text(src).to_ascii_lowercase());
        if name.has("kw_connection") && name.has("kw_limit") {
            match value.and_then(|v| v.parse::<i64>().ok()) {
                Some(limit) => connection_limit = Some(limit),
                None => return unsupported(),
            }
        } else if name.text(src).eq_ignore_ascii_case("is_template") {
            match value.as_deref() {
                Some("true" | "on") => is_template = Some(true),
                Some("false" | "off") => is_template = Some(false),
                _ => return unsupported(),
            }
        } else {
            return unsupported();
        }
    }
    Statement::DatabaseProperties {
        connection_limit,
        is_template,
    }
}

/// Map a privilege_target's keywords onto the ACL target kind;
/// a bare object list means TABLE
fn target_kind(target: &Node) -> Option<AclTarget> {
    if target.has("kw_schema") {
        Some(AclTarget::Schema)
    } else if target.has("kw_sequence") {
        Some(AclTarget::Sequence)
    } else if target.has("kw_function")
        || target.has("kw_procedure")
        || target.has("kw_routine")
    {
        Some(AclTarget::Function)
    } else if target.has("kw_database") {
        Some(AclTarget::Database)
    } else if target.has("kw_domain") {
        Some(AclTarget::Domain)
    } else if target.has("kw_language") {
        Some(AclTarget::Language)
    } else if target.has("kw_large") {
        Some(AclTarget::LargeObject)
    } else if target.has("kw_data") {
        Some(AclTarget::ForeignDataWrapper)
    } else if target.has("kw_server") {
        Some(AclTarget::ForeignServer)
    } else if target.has("kw_tablespace") {
        Some(AclTarget::Tablespace)
    } else if target.has("kw_type") {
        Some(AclTarget::Type)
    } else if target.has("kw_parameter") {
        None
    } else if target.has("qualified_name_list") {
        Some(AclTarget::Table)
    } else {
        None
    }
}

/// The privilege list: ALL, or per-privilege names with optional
/// column lists
fn privileges(node: &Node, src: &str) -> Vec<Privilege> {
    let Some(privs) = node.child_of_kind("privileges") else {
        return Vec::new();
    };
    if privs.child_of_kind("kw_all").is_some() {
        return vec![Privilege {
            name: "ALL".into(),
            columns: None,
        }];
    }
    privs
        .find_all("privilege")
        .iter()
        .map(|p| {
            let columns: Vec<String> = column_elems(p, src);
            let name = match p.child_of_kind("opt_column_list") {
                Some(list) => p.text(src)
                    [..list.start_byte() - p.start_byte()]
                    .trim()
                    .to_string(),
                None => p.text(src).to_string(),
            };
            Privilege {
                name: name.to_uppercase(),
                columns: (!columns.is_empty()).then_some(columns),
            }
        })
        .collect()
}

/// Format the target object names per target kind
fn object_names(target: &Node, kind: AclTarget, src: &str) -> Vec<String> {
    match kind {
        AclTarget::Table | AclTarget::Sequence => target
            .find_all("qualified_name")
            .iter()
            .filter_map(|n| qualified_name(n, src).ok())
            .map(|n| n.to_string())
            .collect(),
        AclTarget::Domain | AclTarget::Type => target
            .find_all("any_name")
            .iter()
            .map(|n| any_name(n, src).to_string())
            .collect(),
        AclTarget::Function => target
            .find_all("function_with_argtypes")
            .iter()
            .map(|f| function_signature(f, src))
            .collect(),
        AclTarget::LargeObject => target
            .find_all("NumericOnly")
            .iter()
            .map(|n| n.text(src).to_string())
            .collect(),
        _ => target
            .find_all("name")
            .iter()
            .map(|n| unquote(n.text(src)))
            .collect(),
    }
}

/// `schema.fn(integer, text)` from a function_with_argtypes node
fn function_signature(node: &Node, src: &str) -> String {
    let name = node
        .find("func_name")
        .map(|n| any_name(&n, src).to_string())
        .unwrap_or_default();
    let args: Vec<&str> = node
        .find_all("func_arg")
        .iter()
        .map(|a| a.text(src))
        .collect();
    format!("{name}({})", args.join(", "))
}

/// The grantees of a GRANT/REVOKE statement
fn role_specs(node: &Node, src: &str) -> Vec<String> {
    node.find("grantee_list")
        .map(|n| {
            n.find_all("RoleSpec")
                .iter()
                .map(|r| unquote_role(r.text(src)))
                .collect()
        })
        .unwrap_or_default()
}

/// Apply one CREATE/ALTER ROLE option element to the definition;
/// boolean options surface as bare identifiers in the CST
fn role_option(elem: &Node, src: &str, def: &mut RoleDef) {
    let options = &mut def.options;
    if elem.has("kw_password") {
        def.password = elem.find("Sconst").map(|n| string_value(&n, src));
        return;
    }
    if elem.has("kw_valid") {
        def.valid_until = elem.find("Sconst").map(|n| string_value(&n, src));
        return;
    }
    if elem.has("kw_connection") {
        options.connection_limit = elem
            .find("SignedIconst")
            .and_then(|n| n.text(src).parse().ok());
        return;
    }
    if elem.has("kw_inherit") {
        options.inherit = Some(true);
        return;
    }
    let Some(word) = elem.child_of_kind("identifier") else {
        log::warn!(
            "Unsupported role option: {:?}",
            truncate(elem.text(src), 64)
        );
        return;
    };
    apply_boolean_option(&word.text(src).to_uppercase(), options, elem, src);
}

fn apply_boolean_option(
    word: &str,
    options: &mut RoleOptions,
    elem: &Node,
    src: &str,
) {
    match word {
        "SUPERUSER" => options.superuser = Some(true),
        "NOSUPERUSER" => options.superuser = Some(false),
        "CREATEDB" => options.create_db = Some(true),
        "NOCREATEDB" => options.create_db = Some(false),
        "CREATEROLE" => options.create_role = Some(true),
        "NOCREATEROLE" => options.create_role = Some(false),
        "NOINHERIT" => options.inherit = Some(false),
        "LOGIN" => options.login = Some(true),
        "NOLOGIN" => options.login = Some(false),
        "REPLICATION" => options.replication = Some(true),
        "NOREPLICATION" => options.replication = Some(false),
        "BYPASSRLS" => options.bypass_rls = Some(true),
        "NOBYPASSRLS" => options.bypass_rls = Some(false),
        _ => log::warn!(
            "Unsupported role option: {:?}",
            truncate(elem.text(src), 64)
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ddl::Parser;
    use crate::models;

    fn parse_one(sql: &str) -> Statement {
        let mut parser = Parser::new().unwrap();
        let mut statements = parser.parse(sql).unwrap();
        assert_eq!(statements.len(), 1, "expected one statement");
        statements.remove(0)
    }

    #[test]
    fn parses_grant_on_schema() {
        let Statement::Acl(acl) =
            parse_one("GRANT USAGE ON SCHEMA test TO PUBLIC;")
        else {
            panic!("expected Acl")
        };
        assert!(!acl.revoke);
        assert_eq!(
            acl.privileges,
            vec![Privilege {
                name: "USAGE".into(),
                columns: None
            }]
        );
        assert_eq!(acl.target, AclTarget::Schema);
        assert_eq!(acl.objects, vec!["test"]);
        assert_eq!(acl.roles, vec!["PUBLIC"]);
        assert!(!acl.with_grant_option);
    }

    #[test]
    fn parses_grant_on_table() {
        let Statement::Acl(acl) =
            parse_one("GRANT SELECT, INSERT ON TABLE test.users TO app_user;")
        else {
            panic!("expected Acl")
        };
        assert_eq!(acl.target, AclTarget::Table);
        assert_eq!(acl.objects, vec!["test.users"]);
        assert_eq!(
            acl.privileges
                .iter()
                .map(|p| p.name.as_str())
                .collect::<Vec<_>>(),
            vec!["SELECT", "INSERT"]
        );
        assert_eq!(acl.roles, vec!["app_user"]);
    }

    #[test]
    fn parses_grant_without_object_keyword() {
        let Statement::Acl(acl) =
            parse_one("REVOKE ALL ON test.users FROM PUBLIC;")
        else {
            panic!("expected Acl")
        };
        assert!(acl.revoke);
        assert_eq!(acl.target, AclTarget::Table);
        assert_eq!(
            acl.privileges,
            vec![Privilege {
                name: "ALL".into(),
                columns: None
            }]
        );
    }

    #[test]
    fn parses_grant_on_function() {
        let Statement::Acl(acl) = parse_one(
            "GRANT EXECUTE ON FUNCTION test.fn(integer, text) TO app_user;",
        ) else {
            panic!("expected Acl")
        };
        assert_eq!(acl.target, AclTarget::Function);
        assert_eq!(acl.objects, vec!["test.fn(integer, text)"]);
    }

    #[test]
    fn parses_column_grant() {
        let Statement::Acl(acl) = parse_one(
            "GRANT SELECT (id, email) ON TABLE test.users TO app_user;",
        ) else {
            panic!("expected Acl")
        };
        assert_eq!(
            acl.privileges,
            vec![Privilege {
                name: "SELECT".into(),
                columns: Some(vec!["id".into(), "email".into()])
            }]
        );
    }

    #[test]
    fn parses_grant_option() {
        let Statement::Acl(acl) = parse_one(
            "GRANT USAGE ON SCHEMA test TO app_user WITH GRANT OPTION;",
        ) else {
            panic!("expected Acl")
        };
        assert!(acl.with_grant_option);
    }

    #[test]
    fn role_membership_clauses_are_unsupported() {
        for sql in [
            "CREATE GROUP staff WITH USER app;",
            "CREATE ROLE r ROLE app;",
            "CREATE ROLE r ADMIN app;",
            "CREATE USER app IN ROLE staff;",
            "CREATE USER app IN GROUP staff;",
        ] {
            assert!(
                matches!(parse_one(sql), Statement::Unsupported(_)),
                "{sql}"
            );
        }
        assert!(matches!(
            parse_one("CREATE GROUP staff WITH NOLOGIN;"),
            Statement::CreateRole(_)
        ));
    }

    #[test]
    fn all_in_schema_is_unsupported() {
        let statement = parse_one(
            "GRANT SELECT ON ALL TABLES IN SCHEMA test TO app_user;",
        );
        assert!(matches!(statement, Statement::Unsupported(_)));
    }

    #[test]
    fn parses_role_membership() {
        let Statement::RoleMembership {
            revoke,
            roles,
            members,
            ..
        } = parse_one("GRANT developers TO alice GRANTED BY postgres;")
        else {
            panic!("expected RoleMembership")
        };
        assert!(!revoke);
        assert_eq!(roles, vec!["developers"]);
        assert_eq!(members, vec!["alice"]);
    }

    #[test]
    fn parses_revoke_role_membership() {
        let Statement::RoleMembership {
            revoke, members, ..
        } = parse_one("REVOKE developers FROM bob;")
        else {
            panic!("expected RoleMembership")
        };
        assert!(revoke);
        assert_eq!(members, vec!["bob"]);
    }

    /// ALTER GROUP ... ADD USER / DROP USER is the old spelling of
    /// GRANT group TO user / REVOKE group FROM user
    #[test]
    fn parses_alter_group_as_role_membership() {
        for (sql, revoke) in [
            ("ALTER GROUP staff ADD USER alice, bob;", false),
            ("ALTER GROUP staff DROP USER alice, bob;", true),
        ] {
            let Statement::RoleMembership {
                revoke: parsed,
                roles,
                members,
                options,
            } = parse_one(sql)
            else {
                panic!("expected RoleMembership for {sql}")
            };
            assert_eq!(parsed, revoke, "{sql}");
            assert_eq!(roles, vec!["staff"], "{sql}");
            assert_eq!(members, vec!["alice", "bob"], "{sql}");
            assert_eq!(options, MembershipGrant::default(), "{sql}");
        }
    }

    /// ALTER GROUP ... RENAME TO gives the same statement as ALTER
    /// ROLE ... RENAME TO
    #[test]
    fn alter_group_rename_is_alter_role_rename() {
        assert_eq!(
            format!("{:?}", parse_one("ALTER GROUP staff RENAME TO crew;")),
            format!("{:?}", parse_one("ALTER ROLE staff RENAME TO crew;")),
        );
    }

    #[test]
    fn revoke_admin_option_for_keeps_the_membership() {
        // the role and member lists are identical to a plain REVOKE,
        // so parsing it as one would revoke the membership itself
        let statement =
            parse_one("REVOKE ADMIN OPTION FOR developers FROM alice;");
        assert!(
            matches!(statement, Statement::Unsupported(_)),
            "expected Unsupported, got {statement:?}"
        );
    }

    #[test]
    fn parses_role_membership_with_admin_option() {
        // the membership itself is what the role list holds; the
        // options ride along with it (see the options tests below)
        let Statement::RoleMembership { roles, members, .. } =
            parse_one("GRANT developers TO alice WITH ADMIN OPTION;")
        else {
            panic!("expected RoleMembership")
        };
        assert_eq!(roles, vec!["developers"]);
        assert_eq!(members, vec!["alice"]);
    }

    /// PostgreSQL 16 and later writes every membership with an
    /// explicit INHERIT and a grantor, so only the options that change
    /// what the membership does are kept
    #[test]
    fn parses_role_membership_options() {
        let cases = [
            (
                "GRANT r TO m WITH ADMIN OPTION, INHERIT TRUE \
                 GRANTED BY rdsadmin;",
                MembershipGrant {
                    admin: Some(true),
                    inherit: Some(true),
                    set: None,
                },
            ),
            (
                "GRANT r TO m WITH INHERIT FALSE GRANTED BY rdsadmin;",
                MembershipGrant {
                    admin: None,
                    inherit: Some(false),
                    set: None,
                },
            ),
            (
                "GRANT r TO m WITH ADMIN TRUE, SET FALSE;",
                MembershipGrant {
                    admin: Some(true),
                    inherit: None,
                    set: Some(false),
                },
            ),
            ("GRANT r TO m;", MembershipGrant::default()),
        ];
        for (sql, expected) in cases {
            let Statement::RoleMembership { options, .. } = parse_one(sql)
            else {
                panic!("expected RoleMembership for {sql}")
            };
            assert_eq!(options, expected, "{sql}");
        }
    }

    /// An explicit `INHERIT TRUE` says nothing for a member that
    /// inherits anyway, and is the whole point for a NOINHERIT member
    #[test]
    fn membership_keeps_only_meaningful_options() {
        let inherit_true = MembershipGrant {
            admin: None,
            inherit: Some(true),
            set: None,
        };
        assert_eq!(
            inherit_true.membership("r", true),
            models::Membership::Name(String::from("r"))
        );
        assert_eq!(
            inherit_true.membership("r", false),
            models::Membership::Detailed(models::MembershipOptions {
                role: String::from("r"),
                admin: None,
                inherit: Some(true),
                set: None,
            })
        );
        // ADMIN FALSE and SET TRUE are what a plain GRANT does
        let defaults = MembershipGrant {
            admin: Some(false),
            inherit: None,
            set: Some(true),
        };
        assert_eq!(
            defaults.membership("r", true),
            models::Membership::Name(String::from("r"))
        );
    }

    #[test]
    fn renders_membership_options_in_a_canonical_order() {
        let membership =
            models::Membership::Detailed(models::MembershipOptions {
                role: String::from("r"),
                admin: Some(true),
                inherit: Some(false),
                set: Some(false),
            });
        assert_eq!(
            membership.options_sql().as_deref(),
            Some("ADMIN OPTION, INHERIT FALSE, SET FALSE")
        );
        assert_eq!(
            models::Membership::Name(String::from("r")).options_sql(),
            None
        );
    }

    #[test]
    fn parses_create_role() {
        let Statement::CreateRole(def) =
            parse_one("CREATE ROLE developers WITH NOLOGIN;")
        else {
            panic!("expected CreateRole")
        };
        assert_eq!(def.name, "developers");
        assert_eq!(def.options.login, Some(false));
    }

    #[test]
    fn parses_alter_role_options() {
        let Statement::AlterRole(def) = parse_one(
            "ALTER ROLE app_user WITH NOSUPERUSER INHERIT NOCREATEROLE \
             NOCREATEDB LOGIN NOREPLICATION NOBYPASSRLS \
             PASSWORD 'md5abc123' VALID UNTIL '2026-01-01 00:00:00+00' \
             CONNECTION LIMIT 5;",
        ) else {
            panic!("expected AlterRole")
        };
        assert_eq!(def.name, "app_user");
        assert_eq!(def.options.superuser, Some(false));
        assert_eq!(def.options.inherit, Some(true));
        assert_eq!(def.options.create_role, Some(false));
        assert_eq!(def.options.create_db, Some(false));
        assert_eq!(def.options.login, Some(true));
        assert_eq!(def.options.replication, Some(false));
        assert_eq!(def.options.bypass_rls, Some(false));
        assert_eq!(def.options.connection_limit, Some(5));
        assert_eq!(def.password, Some("md5abc123".into()));
        assert_eq!(def.valid_until, Some("2026-01-01 00:00:00+00".into()));
    }

    #[test]
    fn parses_role_setting() {
        let Statement::AlterRoleSetting { role, name, value } =
            parse_one("ALTER ROLE app_user SET search_path TO test, public;")
        else {
            panic!("expected AlterRoleSetting")
        };
        assert_eq!(role, "app_user");
        assert_eq!(name, "search_path");
        assert_eq!(value, serde_json::json!(["test", "public"]));
    }

    /// The value of a role setting as pg_dumpall writes it
    fn role_setting_value(sql: &str) -> serde_json::Value {
        let Statement::AlterRoleSetting { value, .. } = parse_one(sql) else {
            panic!("expected AlterRoleSetting")
        };
        value
    }

    /// pg_dumpall writes each element of a list setting as its own
    /// string constant. A list setting whose one element has a comma
    /// stays a list, as for a routine, because the string form of it
    /// is refused
    #[test]
    fn role_setting_list_is_one_item_for_each_element() {
        assert_eq!(
            role_setting_value(
                "ALTER ROLE app SET search_path TO '$user', 'my schema', \
                 'public';"
            ),
            serde_json::json!(["$user", "my schema", "public"])
        );
        assert_eq!(
            role_setting_value(
                "ALTER ROLE app SET temp_tablespaces TO 'a,b';"
            ),
            serde_json::json!(["a,b"])
        );
        assert_eq!(
            role_setting_value("ALTER ROLE app SET search_path TO '';"),
            serde_json::json!("")
        );
        assert_eq!(
            role_setting_value(
                "ALTER ROLE app SET application_name TO 'x, y';"
            ),
            serde_json::json!("x, y")
        );
    }

    /// pg_dumpall writes a value with a backslash as an escape string
    #[test]
    fn role_setting_decodes_escape_strings() {
        assert_eq!(
            role_setting_value(
                r#"ALTER ROLE app SET "app.path" TO E'C:\\dossier\\é';"#
            ),
            serde_json::json!(r"C:\dossier\é")
        );
        assert_eq!(
            role_setting_value(
                r"ALTER ROLE app SET search_path TO E'a\\b', 'ü';"
            ),
            serde_json::json!([r"a\b", "ü"])
        );
    }

    /// pg_dumpall writes a comment or a password with a backslash as an
    /// escape string
    #[test]
    fn role_comment_and_password_decode_escape_strings() {
        let Statement::Comment { comment, .. } =
            parse_one(r"COMMENT ON ROLE app IS E'rôle C:\\x ''q'' ü';")
        else {
            panic!("expected Comment")
        };
        assert_eq!(comment, r"rôle C:\x 'q' ü");
        let Statement::AlterRole(def) =
            parse_one(r"ALTER ROLE app WITH LOGIN PASSWORD E'p\\ss''é';")
        else {
            panic!("expected AlterRole")
        };
        assert_eq!(def.password.as_deref(), Some(r"p\ss'é"));
    }

    #[test]
    fn role_setting_unquotes_mixed_case_name() {
        // pg_dump quotes mixed-case GUC names; the project stores the
        // bare identifier so it matches the settings name pattern
        let Statement::AlterRoleSetting { name, value, .. } =
            parse_one("ALTER ROLE app SET \"TimeZone\" TO 'UTC';")
        else {
            panic!("expected AlterRoleSetting")
        };
        assert_eq!(name, "TimeZone");
        assert_eq!(value, serde_json::json!("UTC"));
    }

    /// pg_dump writes the settings of the database, and of a role in
    /// the database, in the DATABASE PROPERTIES entry
    #[test]
    fn parses_database_settings() {
        let Statement::DatabaseSetting { role, name, value } = parse_one(
            "ALTER ROLE app_user IN DATABASE fixtures SET work_mem \
             TO '64MB';",
        ) else {
            panic!("expected DatabaseSetting")
        };
        assert_eq!(role.as_deref(), Some("app_user"));
        assert_eq!(name, "work_mem");
        assert_eq!(value, serde_json::json!("64MB"));
        let Statement::DatabaseSetting { role, name, value } = parse_one(
            "ALTER DATABASE fixtures SET search_path TO '$user', 'a,b';",
        ) else {
            panic!("expected DatabaseSetting")
        };
        assert_eq!(role, None);
        assert_eq!(name, "search_path");
        assert_eq!(value, serde_json::json!(["$user", "a,b"]));
        let Statement::DatabaseSetting { name, .. } =
            parse_one("ALTER DATABASE fixtures SET \"TimeZone\" TO 'UTC';")
        else {
            panic!("expected DatabaseSetting")
        };
        assert_eq!(name, "TimeZone");
    }

    /// pg_dump writes CONNECTION LIMIT and IS_TEMPLATE in the DATABASE
    /// PROPERTIES entry when they are not the default
    #[test]
    fn parses_database_properties() {
        for (sql, connection_limit, is_template) in [
            (
                "ALTER DATABASE fixtures CONNECTION LIMIT = 5;",
                Some(5),
                None,
            ),
            ("ALTER DATABASE x CONNECTION LIMIT -1;", Some(-1), None),
            (
                "ALTER DATABASE \"a b\" IS_TEMPLATE = true;",
                None,
                Some(true),
            ),
            ("ALTER DATABASE x is_template false;", None, Some(false)),
            (
                "ALTER DATABASE x WITH CONNECTION LIMIT 2 IS_TEMPLATE true;",
                Some(2),
                Some(true),
            ),
        ] {
            assert_eq!(
                parse_one(sql),
                Statement::DatabaseProperties {
                    connection_limit,
                    is_template,
                },
                "{sql}"
            );
        }
    }

    /// The other properties of ALTER DATABASE are not modeled, thus
    /// the entry is kept
    #[test]
    fn other_database_properties_are_unsupported() {
        for sql in [
            "ALTER DATABASE fixtures ALLOW_CONNECTIONS = false;",
            "ALTER DATABASE fixtures CONNECTION LIMIT 5 TABLESPACE t;",
            "ALTER DATABASE fixtures SET TABLESPACE t;",
            "ALTER DATABASE fixtures RESET work_mem;",
        ] {
            assert!(
                matches!(parse_one(sql), Statement::Unsupported(_)),
                "{sql}"
            );
        }
    }

    #[test]
    fn parses_default_privileges() {
        let Statement::DefaultPrivileges {
            roles,
            schemas,
            revoke,
            object_type,
            privileges,
            grantees,
            with_grant_option,
        } = parse_one(
            "ALTER DEFAULT PRIVILEGES FOR ROLE app IN SCHEMA s GRANT \
             INSERT,UPDATE ON TABLES TO reader WITH GRANT OPTION;",
        )
        else {
            panic!("expected DefaultPrivileges")
        };
        assert_eq!(roles, vec![String::from("app")]);
        assert_eq!(schemas, vec![String::from("s")]);
        assert!(!revoke && with_grant_option);
        assert_eq!(object_type, "TABLES");
        assert_eq!(
            privileges,
            vec![String::from("INSERT"), String::from("UPDATE")]
        );
        assert_eq!(grantees, vec![String::from("reader")]);
        let Statement::DefaultPrivileges {
            revoke,
            privileges,
            grantees,
            schemas,
            ..
        } = parse_one(
            "ALTER DEFAULT PRIVILEGES FOR ROLE app REVOKE ALL ON FUNCTIONS \
             FROM PUBLIC;",
        )
        else {
            panic!("expected DefaultPrivileges")
        };
        assert!(revoke && schemas.is_empty());
        assert_eq!(privileges, vec![String::from("ALL")]);
        assert_eq!(grantees, vec![String::from("PUBLIC")]);
    }

    /// Taking away only the grant option keeps the privilege, which a
    /// revocation in the model cannot say
    #[test]
    fn revoking_a_grant_option_is_unsupported() {
        assert!(matches!(
            parse_one(
                "ALTER DEFAULT PRIVILEGES REVOKE GRANT OPTION FOR SELECT ON \
                 TABLES FROM reader;"
            ),
            Statement::Unsupported(_)
        ));
    }
}
