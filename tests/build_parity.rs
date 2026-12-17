//! Phase 2 parity gate: build test-project/ and compare the archive
//! entry-by-entry against the Python implementation's output
//! (tests/fixtures/python-build-entries.json, exported from a
//! pglifecycle 1.0 build of the same project).
//!
//! The comparison is exact except for documented deviations where the
//! Python output was broken; those entries are excluded from the exact
//! match and asserted against their corrected forms below.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use pglifecycle::constants::ObjectType;
use pglifecycle::models::{Definition, Item};
use pglifecycle::{build, project};

type Key = (String, String, String);

fn entry_key(desc: &str, namespace: &str, tag: &str) -> Key {
    (desc.to_string(), namespace.to_string(), tag.to_string())
}

/// Python entries whose output was broken SQL; each maps to the
/// assertion applied to the corrected Rust entry instead
const DEVIATIONS: &[(&str, &str, &str)] = &[
    // libpgdump writes the prelude entries with empty tags where
    // pgdumplib repeated the desc (pg_dump itself uses the desc)
    ("ENCODING", "", "ENCODING"),
    ("STDSTRINGS", "", "STDSTRINGS"),
    ("SEARCHPATH", "", "SEARCHPATH"),
    // Python emitted CREATE ROLE for create: false roles (and
    // rendered BYPASSRLS from create_db); the Rust build skips them
    ("ROLE", "", "postgres"),
    // deviation 117: Python did not render the replication option
    ("USER", "", "fwd_user"),
    // deviation 17: pg_restore derives these three types' owner
    // statements from the stored drop statement, so IF EXISTS in one
    // produced `ALTER FUNCTION IF EXISTS ...`, which does not parse
    ("AGGREGATE", "test", "test_agg"),
    ("OPERATOR", "test", "==="),
    ("FUNCTION", "test", "disable_alter_domain()"),
    ("FUNCTION", "test", "test_aggregate(integer, integer)"),
    (
        "FUNCTION",
        "test",
        "utf8_to_latin1(integer, integer, cstring, internal, integer)",
    ),
    // deviation 23: Python rendered the locale and the encodings bare
    ("COLLATION", "test", "french"),
    ("CONVERSION", "test", "myconv"),
    // Python emitted OPTIONS without the required parentheses, which
    // does not parse
    ("SERVER", "", "localhost"),
    // Python interpolated a Python list repr into WHEN TAG IN
    ("EVENT TRIGGER", "", "disable_alter_domain"),
    // deviation 43: Python rendered the location bare, which does not
    // parse
    ("TABLESPACE", "", "temp"),
    // deviation 32: Python rendered the connection and the WITH
    // parameters bare, which does not parse
    ("SUBSCRIPTION", "", "localhost_test"),
    // Python emitted CREATE INDEX schema.name, which does not parse
    ("INDEX", "test", "empty_table_created_at"),
    ("INDEX", "test", "users_unique_email"),
    // Python's loader dropped primary keys and rendered ON_DELETE /
    // ON_UPDATE
    ("TABLE", "test", "addresses"),
    ("TABLE", "test", "empty_table"),
    ("TABLE", "test", "users"),
    // Python tagged text search objects with their comment text (or
    // nothing) and interpolated list reprs into the option clauses
    (
        "TEXT SEARCH CONFIGURATION",
        "test",
        "Copy of default things",
    ),
    ("TEXT SEARCH CONFIGURATION", "test", "Copy of german config"),
    ("TEXT SEARCH DICTIONARY", "test", ""),
    (
        "TEXT SEARCH PARSER",
        "test",
        "Simple copy of the default parser values",
    ),
    (
        "TEXT SEARCH TEMPLATE",
        "test",
        "Copied from the snowball template",
    ),
    // Python rendered COMMENT ON CAST with an erroneous schema prefix
    // (a cast has no namespace) and COMMENT ON OPERATOR without the
    // argument signature required to disambiguate it
    ("COMMENT", "test", "(int4 AS timestamp)"),
    ("COMMENT", "test", "==="),
    // Python emitted CREATE/DROP FUNCTION with a bare, unqualified
    // name; pg_restore runs with search_path reset to '' and rejects it
    // ("no schema has been selected to create in"), so the Rust build
    // schema-qualifies the function reference
    ("FUNCTION", "test", "disable_alter_domain()"),
    ("FUNCTION", "test", "test_aggregate(integer, integer)"),
    (
        "FUNCTION",
        "test",
        "utf8_to_latin1(integer, integer, cstring, internal, integer)",
    ),
    // deviation 54: a domain CHECK with no name has no CONSTRAINT
    ("DOMAIN", "test", "bcp47_locale"),
    ("DOMAIN", "test", "email_address"),
    // deviation 86: the query ends with `;`, which Python rendered as
    // `;;`
    ("MATERIALIZED VIEW", "test", "user_addresses"),
    // deviation 95: the same for a view
    ("VIEW", "test", "user_addresses"),
    // deviation 142: a routine comment names the full signature
    (
        "COMMENT",
        "test",
        "utf8_to_latin1(integer, integer, cstring, internal, integer)",
    ),
];

/// Deviation 17: entries whose *drop* statement was corrected, with
/// the exact statement the Rust build must now emit. pg_restore
/// derives these three types' owner statements from the stored drop
/// statement, so an `IF EXISTS` in one produced
/// `ALTER FUNCTION IF EXISTS ...`, which does not parse.
const CORRECTED_DROPS: &[(&str, &str, &str, &str)] = &[
    (
        "AGGREGATE",
        "test",
        "test_agg",
        "DROP AGGREGATE test.test_agg (IN integer);\n",
    ),
    (
        "OPERATOR",
        "test",
        "===",
        "DROP OPERATOR test.=== (box, box);\n",
    ),
    (
        "FUNCTION",
        "test",
        "disable_alter_domain()",
        "DROP FUNCTION test.disable_alter_domain();\n",
    ),
    (
        "FUNCTION",
        "test",
        "test_aggregate(integer, integer)",
        "DROP FUNCTION test.test_aggregate(integer, integer);\n",
    ),
    (
        "FUNCTION",
        "test",
        "utf8_to_latin1(integer, integer, cstring, internal, integer)",
        "DROP FUNCTION test.utf8_to_latin1(IN source_encoding_id INTEGER, \
         IN destination_encoding_id INTEGER, IN source CSTRING, IN \
         destination INTERNAL, IN source_length INTEGER);\n",
    ),
];

/// Deviation 38: pg_restore cannot set the owner of a role, a user or
/// a group, so these entries have no owner. Python gave them the
/// superuser. They are compared exactly, with no owner.
///
/// Deviation 42: pg_restore cannot set the owner of a tablespace
/// either, so the tablespace and its comment have no owner. The CREATE
/// names the owner.
const OWNERLESS: &[(&str, &str, &str)] = &[
    ("GROUP", "", "developers"),
    ("USER", "", "fwd_user"),
    ("TABLESPACE", "", "temp"),
    ("COMMENT", "", "temp"),
];

/// (desc, namespace, tag, required defn fragment) for the corrected
/// Rust entries replacing the deviations above
const CORRECTED: &[(&str, &str, &str, &str)] = &[
    // deviation 117
    (
        "USER",
        "",
        "fwd_user",
        "CREATE USER fwd_user NOBYPASSRLS NOCREATEDB NOCREATEROLE INHERIT \
         LOGIN NOREPLICATION NOSUPERUSER PASSWORD NULL;\n",
    ),
    // deviation 39: the text is UTF-8, whatever the project says
    ("ENCODING", "", "", "SET client_encoding = 'UTF8';\n"),
    (
        "STDSTRINGS",
        "",
        "",
        "SET standard_conforming_strings = 'on';\n",
    ),
    ("SEARCHPATH", "", "", "SELECT pg_catalog.set_config"),
    (
        "SERVER",
        "",
        "localhost",
        "OPTIONS (host 'localhost', port 5432, user 'fdw_user', dbname 'postgres')",
    ),
    (
        "EVENT TRIGGER",
        "",
        "disable_alter_domain",
        "WHEN TAG IN ('ALTER DOMAIN')",
    ),
    // deviation 43: the location is a string constant
    (
        "TABLESPACE",
        "",
        "temp",
        "CREATE TABLESPACE temp OWNER postgres LOCATION '/tmp';\n",
    ),
    (
        "SUBSCRIPTION",
        "",
        "localhost_test",
        "CONNECTION 'host=localhost port=5432 dbname=logical_replication \
         user=postgres' PUBLICATION all_tables WITH (copy_data = True, \
         create_slot = True, enabled = True, synchronous_commit = 'on', \
         connect = True)",
    ),
    (
        "INDEX",
        "test",
        "empty_table_created_at",
        "CREATE INDEX empty_table_created_at ON test.empty_table",
    ),
    (
        "INDEX",
        "test",
        "users_unique_email",
        "CREATE UNIQUE INDEX users_unique_email ON test.users",
    ),
    // deviation 14 moved the foreign key out of CREATE TABLE, so only
    // the recovered primary key is inline here; the foreign key is
    // asserted as its own entry in NEW_FK_CONSTRAINTS
    ("TABLE", "test", "addresses", "PRIMARY KEY (id)"),
    (
        "TABLE",
        "test",
        "empty_table",
        "value TEXT, PRIMARY KEY (id) )",
    ),
    ("TABLE", "test", "users", "icon oid, PRIMARY KEY (id) )"),
    // expression defaults render raw (Python quoted them)
    ("TABLE", "test", "users", "DEFAULT uuid_generate_v4()"),
    ("TABLE", "test", "users", "DEFAULT CURRENT_TIMESTAMP"),
    ("TABLE", "test", "users", "DEFAULT 'en-US'"),
    (
        "TEXT SEARCH CONFIGURATION",
        "test",
        "custom_english",
        "(PARSER = custom_default)",
    ),
    (
        "TEXT SEARCH CONFIGURATION",
        "test",
        "custom_german",
        "(COPY = german)",
    ),
    ("COLLATION", "test", "french", "(LOCALE = 'fr_FR.utf8')"),
    (
        "CONVERSION",
        "test",
        "myconv",
        "FOR 'UTF8' TO 'LATIN1' FROM utf8_to_latin1",
    ),
    (
        "TEXT SEARCH DICTIONARY",
        "test",
        "custom_simple",
        "(TEMPLATE = custom_snowball, language = 'english', stopwords = 'english')",
    ),
    (
        "TEXT SEARCH PARSER",
        "test",
        "custom_default",
        "START = prsd_start",
    ),
    (
        "TEXT SEARCH TEMPLATE",
        "test",
        "custom_snowball",
        "(INIT = dsnowball_init, LEXIZE = dsnowball_lexize)",
    ),
    (
        "COMMENT",
        "test",
        "(int4 AS timestamp)",
        "COMMENT ON CAST (int4 AS timestamp) IS",
    ),
    (
        "COMMENT",
        "test",
        "===",
        "COMMENT ON OPERATOR test.=== (box, box) IS",
    ),
    (
        "FUNCTION",
        "test",
        "disable_alter_domain()",
        "CREATE FUNCTION test.disable_alter_domain()",
    ),
    (
        "FUNCTION",
        "test",
        "test_aggregate(integer, integer)",
        "CREATE FUNCTION test.test_aggregate(integer, integer)",
    ),
    (
        "FUNCTION",
        "test",
        "utf8_to_latin1(integer, integer, cstring, internal, integer)",
        "CREATE FUNCTION test.utf8_to_latin1(IN source_encoding_id INTEGER,",
    ),
    // deviation 54: no CONSTRAINT with no name. The Python wrote
    // `CONSTRAINT CHECK`, which does not parse
    (
        "DOMAIN",
        "test",
        "bcp47_locale",
        "CREATE DOMAIN test.bcp47_locale AS text CHECK (value ~",
    ),
    (
        "DOMAIN",
        "test",
        "email_address",
        "CREATE DOMAIN test.email_address AS citext CHECK (value ~",
    ),
    // deviation 86: one `;` at the end, also asserted below
    (
        "MATERIALIZED VIEW",
        "test",
        "user_addresses",
        "ON b.user_id = a.id;\n",
    ),
    // deviation 95: one `;` at the end, also asserted below
    ("VIEW", "test", "user_addresses", "country = 'US';\n"),
    // deviation 142
    (
        "COMMENT",
        "test",
        "utf8_to_latin1(integer, integer, cstring, internal, integer)",
        "COMMENT ON FUNCTION test.utf8_to_latin1(IN source_encoding_id \
         INTEGER, IN destination_encoding_id INTEGER, IN source CSTRING, \
         IN destination INTERNAL, IN source_length INTEGER) IS",
    ),
];

/// (tag, comment) for COMMENT ON COLUMN entries: build now emits these
/// (data loss fix — Python's build.py never rendered column comments)
const NEW_COLUMN_COMMENTS: &[(&str, &str)] = &[
    ("addresses.created_at", "When the record was created"),
    ("addresses.id", "The user ID"),
    (
        "addresses.last_modified_at",
        "When the record was last modified",
    ),
    ("addresses.user_id", "Foreign Key to test.users"),
    ("empty_table.created_at", "When the record was created"),
    ("empty_table.id", "The auto-incrementing row ID value"),
    (
        "empty_table.last_modified_at",
        "When the record was last modified",
    ),
    ("empty_table.value", "Some random value"),
    ("users.created_at", "When the record was created"),
    ("users.id", "The user ID"),
    (
        "users.last_modified_at",
        "When the record was last modified",
    ),
    ("users.state", "The current state of the user"),
    // deviation 104: the comments in the `columns` of a materialized
    // view
    ("user_addresses.locality", "town, city, etc"),
    ("user_addresses.region", "region, state, province, etc"),
];

/// Comment entries Python lost entirely to the text search name bug
const RECOVERED_COMMENTS: &[(&str, &str)] = &[
    ("custom_english", "Copy of default things"),
    ("custom_german", "Copy of german config"),
    ("custom_default", "Simple copy of the default parser values"),
    ("custom_snowball", "Copied from the snowball template"),
];

/// The objects of the deviations that no test-project object shows
fn outside_items() -> Vec<Item> {
    let item = |id, desc, definition| Item {
        id,
        desc,
        definition,
        dependencies: BTreeSet::new(),
    };
    vec![
        // deviation 33
        item(
            0,
            ObjectType::TextSearch,
            Definition::TextSearch(
                serde_json::from_value(serde_json::json!({
                    "schema": "test",
                    "configurations": [{
                        "name": "urls",
                        "parser": "pg_catalog.default",
                        "mappings": {"URL": ["simple"]},
                    }],
                }))
                .unwrap(),
            ),
        ),
        // deviation 34
        item(
            1,
            ObjectType::Operator,
            Definition::Operator(
                serde_json::from_value(serde_json::json!({
                    "name": "~~~",
                    "schema": "test",
                    "owner": "postgres",
                    "function": "int4um",
                    "left_arg": "NONE",
                    "right_arg": "integer",
                }))
                .unwrap(),
            ),
        ),
        // deviation 35
        item(
            2,
            ObjectType::Operator,
            Definition::Operator(
                serde_json::from_value(serde_json::json!({
                    "name": "<~>",
                    "schema": "Gate Ops",
                    "owner": "postgres",
                    "function": "int4eq",
                    "left_arg": "integer",
                    "right_arg": "integer",
                    "comment": "Quoted schema",
                }))
                .unwrap(),
            ),
        ),
        // deviation 36
        item(
            3,
            ObjectType::Function,
            Definition::Function(
                serde_json::from_value(serde_json::json!({
                    "name": "definer",
                    "schema": "test",
                    "owner": "postgres",
                    "returns": "text",
                    "language": "sql",
                    "security": "DEFINER",
                    "configuration": {
                        "search_path": ["pg_catalog", "$user", "pg_temp"],
                    },
                    "definition": "SELECT current_user::text;",
                }))
                .unwrap(),
            ),
        ),
        item(
            4,
            ObjectType::Procedure,
            Definition::Procedure(
                serde_json::from_value(serde_json::json!({
                    "name": "definer_proc",
                    "schema": "test",
                    "owner": "postgres",
                    "language": "sql",
                    "configuration": {"search_path": ["pg_catalog", "pg_temp"]},
                    "definition": "SELECT 1;",
                }))
                .unwrap(),
            ),
        ),
        // deviation 37
        item(
            5,
            ObjectType::Role,
            Definition::Role(
                serde_json::from_value(serde_json::json!({
                    "name": "app",
                    "settings": [
                        {"search_path": ["$user", "my schema", "public"]},
                        {"application_name": "it's"},
                        {"enable_seqscan": false},
                        {"statement_timeout": 1000},
                    ],
                }))
                .unwrap(),
            ),
        ),
        item(
            6,
            ObjectType::User,
            Definition::User(
                serde_json::from_value(serde_json::json!({
                    "name": "App User",
                    // deviation 89
                    "security_labels": {"dummy": "it's"},
                    "settings": [
                        {"temp_tablespaces": ["a,b"]},
                        {"app.user": "x"},
                    ],
                }))
                .unwrap(),
            ),
        ),
        // deviation 40: a default and a check that call a function
        // that reads the table
        item(
            7,
            ObjectType::Table,
            Definition::Table(
                serde_json::from_value(serde_json::json!({
                    "name": "tickets",
                    "schema": "test",
                    "owner": "postgres",
                    "columns": [
                        {"name": "id", "data_type": "integer"},
                        {"name": "n", "data_type": "integer",
                         "default": "test.next_ticket()"},
                    ],
                    "check_constraints": [
                        {"name": "tickets_n_check",
                         "expression": "(n <= test.next_ticket())"},
                        {"name": "tickets_id_check",
                         "expression": "(id > 0)"},
                    ],
                }))
                .unwrap(),
            ),
        ),
        Item {
            dependencies: [7].into(),
            ..item(
                8,
                ObjectType::Function,
                Definition::Function(
                    serde_json::from_value(serde_json::json!({
                        "name": "next_ticket",
                        "schema": "test",
                        "owner": "postgres",
                        "returns": "integer",
                        "language": "sql",
                        "sql_body": "RETURN (SELECT (COALESCE(max(tickets.n), \
                                     0) + 1) FROM test.tickets)",
                    }))
                    .unwrap(),
                ),
            )
        },
        // deviations 42 and 43
        item(
            9,
            ObjectType::Role,
            Definition::Role(
                serde_json::from_value(serde_json::json!({
                    "name": "Space Owner",
                }))
                .unwrap(),
            ),
        ),
        item(
            10,
            ObjectType::Tablespace,
            Definition::Tablespace(
                serde_json::from_value(serde_json::json!({
                    "name": "Fast Space",
                    "owner": "Space Owner",
                    "location": "/srv/it's",
                    "options": {
                        "seq_page_cost": 1.5,
                        "effective_io_concurrency": 20,
                    },
                    "comment": "It's fast",
                }))
                .unwrap(),
            ),
        ),
        // the index of the primary key is in a tablespace of the
        // project, and the table is not
        item(
            11,
            ObjectType::Tablespace,
            Definition::Tablespace(
                serde_json::from_value(serde_json::json!({
                    "name": "fastdisk",
                    "owner": "Space Owner",
                    "location": "/srv/fastdisk",
                }))
                .unwrap(),
            ),
        ),
        item(
            12,
            ObjectType::Table,
            Definition::Table(
                serde_json::from_value(serde_json::json!({
                    "name": "ledger",
                    "schema": "test",
                    "owner": "postgres",
                    "columns": [{"name": "id", "data_type": "integer"}],
                    "primary_key": ["id"],
                    "index_tablespace": "fastdisk",
                }))
                .unwrap(),
            ),
        ),
        // deviation 46: routine names that have "(" or '"'
        item(
            13,
            ObjectType::Function,
            Definition::Function(
                serde_json::from_value(serde_json::json!({
                    "name": "f(x)",
                    "schema": "test",
                    "owner": "postgres",
                    "parameters": [{"mode": "IN", "data_type": "integer"}],
                    "returns": "integer",
                    "language": "sql",
                    "definition": "SELECT $1;",
                    "comment": "Parentheses",
                }))
                .unwrap(),
            ),
        ),
        item(
            14,
            ObjectType::Function,
            Definition::Function(
                serde_json::from_value(serde_json::json!({
                    "name": "g\"(y",
                    "schema": "test",
                    "owner": "postgres",
                    "parameters": [{"mode": "IN", "data_type": "text"}],
                    "returns": "text",
                    "language": "sql",
                    "definition": "SELECT $1;",
                    "comment": "A quote",
                }))
                .unwrap(),
            ),
        ),
        item(
            15,
            ObjectType::Role,
            Definition::Role(
                serde_json::from_value(serde_json::json!({
                    "name": "fn_caller",
                    "grants": {"functions": {
                        "test.f(x)(integer)": ["EXECUTE"],
                        "test.g\"(y(text)": ["EXECUTE"],
                        "test.z(x)()": ["EXECUTE"],
                    }},
                }))
                .unwrap(),
            ),
        ),
        // deviation 49: an aggregate argument name that needs quotes
        item(
            16,
            ObjectType::Aggregate,
            Definition::Aggregate(
                serde_json::from_value(serde_json::json!({
                    "name": "weird_agg",
                    "schema": "test",
                    "owner": "postgres",
                    "arguments": [
                        {"name": "Weird Arg", "data_type": "integer"},
                        {"name": "plain", "data_type": "integer"},
                    ],
                    "sfunc": "pg_catalog.int4pl",
                    "state_data_type": "integer",
                }))
                .unwrap(),
            ),
        ),
        // deviation 53: no arguments, as pull writes the name
        item(
            17,
            ObjectType::Function,
            Definition::Function(
                serde_json::from_value(serde_json::json!({
                    "name": "z(x)()",
                    "schema": "test",
                    "owner": "fn_owner",
                    "returns": "integer",
                    "language": "sql",
                    "definition": "SELECT 1;",
                }))
                .unwrap(),
            ),
        ),
        // deviation 54: a NOT NULL with no name, as pull writes it, and
        // one with a name
        item(
            18,
            ObjectType::Domain,
            Definition::Domain(
                serde_json::from_value(serde_json::json!({
                    "name": "positive_count",
                    "schema": "test",
                    "owner": "postgres",
                    "data_type": "integer",
                    "check_constraints": [
                        {"nullable": false},
                        {"name": "positive_count_check",
                         "expression": "(VALUE > 0)"},
                    ],
                }))
                .unwrap(),
            ),
        ),
        item(
            19,
            ObjectType::Domain,
            Definition::Domain(
                serde_json::from_value(serde_json::json!({
                    "name": "required_label",
                    "schema": "test",
                    "owner": "postgres",
                    "data_type": "text",
                    "check_constraints": [
                        {"name": "label_required", "nullable": false},
                    ],
                }))
                .unwrap(),
            ),
        ),
        // deviation 61: a NOT NULL with no name after a CHECK with the
        // name that PostgreSQL makes for the NOT NULL
        item(
            20,
            ObjectType::Domain,
            Definition::Domain(
                serde_json::from_value(serde_json::json!({
                    "name": "nn_taken",
                    "schema": "test",
                    "owner": "postgres",
                    "data_type": "integer",
                    "check_constraints": [
                        {"nullable": false},
                        {"name": "nn_taken_not_null",
                         "expression": "(VALUE > 0)"},
                    ],
                }))
                .unwrap(),
            ),
        ),
        // deviation 61: a CHECK with no name before a CHECK with a name
        // that must be quoted, and a NOT NULL last
        item(
            21,
            ObjectType::Domain,
            Definition::Domain(
                serde_json::from_value(serde_json::json!({
                    "name": "quoted_check",
                    "schema": "test",
                    "owner": "postgres",
                    "data_type": "integer",
                    "check_constraints": [
                        {"expression": "(VALUE > 1)"},
                        {"name": "Quoted Check",
                         "expression": "(VALUE > 0)"},
                        {"nullable": false},
                    ],
                }))
                .unwrap(),
            ),
        ),
        // deviation 60: a CHECK on a column, and an empty list of
        // options or parameters
        item(
            22,
            ObjectType::Table,
            Definition::Table(
                serde_json::from_value(serde_json::json!({
                    "name": "gauges",
                    "schema": "test",
                    "owner": "postgres",
                    "columns": [
                        {"name": "ee", "data_type": "integer",
                         "check_constraint": "ee > 0"},
                    ],
                    "storage_parameters": {},
                    "indexes": [{
                        "name": "gauges_ee_idx",
                        "columns": [{"name": "ee"}],
                        "storage_parameters": {},
                    }],
                }))
                .unwrap(),
            ),
        ),
        item(
            23,
            ObjectType::MaterializedView,
            Definition::MaterializedView(
                serde_json::from_value(serde_json::json!({
                    "name": "gauge_totals",
                    "schema": "test",
                    "owner": "postgres",
                    "storage_parameters": {},
                    "query": "SELECT 1 AS n",
                }))
                .unwrap(),
            ),
        ),
        item(
            24,
            ObjectType::ForeignDataWrapper,
            Definition::ForeignDataWrapper(
                serde_json::from_value(serde_json::json!({
                    "name": "empty_fdw",
                    "owner": "postgres",
                    "options": {},
                }))
                .unwrap(),
            ),
        ),
        item(
            25,
            ObjectType::Tablespace,
            Definition::Tablespace(
                serde_json::from_value(serde_json::json!({
                    "name": "empty_space",
                    "owner": "Space Owner",
                    "location": "/srv/empty",
                    "options": {},
                }))
                .unwrap(),
            ),
        ),
        item(
            26,
            ObjectType::UserMapping,
            Definition::UserMapping(
                serde_json::from_value(serde_json::json!({
                    "name": "postgres",
                    "servers": [{"name": "empty_srv", "options": {}}],
                }))
                .unwrap(),
            ),
        ),
        item(
            27,
            ObjectType::Publication,
            Definition::Publication(
                serde_json::from_value(serde_json::json!({
                    "name": "empty_pub",
                    "parameters": {},
                }))
                .unwrap(),
            ),
        ),
        // deviation 64: INCLUDE columns that need quotes
        item(
            28,
            ObjectType::Table,
            Definition::Table(
                serde_json::from_value(serde_json::json!({
                    "name": "covered",
                    "schema": "test",
                    "owner": "postgres",
                    "columns": [
                        {"name": "w", "data_type": "integer"},
                        {"name": "v", "data_type": "text"},
                        {"name": "Has Space", "data_type": "text"},
                    ],
                    "indexes": [{
                        "name": "covered_w",
                        "columns": [{"name": "w"}],
                        "include": ["v", "Has Space"],
                    }],
                }))
                .unwrap(),
            ),
        ),
        // deviation 86: a materialized view query with a `;` at the end
        item(
            29,
            ObjectType::MaterializedView,
            Definition::MaterializedView(
                serde_json::from_value(serde_json::json!({
                    "name": "ended_totals",
                    "schema": "test",
                    "owner": "postgres",
                    "query": "SELECT 1 AS n;\n",
                }))
                .unwrap(),
            ),
        ),
        // deviation 107: a comment on a composite type attribute
        item(
            107,
            ObjectType::Type,
            Definition::Type(
                serde_json::from_value(serde_json::json!({
                    "name": "pair",
                    "schema": "test",
                    "owner": "postgres",
                    "type": "composite",
                    "columns": [
                        {"name": "a", "data_type": "integer"},
                        {"name": "b", "data_type": "text",
                         "comment": "The second"},
                    ],
                }))
                .unwrap(),
            ),
        ),
        // deviation 104
        item(
            30,
            ObjectType::View,
            Definition::View(
                serde_json::from_value(serde_json::json!({
                    "name": "named",
                    "schema": "test",
                    "owner": "postgres",
                    "query": "SELECT 1 AS \"Has Space\"",
                    // deviation 116
                    "columns": [{
                        "name": "Has Space",
                        "comment": "it's spaced",
                        "security_labels": {"dummy": "it's"},
                    }],
                }))
                .unwrap(),
            ),
        ),
        // deviation 113: the security labels of an event trigger
        item(
            31,
            ObjectType::EventTrigger,
            Definition::EventTrigger(
                serde_json::from_value(serde_json::json!({
                    "name": "Labeled Trigger",
                    "event": "sql_drop",
                    "function": "test.on_drop()",
                    "security_labels": {"dummy": "secret"},
                }))
                .unwrap(),
            ),
        ),
        // deviation 144: a child that inherits the separate default of
        // tickets
        Item {
            dependencies: [7].into(),
            ..item(
                34,
                ObjectType::Table,
                Definition::Table(
                    serde_json::from_value(serde_json::json!({
                        "name": "ticket_stubs",
                        "schema": "test",
                        "owner": "postgres",
                        "parents": ["test.tickets"],
                    }))
                    .unwrap(),
                ),
            )
        },
        // deviation 145
        item(
            32,
            ObjectType::Table,
            Definition::Table(
                serde_json::from_value(serde_json::json!({
                    "name": "periods",
                    "schema": "test",
                    "owner": "postgres",
                    "columns": [
                        {"name": "y", "data_type": "integer"},
                        {"name": "m", "data_type": "integer"},
                    ],
                    "partition": {"type": "RANGE", "columns": ["y", "m"]},
                    "partitions": [{
                        "name": "periods_2020",
                        "schema": "test",
                        "for_values_from": [2020, "MINVALUE"],
                        "for_values_to": [2021, 1],
                    }],
                }))
                .unwrap(),
            ),
        ),
        item(
            33,
            ObjectType::Table,
            Definition::Table(
                serde_json::from_value(serde_json::json!({
                    "name": "flags",
                    "schema": "test",
                    "owner": "postgres",
                    "columns": [{"name": "f", "data_type": "boolean"}],
                    "partition": {"type": "LIST", "columns": ["f"]},
                    "partitions": [{
                        "name": "flags_unset",
                        "schema": "test",
                        "for_values_in": [null, false],
                    }],
                }))
                .unwrap(),
            ),
        ),
    ]
}

/// (desc, tag, defns) of the setting entries of the roles and users
/// that [`outside_items`] give, in the order of the build
const OUTSIDE_SETTINGS: &[(&str, &str, &[&str])] = &[
    // deviation 37: each element of a list setting is its own string
    // constant. The Python wrote each element bare, which does not
    // parse for `$user` or a name with a space
    (
        "ROLE",
        "app",
        &[
            "ALTER ROLE app SET search_path TO '$user', 'my schema', \
             'public';\n",
            "ALTER ROLE app SET application_name TO $$it's$$;\n",
            "ALTER ROLE app SET enable_seqscan TO False;\n",
            "ALTER ROLE app SET statement_timeout TO 1000;\n",
        ],
    ),
    (
        "USER",
        "App User",
        &[
            "ALTER USER \"App User\" SET temp_tablespaces TO 'a,b';\n",
            // deviation 48: the name is quoted as pg_dumpall quotes it
            "ALTER USER \"App User\" SET \"app.user\" TO 'x';\n",
        ],
    ),
];

/// (desc, namespace, tag, defn, drop) of the corrected entries that
/// [`outside_items`] give
const OUTSIDE_CORRECTED: &[(&str, &str, &str, &str, &str)] = &[
    // deviation 33: a token type as PostgreSQL reads one. The Python
    // rendered no mappings, and a quoted "URL" names no token type
    (
        "TEXT SEARCH CONFIGURATION",
        "test",
        "urls",
        "CREATE TEXT SEARCH CONFIGURATION test.urls (PARSER = \
         pg_catalog.default); ALTER TEXT SEARCH CONFIGURATION test.urls \
         ADD MAPPING FOR url WITH simple;\n",
        "DROP TEXT SEARCH CONFIGURATION IF EXISTS test.urls;\n",
    ),
    // deviation 34: NONE is no argument. The Python rendered `LEFTARG
    // = NONE`, which names no type
    (
        "OPERATOR",
        "test",
        "~~~",
        "CREATE OPERATOR test.~~~ (PROCEDURE = int4um, RIGHTARG = \
         integer);\n",
        "DROP OPERATOR test.~~~ (NONE, integer);\n",
    ),
    // deviation 35: the schema of an operator is quoted. The Python
    // wrote it bare, which does not parse for a name that needs quotes
    (
        "OPERATOR",
        "Gate Ops",
        "<~>",
        "CREATE OPERATOR \"Gate Ops\".<~> (PROCEDURE = int4eq, LEFTARG = \
         integer, RIGHTARG = integer);\n",
        "DROP OPERATOR \"Gate Ops\".<~> (integer, integer);\n",
    ),
    (
        "COMMENT",
        "Gate Ops",
        "<~>",
        "COMMENT ON OPERATOR \"Gate Ops\".<~> (integer, integer) IS \
         $$Quoted schema$$;\n;\n",
        "",
    ),
    // deviation 36: each element of a list setting is its own string
    // constant. The Python rendered a list as ARRAY[...], which SET
    // does not parse, and a string with commas as one name
    (
        "FUNCTION",
        "test",
        "definer",
        "CREATE FUNCTION test.definer() RETURNS text LANGUAGE sql SECURITY \
         DEFINER SET search_path = 'pg_catalog', '$user', 'pg_temp' AS \
         $$\nSELECT current_user::text;\n$$;\n",
        "DROP FUNCTION test.definer();\n",
    ),
    (
        "PROCEDURE",
        "test",
        "definer_proc",
        "CREATE PROCEDURE test.definer_proc() LANGUAGE sql SET search_path \
         = 'pg_catalog', 'pg_temp' AS $$\nSELECT 1;\n$$;\n",
        "DROP PROCEDURE test.definer_proc();\n",
    ),
    // deviation 40: the default and the check that call a function
    // that reads the table are their own entries, as pg_dump writes
    // them. The Python wrote them in CREATE TABLE, which failed,
    // because the function comes after the table. The check that calls
    // no function stays in CREATE TABLE
    (
        "TABLE",
        "test",
        "tickets",
        "CREATE TABLE test.tickets ( id integer, n integer, CONSTRAINT \
         tickets_id_check CHECK ((id > 0)) );\n",
        "DROP TABLE IF EXISTS test.tickets;\n",
    ),
    (
        "DEFAULT",
        "test",
        "tickets n",
        "ALTER TABLE ONLY test.tickets ALTER COLUMN n SET DEFAULT \
         test.next_ticket();\n",
        "ALTER TABLE ONLY test.tickets ALTER COLUMN n DROP DEFAULT;\n",
    ),
    // deviation 144: the child gets its own DEFAULT entry for the
    // default that it inherits, as pg_dump writes it. The Python wrote
    // none, and the child, created before the entry of tickets, had no
    // default
    (
        "DEFAULT",
        "test",
        "ticket_stubs n",
        "ALTER TABLE ONLY test.ticket_stubs ALTER COLUMN n SET DEFAULT \
         test.next_ticket();\n",
        "ALTER TABLE ONLY test.ticket_stubs ALTER COLUMN n DROP DEFAULT;\n",
    ),
    (
        "CHECK CONSTRAINT",
        "test",
        "tickets tickets_n_check",
        "ALTER TABLE test.tickets ADD CONSTRAINT tickets_n_check CHECK ((n \
         <= test.next_ticket()));\n",
        "ALTER TABLE test.tickets DROP CONSTRAINT IF EXISTS \
         tickets_n_check;\n",
    ),
    // deviation 43: the owner is an identifier and the location a
    // string constant. The Python wrote both bare, which does not
    // parse for a location or for a name that needs quotes
    (
        "TABLESPACE",
        "",
        "Fast Space",
        "CREATE TABLESPACE \"Fast Space\" OWNER \"Space Owner\" LOCATION \
         $$/srv/it's$$ WITH (seq_page_cost=1.5,effective_io_concurrency=20);\n",
        "DROP TABLESPACE IF EXISTS \"Fast Space\";\n",
    ),
    (
        "COMMENT",
        "",
        "Fast Space",
        "COMMENT ON TABLESPACE \"Fast Space\" IS $$It's fast$$;\n;\n",
        "",
    ),
    // deviation 46: a "(" in a routine name is part of the name. The
    // Python split the name at the first "(", which named a function
    // that does not exist
    (
        "FUNCTION",
        "test",
        "f(x)",
        "CREATE FUNCTION test.\"f(x)\"(IN integer) RETURNS integer \
         LANGUAGE sql AS $$\nSELECT $1;\n$$;\n",
        "DROP FUNCTION test.\"f(x)\"(IN integer);\n",
    ),
    (
        "COMMENT",
        "test",
        "f(x)",
        // deviation 142: the comment names the signature
        "COMMENT ON FUNCTION test.\"f(x)\"(IN integer) IS \
         $$Parentheses$$;\n;\n",
        "",
    ),
    (
        "ACL",
        "test",
        "FUNCTION f(x)(integer)",
        "GRANT EXECUTE ON FUNCTION test.\"f(x)\"(integer) TO fn_caller;\n",
        "",
    ),
    (
        "FUNCTION",
        "test",
        "g\"(y",
        "CREATE FUNCTION test.\"g\"\"(y\"(IN text) RETURNS text \
         LANGUAGE sql AS $$\nSELECT $1;\n$$;\n",
        "DROP FUNCTION test.\"g\"\"(y\"(IN text);\n",
    ),
    (
        "COMMENT",
        "test",
        "g\"(y",
        // deviation 142: the comment names the signature
        "COMMENT ON FUNCTION test.\"g\"\"(y\"(IN text) IS \
         $$A quote$$;\n;\n",
        "",
    ),
    (
        "ACL",
        "test",
        "FUNCTION g\"(y(text)",
        "GRANT EXECUTE ON FUNCTION test.\"g\"\"(y\"(text) TO fn_caller;\n",
        "",
    ),
    // deviation 53: the routine that the grant comes after
    (
        "FUNCTION",
        "test",
        "z(x)()",
        "CREATE FUNCTION test.\"z(x)\"() RETURNS integer LANGUAGE sql AS \
         $$\nSELECT 1;\n$$;\n",
        "DROP FUNCTION test.\"z(x)\"();\n",
    ),
    // deviation 49: an aggregate argument name is an identifier. The
    // Python wrote it bare, which does not parse for a name that needs
    // quotes
    (
        "AGGREGATE",
        "test",
        "weird_agg",
        "CREATE AGGREGATE test.weird_agg (IN \"Weird Arg\" integer, IN plain \
         integer) (SFUNC = pg_catalog.int4pl, STYPE = integer);\n",
        "DROP AGGREGATE test.weird_agg (IN \"Weird Arg\" integer, IN plain \
         integer);\n",
    ),
    // deviation 48: the settings of the database and of a role in the
    // database are one DATABASE PROPERTIES entry, as pg_dump writes
    // it. The Python had no place for them. Deviation 93: the
    // connection limit and IS_TEMPLATE come first
    (
        "DATABASE PROPERTIES",
        "",
        "outside",
        "ALTER DATABASE outside CONNECTION LIMIT = 5;\n\
         ALTER DATABASE outside IS_TEMPLATE = true;\n\
         ALTER DATABASE outside SET search_path TO '$user', 'my schema';\n\
         ALTER DATABASE outside SET work_mem TO '64MB';\n\
         ALTER DATABASE outside SET \"app.user\" TO 'a';\n\
         ALTER DATABASE outside SET \"app.\"\"q\" TO 'b';\n\
         ALTER ROLE \"App User\" IN DATABASE outside SET enable_seqscan \
         TO False;\n",
        "",
    ),
    // deviation 54: CONSTRAINT only with a name, as pg_dump writes it.
    // The Python wrote `CONSTRAINT NOT NULL`, which does not parse
    (
        "DOMAIN",
        "test",
        "positive_count",
        "CREATE DOMAIN test.positive_count AS integer NOT NULL CONSTRAINT \
         positive_count_check CHECK ((VALUE > 0));\n",
        "DROP DOMAIN IF EXISTS test.positive_count;\n",
    ),
    (
        "DOMAIN",
        "test",
        "required_label",
        "CREATE DOMAIN test.required_label AS text CONSTRAINT \
         label_required NOT NULL;\n",
        "DROP DOMAIN IF EXISTS test.required_label;\n",
    ),
    // deviation 61: the NOT NULL first, then the constraints with a
    // name, then the CHECKs with no name. A NOT NULL with no name has
    // its name when PostgreSQL adds a number to it, and a name is
    // quoted. The Python wrote the constraints in the order of the
    // project and the names bare
    (
        "DOMAIN",
        "test",
        "nn_taken",
        "CREATE DOMAIN test.nn_taken AS integer CONSTRAINT \
         nn_taken_not_null1 NOT NULL CONSTRAINT nn_taken_not_null CHECK \
         ((VALUE > 0));\n",
        "DROP DOMAIN IF EXISTS test.nn_taken;\n",
    ),
    (
        "DOMAIN",
        "test",
        "quoted_check",
        "CREATE DOMAIN test.quoted_check AS integer NOT NULL CONSTRAINT \
         \"Quoted Check\" CHECK ((VALUE > 0)) CHECK ((VALUE > 1));\n",
        "DROP DOMAIN IF EXISTS test.quoted_check;\n",
    ),
    // deviation 58: the comment of the database is a COMMENT entry
    // with the tag `DATABASE name`, as pg_dump writes it. The Python
    // had no place for it
    (
        "COMMENT",
        "",
        "DATABASE outside",
        "COMMENT ON DATABASE outside IS $$it's outside$$;\n",
        "",
    ),
    // deviation 89: the security labels of an object are a SECURITY
    // LABEL entry after it, and a user is named as a ROLE. The entry of
    // the database has the tag `DATABASE name`, as pg_dump writes it.
    // The Python had no place for them
    (
        "SECURITY LABEL",
        "",
        "App User",
        "SECURITY LABEL FOR dummy ON ROLE \"App User\" IS $$it's$$;\n",
        "",
    ),
    (
        "SECURITY LABEL",
        "",
        "DATABASE outside",
        "SECURITY LABEL FOR \"My Provider\" ON DATABASE outside IS \
         $$secret$$;\n",
        "",
    ),
    // deviation 113: the security label entry of an event trigger is
    // tagged `EVENT TRIGGER name`, as pg_dump tags it, so that
    // pg_restore runs it after the trigger
    (
        "SECURITY LABEL",
        "",
        "EVENT TRIGGER Labeled Trigger",
        "SECURITY LABEL FOR dummy ON EVENT TRIGGER \"Labeled Trigger\" IS \
         $$secret$$;\n",
        "",
    ),
    // deviation 60: a CHECK on a column is a CHECK of the table with
    // its name, in parentheses, as the grammar needs them, and an empty
    // list of storage parameters, options or parameters is no list.
    // The Python wrote `CHECK ee > 0`, `WITH ()` and `OPTIONS ()`,
    // which do not parse
    (
        "TABLE",
        "test",
        "gauges",
        "CREATE TABLE test.gauges ( ee integer, CONSTRAINT \
         gauges_ee_check CHECK (ee > 0) );\n",
        "DROP TABLE IF EXISTS test.gauges;\n",
    ),
    (
        "INDEX",
        "test",
        "gauges_ee_idx",
        "CREATE INDEX gauges_ee_idx ON test.gauges ( ee );\n",
        "DROP INDEX IF EXISTS test.gauges_ee_idx;\n",
    ),
    (
        "MATERIALIZED VIEW",
        "test",
        "gauge_totals",
        "CREATE MATERIALIZED VIEW test.gauge_totals AS SELECT 1 AS n;\n",
        "DROP MATERIALIZED VIEW IF EXISTS test.gauge_totals;\n",
    ),
    (
        "FOREIGN DATA WRAPPER",
        "",
        "empty_fdw",
        "CREATE FOREIGN DATA WRAPPER empty_fdw NO HANDLER NO VALIDATOR;\n",
        "DROP FOREIGN DATA WRAPPER IF EXISTS empty_fdw;\n",
    ),
    (
        "TABLESPACE",
        "",
        "empty_space",
        "CREATE TABLESPACE empty_space OWNER \"Space Owner\" LOCATION \
         '/srv/empty';\n",
        "DROP TABLESPACE IF EXISTS empty_space;\n",
    ),
    (
        "USER MAPPING",
        "",
        "postgres",
        "CREATE USER MAPPING FOR postgres SERVER empty_srv;\n",
        "DROP USER MAPPING IF EXISTS FOR postgres SERVER empty_srv;\n",
    ),
    (
        "PUBLICATION",
        "",
        "empty_pub",
        "CREATE PUBLICATION empty_pub;\n",
        "DROP PUBLICATION IF EXISTS empty_pub;\n",
    ),
    // deviation 64: an INCLUDE column is an identifier. The Python
    // wrote it bare, which does not parse for a name that needs quotes
    (
        "INDEX",
        "test",
        "covered_w",
        "CREATE INDEX covered_w ON test.covered ( w ) INCLUDE (v, \"Has \
         Space\");\n",
        "DROP INDEX IF EXISTS test.covered_w;\n",
    ),
    // deviation 86: a materialized view query has no `;` at the end.
    // The Python wrote the query as it is, thus a query with a `;`
    // rendered `;;`, which is an empty statement after the view
    (
        "MATERIALIZED VIEW",
        "test",
        "ended_totals",
        "CREATE MATERIALIZED VIEW test.ended_totals AS SELECT 1 AS n;\n",
        "DROP MATERIALIZED VIEW IF EXISTS test.ended_totals;\n",
    ),
    // deviation 107: a composite type attribute comment is a COMMENT
    // entry. The Python had no field for it
    (
        "COMMENT",
        "test",
        "pair.b",
        "COMMENT ON COLUMN test.pair.b IS $$The second$$;\n;\n",
        "",
    ),
    // deviation 104: a comment in the `columns` of a view or a
    // materialized view is a COMMENT entry after it, tagged as the
    // comment of a table column is. The Python did not render it
    (
        "COMMENT",
        "test",
        "named.Has Space",
        "COMMENT ON COLUMN test.named.\"Has Space\" IS $$it's \
         spaced$$;\n;\n",
        "",
    ),
    // deviation 116: the labels in the `columns` of a view or a
    // materialized view are a SECURITY LABEL entry after the view, as
    // those of a table column. The Python did not render them
    (
        "SECURITY LABEL",
        "test",
        "named.Has Space",
        "SECURITY LABEL FOR dummy ON COLUMN test.named.\"Has Space\" IS \
         $$it's$$;\n",
        "",
    ),
    // deviation 145: a bound of a multi-column key is its values, and
    // a NULL value is NULL. The Python rendered `ARRAY[2020, 1]`
    (
        "TABLE",
        "test",
        "periods_2020",
        "CREATE TABLE test.periods_2020 PARTITION OF test.periods FOR \
         VALUES FROM (2020, MINVALUE) TO (2021, 1);\n",
        "DROP TABLE IF EXISTS test.periods_2020;\n",
    ),
    (
        "TABLE",
        "test",
        "flags_unset",
        "CREATE TABLE test.flags_unset PARTITION OF test.flags FOR VALUES \
         IN (null, False);\n",
        "DROP TABLE IF EXISTS test.flags_unset;\n",
    ),
];

/// The settings of the database for deviation 48, its comment for
/// deviation 58, its security labels for deviation 89, and its
/// properties for deviation 93
fn outside_settings() -> project::DatabaseSettings {
    let setting =
        |value: serde_json::Value| serde_json::from_value(value).unwrap();
    project::DatabaseSettings {
        comment: Some(String::from("it's outside")),
        security_labels: Some(
            [(String::from("My Provider"), String::from("secret"))].into(),
        ),
        connection_limit: Some(5),
        is_template: Some(true),
        database: vec![
            setting(
                serde_json::json!({"search_path": ["$user", "my schema"]}),
            ),
            setting(serde_json::json!({"work_mem": "64MB"})),
            setting(serde_json::json!({"app.user": "a"})),
            // a double quote in the name is doubled
            setting(serde_json::json!({"app.\"q": "b"})),
        ],
        roles: [(
            String::from("App User"),
            vec![setting(serde_json::json!({"enable_seqscan": false}))],
        )]
        .into(),
    }
}

/// Deviation 42: (desc, tag) of the entries that [`outside_items`]
/// give that have no owner. pg_restore cannot set the owner of a
/// tablespace; the CREATE names it.
const OUTSIDE_OWNERLESS: &[(&str, &str)] =
    &[("TABLESPACE", "Fast Space"), ("COMMENT", "Fast Space")];

fn build_archive() -> libpgdump::Dump {
    let project = project::load(Path::new("test-project")).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("build.dump");
    build::build(&project, &path).unwrap();
    libpgdump::load(&path).unwrap()
}

#[test]
fn matches_python_build_output() {
    let dump = build_archive();
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "fixtures/python-build-entries.json"
    ))
    .unwrap();

    let deviations: BTreeSet<Key> = DEVIATIONS
        .iter()
        .map(|(d, n, t)| entry_key(d, n, t))
        .collect();

    // full entry tuples (desc, ns, tag, owner, defn, drop, tablespace),
    // excluding deviant entries by key — compared as sorted multisets
    // so duplicate (desc, ns, tag) keys (e.g. two COMMENT ''.'test'
    // entries) stay distinct
    let rust_tuples: Vec<(Key, String, String, String, Option<String>)> = dump
        .entries()
        .iter()
        .map(|e| {
            (
                entry_key(
                    e.desc.as_str(),
                    e.namespace.as_deref().unwrap_or_default(),
                    e.tag.as_deref().unwrap_or_default(),
                ),
                e.owner.clone().unwrap_or_default(),
                e.defn.clone().unwrap_or_default(),
                e.drop_stmt.clone().unwrap_or_default(),
                e.tablespace.clone(),
            )
        })
        .collect();

    let mut expected: Vec<_> = fixture
        .as_array()
        .unwrap()
        .iter()
        .map(|py| {
            let key = entry_key(
                py["desc"].as_str().unwrap(),
                py["namespace"].as_str().unwrap(),
                py["tag"].as_str().unwrap(),
            );
            // deviation 38: no owner for a role, a user or a group
            let owner =
                if OWNERLESS.iter().any(|(d, n, t)| entry_key(d, n, t) == key)
                {
                    String::new()
                } else {
                    py["owner"].as_str().unwrap().to_string()
                };
            (
                key,
                owner,
                py["defn"].as_str().unwrap().to_string(),
                // deviation 18: Python stored a bare ";" for an entry
                // with nothing to drop, which made pg_restore attempt
                // an owner statement it cannot build for a COMMENT
                match py["drop_stmt"].as_str().unwrap() {
                    ";\n" => String::new(),
                    other => other.to_string(),
                },
                py["tablespace"].as_str().map(String::from),
            )
        })
        .filter(|(key, ..)| !deviations.contains(key))
        .collect();
    expected.sort();
    let mut actual: Vec<_> = rust_tuples
        .iter()
        .filter(|(key, ..)| {
            // exclude the corrected/recovered entries from the exact
            // comparison; asserted separately below. ACL entries are
            // new in the Rust build (Python never emitted them)
            key.0 != "ACL"
                // deviation 14: Python rendered foreign keys inline in
                // CREATE TABLE, so it emitted no FK CONSTRAINT entries
                && key.0 != "FK CONSTRAINT"
                // deviation 118: the fixture has no entries for the
                // table data in dml/ or the restart of the identity
                // of its table; asserted in builds_table_data
                && key.0 != "TABLE DATA"
                && key.0 != "SEQUENCE SET"
                && !CORRECTED
                    .iter()
                    .any(|(d, n, t, _)| &entry_key(d, n, t) == key)
                && !CORRECTED_DROPS
                    .iter()
                    .any(|(d, n, t, _)| &entry_key(d, n, t) == key)
                && !RECOVERED_COMMENTS
                    .iter()
                    .any(|(tag, _)| key == &entry_key("COMMENT", "test", tag))
                && !NEW_COLUMN_COMMENTS
                    .iter()
                    .any(|(tag, _)| key == &entry_key("COMMENT", "test", tag))
        })
        .cloned()
        .collect();
    actual.sort();
    assert_eq!(actual, expected, "non-deviant entries differ");

    // deviation 17: the three types whose owner statement pg_restore
    // builds from the stored drop statement carry no IF EXISTS
    for (desc, namespace, tag, expected_drop) in CORRECTED_DROPS {
        let key = entry_key(desc, namespace, tag);
        let drop = rust_tuples
            .iter()
            .find(|(k, ..)| k == &key)
            .map(|(_, _, _, drop, _)| drop.as_str())
            .unwrap_or_else(|| {
                panic!("missing entry {key:?} in Rust archive")
            });
        assert_eq!(drop, *expected_drop, "{key:?} drop statement");
        assert!(
            !drop.contains("IF EXISTS"),
            "{key:?} drop statement still carries IF EXISTS"
        );
    }

    // deviation 38: pg_restore fails on the owner of a role, a user or
    // a group, so their entries have none
    for (desc, namespace, tag) in OWNERLESS {
        let key = entry_key(desc, namespace, tag);
        let (_, owner, ..) = rust_tuples
            .iter()
            .find(|(k, ..)| k == &key)
            .unwrap_or_else(|| panic!("missing entry {key:?}"));
        assert_eq!(owner, "", "{key:?} has an owner");
    }

    // deviation 18: an entry with nothing to drop stores nothing
    for (key, _, _, drop, _) in &rust_tuples {
        assert_ne!(drop, ";\n", "{key:?} stores a bare drop statement");
    }

    // the deviant entries must appear in their corrected forms
    for (desc, namespace, tag, fragment) in CORRECTED {
        let key = entry_key(desc, namespace, tag);
        let defn = rust_tuples
            .iter()
            .find(|(k, ..)| k == &key)
            .map(|(_, _, defn, ..)| defn.as_str())
            .unwrap_or_else(|| {
                panic!("missing corrected entry {key:?} in Rust archive")
            });
        assert!(
            defn.contains(fragment),
            "{key:?} defn missing {fragment:?}: {defn}"
        );
    }

    // deviation 86: the materialized view query has one `;` at the end
    let key = entry_key("MATERIALIZED VIEW", "test", "user_addresses");
    let defn = rust_tuples
        .iter()
        .find(|(k, ..)| k == &key)
        .map(|(_, _, defn, ..)| defn.as_str())
        .unwrap();
    assert!(defn.ends_with("ON b.user_id = a.id;\n"), "{defn}");

    // deviation 95: the view query has one `;` at the end
    let key = entry_key("VIEW", "test", "user_addresses");
    let defn = rust_tuples
        .iter()
        .find(|(k, ..)| k == &key)
        .map(|(_, _, defn, ..)| defn.as_str())
        .unwrap();
    assert!(defn.ends_with("country = 'US';\n"), "{defn}");

    // comments Python lost to the text search tag bug
    for (tag, comment) in RECOVERED_COMMENTS {
        let key = entry_key("COMMENT", "test", tag);
        let defn = rust_tuples
            .iter()
            .find(|(k, ..)| k == &key)
            .map(|(_, _, defn, ..)| defn.as_str())
            .unwrap_or_else(|| panic!("missing recovered comment {key:?}"));
        assert!(defn.contains(comment), "{key:?} missing comment text");
    }

    // column comments Python's build.py dropped entirely (data loss)
    for (tag, comment) in NEW_COLUMN_COMMENTS {
        let key = entry_key("COMMENT", "test", tag);
        let defn = rust_tuples
            .iter()
            .find(|(k, ..)| k == &key)
            .map(|(_, _, defn, ..)| defn.as_str())
            .unwrap_or_else(|| panic!("missing column comment {key:?}"));
        assert!(defn.contains(comment), "{key:?} missing comment text");
    }

    // deviation 14: foreign keys are their own entries now, named and
    // ordered after every table so a circular reference can restore
    let fk = rust_tuples
        .iter()
        .find(|(key, ..)| key.0 == "FK CONSTRAINT")
        .expect("missing FK CONSTRAINT entry");
    assert_eq!(
        fk.0,
        entry_key("FK CONSTRAINT", "test", "addresses addresses_user_id")
    );
    assert_eq!(
        fk.2,
        "ALTER TABLE ONLY test.addresses ADD CONSTRAINT addresses_user_id \
         FOREIGN KEY (user_id) REFERENCES test.users (id) ON DELETE CASCADE \
         ON UPDATE CASCADE;\n"
    );
    assert_eq!(
        fk.3,
        "ALTER TABLE ONLY test.addresses DROP CONSTRAINT IF EXISTS \
         addresses_user_id;\n"
    );

    // the developers group's grant emits an ACL entry, which the
    // Python build never did
    let acl = rust_tuples
        .iter()
        .find(|(key, ..)| key.0 == "ACL")
        .expect("missing ACL entry");
    assert_eq!(acl.0, entry_key("ACL", "public", "TABLE empty_table"));
    assert_eq!(
        acl.2,
        "GRANT SELECT, INSERT, DELETE, UPDATE ON TABLE \
         public.empty_table TO developers;\n"
    );

    // 60 Python entries + 4 recovered text search comments + 14 new
    // column comments (2 of deviation 104) + 1 ACL + 1 FK CONSTRAINT
    // (deviation 14) + 1 TABLE DATA and 1 SEQUENCE SET (deviation
    // 118) - 1 create: false role
    assert_eq!(dump.entries().len(), 81);
}

/// The deviations that no test-project object shows, asserted on a
/// project of the objects that [`outside_items`] give
#[test]
fn corrects_objects_outside_the_test_project() {
    let project = project::Project {
        name: "outside".into(),
        superuser: "postgres".into(),
        default_schema: "public".into(),
        path: std::path::PathBuf::new(),
        settings: outside_settings(),
        inventory: outside_items(),
    };
    let output = build::assemble(&project).unwrap();
    for (desc, namespace, tag, defn, drop) in OUTSIDE_CORRECTED {
        let entry = output
            .dump
            .entries()
            .iter()
            .find(|e| {
                e.desc.as_str() == *desc
                    && e.namespace.as_deref().unwrap_or_default() == *namespace
                    && e.tag.as_deref().unwrap_or_default() == *tag
            })
            .unwrap_or_else(|| panic!("missing entry {desc} {tag}"));
        assert_eq!(entry.defn.as_deref(), Some(*defn), "{desc} {tag} defn");
        assert_eq!(
            entry.drop_stmt.as_deref().unwrap_or_default(),
            *drop,
            "{desc} {tag} drop"
        );
    }
    // deviation 40: the separate default and check come after the
    // function, and the function after the table
    let id = |desc: &str, tag: &str| {
        output
            .dump
            .entries()
            .iter()
            .find(|e| e.desc.as_str() == desc && e.tag.as_deref() == Some(tag))
            .map(|e| (e.dump_id, e.dependencies.clone()))
            .unwrap_or_else(|| panic!("missing entry {desc} {tag}"))
    };
    let (table, _) = id("TABLE", "tickets");
    let (function, function_deps) = id("FUNCTION", "next_ticket");
    assert_eq!(function_deps, [table]);
    // deviation 53: the grant on a routine with no parameters whose
    // name ends in its argument list comes after the routine, and has
    // the owner of the routine
    let (routine, _) = id("FUNCTION", "z(x)()");
    let acl = output
        .dump
        .entries()
        .iter()
        .find(|e| {
            e.desc.as_str() == "ACL"
                && e.tag.as_deref() == Some("FUNCTION z(x)()")
        })
        .expect("missing entry ACL FUNCTION z(x)()");
    assert_eq!(acl.dependencies, [routine]);
    assert_eq!(acl.owner.as_deref(), Some("fn_owner"));
    for (desc, tag) in [
        ("DEFAULT", "tickets n"),
        ("CHECK CONSTRAINT", "tickets tickets_n_check"),
    ] {
        let (_, mut deps) = id(desc, tag);
        deps.sort_unstable();
        assert_eq!(deps, [table, function], "{desc} {tag} dependencies");
    }
    // deviation 144: the DEFAULT entry of the child comes after the
    // child and the function
    let (stubs, _) = id("TABLE", "ticket_stubs");
    let (_, mut deps) = id("DEFAULT", "ticket_stubs n");
    deps.sort_unstable();
    assert_eq!(deps, [function, stubs], "ticket_stubs n dependencies");
    for (desc, tag, defns) in OUTSIDE_SETTINGS {
        let settings: Vec<&str> = output
            .dump
            .entries()
            .iter()
            .filter(|e| {
                e.desc.as_str() == *desc && e.tag.as_deref() == Some(*tag)
            })
            .filter_map(|e| e.defn.as_deref())
            .filter(|defn| defn.starts_with("ALTER "))
            .collect();
        assert_eq!(settings, *defns, "{desc} {tag} settings");
    }
    for (desc, tag) in OUTSIDE_OWNERLESS {
        let entry = output
            .dump
            .entries()
            .iter()
            .find(|e| {
                e.desc.as_str() == *desc && e.tag.as_deref() == Some(*tag)
            })
            .unwrap_or_else(|| panic!("missing entry {desc} {tag}"));
        assert_eq!(
            entry.owner.as_deref().unwrap_or_default(),
            "",
            "{desc} {tag} has an owner"
        );
    }
    // libpgdump sorts a tablespace after the roles and before the
    // other entries (deviations 44 and 45 are retired)
    let mut dump = output.dump;
    dump.sort_entries();
    let position = |desc: &str, tag: &str| {
        dump.entries()
            .iter()
            .position(|e| {
                e.desc.as_str() == desc && e.tag.as_deref() == Some(tag)
            })
            .unwrap_or_else(|| panic!("missing entry {desc} {tag}"))
    };
    assert!(
        position("ROLE", "Space Owner") < position("TABLESPACE", "Fast Space"),
        "the tablespace comes before its owner"
    );
    // the CREATE TABLE makes the index of the primary key in the
    // tablespace
    assert!(
        position("TABLESPACE", "fastdisk") < position("TABLE", "ledger"),
        "the table comes before its index tablespace"
    );
}

/// The CSV file in test-project/dml becomes the TABLE DATA entry of
/// its table, with the rows in COPY text format (deviation 118)
#[test]
fn builds_table_data() {
    let dump = build_archive();
    let entry = dump
        .lookup_entry(&libpgdump::ObjectType::TableData, "test", "empty_table")
        .expect("missing TABLE DATA entry");
    assert_eq!(
        entry.copy_stmt.as_deref(),
        Some(
            "COPY test.empty_table (id, created_at, last_modified_at, \
             value) FROM stdin;\n"
        )
    );
    let rows: Vec<&str> =
        dump.table_data("test", "empty_table").unwrap().collect();
    assert_eq!(rows[0], "1\t2019-11-11 11:11:11Z\t\\N\tfoo");
    assert_eq!(rows.len(), 3);
    let data = dump.entry_data(entry.dump_id).expect("missing data");
    assert!(data.ends_with(b"\\.\n\n\n"), "no end-of-data marker");
    // the identity of the id column restarts after the largest id
    let restart = dump
        .lookup_entry(
            &libpgdump::ObjectType::SequenceSet,
            "test",
            "empty_table_id_seq",
        )
        .expect("missing SEQUENCE SET entry");
    assert_eq!(
        restart.defn.as_deref(),
        Some("ALTER TABLE test.empty_table ALTER COLUMN id RESTART WITH 4;\n")
    );
}

/// Deviation 118: a CSV value with a tab and a newline keeps them as
/// COPY escapes in the archive, so a restore gives the original value.
/// A CSV file with only a header row and an empty CSV file give no
/// entry.
#[test]
fn builds_escaped_and_empty_table_data() {
    let dir = tempfile::tempdir().unwrap();
    let table = |name: &str| {
        format!(
            "name: {name}\nschema: test\nowner: postgres\ncolumns:\n\
             - name: id\n  data_type: integer\n\
             - name: value\n  data_type: text\n"
        )
    };
    let files = [
        ("project.yaml", "name: dml\n".to_string()),
        ("schemata/test.yaml", "name: test\nowner: postgres\n".into()),
        ("tables/test/escaped.yaml", table("escaped")),
        ("tables/test/header_only.yaml", table("header_only")),
        ("tables/test/no_header.yaml", table("no_header")),
        ("dml/test/escaped.csv", "id,value\n1,\"a\tb\nc\"\n".into()),
        ("dml/test/header_only.csv", "id,value\n".into()),
        ("dml/test/no_header.csv", String::new()),
    ];
    for (file, text) in files {
        let path = dir.path().join(file);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    let project = project::load(dir.path()).unwrap();
    let path = dir.path().join("build.dump");
    build::build(&project, &path).unwrap();
    let dump = libpgdump::load(&path).unwrap();
    let rows: Vec<&str> =
        dump.table_data("test", "escaped").unwrap().collect();
    assert_eq!(rows, ["1\ta\\tb\\nc"]);
    let entry = |table| {
        dump.lookup_entry(&libpgdump::ObjectType::TableData, "test", table)
    };
    assert!(
        entry("header_only").is_none(),
        "a header-only CSV gives data"
    );
    assert!(entry("no_header").is_none(), "an empty CSV gives data");
}

#[test]
fn records_inventory_dependency_edges() {
    let dump = build_archive();
    let by_id: BTreeMap<i32, String> = dump
        .entries()
        .iter()
        .map(|e| {
            (
                e.dump_id,
                format!(
                    "{}:{}",
                    e.desc.as_str(),
                    e.tag.as_deref().unwrap_or_default()
                ),
            )
        })
        .collect();
    let mut edges: Vec<String> = dump
        .entries()
        .iter()
        .filter(|e| {
            !e.dependencies.is_empty()
                && !matches!(
                    e.desc,
                    libpgdump::ObjectType::Comment
                        | libpgdump::ObjectType::Index
                )
        })
        .map(|e| {
            let mut parents: Vec<&str> =
                e.dependencies.iter().map(|d| by_id[d].as_str()).collect();
            parents.sort();
            format!(
                "{}:{} -> {}",
                e.desc.as_str(),
                e.tag.as_deref().unwrap_or_default(),
                parents.join(", ")
            )
        })
        .collect();
    edges.sort();
    // the same 10 inventory edges the loader resolves, plus the edge
    // from the FK CONSTRAINT entry to its own table (Python recorded
    // no dependency edges at all; libpgdump's weighted toposort uses
    // these to order the archive). A foreign key needs no edge to the
    // table it references: FK CONSTRAINT is a post-data desc, so it
    // already sorts after every table.
    //
    // Deviation 41: the conversion and the event trigger wait for the
    // function that they call. Each names its function without the
    // argument types, and test-project names the function with them,
    // so the name found no function before.
    //
    // The text search objects of one schema's container are chained,
    // each after the one before, in the order they depend on each
    // other: parser, template, dictionary, configuration. Each one
    // also waits for the text search objects it names qualified; the
    // test project names them bare, and pg_restore resolves a bare
    // name in pg_catalog, so those names order nothing.
    assert_eq!(
        edges,
        vec![
            "AGGREGATE:test_agg -> \
             FUNCTION:test_aggregate(integer, integer)",
            "CONVERSION:myconv -> FUNCTION:utf8_to_latin1(integer, integer, \
             cstring, internal, integer)",
            "DOMAIN:bcp47_locale -> EXTENSION:citext",
            "EVENT TRIGGER:disable_alter_domain -> \
             FUNCTION:disable_alter_domain()",
            "FK CONSTRAINT:addresses addresses_user_id -> TABLE:addresses",
            "FUNCTION:utf8_to_latin1(integer, integer, cstring, internal, \
             integer) -> PROCEDURAL LANGUAGE:plpython3u",
            "MATERIALIZED VIEW:user_addresses -> \
             TABLE:addresses, TABLE:users",
            "SEQUENCE SET:empty_table_id_seq -> TABLE:empty_table",
            "SERVER:localhost -> EXTENSION:postgres_fdw",
            "TABLE DATA:empty_table -> TABLE:empty_table",
            "TABLE:addresses -> TYPE:address_type",
            "TABLE:users -> DOMAIN:bcp47_locale, DOMAIN:email_address, \
             TYPE:user_state",
            "TEXT SEARCH CONFIGURATION:custom_english -> \
             TEXT SEARCH DICTIONARY:custom_simple",
            "TEXT SEARCH CONFIGURATION:custom_german -> \
             TEXT SEARCH CONFIGURATION:custom_english",
            "TEXT SEARCH DICTIONARY:custom_simple -> \
             TEXT SEARCH TEMPLATE:custom_snowball",
            "TEXT SEARCH TEMPLATE:custom_snowball -> \
             TEXT SEARCH PARSER:custom_default",
            "VIEW:user_addresses -> TABLE:addresses, TABLE:users",
        ]
    );
}

/// pg_restore keeps `default_tablespace` from the last entry that has a
/// tablespace, and an entry with none does not reset it, so an index
/// with no tablespace after one with a tablespace was made in that
/// tablespace. pg_dump archives the empty string for the default
/// tablespace, and the build has to as well.
#[test]
fn an_index_without_a_tablespace_does_not_inherit_the_previous_one() {
    let item = |id, desc, definition| Item {
        id,
        desc,
        definition,
        dependencies: BTreeSet::new(),
    };
    let inventory = vec![
        item(
            0,
            ObjectType::Schema,
            Definition::Schema(
                serde_json::from_value(serde_json::json!({
                    "name": "app",
                    "owner": "postgres",
                }))
                .unwrap(),
            ),
        ),
        item(
            1,
            ObjectType::Table,
            Definition::Table(
                serde_json::from_value(serde_json::json!({
                    "name": "things",
                    "schema": "app",
                    "owner": "postgres",
                    "columns": [
                        {"name": "id", "data_type": "integer"},
                        {"name": "v", "data_type": "integer"},
                        {"name": "w", "data_type": "integer"},
                    ],
                    "indexes": [
                        {
                            "name": "a_in_other",
                            "columns": [{"name": "v"}],
                            "tablespace": "other",
                        },
                        {"name": "plain_v", "columns": [{"name": "v"}]},
                        {"name": "plain_w", "columns": [{"name": "w"}]},
                    ],
                }))
                .unwrap(),
            ),
        ),
    ];
    let project = project::Project {
        name: "spaces".into(),
        superuser: "postgres".into(),
        default_schema: "public".into(),
        path: std::path::PathBuf::new(),
        settings: Default::default(),
        inventory,
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("build.dump");
    build::build(&project, &path).unwrap();
    let dump = libpgdump::load(&path).unwrap();
    // the tablespace that pg_restore makes each INDEX entry in
    let mut current = String::new();
    let mut made_in = Vec::new();
    for entry in dump.entries() {
        if let Some(tablespace) = &entry.tablespace {
            current = tablespace.clone();
        }
        if entry.desc.as_str() == "INDEX" {
            made_in.push((
                entry.tag.clone().unwrap_or_default(),
                current.clone(),
            ));
        }
    }
    made_in.sort();
    assert_eq!(
        made_in,
        vec![
            ("a_in_other".to_string(), "other".to_string()),
            ("plain_v".to_string(), String::new()),
            ("plain_w".to_string(), String::new()),
        ]
    );
}

/// Each entry that names a role, a user or a group of the project
/// comes after it in the archive, and each entry in a tablespace of
/// the project comes after the tablespace. pg_restore runs the entries
/// in the order of the archive, so the owner statement of a schema
/// failed with `role "app_owner" does not exist` when the roles came
/// last, and so did a policy that named a role. libpgdump 2.3.1 sorts
/// the roles first and the tablespaces next, as pg_dumpall writes
/// them, thus the build adds no edge to a role or a tablespace
/// (deviations 44 and 45 are retired).
#[test]
fn orders_roles_before_the_entries_that_name_them() {
    let item = |id, desc, definition| Item {
        id,
        desc,
        definition,
        dependencies: BTreeSet::new(),
    };
    let inventory = vec![
        item(
            0,
            ObjectType::Role,
            Definition::Role(
                serde_json::from_value(
                    serde_json::json!({"name": "app_owner"}),
                )
                .unwrap(),
            ),
        ),
        item(
            1,
            ObjectType::User,
            Definition::User(
                serde_json::from_value(serde_json::json!({
                    "name": "app_user",
                    "grants": {
                        "schemata": {"app": ["USAGE"]},
                        "tables": {"app.things": ["SELECT"]},
                    },
                }))
                .unwrap(),
            ),
        ),
        item(
            2,
            ObjectType::Group,
            Definition::Group(
                serde_json::from_value(
                    serde_json::json!({"name": "app_group"}),
                )
                .unwrap(),
            ),
        ),
        item(
            3,
            ObjectType::Schema,
            Definition::Schema(
                serde_json::from_value(
                    serde_json::json!({"name": "app", "owner": "app_owner"}),
                )
                .unwrap(),
            ),
        ),
        item(
            4,
            ObjectType::Table,
            Definition::Table(
                serde_json::from_value(serde_json::json!({
                    "name": "things",
                    "schema": "app",
                    "owner": "app_owner",
                    "comment": "Things",
                    "tablespace": "app_space",
                    "columns": [{"name": "id", "data_type": "integer"}],
                    "indexes": [{
                        "name": "things_id",
                        "columns": [{"name": "id"}],
                        "tablespace": "app_space",
                    }],
                    "row_level_security": {"enabled": true},
                    "policies": [{
                        "name": "readers",
                        "command": "SELECT",
                        "roles": ["app_group"],
                        "using": "true",
                    }],
                }))
                .unwrap(),
            ),
        ),
        item(
            5,
            ObjectType::DefaultPrivileges,
            Definition::DefaultPrivileges(
                serde_json::from_value(serde_json::json!({
                    "name": "app_owner",
                    "grants": [{
                        "object_type": "TABLES",
                        "grantee": "app_user",
                        "privileges": ["SELECT"],
                    }],
                }))
                .unwrap(),
            ),
        ),
        item(
            6,
            ObjectType::UserMapping,
            Definition::UserMapping(
                serde_json::from_value(serde_json::json!({
                    "name": "app_user",
                    "servers": [{"name": "remote"}, {"name": "other"}],
                }))
                .unwrap(),
            ),
        ),
        item(
            7,
            ObjectType::Tablespace,
            Definition::Tablespace(
                serde_json::from_value(serde_json::json!({
                    "name": "app_space",
                    "owner": "app_owner",
                    "location": "/srv/app",
                }))
                .unwrap(),
            ),
        ),
    ];
    let project = project::Project {
        name: "roles".into(),
        superuser: "postgres".into(),
        default_schema: "public".into(),
        path: std::path::PathBuf::new(),
        settings: Default::default(),
        inventory,
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("build.dump");
    build::build(&project, &path).unwrap();
    let dump = libpgdump::load(&path).unwrap();
    let order: Vec<String> = dump
        .entries()
        .iter()
        .map(|e| {
            format!("{} {}", e.desc.as_str(), e.tag.as_deref().unwrap_or(""))
        })
        .collect();
    let position = |name: &str| {
        order
            .iter()
            .position(|e| e == name)
            .unwrap_or_else(|| panic!("missing entry {name}: {order:?}"))
    };
    for (entry, role) in [
        ("SCHEMA app", "ROLE app_owner"),
        ("TABLE things", "ROLE app_owner"),
        ("ROW SECURITY things", "ROLE app_owner"),
        ("POLICY things readers", "ROLE app_owner"),
        ("POLICY things readers", "GROUP app_group"),
        ("ACL SCHEMA app", "USER app_user"),
        ("ACL TABLE things", "ROLE app_owner"),
        ("ACL TABLE things", "USER app_user"),
        (
            "DEFAULT ACL DEFAULT PRIVILEGES FOR TABLES",
            "ROLE app_owner",
        ),
        ("DEFAULT ACL DEFAULT PRIVILEGES FOR TABLES", "USER app_user"),
        ("USER MAPPING app_user", "USER app_user"),
        ("TABLESPACE app_space", "ROLE app_owner"),
        ("TABLE things", "TABLESPACE app_space"),
        ("INDEX things_id", "TABLESPACE app_space"),
    ] {
        assert!(
            position(role) < position(entry),
            "{entry} comes before {role}: {order:?}"
        );
    }
    let table = dump
        .entries()
        .iter()
        .find(|e| e.desc.as_str() == "TABLE")
        .unwrap();
    let comment = dump
        .entries()
        .iter()
        .find(|e| {
            e.desc.as_str() == "COMMENT" && e.tag.as_deref() == Some("things")
        })
        .unwrap();
    assert_eq!(comment.dependencies, [table.dump_id]);
}

/// Deviation 47: a user mapping on several servers is one entry for
/// each server. The first entry stands for the item, and each later
/// entry comes after the one before. Thus each entry comes after the
/// user, and deploy finds the item of each entry through its edges.
/// Only the last entry stood for the item, so only it came after the
/// user, and deploy made only it.
#[test]
fn orders_each_user_mapping_after_its_user() {
    let item = |id, desc, definition| Item {
        id,
        desc,
        definition,
        dependencies: BTreeSet::new(),
    };
    let inventory = vec![
        item(
            0,
            ObjectType::User,
            Definition::User(
                serde_json::from_value(
                    serde_json::json!({"name": "app_user"}),
                )
                .unwrap(),
            ),
        ),
        item(
            1,
            ObjectType::UserMapping,
            Definition::UserMapping(
                serde_json::from_value(serde_json::json!({
                    "name": "app_user",
                    "servers": [
                        {"name": "remote_a"},
                        {"name": "remote_b"},
                        {"name": "remote_c"},
                    ],
                }))
                .unwrap(),
            ),
        ),
    ];
    let project = project::Project {
        name: "mappings".into(),
        superuser: "postgres".into(),
        default_schema: "public".into(),
        path: std::path::PathBuf::new(),
        settings: Default::default(),
        inventory,
    };
    let output = build::assemble(&project).unwrap();
    let mappings: Vec<&libpgdump::Entry> = output
        .dump
        .entries()
        .iter()
        .filter(|e| e.desc.as_str() == "USER MAPPING")
        .collect();
    assert_eq!(mappings.len(), 3);
    assert_eq!(output.item_ids.get(&mappings[0].dump_id), Some(&1));
    for pair in mappings.windows(2) {
        assert_eq!(pair[1].dependencies, [pair[0].dump_id]);
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("build.dump");
    build::build(&project, &path).unwrap();
    let dump = libpgdump::load(&path).unwrap();
    let order: Vec<String> = dump
        .entries()
        .iter()
        .map(|e| {
            let server = e
                .defn
                .as_deref()
                .and_then(|d| d.split(" SERVER ").nth(1))
                .unwrap_or_default();
            format!("{} {server}", e.desc.as_str())
        })
        .collect();
    let user = order.iter().position(|e| e == "USER ").unwrap();
    for server in ["remote_a", "remote_b", "remote_c"] {
        let mapping = order
            .iter()
            .position(|e| e == &format!("USER MAPPING {server};\n"))
            .unwrap_or_else(|| panic!("missing mapping {server}: {order:?}"));
        assert!(user < mapping, "{server} comes before the user: {order:?}");
    }
}

/// Deviation 65: a composite type, a range and a domain come after the
/// type, the domain or the relation of the row type that they use,
/// which name order puts later
#[test]
fn orders_types_and_domains_after_the_types_they_use() {
    let dir = tempfile::tempdir().unwrap();
    let files = [
        ("project.yaml", "name: types\n"),
        ("schemata/test.yaml", "name: test\nowner: postgres\n"),
        (
            "tables/test/z_points.yaml",
            "name: z_points\nschema: test\nowner: postgres\ncolumns:\n\
             - name: x\n  data_type: integer\n",
        ),
        (
            "types/test.yaml",
            "schema: test\ntypes:\n\
             - name: a_reading\n  schema: test\n  owner: postgres\n  \
             type: composite\n  columns:\n  - name: at\n    \
             data_type: test.z_points\n  - name: level\n    \
             data_type: test.z_level\n\
             - name: a_range\n  schema: test\n  owner: postgres\n  \
             type: range\n  subtype: test.z_mood\n\
             - name: z_mood\n  schema: test\n  owner: postgres\n  \
             type: enum\n  enum: [calm]\n",
        ),
        (
            "domains/test/a_point.yaml",
            "name: a_point\nschema: test\nowner: postgres\n\
             data_type: test.z_points\n",
        ),
        (
            "domains/test/z_level.yaml",
            "name: z_level\nschema: test\nowner: postgres\n\
             data_type: integer\n",
        ),
    ];
    for (file, text) in files {
        let path = dir.path().join(file);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    let project = project::load(dir.path()).unwrap();
    let mut dump = build::assemble(&project).unwrap().dump;
    dump.sort_entries();
    let position = |desc: &str, tag: &str| {
        dump.entries()
            .iter()
            .position(|e| {
                e.desc.as_str() == desc && e.tag.as_deref() == Some(tag)
            })
            .unwrap_or_else(|| panic!("missing entry {desc} {tag}"))
    };
    for (first, then) in [
        (("TABLE", "z_points"), ("TYPE", "a_reading")),
        (("DOMAIN", "z_level"), ("TYPE", "a_reading")),
        (("TYPE", "z_mood"), ("TYPE", "a_range")),
        (("TABLE", "z_points"), ("DOMAIN", "a_point")),
    ] {
        assert!(
            position(first.0, first.1) < position(then.0, then.1),
            "{then:?} comes before {first:?}"
        );
    }
}

/// Deviation 65: a domain CHECK that calls a function that takes the
/// domain is its own entry after the domain and the function, as
/// pg_dump writes it, and a domain whose CHECK calls another function
/// comes after that function
#[test]
fn separates_a_domain_check_that_calls_a_function_of_the_domain() {
    let item = |id, desc, definition| Item {
        id,
        desc,
        definition,
        dependencies: BTreeSet::new(),
    };
    let domain = |id, name: &str, check: &str| {
        item(
            id,
            ObjectType::Domain,
            Definition::Domain(
                serde_json::from_value(serde_json::json!({
                    "name": name, "schema": "test", "owner": "postgres",
                    "data_type": "integer",
                    "check_constraints": [
                        {"name": format!("{name}_check"), "expression": check},
                    ],
                }))
                .unwrap(),
            ),
        )
    };
    let function = |id, name: &str, data_type: &str| {
        item(
            id,
            ObjectType::Function,
            Definition::Function(
                serde_json::from_value(serde_json::json!({
                    "name": name, "schema": "test", "owner": "postgres",
                    "returns": "boolean", "language": "sql",
                    "sql_body": "RETURN true",
                    "parameters": [
                        {"mode": "IN", "name": "v", "data_type": data_type},
                    ],
                }))
                .unwrap(),
            ),
        )
    };
    let project = project::Project {
        name: "domains".into(),
        superuser: "postgres".into(),
        default_schema: "public".into(),
        path: std::path::PathBuf::new(),
        settings: Default::default(),
        inventory: vec![
            domain(0, "score", "test.score_ok(VALUE)"),
            function(1, "score_ok", "test.score"),
            domain(2, "rating", "test.rating_ok(VALUE)"),
            function(3, "rating_ok", "integer"),
        ],
    };
    let output = build::assemble(&project).unwrap();
    let entry = |desc: &str, tag: &str| {
        output
            .dump
            .entries()
            .iter()
            .find(|e| {
                // a function's tag has its argument types
                let found = e.tag.as_deref().unwrap_or_default();
                e.desc.as_str() == desc
                    && (found == tag || found.starts_with(&format!("{tag}(")))
            })
            .unwrap_or_else(|| panic!("missing entry {desc} {tag}"))
    };
    let score = entry("DOMAIN", "score");
    assert_eq!(
        score.defn.as_deref(),
        Some("CREATE DOMAIN test.score AS integer;\n")
    );
    let check = entry("CHECK CONSTRAINT", "score score_check");
    assert_eq!(
        check.defn.as_deref(),
        Some(
            "ALTER DOMAIN test.score ADD CONSTRAINT score_check \
             CHECK (test.score_ok(VALUE));\n"
        )
    );
    assert_eq!(
        check.drop_stmt.as_deref(),
        Some(
            "ALTER DOMAIN test.score DROP CONSTRAINT IF EXISTS score_check;\n"
        )
    );
    let mut deps = check.dependencies.clone();
    deps.sort_unstable();
    let score_ok = entry("FUNCTION", "score_ok");
    assert_eq!(deps, [score.dump_id, score_ok.dump_id]);
    let rating = entry("DOMAIN", "rating");
    assert!(
        rating
            .defn
            .as_deref()
            .unwrap_or_default()
            .contains("CHECK (test.rating_ok(VALUE))")
    );
    let rating_ok = entry("FUNCTION", "rating_ok");
    assert_eq!(rating.dependencies, [rating_ok.dump_id]);
}

/// Deviation 92: a NOT VALID domain CHECK is its own entry after the
/// domain, `ALTER DOMAIN ... ADD CONSTRAINT ... NOT VALID`, as pg_dump
/// writes it. A NOT VALID CHECK that calls a function also comes after
/// that function, and the domain does not
#[test]
fn separates_a_not_valid_domain_check() {
    let item = |id, desc, definition| Item {
        id,
        desc,
        definition,
        dependencies: BTreeSet::new(),
    };
    let project = project::Project {
        name: "domains".into(),
        superuser: "postgres".into(),
        default_schema: "public".into(),
        path: std::path::PathBuf::new(),
        settings: Default::default(),
        inventory: vec![
            item(
                0,
                ObjectType::Domain,
                Definition::Domain(
                    serde_json::from_value(serde_json::json!({
                        "name": "level", "schema": "test",
                        "owner": "postgres", "data_type": "integer",
                        "check_constraints": [
                            {"name": "level_low",
                             "expression": "VALUE < 10"},
                            {"name": "level_ok",
                             "expression": "test.level_ok(VALUE)",
                             "not_valid": true},
                            {"name": "level_high",
                             "expression": "VALUE > 0",
                             "not_valid": true},
                        ],
                    }))
                    .unwrap(),
                ),
            ),
            item(
                1,
                ObjectType::Function,
                Definition::Function(
                    serde_json::from_value(serde_json::json!({
                        "name": "level_ok", "schema": "test",
                        "owner": "postgres", "returns": "boolean",
                        "language": "sql", "sql_body": "RETURN true",
                        "parameters": [
                            {"mode": "IN", "name": "v",
                             "data_type": "integer"},
                        ],
                    }))
                    .unwrap(),
                ),
            ),
        ],
    };
    let output = build::assemble(&project).unwrap();
    let entry = |desc: &str, tag: &str| {
        output
            .dump
            .entries()
            .iter()
            .find(|e| {
                // a function's tag has its argument types
                let found = e.tag.as_deref().unwrap_or_default();
                e.desc.as_str() == desc
                    && (found == tag || found.starts_with(&format!("{tag}(")))
            })
            .unwrap_or_else(|| panic!("missing entry {desc} {tag}"))
    };
    let level = entry("DOMAIN", "level");
    assert_eq!(
        level.defn.as_deref(),
        Some(
            "CREATE DOMAIN test.level AS integer \
             CONSTRAINT level_low CHECK (VALUE < 10);\n"
        )
    );
    assert!(level.dependencies.is_empty());
    let high = entry("CHECK CONSTRAINT", "level level_high");
    assert_eq!(
        high.defn.as_deref(),
        Some(
            "ALTER DOMAIN test.level ADD CONSTRAINT level_high \
             CHECK (VALUE > 0) NOT VALID;\n"
        )
    );
    assert_eq!(high.dependencies, [level.dump_id]);
    let ok = entry("CHECK CONSTRAINT", "level level_ok");
    let mut deps = ok.dependencies.clone();
    deps.sort_unstable();
    let level_ok = entry("FUNCTION", "level_ok");
    assert_eq!(deps, [level.dump_id, level_ok.dump_id]);
}

/// Deviation 100: the triggers of a view render as TRIGGER entries
/// after the view, with their comments, as the triggers of a table do
#[test]
fn renders_view_triggers() {
    let project = project::Project {
        name: "views".into(),
        superuser: "postgres".into(),
        default_schema: "public".into(),
        path: std::path::PathBuf::new(),
        settings: Default::default(),
        inventory: vec![Item {
            id: 0,
            desc: ObjectType::View,
            definition: Definition::View(
                serde_json::from_value(serde_json::json!({
                    "name": "v", "schema": "test", "owner": "postgres",
                    "query": "SELECT 1 AS id",
                    "triggers": [{
                        "name": "v_ins", "when": "INSTEAD OF",
                        "events": ["INSERT"], "for_each": "ROW",
                        "function": "test.v_ins",
                        "comment": "redirects inserts",
                    }],
                }))
                .unwrap(),
            ),
            dependencies: BTreeSet::new(),
        }],
    };
    let output = build::assemble(&project).unwrap();
    let entry = |desc: &str| {
        output
            .dump
            .entries()
            .iter()
            .find(|e| e.desc.as_str() == desc)
            .unwrap_or_else(|| panic!("missing entry {desc}"))
    };
    let view = entry("VIEW");
    let trigger = entry("TRIGGER");
    assert_eq!(
        trigger.defn.as_deref(),
        Some(
            "CREATE TRIGGER v_ins INSTEAD OF INSERT ON test.v FOR EACH \
             ROW EXECUTE FUNCTION test.v_ins();\n"
        )
    );
    assert_eq!(trigger.dependencies, [view.dump_id]);
    let comment = entry("COMMENT");
    assert_eq!(
        comment.defn.as_deref(),
        Some(
            "COMMENT ON TRIGGER v_ins ON test.v IS $$redirects \
             inserts$$;\n;\n"
        )
    );
    assert_eq!(comment.dependencies, [trigger.dump_id]);
}

/// Deviation 110: a comment on a constraint of a domain renders as a
/// `COMMENT` entry, `COMMENT ON CONSTRAINT c ON DOMAIN d IS ...`, as
/// pg_dump writes it. A constraint with no name has the name that
/// PostgreSQL gives it, and `CREATE DOMAIN` gives it that name, as
/// another constraint in the schema can have the name. The comment on
/// a NOT VALID CHECK comes after the entry of that CHECK
#[test]
fn renders_domain_constraint_comments() {
    let project = project::Project {
        name: "domains".into(),
        superuser: "postgres".into(),
        default_schema: "public".into(),
        path: std::path::PathBuf::new(),
        settings: Default::default(),
        inventory: vec![Item {
            id: 0,
            desc: ObjectType::Domain,
            definition: Definition::Domain(
                serde_json::from_value(serde_json::json!({
                    "name": "level", "schema": "test",
                    "owner": "postgres", "data_type": "integer",
                    "check_constraints": [
                        {"nullable": false, "comment": "nn"},
                        {"expression": "VALUE < 10", "comment": "low"},
                        {"name": "level_high", "expression": "VALUE > 0",
                         "not_valid": true, "comment": "high"},
                    ],
                }))
                .unwrap(),
            ),
            dependencies: BTreeSet::new(),
        }],
    };
    let output = build::assemble(&project).unwrap();
    let entry = |desc: &str, tag: &str| {
        output
            .dump
            .entries()
            .iter()
            .find(|e| e.desc.as_str() == desc && e.tag.as_deref() == Some(tag))
            .unwrap_or_else(|| panic!("missing entry {desc} {tag}"))
    };
    let level = entry("DOMAIN", "level");
    let create = level.defn.as_deref().unwrap_or_default();
    assert!(
        create.contains(
            "CONSTRAINT level_not_null NOT NULL \
             CONSTRAINT level_check CHECK (VALUE < 10)"
        ),
        "{create}"
    );
    let high = entry("CHECK CONSTRAINT", "level level_high");
    for (name, comment, parent) in [
        ("level_not_null", "nn", level.dump_id),
        ("level_check", "low", level.dump_id),
        ("level_high", "high", high.dump_id),
    ] {
        let found =
            entry("COMMENT", &format!("CONSTRAINT {name} ON DOMAIN level"));
        let defn = found.defn.as_deref().unwrap_or_default();
        assert!(
            defn.starts_with(&format!(
                "COMMENT ON CONSTRAINT {name} ON DOMAIN test.level \
                 IS $${comment}$$;"
            )),
            "{defn}"
        );
        assert_eq!(found.namespace.as_deref(), Some("test"));
        assert_eq!(found.owner.as_deref(), Some("postgres"));
        assert_eq!(found.dependencies, [parent]);
    }
}

/// A subscription with a server comes after the user mapping entry of
/// that server, not only after the first entry of the user mapping.
/// With connect on, CREATE SUBSCRIPTION reads the mapping. The
/// inventory can list the subscription before or after the mapping.
#[test]
fn orders_a_server_subscription_after_its_mapping_entry() {
    for subscription_first in [false, true] {
        server_subscription_after_mapping_entry(subscription_first);
    }
}

fn server_subscription_after_mapping_entry(subscription_first: bool) {
    let item = |id, desc, definition| Item {
        id,
        desc,
        definition,
        dependencies: BTreeSet::new(),
    };
    let mut subscription = item(
        2,
        ObjectType::Subscription,
        Definition::Subscription(
            serde_json::from_value(serde_json::json!({
                "name": "sub",
                "server": "publisher.eu",
                "publications": ["p"],
            }))
            .unwrap(),
        ),
    );
    subscription.dependencies.insert(1);
    let mut inventory = vec![
        item(
            0,
            ObjectType::User,
            Definition::User(
                serde_json::from_value(serde_json::json!({"name": "app"}))
                    .unwrap(),
            ),
        ),
        item(
            1,
            ObjectType::UserMapping,
            Definition::UserMapping(
                serde_json::from_value(serde_json::json!({
                    "name": "app",
                    "servers": [
                        {"name": "archive"},
                        {"name": "publisher.eu"},
                    ],
                }))
                .unwrap(),
            ),
        ),
        subscription,
    ];
    if subscription_first {
        inventory.rotate_right(1);
    }
    let project = project::Project {
        name: "mappings".into(),
        superuser: "postgres".into(),
        default_schema: "public".into(),
        path: std::path::PathBuf::new(),
        settings: Default::default(),
        inventory,
    };
    let output = build::assemble(&project).unwrap();
    let entries = output.dump.entries();
    let mapping = entries
        .iter()
        .find(|e| {
            e.desc.as_str() == "USER MAPPING"
                && e.defn
                    .as_deref()
                    .is_some_and(|d| d.contains("publisher.eu"))
        })
        .unwrap();
    let subscription = entries
        .iter()
        .find(|e| e.desc.as_str() == "SUBSCRIPTION")
        .unwrap();
    assert!(
        subscription.dependencies.contains(&mapping.dump_id),
        "{:?} does not have {} (subscription first: {subscription_first})",
        subscription.dependencies,
        mapping.dump_id
    );
}

/// Deviation 117: the replication option of a role, a user and a
/// group renders. The Python did not render it, so a replication role
/// restored as NOREPLICATION.
#[test]
fn renders_the_replication_option() {
    let item = |id, desc, definition| Item {
        id,
        desc,
        definition,
        dependencies: BTreeSet::new(),
    };
    let named = |name: &str| serde_json::json!({"name": name, "options": {"replication": true}});
    let inventory = vec![
        item(
            0,
            ObjectType::Role,
            Definition::Role(
                serde_json::from_value(named("repl_role")).unwrap(),
            ),
        ),
        item(
            1,
            ObjectType::User,
            Definition::User(
                serde_json::from_value(named("repl_user")).unwrap(),
            ),
        ),
        item(
            2,
            ObjectType::Group,
            Definition::Group(
                serde_json::from_value(named("repl_group")).unwrap(),
            ),
        ),
    ];
    let project = project::Project {
        name: "replication".into(),
        superuser: "postgres".into(),
        default_schema: "public".into(),
        path: std::path::PathBuf::new(),
        settings: Default::default(),
        inventory,
    };
    let dump = build::assemble(&project).unwrap().dump;
    let defns: Vec<&str> = dump
        .entries()
        .iter()
        .filter_map(|e| e.defn.as_deref())
        .collect();
    for expected in [
        "CREATE ROLE repl_role REPLICATION;\n",
        "CREATE USER repl_user LOGIN REPLICATION PASSWORD NULL;\n",
        "CREATE GROUP repl_group REPLICATION;\n",
    ] {
        assert!(defns.contains(&expected), "{expected:?} in {defns:?}");
    }
}

/// Deviation 138: a routine body that holds `$$` renders inside the
/// `$c1$` dollar quote. The Python always used `$$`, so the quote ended
/// early and the body did not parse.
#[test]
fn quotes_a_routine_body_that_holds_dollar_quotes() {
    let body = "BEGIN\n  RETURN $$subscribed$$;\nEND;";
    let inventory = vec![Item {
        id: 0,
        desc: ObjectType::Function,
        definition: Definition::Function(
            serde_json::from_value(serde_json::json!({
                "name": "quoted", "schema": "test", "owner": "postgres",
                "returns": "text", "language": "plpgsql",
                "definition": body,
            }))
            .unwrap(),
        ),
        dependencies: BTreeSet::new(),
    }];
    let project = project::Project {
        name: "dollar_quote".into(),
        superuser: "postgres".into(),
        default_schema: "public".into(),
        path: std::path::PathBuf::new(),
        settings: Default::default(),
        inventory,
    };
    let dump = build::assemble(&project).unwrap().dump;
    let defn = dump
        .entries()
        .iter()
        .find(|e| e.desc.as_str() == "FUNCTION")
        .and_then(|e| e.defn.as_deref())
        .unwrap();
    assert!(
        defn.ends_with(&format!(" AS $c1$\n{body}\n$c1$;\n")),
        "unexpected CREATE: {defn}"
    );
}

/// Deviation 146: a primary key or unique constraint renders
/// `DEFERRABLE` and `INITIALLY DEFERRED`, after its USING INDEX
/// TABLESPACE. The Python model had no deferral for these keys, so a
/// deferrable key was built as not deferrable.
#[test]
fn renders_key_deferral() {
    let inventory = vec![Item {
        id: 0,
        desc: ObjectType::Table,
        definition: Definition::Table(
            serde_json::from_value(serde_json::json!({
                "name": "deferred", "schema": "test", "owner": "postgres",
                "columns": [
                    {"name": "id", "data_type": "integer"},
                    {"name": "code", "data_type": "text"},
                ],
                "primary_key": {"columns": ["id"], "deferrable": true,
                                "initially_deferred": true},
                "unique_constraints": [
                    {"columns": ["code"], "deferrable": true},
                ],
                "index_tablespace": "pg_default",
            }))
            .unwrap(),
        ),
        dependencies: BTreeSet::new(),
    }];
    let project = project::Project {
        name: "key_deferral".into(),
        superuser: "postgres".into(),
        default_schema: "public".into(),
        path: std::path::PathBuf::new(),
        settings: Default::default(),
        inventory,
    };
    let dump = build::assemble(&project).unwrap().dump;
    let defn = dump
        .entries()
        .iter()
        .find(|e| e.desc.as_str() == "TABLE")
        .and_then(|e| e.defn.as_deref())
        .unwrap();
    for expected in [
        "UNIQUE (code) DEFERRABLE",
        "PRIMARY KEY (id) USING INDEX TABLESPACE pg_default DEFERRABLE \
         INITIALLY DEFERRED",
    ] {
        assert!(defn.contains(expected), "{expected:?} in {defn}");
    }
}

/// Deviation 147: a tablespace name that needs quotes renders as a
/// quoted identifier. The Python wrote the name as is, which
/// PostgreSQL refuses (`fast disk`) or reads as a different
/// tablespace (`FastDisk`). A plain name renders unchanged.
#[test]
fn quotes_tablespace_names() {
    let inventory = vec![Item {
        id: 0,
        desc: ObjectType::Table,
        definition: Definition::Table(
            serde_json::from_value(serde_json::json!({
                "name": "spaced", "schema": "test", "owner": "postgres",
                "columns": [{"name": "id", "data_type": "integer"}],
                "primary_key": {"columns": ["id"]},
                "tablespace": "fast disk",
                "index_tablespace": "FastDisk",
            }))
            .unwrap(),
        ),
        dependencies: BTreeSet::new(),
    }];
    let project = project::Project {
        name: "tablespace_quotes".into(),
        superuser: "postgres".into(),
        default_schema: "public".into(),
        path: std::path::PathBuf::new(),
        settings: Default::default(),
        inventory,
    };
    let dump = build::assemble(&project).unwrap().dump;
    let defn = dump
        .entries()
        .iter()
        .find(|e| e.desc.as_str() == "TABLE")
        .and_then(|e| e.defn.as_deref())
        .unwrap();
    for expected in [
        "USING INDEX TABLESPACE \"FastDisk\"",
        "TABLESPACE \"fast disk\"",
    ] {
        assert!(defn.contains(expected), "{expected:?} in {defn}");
    }
}

/// Deviation 148: the comment of a role, a user or a group is a
/// `COMMENT ON ROLE` statement, the only form PostgreSQL has. The
/// Python wrote `COMMENT ON USER` and `COMMENT ON GROUP`, which are a
/// syntax error, so a project with a commented user or group did not
/// restore.
#[test]
fn comments_a_role_user_and_group_as_a_role() {
    let item = |id, desc, definition| Item {
        id,
        desc,
        definition,
        dependencies: BTreeSet::new(),
    };
    let named = |name: &str| serde_json::json!({"name": name, "comment": format!("the {name}")});
    let inventory = vec![
        item(
            0,
            ObjectType::Role,
            Definition::Role(
                serde_json::from_value(named("note_role")).unwrap(),
            ),
        ),
        item(
            1,
            ObjectType::User,
            Definition::User(
                serde_json::from_value(named("note_user")).unwrap(),
            ),
        ),
        item(
            2,
            ObjectType::Group,
            Definition::Group(
                serde_json::from_value(named("note_group")).unwrap(),
            ),
        ),
    ];
    let project = project::Project {
        name: "role_comments".into(),
        superuser: "postgres".into(),
        default_schema: "public".into(),
        path: std::path::PathBuf::new(),
        settings: Default::default(),
        inventory,
    };
    let dump = build::assemble(&project).unwrap().dump;
    let defns: Vec<&str> = dump
        .entries()
        .iter()
        .filter(|e| e.desc.as_str() == "COMMENT")
        .filter_map(|e| e.defn.as_deref())
        .collect();
    for expected in [
        "COMMENT ON ROLE note_role IS $$the note_role$$;\n;\n",
        "COMMENT ON ROLE note_user IS $$the note_user$$;\n;\n",
        "COMMENT ON ROLE note_group IS $$the note_group$$;\n;\n",
    ] {
        assert!(defns.contains(&expected), "{expected:?} in {defns:?}");
    }
}
