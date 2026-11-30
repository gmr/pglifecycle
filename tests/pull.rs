//! `pull` integration: a synthesized pg_dump archive is pulled into a
//! project tree which must load and validate via `project::load` (the
//! front half of the Phase 3 round-trip gate)

mod common;

use clap::Parser;
use common::{fixture_archive, mutated_archive};
use pglifecycle::{cli, project, pull};

fn pull_args(archive: &std::path::Path, dest: &std::path::Path) -> cli::Pull {
    pull_args_with(archive, dest, &["--gitkeep"])
}

fn pull_args_with(
    archive: &std::path::Path,
    dest: &std::path::Path,
    extra: &[&str],
) -> cli::Pull {
    let mut argv =
        vec!["pglifecycle", "pull", "--dump", archive.to_str().unwrap()];
    argv.extend_from_slice(extra);
    argv.push(dest.to_str().unwrap());
    let parsed = cli::Cli::try_parse_from(argv).expect("failed to parse args");
    match parsed.action {
        cli::Action::Pull(args) => args,
        _ => unreachable!(),
    }
}

/// Relative path → (content, mtime) for every file under `root`
fn snapshot(
    root: &std::path::Path,
) -> std::collections::BTreeMap<String, (String, std::time::SystemTime)> {
    let mut files = std::collections::BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
                continue;
            }
            let relative = path
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .to_string();
            let content = std::fs::read_to_string(&path).unwrap();
            let mtime = path.metadata().unwrap().modified().unwrap();
            files.insert(relative, (content, mtime));
        }
    }
    files
}

#[test]
fn pulled_project_loads_and_validates() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("fixtures.dump");
    fixture_archive(&archive);
    let dest = dir.path().join("project");

    pull::pull(&pull_args(&archive, &dest)).expect("pull failed");

    assert!(dest.join("project.yaml").exists());
    assert!(dest.join("schemata/test.yaml").exists());
    assert!(dest.join("tables/test/users.yaml").exists());
    assert!(dest.join("types/test.yaml").exists());
    assert!(dest.join("views/test/us_users.yaml").exists());
    assert!(dest.join("functions/test/set_last_modified.yaml").exists());
    // a materialized view's index must attach to the matview, not be
    // dropped as an "index on unknown table"
    let matview = dest.join("materialized_views/test/user_states.yaml");
    assert!(matview.exists());
    let matview = std::fs::read_to_string(&matview).unwrap();
    assert!(
        matview.contains("user_states_state"),
        "matview index was dropped: {matview}"
    );
    // mode headers are opt-in: by default files lead with just the
    // --- document marker, no modeline
    assert!(
        matview.starts_with("---\n"),
        "default pull should not emit a modeline: {matview}"
    );
    let project_yaml =
        std::fs::read_to_string(dest.join("project.yaml")).unwrap();
    assert!(project_yaml.starts_with("---\n"));
    assert!(!project_yaml.contains("# pglifecycle:"));
    assert!(dest.join("sequences/test/user_id_seq.yaml").exists());
    assert!(dest.join("domains/test/email_address.yaml").exists());
    assert!(dest.join("roles/PUBLIC.yaml").exists());
    // empty managed directories keep their .gitkeep, populated ones
    // lose it
    assert!(dest.join("casts/.gitkeep").exists());
    assert!(!dest.join("tables/.gitkeep").exists());

    let project = project::load(&dest).expect("pulled project must load");
    assert_eq!(project.name, "fixtures");
    let kinds: Vec<&str> =
        project.inventory.iter().map(|i| i.desc.as_str()).collect();
    for expected in [
        "SCHEMA",
        "TYPE",
        "DOMAIN",
        "TABLE",
        "SEQUENCE",
        "FUNCTION",
        "VIEW",
        "EXTENSION",
        "ROLE",
    ] {
        assert!(kinds.contains(&expected), "missing {expected}: {kinds:?}");
    }
}

#[test]
fn pulls_foreign_objects() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("foreign.dump");
    common::foreign_archive(&archive);
    let dest = dir.path().join("project");

    pull::pull(&pull_args(&archive, &dest)).expect("pull failed");

    // a FDW lands in project.yaml; the server and user mapping get their
    // own files; the foreign table joins tables/ with server + options
    let project_yaml =
        std::fs::read_to_string(dest.join("project.yaml")).unwrap();
    assert!(project_yaml.contains("foreign_data_wrappers:"));
    assert!(project_yaml.contains("local_files"));
    let server =
        std::fs::read_to_string(dest.join("servers/wh.yaml")).unwrap();
    assert!(server.contains("foreign_data_wrapper: postgres_fdw"));
    assert!(server.contains("dbname: warehouse"));
    let foreign_table =
        std::fs::read_to_string(dest.join("tables/test/remote_orders.yaml"))
            .unwrap();
    assert!(foreign_table.contains("server: wh"));
    assert!(foreign_table.contains("schema_name: public"));
    assert!(foreign_table.contains("comment: Remote orders"));
    // the user mapping's password option is a secret, redacted by
    // default (no --include-password-hashes)
    let mapping =
        std::fs::read_to_string(dest.join("user_mappings/postgres.yaml"))
            .unwrap();
    assert!(mapping.contains("user: remote_app"));
    assert!(
        !mapping.contains("password"),
        "user-mapping password must be redacted by default: {mapping}"
    );

    let project = project::load(&dest).expect("pulled project must load");
    let kinds: Vec<&str> =
        project.inventory.iter().map(|i| i.desc.as_str()).collect();
    for expected in ["FOREIGN DATA WRAPPER", "SERVER", "USER MAPPING", "TABLE"]
    {
        assert!(kinds.contains(&expected), "missing {expected}: {kinds:?}");
    }
}

#[test]
fn include_password_hashes_keeps_user_mapping_password() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("foreign.dump");
    common::foreign_archive(&archive);
    let dest = dir.path().join("project");

    pull::pull(&pull_args_with(
        &archive,
        &dest,
        &["--gitkeep", "--include-password-hashes"],
    ))
    .expect("pull failed");

    let mapping =
        std::fs::read_to_string(dest.join("user_mappings/postgres.yaml"))
            .unwrap();
    assert!(
        mapping.contains("password: sup3rsecret"),
        "--include-password-hashes must retain the password: {mapping}"
    );
}

#[test]
fn include_mode_headers_prefixes_generated_files() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("fixtures.dump");
    fixture_archive(&archive);
    let dest = dir.path().join("project");

    pull::pull(&pull_args_with(
        &archive,
        &dest,
        &["--gitkeep", "--include-mode-headers"],
    ))
    .expect("pull failed");

    // both the Emacs modeline and the type comment lead each file,
    // above the --- document marker, with a kind matching the object
    let expectations = [
        ("project.yaml", "project"),
        ("tables/test/users.yaml", "table"),
        (
            "materialized_views/test/user_states.yaml",
            "materialized_view",
        ),
        ("functions/test/set_last_modified.yaml", "function"),
    ];
    for (path, kind) in expectations {
        let text = std::fs::read_to_string(dest.join(path)).unwrap();
        let expected = format!(
            "# -*- mode: pglifecycle -*-\n# pglifecycle: {kind}\n---\n"
        );
        assert!(text.starts_with(&expected), "{path} header:\n{text}");
    }

    // the project still loads with the headers present
    project::load(&dest).expect("project with mode headers must load");
}

#[test]
fn update_after_bootstrap_is_noop() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("fixtures.dump");
    fixture_archive(&archive);
    let dest = dir.path().join("project");
    pull::pull(&pull_args(&archive, &dest)).expect("bootstrap failed");
    let before = snapshot(&dest);

    pull::pull(&pull_args_with(&archive, &dest, &["--update"]))
        .expect("update failed");

    let after = snapshot(&dest);
    assert_eq!(
        before, after,
        "update from an identical dump must be a no-op"
    );
}

#[test]
fn update_rewrites_only_changed_files() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("fixtures.dump");
    fixture_archive(&archive);
    let mutated = dir.path().join("mutated.dump");
    mutated_archive(&mutated);
    let dest = dir.path().join("project");
    pull::pull(&pull_args(&archive, &dest)).expect("bootstrap failed");
    let before = snapshot(&dest);

    pull::pull(&pull_args_with(&mutated, &dest, &["--update"]))
        .expect("update failed");

    let after = snapshot(&dest);
    let changed: Vec<&String> = after
        .iter()
        .filter(|(path, state)| before.get(*path) != Some(state))
        .map(|(path, _)| path)
        .collect();
    assert_eq!(
        changed,
        vec![
            "functions/test/set_last_modified.yaml",
            "tables/test/users.yaml"
        ],
        "only the mutated objects' files may change"
    );
    assert!(after["tables/test/users.yaml"].0.contains("nickname"));
    assert!(
        after["functions/test/set_last_modified.yaml"]
            .0
            .contains("clock_timestamp"),
    );
    // the dropped view's file is stale but preserved without --prune
    assert!(dest.join("views/test/us_users.yaml").exists());

    pull::pull(&pull_args_with(&mutated, &dest, &["--update", "--prune"]))
        .expect("prune failed");
    assert!(!dest.join("views/test/us_users.yaml").exists());
    assert!(
        !dest.join("views/test").exists(),
        "emptied schema directory must be removed"
    );
    assert!(dest.join("views").exists(), "top-level layout is preserved");

    let project = project::load(&dest).expect("updated project must load");
    assert_eq!(project.name, "fixtures");
}

#[test]
fn prune_removes_stale_remaining_file() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("fixtures.dump");
    fixture_archive(&archive);
    let dest = dir.path().join("project");
    pull::pull(&pull_args(&archive, &dest)).expect("bootstrap failed");
    std::fs::write(dest.join("remaining.yaml"), "[]\n").unwrap();

    pull::pull(&pull_args_with(&archive, &dest, &["--update", "--prune"]))
        .expect("prune failed");

    assert!(
        !dest.join("remaining.yaml").exists(),
        "stale remaining.yaml must be pruned"
    );
}

#[cfg(unix)]
#[test]
fn prune_does_not_follow_symlinked_directories() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("fixtures.dump");
    fixture_archive(&archive);
    let dest = dir.path().join("project");
    pull::pull(&pull_args(&archive, &dest)).expect("bootstrap failed");
    let outside = dir.path().join("outside");
    std::fs::create_dir_all(&outside).unwrap();
    let outside_file = outside.join("other.yaml");
    std::fs::write(&outside_file, "outside: true\n").unwrap();
    std::os::unix::fs::symlink(&outside, dest.join("views/linked")).unwrap();

    pull::pull(&pull_args_with(&archive, &dest, &["--update", "--prune"]))
        .expect("prune failed");

    assert!(
        outside_file.exists(),
        "files behind a symlinked directory must not be pruned"
    );
}

#[test]
fn update_requires_existing_project() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("fixtures.dump");
    fixture_archive(&archive);
    let dest = dir.path().join("missing");
    let error = pull::pull(&pull_args_with(&archive, &dest, &["--update"]))
        .unwrap_err();
    assert!(error.contains("project.yaml"), "unexpected error: {error}");
}

#[test]
fn update_flag_conflicts() {
    for argv in [
        vec!["pglifecycle", "pull", "--update", "--force", "/tmp/x"],
        vec!["pglifecycle", "pull", "--prune", "/tmp/x"],
    ] {
        assert!(
            cli::Cli::try_parse_from(&argv).is_err(),
            "expected {argv:?} to be rejected"
        );
    }
}

#[test]
fn pull_refuses_existing_destination() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("fixtures.dump");
    fixture_archive(&archive);
    let dest = dir.path().join("project");
    std::fs::create_dir_all(&dest).unwrap();
    let error = pull::pull(&pull_args(&archive, &dest)).unwrap_err();
    assert!(
        error.contains("already exists"),
        "unexpected error: {error}"
    );
}

/// An archive carrying one entry `pull` cannot model (a security
/// label on a large object), on top of the otherwise fully-supported
/// fixture archive
fn archive_with_security_label(path: &std::path::Path) {
    fixture_archive(path);
    let mut dump = libpgdump::load(path).expect("load archive");
    common::add(
        &mut dump,
        libpgdump::ObjectType::SecurityLabel,
        "",
        "LARGE OBJECT 1",
        "SECURITY LABEL FOR dummy ON LARGE OBJECT 1 IS 'unclassified';",
    );
    dump.save(path).expect("save archive");
}

#[test]
fn unmodeled_entry_fails_pull_and_is_preserved() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("fixtures.dump");
    archive_with_security_label(&archive);
    let dest = dir.path().join("project");
    let error = pull::pull(&pull_args(&archive, &dest)).unwrap_err();
    assert!(
        error.contains("could not be modeled")
            && error.contains("SECURITY LABEL"),
        "unexpected error: {error}"
    );
    assert!(
        error.contains("--allow-unsupported"),
        "the error must name the override: {error}"
    );
    // the project is written either way, so remaining.yaml is there to
    // inspect even though the command failed
    let remaining =
        std::fs::read_to_string(dest.join("remaining.yaml")).unwrap();
    assert!(
        remaining.contains("unclassified"),
        "remaining.yaml must carry the entry verbatim: {remaining}"
    );
}

#[test]
fn allow_unsupported_accepts_an_incomplete_project() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("fixtures.dump");
    archive_with_security_label(&archive);
    let dest = dir.path().join("project");
    pull::pull(&pull_args_with(
        &archive,
        &dest,
        &["--gitkeep", "--allow-unsupported"],
    ))
    .expect("--allow-unsupported must downgrade the failure to a warning");
    assert!(dest.join("remaining.yaml").is_file());
}

#[test]
fn ignore_file_cannot_suppress_remaining_file() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("fixtures.dump");
    archive_with_security_label(&archive);
    let ignore = dir.path().join("ignore.txt");
    std::fs::write(&ignore, "remaining.yaml\n").unwrap();
    let dest = dir.path().join("project");
    pull::pull(&pull_args_with(
        &archive,
        &dest,
        &["--allow-unsupported", "--ignore", ignore.to_str().unwrap()],
    ))
    .expect("--allow-unsupported must downgrade the failure to a warning");
    let remaining =
        std::fs::read_to_string(dest.join("remaining.yaml")).unwrap();
    assert!(
        remaining.contains("unclassified"),
        "--ignore must not hold back the only copy of the entry: \
         {remaining}"
    );
}

#[test]
fn fully_modeled_archive_writes_no_remaining_file() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("fixtures.dump");
    fixture_archive(&archive);
    let dest = dir.path().join("project");
    pull::pull(&pull_args(&archive, &dest)).expect("pull failed");
    assert!(
        !dest.join("remaining.yaml").exists(),
        "remaining.yaml must not be written when nothing was left over"
    );
}

#[test]
fn pull_refuses_a_dump_in_another_encoding() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("latin1.dump");
    common::session_archive(&archive, "LATIN1", "on", true);
    let dest = dir.path().join("project");
    let error = pull::pull(&pull_args(&archive, &dest)).unwrap_err();
    assert!(
        error.contains("in the LATIN1 encoding")
            && error.contains("pg_dump -E UTF8"),
        "the error must name the encoding and the remedy: {error}"
    );
    assert!(!dest.exists(), "pull must not write a project");
}

#[test]
fn pull_refuses_a_dump_with_standard_strings_off() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("scs-off.dump");
    common::session_archive(&archive, "UTF8", "off", false);
    let dest = dir.path().join("project");
    let error = pull::pull(&pull_args(&archive, &dest)).unwrap_err();
    assert!(
        error.contains("standard_conforming_strings off")
            && error.contains("PGOPTIONS='-c standard_conforming_strings=on'"),
        "the error must name the setting and the remedy: {error}"
    );
    assert!(!dest.exists(), "pull must not write a project");
}

/// The fixture archive with a CREATE TABLE AS, its comment and its
/// index, as a person can write them in a dump
fn archive_with_create_table_as(path: &std::path::Path) {
    fixture_archive(path);
    let mut dump = libpgdump::load(path).expect("load archive");
    for (desc, tag, defn) in [
        (
            libpgdump::ObjectType::Table,
            "t",
            "CREATE TABLE test.t AS SELECT now() AS ts, 1 AS n;",
        ),
        (
            libpgdump::ObjectType::Comment,
            "TABLE t",
            "COMMENT ON TABLE test.t IS 'A snapshot';",
        ),
        (
            libpgdump::ObjectType::Index,
            "t_ts",
            "CREATE INDEX t_ts ON test.t USING btree (ts);",
        ),
        (
            libpgdump::ObjectType::Table,
            "u",
            "CREATE TABLE test.u AS SELECT * FROM test.missing;",
        ),
    ] {
        common::add(&mut dump, desc, "test", tag, defn);
    }
    dump.save(path).expect("save archive");
}

/// Run pull of `archive` into `dest` with --allow-unsupported, and
/// with --resolve-create-as when `resolve`; give stderr
fn pull_command(
    archive: &std::path::Path,
    dest: &std::path::Path,
    resolve: bool,
) -> String {
    let mut command =
        std::process::Command::new(env!("CARGO_BIN_EXE_pglifecycle"));
    command.args(["pull", "--allow-unsupported", "--dump"]);
    command.arg(archive).arg(dest);
    if resolve {
        command.arg("--resolve-create-as");
    }
    let output = command.output().expect("run pglifecycle");
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(output.status.success(), "pull failed: {stderr}");
    stderr
}

/// A USING clause in the DDL of a table entry that has no access
/// method metadata keeps its access method; `heap` is the default
#[test]
fn table_access_method_comes_from_a_using_clause() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("fixtures.dump");
    fixture_archive(&archive);
    let mut dump = libpgdump::load(&archive).expect("load archive");
    for (tag, method) in [("am_x", "am_x"), ("am_heap", "heap")] {
        common::add(
            &mut dump,
            libpgdump::ObjectType::Table,
            "test",
            tag,
            &format!("CREATE TABLE test.{tag} (id integer) USING {method};"),
        );
    }
    dump.save(&archive).expect("save archive");
    let dest = dir.path().join("project");
    pull_command(&archive, &dest, false);
    let table =
        std::fs::read_to_string(dest.join("tables/test/am_x.yaml")).unwrap();
    assert!(table.contains("access_method: am_x"), "{table}");
    let table = std::fs::read_to_string(dest.join("tables/test/am_heap.yaml"))
        .unwrap();
    assert!(!table.contains("access_method"), "{table}");
}

/// A 1.x build writes a column PRIMARY KEY or UNIQUE inline in the
/// CREATE TABLE entry; pull keeps it as the table constraint (#265)
#[test]
fn column_primary_key_and_unique_are_kept() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("fixtures.dump");
    fixture_archive(&archive);
    let mut dump = libpgdump::load(&archive).expect("load archive");
    common::add(
        &mut dump,
        libpgdump::ObjectType::Table,
        "test",
        "keyed",
        "CREATE TABLE test.keyed (id serial PRIMARY KEY, a text UNIQUE);",
    );
    dump.save(&archive).expect("save archive");
    let dest = dir.path().join("project");
    pull_command(&archive, &dest, false);
    let table =
        std::fs::read_to_string(dest.join("tables/test/keyed.yaml")).unwrap();
    assert!(table.contains("primary_key:\n- id\n"), "{table}");
    assert!(table.contains("unique_constraints:\n- - a\n"), "{table}");
}

/// Hand-written SQL, such as a 1.x archive, can put a REFERENCES in
/// the column; pull keeps it as the table's foreign key (#273)
#[test]
fn column_references_are_kept() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("fixtures.dump");
    fixture_archive(&archive);
    let mut dump = libpgdump::load(&archive).expect("load archive");
    common::add(
        &mut dump,
        libpgdump::ObjectType::Table,
        "test",
        "c",
        "CREATE TABLE test.c (\n    id int,\n    \
         p_id int REFERENCES test.users(id) ON DELETE CASCADE,\n    \
         q int CONSTRAINT c_q_fk REFERENCES test.users\n);",
    );
    dump.save(&archive).expect("save archive");
    let dest = dir.path().join("project");
    pull_command(&archive, &dest, false);
    let project = project::load(&dest).expect("pulled project must load");
    let fks = project
        .inventory
        .iter()
        .find_map(|item| match &item.definition {
            pglifecycle::models::Definition::Table(t) if t.name == "c" => {
                t.foreign_keys.clone()
            }
            _ => None,
        })
        .expect("foreign keys");
    let names: Vec<_> = fks.iter().map(|fk| fk.name.as_str()).collect();
    assert_eq!(names, ["c_p_id_fkey", "c_q_fk"]);
    assert_eq!(fks[0].columns, ["p_id"]);
    assert_eq!(fks[0].on_delete.as_deref(), Some("CASCADE"));
    assert_eq!(fks[1].columns, ["q"]);
    assert_eq!(fks[1].references.name, "test.users");
    // the primary key of test.users, which the statement leaves out
    assert_eq!(fks[1].references.columns, ["id"]);
}

/// Without --resolve-create-as, pull does not connect, even when the
/// environment names a server, and cannot tell the column types of a
/// CREATE TABLE AS: the entry, its comment and its index go to
/// remaining.yaml, and the warning tells what to do
#[test]
fn create_table_as_without_a_server_stays_in_remaining() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("fixtures.dump");
    archive_with_create_table_as(&archive);
    let dest = dir.path().join("project");
    let stderr = pull_command(&archive, &dest, false);
    assert!(
        stderr.contains(
            "Cannot model TABLE test.t: a CREATE TABLE AS needs a server"
        ) && stderr.contains("Give --resolve-create-as"),
        "{stderr}"
    );
    let remaining =
        std::fs::read_to_string(dest.join("remaining.yaml")).unwrap();
    assert!(remaining.contains("CREATE TABLE test.t AS"), "{remaining}");
    assert!(!dest.join("tables/test/t.yaml").exists());
}

/// With --resolve-create-as, pull models a CREATE TABLE AS as a plain table with
/// the column types of the query, and its comment and its index attach
/// to it. A query that the server cannot run stays in remaining.yaml.
/// Needs PostgreSQL in PGHOST/PGPORT/PGUSER; bin/deploy-gates
/// runs it
#[test]
#[ignore = "needs a PostgreSQL server; bin/deploy-gates runs it"]
fn create_table_as_resolves_on_the_server() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("fixtures.dump");
    archive_with_create_table_as(&archive);
    let dest = dir.path().join("project");
    let stderr = pull_command(&archive, &dest, true);
    assert!(!stderr.contains("Cannot model TABLE test.t"), "{stderr}");
    // the server cannot run the query of test.u: it stays in
    // remaining.yaml
    assert!(
        stderr.contains(
            "Cannot model TABLE test.u: the server cannot describe the query \
             of the CREATE TABLE AS (relation \"test.missing\" does not \
             exist)"
        ),
        "{stderr}"
    );
    let table =
        std::fs::read_to_string(dest.join("tables/test/t.yaml")).unwrap();
    for text in [
        "comment: A snapshot",
        "name: ts\n  data_type: timestamp with time zone",
        "name: n\n  data_type: integer",
        "name: t_ts",
    ] {
        assert!(table.contains(text), "{text} not in:\n{table}");
    }
    let remaining =
        std::fs::read_to_string(dest.join("remaining.yaml")).unwrap();
    assert!(!remaining.contains("test.t"), "{remaining}");
    assert!(remaining.contains("CREATE TABLE test.u AS"), "{remaining}");
}
