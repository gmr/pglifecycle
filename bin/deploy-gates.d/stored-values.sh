# Sourced by bin/deploy-gates (gate 2). PostgreSQL keeps a column
# default and a partition bound in its own form: a default `'x'` on a
# text column becomes `'x'::text`, and a RANGE bound `'2020-01-01'` on
# a timestamp key becomes `'2020-01-01 00:00:00'`. A project pulled
# from a pglifecycle 1.x dump keeps the hand-written form. Against a
# live database, deploy asks the server for the stored form, thus:
#
# 1. Hand-written defaults and bounds give an empty plan after one
#    deploy.
# 2. A real change to a default or a bound is still a change.
# 3. The server refuses a probe with a smuggled second statement
#    before any statement runs, and makes the temporary parent with
#    the key types of the project, with the output settings of
#    pg_dump. The test is in
#    src/deploy/stored_values.rs; cargo test ignores it because it
#    needs a server.

table="${WORKDIR}/project/tables/test/stored_values.yaml"
mkdir -p "${table%/*}"

# $1 is the default of column label, $2 the start of the first
# partition
write_stored_values() {
    cat > "${table}" <<YAML
---
name: stored_values
schema: test
owner: postgres
columns:
- name: label
  data_type: text
  default: "$1"
- name: code
  data_type: character varying(10)
  default: "'c'"
- name: at
  data_type: timestamp without time zone
  nullable: false
partition:
  type: RANGE
  columns:
  - at
partitions:
- name: stored_values_2020
  schema: test
  for_values_from: '$2'
  for_values_to: '2021-01-01'
YAML
}

# $1 is a pattern that the plan with --allow-drop must have, $2 says
# what the step checks
expect_stored_change() {
    ./target/debug/pglifecycle deploy --allow-drop \
        -o "${WORKDIR}/stored-values.sql" -d "${TARGET_DB}" \
        "${WORKDIR}/project"
    if ! grep -Eq "$1" "${WORKDIR}/stored-values.sql"; then
        echo "Convergence gate FAILED: $2" >&2
        cat "${WORKDIR}/stored-values.sql" >&2
        exit 1
    fi
    echo "Convergence gate passed: $2"
}

write_stored_values "'x'" "2020-01-01"
./target/debug/pglifecycle deploy --apply -d "${TARGET_DB}" \
    "${WORKDIR}/project"
expect_empty_plan "hand-written defaults and bounds are unchanged"

write_stored_values "'y'" "2020-01-01"
expect_stored_change "SET DEFAULT 'y'" "a changed default is a change"
write_stored_values "'x'" "2020-02-01"
expect_stored_change "2020-02-01" "a changed bound is a change"
write_stored_values "'x'" "2020-01-01"
expect_empty_plan "the reverted defaults and bounds are unchanged"

rm "${table}"
psql -d "${TARGET_DB}" -q -v ON_ERROR_STOP=1 \
    -c "DROP TABLE test.stored_values;"
expect_empty_plan "the stored-values step leaves the database unchanged"

# Other output settings of the session must not change the probe
PGDATABASE="${TARGET_DB}" \
    PGOPTIONS="-c extra_float_digits=0 -c DateStyle=SQL,DMY" \
    cargo test --quiet --lib -- --ignored \
    deploy::stored_values::tests::the_server_
echo "Convergence gate passed: the server checks each stored-value probe"
