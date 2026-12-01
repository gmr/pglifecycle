# Sourced by bin/deploy-gates (gate 2). Pull keeps a LIST value `true`
# and `'true'` as the same string, and a bound of a multi-column RANGE
# key as a list. Against a live database, the server deparses the
# project bound and the database bound, thus:
#
# 1. A boolean LIST bound and a two-column RANGE bound that are equal
#    to the database bound give an empty plan.
# 2. A changed bound is still a change.

bounds="${WORKDIR}/project/tables/test/partition_bounds.yaml"
periods="${WORKDIR}/project/tables/test/partition_periods.yaml"
mkdir -p "${bounds%/*}"

# $1 is the LIST value of the first partition, $2 the start of the
# RANGE partition
write_partition_bounds() {
    cat > "${bounds}" <<YAML
---
name: partition_bounds
schema: test
owner: postgres
columns:
- name: f
  data_type: boolean
partition:
  type: LIST
  columns:
  - f
partitions:
- name: partition_bounds_set
  schema: test
  for_values_in:
  - $1
- name: partition_bounds_unset
  schema: test
  for_values_in:
  - null
YAML
    cat > "${periods}" <<YAML
---
name: partition_periods
schema: test
owner: postgres
columns:
- name: y
  data_type: integer
- name: m
  data_type: integer
partition:
  type: RANGE
  columns:
  - y
  - m
partitions:
- name: partition_periods_2020
  schema: test
  for_values_from: $2
  for_values_to: ['2021', MAXVALUE]
YAML
}

# $1 is a pattern that the plan with --allow-drop must have, $2 says
# what the step checks
expect_bound_change() {
    ./target/debug/pglifecycle deploy --allow-drop \
        -o "${WORKDIR}/partition-bounds.sql" -d "${TARGET_DB}" \
        "${WORKDIR}/project"
    if ! grep -Eq "$1" "${WORKDIR}/partition-bounds.sql"; then
        echo "Convergence gate FAILED: $2" >&2
        cat "${WORKDIR}/partition-bounds.sql" >&2
        exit 1
    fi
    echo "Convergence gate passed: $2"
}

write_partition_bounds "true" "['2020', 1]"
./target/debug/pglifecycle deploy --apply -d "${TARGET_DB}" \
    "${WORKDIR}/project"
expect_empty_plan "equal boolean and two-column bounds are unchanged"

write_partition_bounds "false" "['2020', 1]"
expect_bound_change "IN \(False\)" "a changed boolean bound is a change"
write_partition_bounds "true" "['2020', 2]"
expect_bound_change "FROM \('2020', 2\)" \
    "a changed two-column bound is a change"
write_partition_bounds "true" "['2020', 1]"
expect_empty_plan "the reverted bounds are unchanged"

rm "${bounds}" "${periods}"
psql -d "${TARGET_DB}" -q -v ON_ERROR_STOP=1 \
    -c "DROP TABLE test.partition_bounds, test.partition_periods;"
expect_empty_plan "the partition-bounds step leaves the database unchanged"
