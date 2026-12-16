# Sourced by bin/deploy-gates (gate 2). A function or procedure with no
# `parameters` can give its argument types at the end of its name, and
# that is the same routine as the one that pull writes with its
# parameters, thus the plan stays empty. A type can be written as an
# alias (`int4` is `integer`), and `()` is no arguments.

routines="${WORKDIR}/project"
psql -d "${TARGET_DB}" -q -v ON_ERROR_STOP=1 <<'SQL'
CREATE FUNCTION test.gate_short_two(text, text) RETURNS text
    LANGUAGE sql AS $$ SELECT 'ab'::text $$;
CREATE FUNCTION test.gate_short_none() RETURNS integer
    LANGUAGE sql AS $$ SELECT 1 $$;
CREATE PROCEDURE test.gate_short_proc(integer, varchar)
    LANGUAGE sql AS $$ SELECT 1 $$;
-- an earlier step takes the default EXECUTE of PUBLIC away from new
-- routines, and the project has the built-in grant
GRANT EXECUTE ON FUNCTION test.gate_short_two(text, text) TO PUBLIC;
GRANT EXECUTE ON FUNCTION test.gate_short_none() TO PUBLIC;
GRANT EXECUTE ON PROCEDURE test.gate_short_proc(integer, varchar)
    TO PUBLIC;
SQL

cat > "${routines}/functions/test/gate_short_two.yaml" <<'YAML'
---
name: gate_short_two(text, text)
schema: test
owner: postgres
returns: text
language: sql
definition: ' SELECT ''ab''::text '
YAML
cat > "${routines}/functions/test/gate_short_none.yaml" <<'YAML'
---
name: gate_short_none()
schema: test
owner: postgres
returns: integer
language: sql
definition: ' SELECT 1 '
YAML
mkdir -p "${routines}/procedures/test"
cat > "${routines}/procedures/test/gate_short_proc.yaml" <<'YAML'
---
name: gate_short_proc(int4, character varying)
schema: test
owner: postgres
language: sql
definition: ' SELECT 1 '
YAML
expect_empty_plan "routines named with their argument types"

# a changed body is made again in place, as it is for the pulled form
sed -i.bak 's/SELECT 1 /SELECT 2 /' \
    "${routines}/procedures/test/gate_short_proc.yaml"
rm "${routines}/procedures/test/gate_short_proc.yaml.bak"
./target/debug/pglifecycle deploy -o "${WORKDIR}/short.sql" \
    -d "${TARGET_DB}" "${routines}"
if ! grep -q '^-- destructive statements: none' "${WORKDIR}/short.sql" \
        || ! grep -q '^CREATE OR REPLACE PROCEDURE' "${WORKDIR}/short.sql"
then
    echo "Convergence gate FAILED: a changed procedure body, named" \
        "with its argument types, was not made again in place" >&2
    cat "${WORKDIR}/short.sql" >&2
    exit 1
fi
./target/debug/pglifecycle deploy --apply -d "${TARGET_DB}" "${routines}"
expect_empty_plan "a changed body of a routine named with its types"

rm "${routines}/functions/test/gate_short_two.yaml" \
    "${routines}/functions/test/gate_short_none.yaml" \
    "${routines}/procedures/test/gate_short_proc.yaml"
psql -d "${TARGET_DB}" -q -v ON_ERROR_STOP=1 <<'SQL'
DROP FUNCTION test.gate_short_two(text, text);
DROP FUNCTION test.gate_short_none();
DROP PROCEDURE test.gate_short_proc(integer, varchar);
SQL
expect_empty_plan "the function-shorthand step leaves the database unchanged"
