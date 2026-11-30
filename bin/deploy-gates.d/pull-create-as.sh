# Sourced by bin/deploy-gates (gate 2). pull resolves the columns of a
# CREATE TABLE AS in a --dump file on the server, and models it as a
# plain table with its comment and its index. The test is in
# tests/pull.rs; it is ignored by cargo test because it needs a server.

cargo test --quiet --test pull -- --ignored --exact \
    create_table_as_resolves_on_the_server
echo "Convergence gate passed: pull resolves a CREATE TABLE AS"
