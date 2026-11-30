# Sourced by bin/deploy-gates (gate 2). With --resolve-create-as, pull
# resolves the columns of a CREATE TABLE AS in a --dump file on the
# server, and models it as a plain table with its comment and its
# index. The server refuses a query with a smuggled second statement
# before any statement runs. The tests are in tests/pull.rs and
# src/pull/create_as.rs; cargo test ignores them because they need a
# server.

cargo test --quiet --test pull -- --ignored --exact \
    create_table_as_resolves_on_the_server
cargo test --quiet --lib -- --ignored \
    pull::create_as::tests::the_server_refuses_a_smuggled_statement
echo "Convergence gate passed: pull resolves a CREATE TABLE AS"
