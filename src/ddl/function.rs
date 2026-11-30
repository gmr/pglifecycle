//! Functions and procedures (CreateFunctionStmt)

use serde_json::Value;
use tree_sitter::Node;

use crate::ddl::object::{string_value, unstring};
use crate::ddl::{NodeExt, Statement, any_name, unquote};
use crate::models::{Function, FunctionParameter, is_list_setting};

/// CREATE [OR REPLACE] FUNCTION/PROCEDURE → Function
pub(crate) fn create_function(
    node: &Node,
    src: &str,
) -> Result<Statement, String> {
    let name = node
        .child_of_kind("func_name")
        .map(|n| any_name(&n, src))
        .ok_or_else(|| String::from("CREATE FUNCTION without a name"))?;
    let mut function = Function {
        name: name.name,
        schema: name.schema.unwrap_or_default(),
        owner: String::new(),
        sql: None,
        parameters: None,
        // a plain RETURNS uses func_return; RETURNS TABLE(...) instead
        // carries a table_func_column_list (no func_return node)
        returns: node
            .child_of_kind("func_return")
            .map(|n| n.text(src).to_string())
            .or_else(|| {
                node.child_of_kind("table_func_column_list")
                    .map(|cols| format!("TABLE({})", cols.text(src)))
            }),
        language: None,
        transform_types: None,
        window: None,
        immutable: None,
        stable: None,
        volatile: None,
        leak_proof: None,
        called_on_null_input: None,
        strict: None,
        security: None,
        parallel: None,
        cost: None,
        rows: None,
        support: None,
        configuration: None,
        definition: None,
        sql_body: None,
        object_file: None,
        link_symbol: None,
        comment: None,
        security_labels: None,
    };
    let parameters: Vec<FunctionParameter> = node
        .find_all("func_arg_with_default")
        .iter()
        .map(|arg| parameter(arg, src))
        .collect();
    // a function with OUT parameters may omit RETURNS: PostgreSQL then
    // returns the type of the one OUT parameter, or record for more
    if function.returns.is_none()
        && node.child_of_kind("kw_function").is_some()
    {
        let outs: Vec<&FunctionParameter> = parameters
            .iter()
            .filter(|p| matches!(p.mode.as_str(), "OUT" | "INOUT"))
            .collect();
        function.returns = match outs.as_slice() {
            [] => None,
            [one] => Some(one.data_type.clone()),
            _ => Some(String::from("record")),
        };
    }
    if !parameters.is_empty() {
        function.parameters = Some(parameters);
    }
    for option in node.find_all("createfunc_opt_item") {
        if option.has("kw_language") {
            function.language = option
                .child_of_kind("NonReservedWord_or_Sconst")
                .map(|n| unquote(n.text(src)));
        } else if option.has("kw_as") {
            if let Some(func_as) = option.child_of_kind("func_as") {
                let sconsts = func_as.find_all("Sconst");
                match sconsts.as_slice() {
                    [object_file, link_symbol] => {
                        function.object_file =
                            Some(string_value(object_file, src));
                        function.link_symbol =
                            Some(string_value(link_symbol, src));
                    }
                    [body] => {
                        function.definition = Some(string_value(body, src));
                    }
                    _ => {}
                }
            }
        } else if option.has("kw_window") {
            function.window = Some(true);
        } else if option.has("kw_transform") {
            let transform_types: Vec<String> = option
                .find_all("Typename")
                .iter()
                .map(|n| n.text(src).to_string())
                .collect();
            if !transform_types.is_empty() {
                function.transform_types = Some(transform_types);
            }
        } else if let Some(common) =
            option.child_of_kind("common_func_opt_item")
        {
            apply_common_option(&mut function, &common, src);
        }
    }
    // a SQL-standard body, BEGIN ATOMIC ... END, kept as written
    function.sql_body = node
        .child_of_kind("opt_routine_body")
        .map(|n| n.text(src).to_string());
    if node.child_of_kind("kw_procedure").is_some() {
        return Ok(Statement::CreateProcedure(Box::new(
            crate::models::Procedure::from_function(function),
        )));
    }
    Ok(Statement::CreateFunction(Box::new(function)))
}

fn apply_common_option(function: &mut Function, node: &Node, src: &str) {
    // every branch but the SET clause is keyed on a keyword that's a
    // *direct* child of `common_func_opt_item` (one alternative per
    // grammar production), so a single pass over the direct children
    // replaces what were repeated recursive `has()` walks of the same
    // small subtree
    let mut cursor = node.walk();
    let kinds: Vec<&str> =
        node.children(&mut cursor).map(|c| c.kind()).collect();
    let has = |kind: &str| kinds.contains(&kind);

    if has("kw_immutable") {
        function.immutable = Some(true);
    } else if has("kw_stable") {
        function.stable = Some(true);
    } else if has("kw_volatile") {
        function.volatile = Some(true);
    } else if has("kw_leakproof") {
        function.leak_proof = Some(!has("kw_not"));
    } else if has("kw_strict") {
        function.strict = Some(true);
    } else if has("kw_called") {
        function.called_on_null_input = Some(true);
    } else if has("kw_null") && has("kw_returns") {
        function.called_on_null_input = Some(false);
    } else if has("kw_security") {
        function.security = Some(
            if has("kw_definer") {
                "DEFINER"
            } else {
                "INVOKER"
            }
            .to_string(),
        );
    } else if has("kw_parallel") {
        function.parallel = node
            .child_of_kind("ColId")
            .map(|n| n.text(src).to_uppercase());
    } else if has("kw_cost") {
        function.cost = node
            .child_of_kind("NumericOnly")
            .and_then(|n| n.text(src).parse().ok());
    } else if has("kw_rows") {
        function.rows = node
            .child_of_kind("NumericOnly")
            .and_then(|n| n.text(src).parse().ok());
    } else if has("kw_support") {
        function.support = node
            .child_of_kind("any_name")
            .map(|n| n.text(src).to_string());
    } else if node.has("kw_set")
        // `kw_set`/`set_rest_more` live inside a nested
        // `FunctionSetResetClause` child, not directly under this
        // node, so this one genuinely needs the recursive search
        && let Some(config) = node.find("set_rest_more")
        && let Some((name, value)) = setting(&config, src)
    {
        function
            .configuration
            .get_or_insert_default()
            .insert(name, value);
    }
}

/// The name and the value of a SET clause, `name TO value [, ...]`, of
/// a routine or of ALTER ROLE. pg_dump and pg_dumpall write each element
/// of a list setting as its own string constant, so a value with more
/// than one element is a list of them. A list setting whose one element
/// has a comma is also a list, because the project refuses that setting
/// as one string with a comma.
pub(crate) fn setting(node: &Node, src: &str) -> Option<(String, Value)> {
    let set = node.find("generic_set")?;
    // mixed-case GUC names (e.g. "IntervalStyle") are quoted by pg_dump
    let name = unquote(set.find("var_name")?.text(src));
    let mut values: Vec<String> = set
        .find_all("var_value")
        .iter()
        .map(|v| unstring(v.text(src)))
        .collect();
    let value = match values.as_slice() {
        [] => return None,
        [one] if !(is_list_setting(&name) && one.contains(',')) => {
            Value::String(values.remove(0))
        }
        _ => Value::Array(values.into_iter().map(Value::String).collect()),
    };
    Some((name, value))
}

fn parameter(node: &Node, src: &str) -> FunctionParameter {
    let mode = node
        .find("arg_class")
        // `IN OUT` is a synonym of `INOUT`
        .map(|n| n.text(src).split_whitespace().collect::<String>())
        .map(|mode| mode.to_uppercase())
        .unwrap_or_else(|| String::from("IN"));
    FunctionParameter {
        mode,
        data_type: node
            .find("func_type")
            .map(|n| n.text(src).to_string())
            .unwrap_or_default(),
        name: node.find("param_name").map(|n| unquote(n.text(src))),
        default: node
            .child_of_kind("a_expr")
            .map(|n| serde_json::Value::String(n.text(src).to_string())),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::ddl::Parser;

    fn parse_one(sql: &str) -> Statement {
        let mut parser = Parser::new().unwrap();
        let mut statements = parser.parse(sql).unwrap();
        assert_eq!(statements.len(), 1, "expected one statement");
        statements.remove(0)
    }

    #[test]
    fn config_unquotes_mixed_case_guc() {
        let Statement::CreateFunction(function) = parse_one(
            "CREATE FUNCTION test.f() RETURNS integer LANGUAGE sql \
             SET \"IntervalStyle\" TO 'postgres' AS $$ SELECT 1 $$;",
        ) else {
            panic!("expected CreateFunction")
        };
        let config = function.configuration.unwrap();
        assert_eq!(
            config.get("IntervalStyle"),
            Some(&serde_json::Value::String("postgres".into()))
        );
    }

    /// The settings of a routine as pg_dump writes them
    fn settings(clauses: &str) -> serde_json::Map<String, serde_json::Value> {
        let sql = format!(
            "CREATE FUNCTION test.f() RETURNS integer LANGUAGE sql \
             {clauses} AS $$ SELECT 1 $$;"
        );
        let Statement::CreateFunction(function) = parse_one(&sql) else {
            panic!("expected CreateFunction")
        };
        function.configuration.unwrap()
    }

    /// pg_dump writes each element of a list setting as its own string
    /// constant, with no identifier quotes
    #[test]
    fn config_list_is_one_item_for_each_element() {
        let config = settings(
            "SET search_path TO 'pg_catalog', 'pg_temp' \
             SET temp_tablespaces TO 'fast', 'Slow Disk'",
        );
        assert_eq!(config["search_path"], json!(["pg_catalog", "pg_temp"]));
        assert_eq!(config["temp_tablespaces"], json!(["fast", "Slow Disk"]));
    }

    #[test]
    fn config_list_elements_keep_their_text() {
        let config = settings(
            "SET search_path TO 'my schema', '$user', 'it''s', 'Quo\"te', ''",
        );
        assert_eq!(
            config["search_path"],
            json!(["my schema", "$user", "it's", "Quo\"te", ""])
        );
    }

    /// One element is a string. A list setting whose one element has a
    /// comma stays a list, because the string form of it is refused
    #[test]
    fn config_one_element() {
        let config = settings(
            "SET search_path TO 'pg_catalog' SET work_mem TO '64MB' \
             SET \"DateStyle\" TO 'iso, mdy'",
        );
        assert_eq!(config["search_path"], json!("pg_catalog"));
        assert_eq!(config["work_mem"], json!("64MB"));
        assert_eq!(config["DateStyle"], json!("iso, mdy"));
        let config = settings("SET search_path TO ''");
        assert_eq!(config["search_path"], json!(""));
        let config = settings("SET search_path TO 'a,b'");
        assert_eq!(config["search_path"], json!(["a,b"]));
    }

    #[test]
    fn returns_table_is_captured() {
        // RETURNS TABLE(...) has no func_return node; the columns must
        // still land in `returns` or the function fails schema validation
        let Statement::CreateFunction(function) = parse_one(
            "CREATE FUNCTION test.report(in_id integer) \
             RETURNS TABLE(id integer, total bigint) LANGUAGE sql \
             AS $$ SELECT 1 $$;",
        ) else {
            panic!("expected CreateFunction")
        };
        assert_eq!(
            function.returns,
            Some("TABLE(id integer, total bigint)".into())
        );
    }

    #[test]
    fn parses_create_function() {
        let Statement::CreateFunction(function) = parse_one(
            "CREATE FUNCTION test.fn(a integer, b text DEFAULT 'x') \
             RETURNS text\n    LANGUAGE sql STABLE\n    AS $$ SELECT b \
             $$;",
        ) else {
            panic!("expected CreateFunction")
        };
        assert_eq!(function.schema, "test");
        assert_eq!(function.name, "fn");
        assert_eq!(function.returns, Some("text".into()));
        assert_eq!(function.language, Some("sql".into()));
        assert_eq!(function.stable, Some(true));
        assert_eq!(function.definition, Some(" SELECT b ".into()));
        let parameters = function.parameters.unwrap();
        assert_eq!(parameters.len(), 2);
        assert_eq!(parameters[0].mode, "IN");
        assert_eq!(parameters[0].name, Some("a".into()));
        assert_eq!(parameters[0].data_type, "integer");
        assert_eq!(parameters[1].default, Some(json!("'x'")));
    }

    #[test]
    fn parses_function_options() {
        let Statement::CreateFunction(function) = parse_one(
            "CREATE FUNCTION f(OUT result integer) RETURNS integer \
             LANGUAGE plpgsql SECURITY DEFINER STRICT COST 100 \
             AS $_$BEGIN END$_$;",
        ) else {
            panic!("expected CreateFunction")
        };
        assert_eq!(function.security, Some("DEFINER".into()));
        assert_eq!(function.strict, Some(true));
        assert_eq!(function.cost, Some(100));
        assert_eq!(function.definition, Some("BEGIN END".into()));
        let parameters = function.parameters.unwrap();
        assert_eq!(parameters[0].mode, "OUT");
    }

    #[test]
    fn identity_keeps_out_parameters() {
        // pg_get_function_identity_arguments (PG17) includes OUT
        // params, so COMMENT ON / GRANT ON FUNCTION signatures carry
        // them; identity() must match or the comment goes unattached
        let Statement::CreateFunction(function) = parse_one(
            "CREATE FUNCTION public.get_count(in_a_id integer, \
             in_from timestamp with time zone, OUT upload_count bigint) \
             RETURNS bigint LANGUAGE sql AS $$ SELECT 1::bigint $$;",
        ) else {
            panic!("expected CreateFunction")
        };
        assert_eq!(
            function.identity(),
            "get_count(in_a_id integer, in_from timestamp with time \
             zone, OUT upload_count bigint)"
        );
    }

    #[test]
    fn parses_c_language_function() {
        let Statement::CreateFunction(function) = parse_one(
            "CREATE FUNCTION test.c_fn(a integer) RETURNS integer \
             LANGUAGE c AS 'ext_module', 'c_fn';",
        ) else {
            panic!("expected CreateFunction")
        };
        assert_eq!(function.language, Some("c".into()));
        assert_eq!(function.object_file, Some("ext_module".into()));
        assert_eq!(function.link_symbol, Some("c_fn".into()));
        assert_eq!(function.definition, None);
    }

    #[test]
    fn parses_transform_types() {
        let Statement::CreateFunction(function) = parse_one(
            "CREATE FUNCTION test.fn(a hstore) RETURNS integer \
             LANGUAGE plpython3u TRANSFORM FOR TYPE hstore \
             AS $$ return 1 $$;",
        ) else {
            panic!("expected CreateFunction")
        };
        assert_eq!(function.transform_types, Some(vec!["hstore".into()]));
    }

    #[test]
    fn parses_unqualified_function() {
        let Statement::CreateFunction(function) = parse_one(
            "CREATE FUNCTION uppercase(value text) RETURNS text \
             LANGUAGE sql AS $$ SELECT upper(value) $$;",
        ) else {
            panic!("expected CreateFunction")
        };
        assert_eq!(function.schema, "");
        assert_eq!(function.name, "uppercase");
    }

    #[test]
    fn parses_procedures_and_standard_bodies() {
        let Statement::CreateProcedure(procedure) = parse_one(
            "CREATE PROCEDURE s.noop()\n    LANGUAGE sql\n    BEGIN ATOMIC\n \
             SELECT 1;\nEND;",
        ) else {
            panic!("expected CreateProcedure")
        };
        assert_eq!(procedure.name, "noop");
        assert_eq!(
            procedure.sql_body.as_deref(),
            Some("BEGIN ATOMIC\n SELECT 1;\nEND")
        );
        let Statement::CreateFunction(function) = parse_one(
            "CREATE FUNCTION s.f() RETURNS integer LANGUAGE sql BEGIN ATOMIC \
             SELECT 42; END;",
        ) else {
            panic!("expected CreateFunction")
        };
        assert_eq!(
            function.sql_body.as_deref(),
            Some("BEGIN ATOMIC SELECT 42; END")
        );
    }

    /// The return type of a function written with no RETURNS clause
    fn returns(sql: &str) -> Option<String> {
        let Statement::CreateFunction(function) = parse_one(sql) else {
            panic!("expected CreateFunction")
        };
        function.returns
    }

    #[test]
    fn returns_record_from_two_out_parameters() {
        assert_eq!(
            returns(
                "CREATE FUNCTION test.f(IN a text, OUT list_id INTEGER, \
                 OUT list UUID) LANGUAGE sql AS $$ SELECT 1, NULL $$;"
            )
            .as_deref(),
            Some("record")
        );
    }

    #[test]
    fn returns_the_type_of_one_out_parameter() {
        assert_eq!(
            returns(
                "CREATE FUNCTION test.f(a text, OUT n INTEGER) \
                 LANGUAGE sql AS $$ SELECT 1 $$;"
            )
            .as_deref(),
            Some("INTEGER")
        );
    }

    #[test]
    fn returns_counts_inout_parameters() {
        let sql = |mode: &str| {
            format!(
                "CREATE FUNCTION test.f({mode} a integer, OUT b text) \
                 LANGUAGE sql AS $$ SELECT 1, 'x' $$;"
            )
        };
        assert_eq!(returns(&sql("INOUT")).as_deref(), Some("record"));
        assert_eq!(returns(&sql("IN OUT")).as_deref(), Some("record"));
        let Statement::CreateFunction(function) = parse_one(&sql("IN OUT"))
        else {
            panic!("expected CreateFunction")
        };
        assert_eq!(function.parameters.unwrap()[0].mode, "INOUT");
    }

    #[test]
    fn returns_keeps_an_explicit_returns_clause() {
        assert_eq!(
            returns(
                "CREATE FUNCTION test.f(OUT a integer, OUT b text) \
                 RETURNS SETOF record LANGUAGE sql AS $$ SELECT 1, 'x' $$;"
            )
            .as_deref(),
            Some("SETOF record")
        );
    }
}
