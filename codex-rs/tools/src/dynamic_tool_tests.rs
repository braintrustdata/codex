use super::parse_dynamic_tool;
use super::parse_dynamic_tool_with_schema_max_bytes;
use crate::JsonSchema;
use crate::ToolDefinition;
use codex_protocol::dynamic_tools::DynamicToolFunctionSpec;
use jsonptr::PointerBuf;
use pretty_assertions::assert_eq;
use std::collections::BTreeMap;

#[test]
fn parse_dynamic_tool_sanitizes_input_schema() {
    let tool = DynamicToolFunctionSpec {
        name: "lookup_ticket".to_string(),
        description: "Fetch a ticket".to_string(),
        input_schema: serde_json::json!({
            "properties": {
                "id": {
                    "description": "Ticket identifier"
                }
            }
        }),
        output_schema: None,
        defer_loading: false,
    };

    assert_eq!(
        parse_dynamic_tool(&tool).expect("parse dynamic tool"),
        ToolDefinition {
            name: "lookup_ticket".to_string(),
            description: "Fetch a ticket".to_string(),
            input_schema: JsonSchema {
                inferred_type_paths: Box::new([PointerBuf::new()]),
                ..JsonSchema::object(
                    BTreeMap::from([("id".to_string(), JsonSchema::default())]),
                    /*required*/ None,
                    /*additional_properties*/ None,
                )
            },
            output_schema: None,
            defer_loading: false,
        }
    );
}

#[test]
fn parse_dynamic_tool_preserves_defer_loading() {
    let tool = DynamicToolFunctionSpec {
        name: "lookup_ticket".to_string(),
        description: "Fetch a ticket".to_string(),
        input_schema: serde_json::json!({
            "type": "object",
            "properties": {}
        }),
        output_schema: None,
        defer_loading: true,
    };

    assert_eq!(
        parse_dynamic_tool(&tool).expect("parse dynamic tool"),
        ToolDefinition {
            name: "lookup_ticket".to_string(),
            description: "Fetch a ticket".to_string(),
            input_schema: JsonSchema::object(
                BTreeMap::new(),
                /*required*/ None,
                /*additional_properties*/ None
            ),
            output_schema: None,
            defer_loading: true,
        }
    );
}

#[test]
fn parse_dynamic_tool_compacts_only_above_the_configured_schema_budget() {
    let tool = DynamicToolFunctionSpec {
        name: "run_eval".to_string(),
        description: "Run an eval".to_string(),
        input_schema: serde_json::json!({
            "type": "object",
            "properties": {
                "data": {"type": "string", "description": "x".repeat(6_000)}
            }
        }),
        output_schema: None,
        defer_loading: true,
    };
    let data_description = |definition: ToolDefinition| {
        definition.input_schema.properties.expect("properties")["data"]
            .description
            .as_ref()
            .map(|description| description.len())
    };

    assert_eq!(
        data_description(parse_dynamic_tool(&tool).expect("parse dynamic tool")),
        None
    );
    assert_eq!(
        data_description(
            parse_dynamic_tool_with_schema_max_bytes(&tool, Some(50_000))
                .expect("parse dynamic tool")
        ),
        Some(6_000)
    );
}
