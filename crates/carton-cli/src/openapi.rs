use carton_wire::{
    ArtifactKind, ArtifactResponse, CreateInstanceRequest, CreateRunRequest, CreateSessionRequest,
    Endpoint, EndpointScope, HealthProbe, InstanceNetwork, InstanceResources, InstanceResponse,
    InstanceStatus, PatchInstanceRequest, ProviderRef, RegisterArtifactRequest, RunResponse,
    RunStatus, SessionResponse, SessionStatus,
};
use serde_json::{json, Value};
use utoipa::OpenApi;

#[derive(OpenApi)]
#[openapi(
    info(title = "Carton Controller API", version = "0.1.0"),
    components(schemas(
        CreateInstanceRequest,
        InstanceResponse,
        InstanceStatus,
        InstanceResources,
        InstanceNetwork,
        PatchInstanceRequest,
        CreateSessionRequest,
        SessionResponse,
        SessionStatus,
        CreateRunRequest,
        RunResponse,
        RunStatus,
        RegisterArtifactRequest,
        ArtifactResponse,
        ArtifactKind,
        ProviderRef,
        Endpoint,
        EndpointScope,
        HealthProbe,
    ))
)]
struct GeneratedSchemas;

fn schema_ref(name: &str) -> Value {
    json!({ "$ref": format!("#/components/schemas/{name}") })
}

fn json_content(schema: Value) -> Value {
    json!({ "application/json": { "schema": schema } })
}

fn response(description: &str, schema: Option<Value>) -> Value {
    let mut resp = json!({ "description": description });
    if let Some(schema) = schema {
        resp["content"] = json_content(schema);
    }
    resp
}

fn authenticated_operation(mut operation: Value, success_status: &str, success: Value) -> Value {
    operation["security"] = json!([{ "bearerAuth": [] }]);
    operation["responses"] = json!({
        success_status: success,
        "401": { "description": "Unauthorized" },
    });
    operation
}

fn id_parameter() -> Value {
    json!([{
        "name": "id",
        "in": "path",
        "required": true,
        "schema": { "type": "string" }
    }])
}

/// Build the OpenAPI 3.1 document for the controller REST API.
///
/// Component schemas come from the `carton-wire` `ToSchema` types; the
/// paths mirror `carton-controller-api`'s router.
pub fn build_openapi_document() -> Result<Value, String> {
    let generated = serde_json::to_value(GeneratedSchemas::openapi())
        .map_err(|e| format!("generated OpenAPI schemas could not be serialized: {e}"))?;
    let schemas = generated
        .get("components")
        .and_then(|c| c.get("schemas"))
        .cloned()
        .unwrap_or_else(|| json!({}));

    let instance = schema_ref("InstanceResponse");
    let paths = json!({
        "/v1/instances": {
            "post": authenticated_operation(
                json!({
                    "summary": "Create an instance",
                    "requestBody": {
                        "required": true,
                        "content": json_content(schema_ref("CreateInstanceRequest"))
                    }
                }),
                "200",
                response("Instance created", Some(instance.clone())),
            ),
            "get": authenticated_operation(
                json!({ "summary": "List instances" }),
                "200",
                response("Instances", Some(json!({ "type": "array", "items": instance.clone() }))),
            ),
        },
        "/v1/instances/{id}": {
            "parameters": id_parameter(),
            "get": authenticated_operation(
                json!({ "summary": "Get an instance" }),
                "200",
                response("Instance", Some(instance.clone())),
            ),
            "patch": authenticated_operation(
                json!({
                    "summary": "Patch an instance (binder-authenticated)",
                    "requestBody": {
                        "required": true,
                        "content": json_content(schema_ref("PatchInstanceRequest"))
                    }
                }),
                "200",
                response("Patched instance", Some(instance.clone())),
            ),
            "delete": authenticated_operation(
                json!({ "summary": "Delete an instance" }),
                "204",
                response("Deleted", None),
            ),
        },
        "/v1/instances/{id}/stop": {
            "parameters": id_parameter(),
            "post": authenticated_operation(
                json!({ "summary": "Stop an instance" }),
                "202",
                response("Stop accepted", None),
            ),
        },
        "/v1/sessions": {
            "post": authenticated_operation(
                json!({
                    "summary": "Create a session",
                    "requestBody": {
                        "required": true,
                        "content": json_content(schema_ref("CreateSessionRequest"))
                    }
                }),
                "200",
                response("Session created", Some(schema_ref("SessionResponse"))),
            ),
        },
        "/v1/sessions/{id}": {
            "parameters": id_parameter(),
            "get": authenticated_operation(
                json!({ "summary": "Get a session" }),
                "200",
                response("Session", Some(schema_ref("SessionResponse"))),
            ),
            "delete": authenticated_operation(
                json!({ "summary": "Delete a session" }),
                "204",
                response("Deleted", None),
            ),
        },
        "/v1/runs": {
            "post": authenticated_operation(
                json!({
                    "summary": "Create a run",
                    "requestBody": {
                        "required": true,
                        "content": json_content(schema_ref("CreateRunRequest"))
                    }
                }),
                "200",
                response("Run created", Some(schema_ref("RunResponse"))),
            ),
        },
        "/v1/runs/{id}": {
            "parameters": id_parameter(),
            "get": authenticated_operation(
                json!({ "summary": "Get a run" }),
                "200",
                response("Run", Some(schema_ref("RunResponse"))),
            ),
        },
        "/v1/artifacts": {
            "post": authenticated_operation(
                json!({
                    "summary": "Register an artifact",
                    "requestBody": {
                        "required": true,
                        "content": json_content(schema_ref("RegisterArtifactRequest"))
                    }
                }),
                "200",
                response("Artifact registered", Some(schema_ref("ArtifactResponse"))),
            ),
        },
        "/v1/artifacts/{id}": {
            "parameters": id_parameter(),
            "get": authenticated_operation(
                json!({ "summary": "Get an artifact" }),
                "200",
                response("Artifact", Some(schema_ref("ArtifactResponse"))),
            ),
        },
        "/health": {
            "get": {
                "summary": "Health check",
                "responses": {
                    "200": {
                        "description": "OK",
                        "content": {
                            "text/plain": {
                                "schema": { "type": "string" }
                            }
                        }
                    }
                }
            }
        },
    });

    Ok(json!({
        "openapi": "3.1.0",
        "info": { "title": "Carton Controller API", "version": "0.1.0" },
        "paths": paths,
        "components": {
            "schemas": schemas,
            "securitySchemes": {
                "bearerAuth": { "type": "http", "scheme": "bearer" }
            }
        }
    }))
}

pub fn export_openapi_json() -> Result<String, String> {
    serde_json::to_string_pretty(&build_openapi_document()?)
        .map_err(|e| format!("OpenAPI document could not be serialized: {e}"))
}
