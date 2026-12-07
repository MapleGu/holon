//! Conditional technical WorkItem completion; never delegates to ordinary completion.
use super::*;
use crate::runtime_db::work_item_delivery_finish::{FinishOutcome, FinishProof};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FinishRequest {
    client_request_id: String,
    expected_incarnation: u64,
    expected_revision: u64,
    message_id: String,
    turn_id: String,
    outcome: Option<FinishOutcome>,
}

pub(super) async fn post(
    Path((agent_id, work_item_id)): Path<(String, String)>,
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ApiJson(request): ApiJson<FinishRequest>,
) -> Result<impl IntoResponse, (StatusCode, Json<Value>)> {
    authorize_control(&headers, &state).map_err(authentication_error_response)?;
    let valid_id = |value: &str| {
        !value.is_empty()
            && value.len() <= 200
            && value.trim() == value
            && !value.chars().any(char::is_control)
    };
    if ![
        &agent_id,
        &work_item_id,
        &request.client_request_id,
        &request.message_id,
        &request.turn_id,
    ]
    .into_iter()
    .all(|v| valid_id(v))
        || request.expected_incarnation == 0
        || request.expected_revision == 0
        || request.expected_revision == u64::MAX
    {
        return Err(bad_request("invalid WorkItem delivery finish proof"));
    }
    let principal = control_actor(&headers, &state)
        .map_err(authentication_error_response)?
        .principal_id();
    let proof = FinishProof {
        agent_id: agent_id.clone(),
        principal,
        work_item_id,
        client_request_id: request.client_request_id,
        expected_incarnation: request.expected_incarnation,
        expected_revision: request.expected_revision,
        message_id: request.message_id,
        turn_id: request.turn_id,
        outcome: request.outcome,
    };
    let (_, receipt) = state
        .host
        .mutate_public_work_item_if_incarnation(
            &agent_id,
            request.expected_incarnation,
            move |runtime| async move { runtime.finish_work_item_delivery(proof).await },
        )
        .await
        .map_err(agent_access_error)?;
    Ok(Json(receipt))
}
