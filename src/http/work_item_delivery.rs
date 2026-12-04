//! Control-plane admission of evidence for an exact WorkItem.
use super::*;
use crate::config::ApiPromptConfigFile;
use crate::runtime::AgentMessageDeliveryService;
use crate::runtime_db::work_item_delivery::{self, Receipt, ReceiptStatus};
use crate::runtime_error::RuntimeError;
use crate::types::{
    AgentMessageCallerContext, AgentMessageDeliveryError, AgentMessageDeliveryOutcome,
    AgentMessagePrincipalKind, AgentMessageSendRequest,
};
use anyhow::Context;
use std::num::NonZeroU64;

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DeliveryRequest {
    client_request_id: String,
    expected_incarnation: NonZeroU64,
    text: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    attachments: Vec<ControlPromptAttachment>,
    target: Target,
    source: Source,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Target {
    Create {
        objective: String,
    },
    Resume {
        work_item_id: String,
        wait_id: String,
    },
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Source {
    kind: SourceKind,
    source_id: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum SourceKind {
    Mail,
    Continuation,
    Work,
    ScheduledTask,
}

impl SourceKind {
    fn channel_id(&self) -> &'static str {
        match self {
            Self::Mail => "mail",
            Self::Continuation => "continuation",
            Self::Work => "work",
            Self::ScheduledTask => "scheduled_task",
        }
    }
}

fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 200 && id.trim() == id && !id.chars().any(char::is_control)
}

pub(super) async fn post(
    Path(agent_id): Path<String>,
    State(state): State<Arc<AppState>>,
    axum::Extension(limits): axum::Extension<ApiPromptConfigFile>,
    headers: HeaderMap,
    ApiJson(request): ApiJson<DeliveryRequest>,
) -> Result<impl IntoResponse, (StatusCode, Json<Value>)> {
    authorize_control(&headers, &state).map_err(authentication_error_response)?;
    let actor = control_actor(&headers, &state).map_err(authentication_error_response)?;
    if !valid_id(&request.client_request_id) || !valid_id(&request.source.source_id) {
        return Err(bad_request(
            "invalid WorkItem delivery request or source ID",
        ));
    }
    if request.text.trim().is_empty() {
        return Err(bad_request("WorkItem delivery requires text"));
    }
    let (work_item_id, wait_id, objective) = match &request.target {
        Target::Create { objective } if !objective.trim().is_empty() && objective.len() <= 4096 => {
            (
                crate::ids::work_item_id(),
                crate::ids::wait_condition_id(),
                Some(objective.clone()),
            )
        }
        Target::Resume {
            work_item_id,
            wait_id,
        } if valid_id(work_item_id) && valid_id(wait_id) => {
            (work_item_id.clone(), wait_id.clone(), None)
        }
        _ => return Err(bad_request("invalid WorkItem delivery target")),
    };
    if request
        .attachments
        .iter()
        .any(|attachment| !matches!(attachment, ControlPromptAttachment::Image(_)))
    {
        return Err(bad_request("WorkItem delivery attachments must be images"));
    }
    let semantic = serde_json::to_value(&request).map_err(|error| error_response(error.into()))?;
    let incarnation = request.expected_incarnation.get();
    let mut prepared = AgentMessageDeliveryService::prepare(
        AgentMessageSendRequest {
            target_agent_id: agent_id.clone(),
            content: MessageBody::Json { value: semantic },
            client_idempotency_key: request.client_request_id.clone(),
            correlation_id: None,
            causation_id: None,
            requested_priority: None,
            forward: false,
            reply_context_id: None,
        },
        AgentMessageCallerContext {
            caller_principal: actor.principal_id(),
            caller_agent_id: None,
            // The caller's control access and the message's authority are independent.
            principal_kind: AgentMessagePrincipalKind::Operator,
            route: "operator_control".into(),
            origin: MessageOrigin::Channel {
                channel_id: request.source.kind.channel_id().into(),
                sender_id: None,
            },
            authority_class: AuthorityClass::ExternalEvidence,
            delivery_surface: MessageDeliverySurface::HttpControlWorkItemDelivery,
            admission_context: control_admission_context(&state),
            current_turn_id: None,
            current_task_id: None,
            current_work_item_id: None,
            inherited_routing_context: None,
            routing_activation_id: None,
        },
    )
    .map_err(error_response)?;
    prepared.message.kind = MessageKind::ChannelEvent;
    prepared.message.work_item_id = Some(work_item_id.clone());
    prepared.message.routing_context = None;
    prepared.message.metadata = None;
    prepared
        .message
        .source_refs
        .insert("wait_id".into(), wait_id);
    prepared
        .message
        .source_refs
        .insert("source_id".into(), request.source.source_id);
    prepared.record.routing_context = None;
    prepared.record.expected_incarnation = Some(incarnation);
    prepared.record.work_item_id = Some(work_item_id);
    let attachment_max_bytes = limits.attachment_max_bytes();
    let (_, receipt) = state
        .host
        .mutate_public_work_item_if_incarnation(&agent_id, incarnation, move |runtime| async move {
            let delivery_id = &prepared.record.delivery_id;
            // The host keeps the per-agent lifecycle lock through this owned mutation.
            // Scope filenames to this delivery and lifecycle, separately from operator prompts.
            let attachment_key = format!("work-item-delivery:{incarnation}:{delivery_id}");
            let materialized = control::materialize_control_attachments(
                &runtime.agent_home(),
                request.text,
                request.attachments,
                attachment_max_bytes,
                Some(&attachment_key),
            )
            .map_err(|error| {
                RuntimeError::validation("invalid_work_item_attachment", error.to_string())
            })?;
            prepared.message.body = MessageBody::Text {
                text: materialized.text,
            };
            let result = runtime
                .enqueue_work_item_delivery(
                    prepared.message,
                    &prepared.record,
                    objective.as_deref(),
                )
                .await;
            let accepted = matches!(&result, Ok(receipt) if receipt.outcome == AgentMessageDeliveryOutcome::Accepted);
            if !accepted && !materialized.created_paths.is_empty() {
                // A late error can follow a committed admission. Retain files in that case,
                // and also when the durable record cannot be read with certainty.
                let retained = runtime.runtime_db().read_for_preparation(|tx| {
                    Ok(
                        crate::runtime_db::agent_message_delivery::delivery_by_id(tx, delivery_id)?
                            .is_some_and(|record| {
                                record.request_digest == prepared.record.request_digest
                                    && record.outcome == AgentMessageDeliveryOutcome::Accepted
                            }),
                    )
                });
                if matches!(retained, Ok(false)) {
                    control::remove_materialized_control_prompt_attachments(
                        &materialized.created_paths,
                    );
                }
            }
            result
        })
        .await
        .map_err(|error| match error {
            PublicAgentError::Runtime(error) => delivery_error(error),
            error => agent_access_error(error),
        })?;
    if receipt.outcome != AgentMessageDeliveryOutcome::Accepted {
        return Err(http_error(
            StatusCode::FORBIDDEN,
            HttpErrorEnvelope::new(
                "message_not_authorized",
                "WorkItem evidence admission was rejected",
            ),
        ));
    }
    let (Some(message_id), Some(work_item_id)) = (receipt.message_id, receipt.work_item_id) else {
        return Err(error_response(anyhow::anyhow!(
            "WorkItem delivery receipt lost its binding"
        )));
    };
    Ok(Json(Receipt {
        agent_id,
        incarnation,
        client_request_id: request.client_request_id,
        outcome: ReceiptStatus::Accepted {
            message_id,
            work_item_id,
        },
    }))
}

fn delivery_error(error: anyhow::Error) -> (StatusCode, Json<Value>) {
    let code = match error.downcast_ref::<AgentMessageDeliveryError>() {
        Some(AgentMessageDeliveryError::StaleIncarnation { .. }) => "agent_incarnation_mismatch",
        Some(AgentMessageDeliveryError::IdempotencyConflict { .. }) => "idempotency_conflict",
        None => return error_response(error),
    };
    http_error(
        StatusCode::CONFLICT,
        HttpErrorEnvelope::new(code, error.to_string()),
    )
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReceiptQuery {
    client_request_id: String,
}

pub(super) async fn get(
    Path(agent_id): Path<String>,
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<ReceiptQuery>,
) -> Result<impl IntoResponse, (StatusCode, Json<Value>)> {
    authorize_control(&headers, &state).map_err(authentication_error_response)?;
    let principal = control_actor(&headers, &state)
        .map_err(authentication_error_response)?
        .principal_id();
    let incarnation = conversation::request_incarnation(&headers)?
        .filter(|value| *value > 0)
        .ok_or_else(|| bad_request("expected incarnation required"))?;
    if !valid_id(&query.client_request_id) {
        return Err(bad_request("invalid WorkItem delivery request ID"));
    }
    let storage = state
        .host
        .operator_agent_read_storage(&agent_id)
        .map_err(agent_access_error)?;
    let receipt = storage
        .read_block("work_item_delivery.exact_receipt", move |storage| {
            storage
                .runtime_db()?
                .context("runtime DB missing")?
                .with_read(|connection| {
                    let tx = connection.transaction()?;
                    work_item_delivery::lookup(
                        &tx,
                        &agent_id,
                        incarnation,
                        &principal,
                        &query.client_request_id,
                    )
                })
        })
        .await
        .map_err(conversation::conversation_error)?;
    Ok(Json(receipt))
}
