//! Original-key, principal-scoped actual execution projection. Never activates a runtime.
use super::{
    agent_message_delivery::delivery_by_id,
    restricted_work_item_delivery_finish,
    work_item_delivery::{self, CancelScope, Receipt, ReceiptStatus},
};
use crate::domain::execution_protocol::{
    ExecutionAttempt, ExecutionAttemptState, ExecutionBinding, ExecutionOutcome,
    ExecutionOutcomeRecord, WorkItemOutcome,
};
use crate::runtime::AgentMessageDeliveryService;
use crate::runtime_error::{RuntimeError, RuntimeErrorDomain};
use crate::types::{
    MessageEnvelope, QueueEntryRecord, QueueEntryStatus, TurnNoBriefReason, TurnOwner, TurnRecord,
    TurnTerminalKind, WorkItemRecord,
};
use anyhow::{Context, Result};
use rusqlite::{params, OptionalExtension, Transaction};
use serde::Serialize;

#[derive(Debug, Serialize)]
pub(crate) struct RestrictedExecutionReadback {
    status: &'static str,
    turn_id: Option<String>,
    run_id: Option<String>,
    execution_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    outcome: Option<String>,
    settled: bool,
    discardable: bool,
    external_side_effect_possible: bool,
    output_pending_or_unknown: bool,
    source_work_revision: Option<u64>,
    work_item_revision: Option<u64>,
}
impl RestrictedExecutionReadback {
    fn unknown() -> Self {
        Self {
            status: "unknown",
            turn_id: None,
            run_id: None,
            execution_id: None,
            outcome: None,
            settled: false,
            discardable: false,
            external_side_effect_possible: false,
            output_pending_or_unknown: true,
            source_work_revision: None,
            work_item_revision: None,
        }
    }
}
fn conflict(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<RuntimeError>()
        .is_some_and(|error| error.descriptor().domain == RuntimeErrorDomain::Conflict)
}
fn discardable(
    tx: &Transaction<'_>,
    scope: &CancelScope,
    result: &RestrictedExecutionReadback,
) -> Result<bool> {
    if !result.settled || result.output_pending_or_unknown {
        return Ok(false);
    }
    let Some(revision) = result.source_work_revision else {
        return Ok(false);
    };
    let proof = restricted_work_item_delivery_finish::FinishProof {
        agent_id: scope.agent.clone(),
        principal: scope.principal.clone(),
        work_item_id: scope.work_item_id.clone(),
        client_request_id: scope.request_id.clone(),
        expected_incarnation: scope.incarnation,
        expected_revision: revision,
        message_id: scope.message_id.clone(),
        turn_id: result.turn_id.clone().unwrap_or_default(),
        outcome: "discarded".into(),
    };
    match restricted_work_item_delivery_finish::validate_tx(tx, &proof) {
        Ok(()) => Ok(true),
        Err(error) if conflict(&error) => Ok(false),
        Err(error) => Err(error),
    }
}
pub(crate) fn read(
    tx: &Transaction<'_>,
    receipt: &Receipt,
    principal: &str,
) -> Result<Option<RestrictedExecutionReadback>> {
    let ReceiptStatus::Accepted {
        message_id,
        work_item_id,
    } = &receipt.outcome
    else {
        return Ok(None);
    };
    let source = tx
        .query_row(
            "SELECT payload_json FROM messages WHERE agent_id=?1 AND message_id=?2",
            params![receipt.agent_id, message_id],
            |r| r.get::<_, String>(0),
        )
        .optional()?
        .map(|payload| serde_json::from_str::<MessageEnvelope>(&payload))
        .transpose()?;
    let Some(source) = source.filter(work_item_delivery::is_restricted) else {
        return Ok(None);
    };
    let mut result = RestrictedExecutionReadback::unknown();
    let scope = CancelScope {
        agent: receipt.agent_id.clone(),
        incarnation: receipt.incarnation,
        principal: principal.into(),
        request_id: receipt.client_request_id.clone(),
        work_item_id: work_item_id.clone(),
        message_id: message_id.clone(),
    };
    match scope.exact_message(tx) {
        Ok(_) => {}
        Err(error) if conflict(&error) => return Ok(Some(result)),
        Err(error) => return Err(error),
    };
    let work = tx
        .query_row(
            "SELECT payload_json FROM work_items WHERE agent_id=?1 AND work_item_id=?2",
            params![scope.agent, scope.work_item_id],
            |r| r.get::<_, String>(0),
        )
        .optional()?
        .map(|payload| serde_json::from_str::<WorkItemRecord>(&payload))
        .transpose()?;
    let Some(work) =
        work.filter(|work| work.id == scope.work_item_id && work.agent_id == scope.agent)
    else {
        return Ok(Some(result));
    };
    result.work_item_revision = Some(work.revision);
    let created = source
        .source_refs
        .get("restricted_delivery_created_work_item")
        .map(String::as_str)
        == Some("true");
    if created {
        result.source_work_revision = Some(1);
    }
    let queue = tx
        .query_row(
            "SELECT payload_json FROM queue_entries WHERE agent_id=?1 AND message_id=?2",
            params![scope.agent, scope.message_id],
            |r| r.get::<_, String>(0),
        )
        .optional()?
        .map(|payload| serde_json::from_str::<QueueEntryRecord>(&payload))
        .transpose()?;
    let Some(queue) =
        queue.filter(|queue| queue.agent_id == scope.agent && queue.message_id == scope.message_id)
    else {
        return Ok(Some(result));
    };
    if queue.status == QueueEntryStatus::Queued {
        result.status = "queued";
        result.output_pending_or_unknown = false;
        return Ok(Some(result));
    }
    if queue.status == QueueEntryStatus::Dropped {
        if let Some(revision) = scope.cancelled_work_revision(tx)? {
            result.status = "cancelled";
            result.settled = true;
            result.output_pending_or_unknown = false;
            if !created {
                result.source_work_revision = Some(revision);
            }
            result.discardable = discardable(tx, &scope, &result)?;
            return Ok(Some(result));
        }
    }
    let (_, _, id) = AgentMessageDeliveryService::work_item_delivery_locator(
        principal,
        &scope.agent,
        &scope.request_id,
    )?;
    let delivery = delivery_by_id(tx, &id)?.context("restricted readback ledger disappeared")?;
    let (Some(execution_id), Some(turn_id)) = (delivery.activation_id, delivery.turn_id) else {
        return Ok(Some(result));
    };
    let attempt=tx.query_row("SELECT payload_json FROM execution_protocol_attempts WHERE agent_id=?1 AND attempt_id=?2",
        params![scope.agent,execution_id],|r|r.get::<_,String>(0)).optional()?
        .map(|payload|serde_json::from_str::<ExecutionAttempt>(&payload)).transpose()?;
    let turn = tx
        .query_row(
            "SELECT payload_json FROM turn_records WHERE agent_id=?1 AND turn_id=?2",
            params![scope.agent, turn_id],
            |r| r.get::<_, String>(0),
        )
        .optional()?
        .map(|payload| serde_json::from_str::<TurnRecord>(&payload))
        .transpose()?;
    let (Some(attempt), Some(turn)) = (attempt, turn) else {
        return Ok(Some(result));
    };
    if attempt.agent_id != scope.agent
        || attempt.attempt_id != execution_id
        || attempt.source_message_id.as_deref() != Some(scope.message_id.as_str())
        || !matches!(&attempt.binding,ExecutionBinding::WorkItem {work_item_id} if work_item_id==&scope.work_item_id)
        || turn.agent_id != scope.agent
        || turn.turn_id != turn_id
        || turn.run_id.is_none()
        || turn.current_work_item_id.as_deref() != Some(scope.work_item_id.as_str())
        || !matches!(&turn.owner,Some(TurnOwner::WorkItem {work_item_id}) if work_item_id==&scope.work_item_id)
        || turn
            .trigger
            .as_ref()
            .and_then(|trigger| trigger.message_id.as_deref())
            != Some(scope.message_id.as_str())
        || turn.input_message_ids.as_slice() != [scope.message_id.as_str()]
        || turn.idle_input_batch.is_some()
        || !turn.live_input_batches.is_empty()
    {
        return Ok(Some(result));
    }
    match attempt.state {
        ExecutionAttemptState::Open => {
            let state = super::transitions::agent_state_tx(tx, &scope.agent)?
                .context("restricted readback State missing")?;
            if state.current_turn_id.as_deref() != Some(turn_id.as_str())
                || state.current_run_id != turn.run_id
                || !state
                    .current_execution_binding
                    .as_ref()
                    .is_some_and(|binding| {
                        binding.activation_id.as_deref() == Some(execution_id.as_str())
                            && binding.turn_id == turn_id
                            && binding.source_message_id == scope.message_id
                            && binding.work_item_id.as_deref() == Some(scope.work_item_id.as_str())
                    })
            {
                return Ok(Some(result));
            }
            result.status = "running";
        }
        ExecutionAttemptState::Settled if turn.terminal.is_some() => {
            let Some(outcome_id) = attempt.terminal_outcome_id.as_deref() else {
                return Ok(Some(result));
            };
            let outcome=tx.query_row("SELECT payload_json FROM execution_protocol_outcomes WHERE agent_id=?1 AND outcome_id=?2",
                params![scope.agent,outcome_id],|r|r.get::<_,String>(0)).optional()?
                .map(|payload|serde_json::from_str::<ExecutionOutcomeRecord>(&payload)).transpose()?;
            let Some(outcome) = outcome.filter(|outcome| {
                outcome.attempt_id == execution_id && outcome.outcome_id == outcome_id
            }) else {
                return Ok(Some(result));
            };
            if !matches!(
                queue.status,
                QueueEntryStatus::Processed
                    | QueueEntryStatus::Aborted
                    | QueueEntryStatus::Quarantined
                    | QueueEntryStatus::Dropped
                    | QueueEntryStatus::Interrupted
            ) {
                return Ok(Some(result));
            }
            if turn
                .terminal
                .as_ref()
                .is_some_and(|terminal| terminal.kind == TurnTerminalKind::Completed)
            {
                let canonical = turn.terminal.as_ref().is_some_and(|terminal| {
                    terminal.no_brief_reason == Some(TurnNoBriefReason::StructuredOutputOnly)
                }) && turn.produced_brief_ids.is_empty()
                    && queue.status == QueueEntryStatus::Processed
                    && matches!(&outcome.outcome,ExecutionOutcome::WorkItem(WorkItemOutcome::Pause {reason}) if reason=="work_item_delivery_settled");
                let result_settled=tx.query_row("SELECT result_settled FROM conversation_turn_revisions WHERE agent_id=?1 AND turn_id=?2",
                    params![scope.agent,turn_id],|r|r.get::<_,bool>(0)).optional()?.unwrap_or(false);
                if !canonical || !result_settled {
                    return Ok(Some(result));
                }
            }
            result.status = "settled";
            result.settled = true;
        }
        _ => return Ok(Some(result)),
    }
    result.turn_id = Some(turn_id);
    result.run_id = turn.run_id;
    result.execution_id = Some(execution_id);
    result.source_work_revision = attempt.admitted_fences.work_item_source_revision;
    result.external_side_effect_possible = turn.external_side_effect_possible;
    let completed = turn.terminal.as_ref().is_some_and(|terminal| {
        terminal.kind == TurnTerminalKind::Completed
            && terminal.no_brief_reason == Some(TurnNoBriefReason::StructuredOutputOnly)
    });
    result.output_pending_or_unknown = turn.external_side_effect_possible && !completed;
    result.outcome = turn
        .terminal
        .filter(|_| result.settled)
        .map(|terminal| {
            serde_json::to_value(terminal.kind)
                .map(|value| value.as_str().unwrap_or("unknown").to_owned())
        })
        .transpose()?;
    result.discardable = discardable(tx, &scope, &result)?;
    Ok(Some(result))
}
