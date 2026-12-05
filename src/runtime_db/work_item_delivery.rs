//! WorkItem delivery bindings are checked in the canonical queue transaction.
use super::agent_message_delivery::delivery_by_id;
use super::conversation::{active_agent_identity, ConversationReadError};
use super::transitions::{WaitTransitionCommand, WorkItemMutation};
use crate::domain::execution_protocol::{WorkItemExecutionRecord, WorkItemExecutionState};
use crate::runtime::AgentMessageDeliveryService;
use crate::runtime_error::{RuntimeError, RuntimeErrorDomain};
use crate::types::{
    AgentMessageDeliveryOutcome, AgentMessageDeliveryRejectionCode, MessageDeliverySurface,
    MessageEnvelope, WorkItemRecord, WorkItemState,
};
use anyhow::{ensure, Context, Result};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::Serialize;

pub(super) fn rejection_error(
    code: AgentMessageDeliveryRejectionCode,
    diagnostic: &str,
) -> RuntimeError {
    use AgentMessageDeliveryRejectionCode as Rejection;
    let (domain, code) = match code {
        Rejection::MessageNotAuthorized => (RuntimeErrorDomain::Policy, "message_not_authorized"),
        Rejection::AgentStopped => (RuntimeErrorDomain::Conflict, "agent_stopped"),
        Rejection::AgentDeleting => (RuntimeErrorDomain::Conflict, "agent_deleting"),
        Rejection::TargetNotFound | Rejection::AgentDeleted => {
            (RuntimeErrorDomain::NotFound, "agent_not_found")
        }
        _ => (RuntimeErrorDomain::Conflict, "work_item_delivery_rejected"),
    };
    RuntimeError::new(domain, code, diagnostic)
}

pub(crate) fn wait_conflict() -> RuntimeError {
    RuntimeError::new(
        RuntimeErrorDomain::Conflict,
        "work_item_wait_changed",
        "WorkItem has no matching active external wait",
    )
}

pub(super) fn require_open_work_item_tx(
    tx: &Transaction<'_>,
    message: &MessageEnvelope,
    registration: Option<&WaitTransitionCommand>,
) -> Result<()> {
    if message
        .source_refs
        .contains_key(super::work_item_delivery_model::EXPECTED_MODEL)
    {
        let identity = active_agent_identity(tx, &message.agent_id)?.context(unavailable())?;
        super::work_item_delivery_model::validate_admission(
            tx,
            message,
            identity.agent_incarnation,
        )?;
    }
    let work_item_id = message
        .work_item_id
        .as_deref()
        .context("missing WorkItem delivery target")?;
    if let Some(registration) = registration {
        ensure!(
            matches!(registration.work_items.as_slice(), [WorkItemMutation::Insert { record }]
            if record.id == work_item_id && record.agent_id == message.agent_id && record.state == WorkItemState::Open),
            "initial WorkItem delivery must insert its target"
        );
        ensure!(
            registration.wait_conditions.len() == 1,
            "initial WorkItem delivery must register one wait"
        );
        return Ok(());
    }
    let payloads: Option<(String, String)> = tx
        .query_row(
            "SELECT work.payload_json, execution.payload_json
         FROM work_items AS work
         JOIN execution_protocol_work_items AS execution USING (agent_id, work_item_id)
         WHERE work.agent_id = ?1 AND work.work_item_id = ?2",
            params![message.agent_id, work_item_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let (work, execution) = payloads.context(wait_conflict())?;
    let work: WorkItemRecord = serde_json::from_str(&work)?;
    let execution: WorkItemExecutionRecord = serde_json::from_str(&execution)?;
    let expected_wait = crate::wake_contract::authoritative_wait_correlation(message);
    ensure!(
        work.state == WorkItemState::Open
            && work.id == work_item_id
            && work.agent_id == message.agent_id
            && work.revision == execution.source_revision
            && matches!(&execution.state, WorkItemExecutionState::Waiting { wait, .. }
                if Some(wait.wait_id.as_str()) == expected_wait),
        wait_conflict()
    );
    Ok(())
}

#[derive(Debug, Serialize)]
pub(crate) struct Receipt {
    pub agent_id: String,
    pub incarnation: u64,
    pub client_request_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_model: Option<String>,
    #[serde(flatten)]
    pub outcome: ReceiptStatus,
}

#[derive(Debug, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub(crate) enum ReceiptStatus {
    Accepted {
        message_id: String,
        work_item_id: String,
    },
    NotFound,
    Unknown,
}

pub(crate) fn lookup(
    connection: &Connection,
    agent_id: &str,
    incarnation: u64,
    principal: &str,
    request_id: &str,
) -> Result<Receipt> {
    lookup_in(
        connection,
        agent_id,
        incarnation,
        principal,
        request_id,
        false,
    )
}

fn lookup_in(
    connection: &Connection,
    agent_id: &str,
    incarnation: u64,
    principal: &str,
    request_id: &str,
    recovery: bool,
) -> Result<Receipt> {
    let actual = if recovery {
        recovery_incarnation(connection, agent_id)?
    } else {
        active_agent_identity(connection, agent_id)?.map(|identity| identity.agent_incarnation)
    };
    ensure!(
        actual == Some(incarnation),
        ConversationReadError::IdentityChanged
    );
    let (scope, key_digest, id) =
        AgentMessageDeliveryService::work_item_delivery_locator(principal, agent_id, request_id)?;
    let record = delivery_by_id(connection, &id)?;
    let stored_expected_model = record
        .as_ref()
        .and_then(|record| record.expected_model.as_ref())
        .map(|model| model.as_string());
    let outcome = match record {
        None => ReceiptStatus::NotFound,
        Some(record)
            if record.delivery_id == id
                && record.idempotency_scope == scope
                && record.idempotency_key_digest == key_digest
                && record.target_agent_id == agent_id
                && record.expected_incarnation == Some(incarnation)
                && record.caller.caller_principal == principal
                && record.caller.delivery_surface
                    == MessageDeliverySurface::HttpControlWorkItemDelivery
                && record.outcome == AgentMessageDeliveryOutcome::Accepted
                && record.accepted_at.is_some() =>
        {
            match (record.message_id, record.work_item_id) {
                (Some(message_id), Some(work_item_id)) => ReceiptStatus::Accepted {
                    message_id,
                    work_item_id,
                },
                _ => ReceiptStatus::Unknown,
            }
        }
        Some(_) => ReceiptStatus::Unknown,
    };
    let expected_model = matches!(&outcome, ReceiptStatus::Accepted { .. })
        .then_some(stored_expected_model)
        .flatten();
    Ok(Receipt {
        expected_model,
        agent_id: agent_id.into(),
        incarnation,
        client_request_id: request_id.into(),
        outcome,
    })
}

// Recovery may observe the existing deletion window; HTTP authority stays Active-only.
pub(crate) fn recovery_incarnation(c: &Connection, agent: &str) -> Result<Option<u64>> {
    Ok(c.query_row("SELECT COALESCE(json_extract(payload_json,'$.incarnation'),1) FROM agent_identities WHERE agent_id=?1 AND status IN ('active','deleting')",
        [agent], |r|r.get(0)).optional()?)
}

// This marker is written only by authenticated restricted admission and checked against
// the original principal-scoped ledger before granting any completion/cancel authority.
pub(crate) fn is_restricted(message: &MessageEnvelope) -> bool {
    crate::wake_contract::is_work_item_delivery(message)
        && message
            .source_refs
            .get("execution_mode")
            .map(String::as_str)
            == Some("restricted_structured_output_only")
}

pub(crate) fn unavailable() -> anyhow::Error {
    RuntimeError::new(
        RuntimeErrorDomain::Conflict,
        "restricted_work_item_cancel_unavailable",
        "restricted delivery cancellation unavailable; recover the original delivery and turn",
    )
    .into()
}

#[derive(Clone, Debug, serde::Serialize)]
pub(crate) struct CancelScope {
    #[serde(rename = "agent_id")]
    pub agent: String,
    pub incarnation: u64,
    pub principal: String,
    pub request_id: String,
    pub work_item_id: String,
    pub message_id: String,
}
pub(crate) enum CancelPlan {
    Queued(crate::types::QueueEntryRecord),
    Cancelled,
    Claimed,
}
impl CancelScope {
    pub(crate) fn exact_message(&self, c: &Connection) -> Result<MessageEnvelope> {
        self.exact_message_in(c, false)
    }
    pub(crate) fn exact_message_for_recovery(&self, c: &Connection) -> Result<MessageEnvelope> {
        self.exact_message_in(c, true)
    }
    fn exact_message_in(&self, c: &Connection, recovery: bool) -> Result<MessageEnvelope> {
        let receipt = lookup_in(
            c,
            &self.agent,
            self.incarnation,
            &self.principal,
            &self.request_id,
            recovery,
        )?;
        ensure!(
            matches!(receipt.outcome, ReceiptStatus::Accepted { message_id, work_item_id }
            if message_id == self.message_id && work_item_id == self.work_item_id),
            unavailable()
        );
        let (_, _, id) = AgentMessageDeliveryService::work_item_delivery_locator(
            &self.principal,
            &self.agent,
            &self.request_id,
        )?;
        let record = delivery_by_id(c, &id)?.ok_or_else(unavailable)?;
        ensure!(
            record.caller.caller_agent_id.is_none()
                && record.caller.principal_kind
                    == crate::types::AgentMessagePrincipalKind::Operator
                && record.caller.route == "operator_control",
            unavailable()
        );
        let payload: String = c
            .query_row(
                "SELECT payload_json FROM messages WHERE agent_id=?1 AND message_id=?2",
                params![self.agent, self.message_id],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(unavailable)?;
        let message: MessageEnvelope = serde_json::from_str(&payload)?;
        ensure!(
            is_restricted(&message)
                && message.agent_id == self.agent
                && message.id == self.message_id
                && message.work_item_id.as_deref() == Some(self.work_item_id.as_str())
                && message.task_id.is_none()
                && message.source_refs.get("restricted_delivery_request_id")
                    == Some(&self.request_id)
                && message.source_refs.get("restricted_delivery_principal")
                    == Some(&self.principal),
            unavailable()
        );
        Ok(message)
    }
    pub(crate) fn audit_data(&self) -> serde_json::Value {
        serde_json::to_value(self).expect("scope serialization")
    }
    pub(crate) fn plan(&self, c: &Connection) -> Result<CancelPlan> {
        self.exact_message(c)?;
        let payload: String = c
            .query_row(
                "SELECT payload_json FROM queue_entries WHERE agent_id=?1 AND message_id=?2",
                params![self.agent, self.message_id],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(unavailable)?;
        let queue: crate::types::QueueEntryRecord = serde_json::from_str(&payload)?;
        ensure!(
            queue.agent_id == self.agent && queue.message_id == self.message_id,
            unavailable()
        );
        match queue.status {
            crate::types::QueueEntryStatus::Queued => Ok(CancelPlan::Queued(queue)),
            crate::types::QueueEntryStatus::Dropped => {
                ensure!(self.cancelled_work_revision(c)?.is_some(), unavailable());
                Ok(CancelPlan::Cancelled)
            }
            crate::types::QueueEntryStatus::Dequeued
            | crate::types::QueueEntryStatus::Interjected
            | crate::types::QueueEntryStatus::Processed
            | crate::types::QueueEntryStatus::Aborted => Ok(CancelPlan::Claimed),
            _ => Err(unavailable()),
        }
    }
    pub(crate) fn cancelled_work_revision(&self, c: &Connection) -> Result<Option<u64>> {
        Ok(c.query_row("SELECT json_extract(data_json,'$.data.work_item_revision') FROM audit_events WHERE agent_id=?1 AND kind='restricted_work_item_delivery_cancelled' AND json_remove(json_extract(data_json,'$.data'),'$.work_item_revision')=json(?2)",
            params![self.agent,serde_json::to_string(&self.audit_data())?],|r|r.get(0)).optional()?)
    }
    pub(crate) fn queued_wait(&self, c: &Connection) -> Result<crate::types::WaitConditionRecord> {
        let message = self.exact_message(c)?;
        let id = message.source_refs.get("wait_id").ok_or_else(unavailable)?;
        let payload:String=c.query_row("SELECT payload_json FROM wait_conditions WHERE agent_id=?1 AND wait_condition_id=?2",
            params![self.agent,id],|r|r.get(0)).optional()?.ok_or_else(unavailable)?;
        let wait: crate::types::WaitConditionRecord = serde_json::from_str(&payload)?;
        ensure!(
            wait.id == *id
                && wait.agent_id == self.agent
                && wait.work_item_id.as_deref() == Some(self.work_item_id.as_str())
                && wait.status == crate::types::WaitConditionStatus::Triggered
                && wait.trigger_message_id.as_deref() == Some(self.message_id.as_str()),
            unavailable()
        );
        Ok(wait)
    }
    pub(crate) fn require_queued_tx(
        &self,
        tx: &Transaction<'_>,
        command: &super::transitions::QueueTransitionCommand,
    ) -> Result<()> {
        use super::transitions::{QueueMutation, QueueOperation};
        let CancelPlan::Queued(current) = self.plan(tx)? else {
            return Err(unavailable());
        };
        self.queued_wait(tx)?;
        let revision: u64 = tx.query_row(
            "SELECT revision FROM work_items WHERE agent_id=?1 AND work_item_id=?2",
            params![self.agent, self.work_item_id],
            |r| r.get(0),
        )?;
        ensure!(
            command.audit_events.iter().any(|event| event.kind
                == "restricted_work_item_delivery_cancelled"
                && event
                    .data
                    .get("work_item_revision")
                    .and_then(serde_json::Value::as_u64)
                    == Some(revision)
                && {
                    let mut data = event.data.clone();
                    data.as_object_mut()
                        .map(|obj| obj.remove("work_item_revision"));
                    data == self.audit_data()
                }),
            unavailable()
        );

        ensure!(
            command.operation == QueueOperation::RepairDrop
                && command.agent_id == self.agent
                && matches!(&command.mutation,QueueMutation::CompareAndSet { expected,record }
                if *expected==current && record.message_id==self.message_id && record.status==crate::types::QueueEntryStatus::Dropped),
            unavailable()
        );
        Ok(())
    }
}

pub(crate) fn restricted_scope(message: &MessageEnvelope, incarnation: u64) -> Option<CancelScope> {
    if !is_restricted(message) {
        return None;
    }
    Some(CancelScope {
        agent: message.agent_id.clone(),
        incarnation,
        principal: message
            .source_refs
            .get("restricted_delivery_principal")?
            .clone(),
        request_id: message
            .source_refs
            .get("restricted_delivery_request_id")?
            .clone(),
        work_item_id: message.work_item_id.clone()?,
        message_id: message.id.clone(),
    })
}

/// Native ended-memory recovery accepts only this exact startup Pause outcome;
/// it is not authority for an arbitrary settled execution or business result.
pub(crate) fn unknown_startup_attempt_matches(
    tx: &Transaction<'_>,
    agent: &str,
    turn_id: &str,
    attempt: &crate::domain::execution_protocol::ExecutionAttempt,
    at: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    unknown_settled_attempt_matches(
        tx,
        agent,
        turn_id,
        attempt,
        at,
        "startup_recovery/external_side_effect_indeterminate",
    )
}

pub(crate) fn unknown_stopped_attempt_matches(
    c: &Connection,
    agent: &str,
    turn_id: &str,
    attempt: &crate::domain::execution_protocol::ExecutionAttempt,
    at: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    unknown_settled_attempt_matches(c, agent, turn_id, attempt, at, "agent_stopped")
}

fn unknown_settled_attempt_matches(
    tx: &Connection,
    agent: &str,
    turn_id: &str,
    attempt: &crate::domain::execution_protocol::ExecutionAttempt,
    at: chrono::DateTime<chrono::Utc>,
    terminal_reason: &str,
) -> Result<bool> {
    use crate::domain::execution_protocol::{
        ExecutionAttemptState, ExecutionBinding, ExecutionOutcome, ExecutionOutcomeRecord,
        WorkItemOutcome,
    };
    if attempt.state != ExecutionAttemptState::Settled || attempt.agent_id != agent {
        return Ok(false);
    }
    let Some(message_id) = attempt.source_message_id.as_deref() else {
        return Ok(false);
    };
    let payload = tx
        .query_row(
            "SELECT payload_json FROM messages WHERE agent_id=?1 AND message_id=?2",
            params![agent, message_id],
            |r| r.get::<_, String>(0),
        )
        .optional()?;
    let Some(message) = payload
        .map(|p| serde_json::from_str::<MessageEnvelope>(&p))
        .transpose()?
        .filter(is_restricted)
    else {
        return Ok(false);
    };
    let incarnation = recovery_incarnation(tx, agent)?.ok_or_else(unavailable)?;
    let scope = restricted_scope(&message, incarnation).ok_or_else(unavailable)?;
    scope.exact_message_for_recovery(tx)?;
    let (_, _, id) = AgentMessageDeliveryService::work_item_delivery_locator(
        &scope.principal,
        agent,
        &scope.request_id,
    )?;
    let delivery = delivery_by_id(tx, &id)?.ok_or_else(unavailable)?;
    if delivery.activation_id.as_deref() != Some(attempt.attempt_id.as_str())
        || delivery.turn_id.as_deref() != Some(turn_id)
        || !matches!(&attempt.binding,ExecutionBinding::WorkItem {work_item_id} if work_item_id==&scope.work_item_id)
    {
        return Ok(false);
    }
    let payload: String = tx.query_row(
        "SELECT payload_json FROM turn_records WHERE agent_id=?1 AND turn_id=?2",
        params![agent, turn_id],
        |r| r.get(0),
    )?;
    let turn: crate::types::TurnRecord = serde_json::from_str(&payload)?;
    if !turn.external_side_effect_possible
        || turn.input_message_ids.as_slice() != [message_id]
        || turn.current_work_item_id != message.work_item_id
        || turn.idle_input_batch.is_some()
        || !turn.live_input_batches.is_empty()
    {
        return Ok(false);
    }
    if !turn.terminal.as_ref().is_some_and(|terminal| {
        terminal.kind == crate::types::TurnTerminalKind::Interrupted
            && terminal.reason.as_deref() == Some(terminal_reason)
    }) {
        return Ok(false);
    }
    let queue: Option<String> = tx
        .query_row(
            "SELECT status FROM queue_entries WHERE agent_id=?1 AND message_id=?2",
            params![agent, message_id],
            |r| r.get(0),
        )
        .optional()?;
    if !matches!(queue.as_deref(), Some("aborted" | "quarantined")) {
        return Ok(false);
    }
    let work_payload:String=tx.query_row("SELECT payload_json FROM execution_protocol_work_items WHERE agent_id=?1 AND work_item_id=?2",
        params![agent,scope.work_item_id],|r|r.get(0))?;
    let work: crate::domain::execution_protocol::WorkItemExecutionRecord =
        serde_json::from_str(&work_payload)?;
    if Some(work.source_revision) != attempt.admitted_fences.work_item_source_revision
        || !matches!(&work.state,crate::domain::execution_protocol::WorkItemExecutionState::Paused {reason,..}
            if reason=="restricted_output_acceptance_unknown")
    {
        return Ok(false);
    }
    let Some(outcome_id) = attempt.terminal_outcome_id.as_deref() else {
        return Ok(false);
    };
    if outcome_id != format!("outcome:restricted_output_unknown:{}", attempt.attempt_id) {
        return Ok(false);
    }
    let payload: String = tx.query_row(
        "SELECT payload_json FROM execution_protocol_outcomes WHERE agent_id=?1 AND outcome_id=?2",
        params![agent, outcome_id],
        |r| r.get(0),
    )?;
    let outcome: ExecutionOutcomeRecord = serde_json::from_str(&payload)?;
    Ok(outcome.attempt_id == attempt.attempt_id
        && outcome.outcome_id == outcome_id
        && outcome
            .created_at
            .parse::<chrono::DateTime<chrono::Utc>>()?
            == at
        && matches!(&outcome.outcome,ExecutionOutcome::WorkItem(WorkItemOutcome::Pause {reason}) if reason=="restricted_output_acceptance_unknown"))
}

pub(crate) fn active_unknown_attempt_matches(
    c: &Connection,
    agent: &str,
    incarnation: u64,
    attempt: &crate::domain::execution_protocol::ExecutionAttempt,
    turn: &crate::types::TurnRecord,
) -> Result<bool> {
    use crate::domain::execution_protocol::{ExecutionAttemptState, ExecutionBinding};
    if !turn.external_side_effect_possible
        || turn.terminal.is_some()
        || attempt.state != ExecutionAttemptState::Open
    {
        return Ok(false);
    }
    let Some(source) = attempt.source_message_id.as_deref() else {
        return Ok(false);
    };
    let message = c
        .query_row(
            "SELECT payload_json FROM messages WHERE agent_id=?1 AND message_id=?2",
            params![agent, source],
            |r| r.get::<_, String>(0),
        )
        .optional()?
        .map(|payload| serde_json::from_str::<MessageEnvelope>(&payload))
        .transpose()?;
    let Some(message) = message.filter(is_restricted) else {
        return Ok(false);
    };
    let scope = restricted_scope(&message, incarnation).ok_or_else(unavailable)?;
    scope.exact_message(c)?;
    let (_, _, id) = AgentMessageDeliveryService::work_item_delivery_locator(
        &scope.principal,
        agent,
        &scope.request_id,
    )?;
    let delivery = delivery_by_id(c, &id)?.ok_or_else(unavailable)?;
    Ok(turn.agent_id == agent
        && turn.current_work_item_id == message.work_item_id
        && turn.input_message_ids.as_slice() == [source]
        && turn.idle_input_batch.is_none()
        && turn.live_input_batches.is_empty()
        && delivery.activation_id.as_deref() == Some(attempt.attempt_id.as_str())
        && delivery.turn_id.as_deref() == Some(turn.turn_id.as_str())
        && matches!(&attempt.binding,ExecutionBinding::WorkItem {work_item_id} if work_item_id==&scope.work_item_id))
}

/// An exact restricted Claim freezes its WorkItem until canonical settlement;
/// a durable unknown outcome keeps that protection after the run ends.
pub(crate) fn restricted_work_item_mutation_blocked(
    tx: &Transaction<'_>,
    state: &crate::domain::execution_protocol::ExecutionProtocolState,
    work_id: &str,
) -> Result<bool> {
    use crate::domain::execution_protocol::{
        ExecutionAttemptState, ExecutionBinding, ExecutionOutcome, WorkItemOutcome,
    };
    for attempt in state.attempts.values().filter(|attempt|
        matches!(&attempt.binding, ExecutionBinding::WorkItem { work_item_id } if work_item_id == work_id)) {
        let open = attempt.state == ExecutionAttemptState::Open;
        let unknown = attempt.state == ExecutionAttemptState::Settled
            && attempt.terminal_outcome_id.as_deref() == Some(format!("outcome:restricted_output_unknown:{}", attempt.attempt_id).as_str())
            && attempt.terminal_outcome_id.as_ref().and_then(|id|state.outcomes.get(id)).is_some_and(|outcome|
                outcome.attempt_id == attempt.attempt_id
                && matches!(&outcome.outcome, ExecutionOutcome::WorkItem(WorkItemOutcome::Pause { reason }) if reason == "restricted_output_acceptance_unknown"));
        if !open && !unknown { continue; }
        let Some(source) = attempt.source_message_id.as_deref() else {
            ensure!(!unknown, unavailable());
            continue;
        };
        let payload: Option<String> = tx.query_row("SELECT payload_json FROM messages WHERE agent_id=?1 AND message_id=?2",
            params![state.agent_id, source], |r|r.get(0)).optional()?;
        let message = payload.map(|payload|serde_json::from_str::<MessageEnvelope>(&payload)).transpose()?;
        let Some(message) = message.filter(is_restricted) else {
            ensure!(!unknown, unavailable());
            continue;
        };
        let incarnation = recovery_incarnation(tx, &state.agent_id)?.ok_or_else(unavailable)?;
        let scope = restricted_scope(&message, incarnation).ok_or_else(unavailable)?;
        scope.exact_message_for_recovery(tx)?;
        ensure!(scope.work_item_id == work_id, unavailable());
        let (_, _, id) = AgentMessageDeliveryService::work_item_delivery_locator(
            &scope.principal, &scope.agent, &scope.request_id)?;
        let delivery = delivery_by_id(tx, &id)?.ok_or_else(unavailable)?;
        ensure!(delivery.activation_id.as_deref() == Some(attempt.attempt_id.as_str()), unavailable());
        // Claim can precede StartedTurn: the exact ledger activation already owns revision.
        if open { return Ok(true); }
        let turn_id = delivery.turn_id.as_deref().ok_or_else(unavailable)?;
        let payload: String = tx.query_row("SELECT payload_json FROM turn_records WHERE agent_id=?1 AND turn_id=?2",
            params![state.agent_id, turn_id], |r|r.get(0))?;
        let turn: crate::types::TurnRecord = serde_json::from_str(&payload)?;
        ensure!(turn.agent_id == state.agent_id && turn.turn_id == turn_id
            && turn.current_work_item_id.as_deref() == Some(work_id)
            && turn.input_message_ids.as_slice() == [source]
            && turn.idle_input_batch.is_none() && turn.live_input_batches.is_empty()
            && turn.external_side_effect_possible, unavailable());
        return Ok(true);
    }
    Ok(false)
}
