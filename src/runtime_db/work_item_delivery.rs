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
    let identity = active_agent_identity(connection, agent_id)?
        .context(ConversationReadError::IdentityChanged)?;
    ensure!(
        identity.agent_incarnation == incarnation,
        ConversationReadError::IdentityChanged
    );
    let (scope, key_digest, id) =
        AgentMessageDeliveryService::work_item_delivery_locator(principal, agent_id, request_id)?;
    let outcome = match delivery_by_id(connection, &id)? {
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
    Ok(Receipt {
        agent_id: agent_id.into(),
        incarnation,
        client_request_id: request_id.into(),
        outcome,
    })
}
