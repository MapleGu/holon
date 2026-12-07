//! Exact technical completion proof, checked again inside the canonical WorkItem transaction.
use anyhow::{ensure, Context, Result};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};

use super::transitions::{
    execution_protocol_repository, ExecutionProtocolTransition, TransitionCommit,
    WorkItemTransitionCommand,
};
use crate::domain::execution_protocol::{
    ExecutionAttemptState, ExecutionBinding, ExecutionOutcome, WorkItemExecutionState,
    WorkItemOutcome,
};
use crate::runtime::resident_input_evidence::InputEvidenceScope;
use crate::runtime::resident_work::{WorkFamily, WorkKey};
use crate::runtime_error::{RuntimeError, RuntimeErrorDomain};
use crate::types::{
    AgentMessageDeliveryState, BriefKind, BriefRecord, QueueEntryRecord, QueueEntryStatus,
    TurnRecord, TurnTerminalKind, WorkItemRecord, WorkItemState,
};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum FinishOutcome {
    Discarded,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct FinishProof {
    pub agent_id: String,
    pub principal: String,
    pub work_item_id: String,
    pub client_request_id: String,
    pub expected_incarnation: u64,
    pub expected_revision: u64,
    pub message_id: String,
    pub turn_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<FinishOutcome>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct FinishReceipt {
    pub status: String,
    pub agent_id: String,
    pub incarnation: u64,
    pub client_request_id: String,
    pub work_item_id: String,
    pub message_id: String,
    pub turn_id: String,
    pub revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<FinishOutcome>,
}

pub(crate) fn conflict() -> RuntimeError {
    RuntimeError::new(
        RuntimeErrorDomain::Conflict,
        "work_item_delivery_finish_conflict",
        "WorkItem delivery finish proof is no longer current",
    )
}
impl FinishProof {
    pub(crate) fn receipt_id(&self) -> Result<String> {
        let (_, _, delivery_id) =
            crate::runtime::AgentMessageDeliveryService::work_item_delivery_locator(
                &self.principal,
                &self.agent_id,
                &self.client_request_id,
            )?;
        Ok(format!(
            "work_item_delivery_finish:{}:{delivery_id}",
            self.expected_incarnation
        ))
    }
    pub(crate) fn receipt(&self) -> Result<FinishReceipt> {
        Ok(FinishReceipt {
            status: "finished".into(),
            agent_id: self.agent_id.clone(),
            incarnation: self.expected_incarnation,
            client_request_id: self.client_request_id.clone(),
            work_item_id: self.work_item_id.clone(),
            message_id: self.message_id.clone(),
            turn_id: self.turn_id.clone(),
            revision: self.expected_revision.checked_add(1).context(conflict())?,
            outcome: self.outcome,
        })
    }
}

pub(super) const SCHEMA: &str = r#"
CREATE TABLE work_item_delivery_finish_receipts (
  receipt_id TEXT PRIMARY KEY,
  agent_id TEXT NOT NULL,
  agent_incarnation INTEGER NOT NULL CHECK (agent_incarnation > 0),
  principal TEXT NOT NULL,
  client_request_id TEXT NOT NULL,
  proof_json TEXT NOT NULL,
  receipt_json TEXT NOT NULL,
  created_at TEXT NOT NULL,
  UNIQUE(agent_id, agent_incarnation, principal, client_request_id)
);
"#;

/// Receipt identity is immutable history, outside audit retention.
pub(crate) fn lookup(
    connection: &Connection,
    proof: &FinishProof,
) -> Result<Option<FinishReceipt>> {
    ensure!(
        super::conversation::active_agent_identity(connection, &proof.agent_id)?
            .is_some_and(|identity| identity.agent_incarnation == proof.expected_incarnation),
        conflict()
    );
    let saved: Option<(String, String)> = connection.query_row(
        "SELECT proof_json,receipt_json FROM work_item_delivery_finish_receipts
         WHERE receipt_id=?1 AND agent_id=?2 AND agent_incarnation=?3 AND principal=?4 AND client_request_id=?5",
        params![proof.receipt_id()?,proof.agent_id,proof.expected_incarnation,proof.principal,proof.client_request_id],
        |row| Ok((row.get(0)?,row.get(1)?))).optional()?;
    let Some((saved_proof, saved_receipt)) = saved else {
        return Ok(None);
    };
    let saved_proof: FinishProof = serde_json::from_str(&saved_proof)?;
    let saved_receipt: FinishReceipt = serde_json::from_str(&saved_receipt)?;
    ensure!(
        saved_proof == *proof && saved_receipt == proof.receipt()?,
        conflict()
    );
    Ok(Some(saved_receipt))
}

pub(crate) fn insert_receipt_tx(tx: &Transaction<'_>, proof: &FinishProof) -> Result<()> {
    tx.execute("INSERT INTO work_item_delivery_finish_receipts
        (receipt_id,agent_id,agent_incarnation,principal,client_request_id,proof_json,receipt_json,created_at)
        VALUES (?1,?2,?3,?4,?5,?6,?7,?8)", params![proof.receipt_id()?,proof.agent_id,
        proof.expected_incarnation,proof.principal,proof.client_request_id,
        serde_json::to_string(proof)?,serde_json::to_string(&proof.receipt()?)?,chrono::Utc::now().to_rfc3339()])?;
    Ok(())
}

fn validate_tx(tx: &Transaction<'_>, proof: &FinishProof) -> Result<Option<QueueEntryRecord>> {
    let discarded = proof.outcome == Some(FinishOutcome::Discarded);
    let receipt = super::work_item_delivery::lookup(
        tx,
        &proof.agent_id,
        proof.expected_incarnation,
        &proof.principal,
        &proof.client_request_id,
    )?;
    ensure!(
        matches!(receipt.outcome, super::work_item_delivery::ReceiptStatus::Accepted { message_id, work_item_id }
        if message_id == proof.message_id && work_item_id == proof.work_item_id),
        conflict()
    );
    let (_, _, delivery_id) =
        crate::runtime::AgentMessageDeliveryService::work_item_delivery_locator(
            &proof.principal,
            &proof.agent_id,
            &proof.client_request_id,
        )?;
    let delivery =
        super::agent_message_delivery::delivery_by_id(tx, &delivery_id)?.context(conflict())?;
    ensure!(
        delivery.turn_id.as_deref() == Some(&proof.turn_id),
        conflict()
    );
    let work_payload: String = tx
        .query_row(
            "SELECT payload_json FROM work_items WHERE agent_id=?1 AND work_item_id=?2",
            params![proof.agent_id, proof.work_item_id],
            |row| row.get(0),
        )
        .optional()?
        .context(conflict())?;
    let work: WorkItemRecord = serde_json::from_str(&work_payload)?;
    ensure!(
        work.state == WorkItemState::Open
            && work.revision == proof.expected_revision
            && work.recheck_at.is_none()
            && work.blocked_by_wait_id.is_none(),
        conflict()
    );
    let newer_delivery: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent_message_deliveries WHERE target_agent_id=?1 AND outcome='accepted'
         AND json_extract(payload_json,'$.work_item_id')=?2
         AND rowid>(SELECT rowid FROM agent_message_deliveries WHERE delivery_id=?3))",
        params![proof.agent_id, proof.work_item_id, delivery_id], |row| row.get(0))?;
    ensure!(!newer_delivery, conflict());
    let latest: Option<String> = tx.query_row(
        "SELECT payload_json FROM turn_records
         WHERE agent_id=?1 AND current_work_item_id=?2 ORDER BY turn_index DESC,created_at DESC LIMIT 1",
        params![proof.agent_id, proof.work_item_id], |row| row.get(0)).optional()?;
    let turn: TurnRecord = serde_json::from_str(&latest.context(conflict())?)?;
    let terminal = turn.terminal.as_ref().context(conflict())?;
    let interrupted = discarded
        && terminal.kind == TurnTerminalKind::Interrupted
        && matches!(
            terminal.reason.as_deref(),
            Some("operator_aborted" | "agent_stopped")
        );
    ensure!(
        turn.turn_id == proof.turn_id
            && turn.agent_id == proof.agent_id
            && turn.current_work_item_id.as_deref() == Some(&proof.work_item_id)
            && turn.input_message_ids.as_slice() == [proof.message_id.as_str()]
            && if discarded {
                !turn.external_side_effect_possible
                    && turn
                        .live_input_batches
                        .iter()
                        .all(|batch| batch.items.is_empty())
                    && (interrupted
                        || matches!(
                            terminal.kind,
                            TurnTerminalKind::ProviderFailed | TurnTerminalKind::Aborted
                        ))
            } else {
                terminal.kind == TurnTerminalKind::Completed
            },
        conflict()
    );
    // Native deliveries settle through their consumed delivery and canonical
    // attempt/outcome, not the structured HTTP conversation result marker.
    let mut briefs = tx.prepare(
        "SELECT payload_json FROM briefs
        WHERE agent_id=?1 AND turn_id=?2 AND work_item_id=?3 AND kind='result'",
    )?;
    let briefs = briefs
        .query_map(
            params![proof.agent_id, proof.turn_id, proof.work_item_id],
            |row| row.get::<_, String>(0),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let has_result = briefs
        .into_iter()
        .map(|payload| serde_json::from_str::<BriefRecord>(&payload))
        .collect::<serde_json::Result<Vec<_>>>()?
        .iter()
        .any(|brief| {
            brief.kind == BriefKind::Result
                && turn.produced_brief_ids.contains(&brief.id)
                && brief.related_message_id.as_deref() == Some(&proof.message_id)
        });
    ensure!(has_result != discarded, conflict());
    if discarded {
        let source: String = tx.query_row(
            "SELECT payload_json FROM messages WHERE agent_id=?1 AND message_id=?2",
            params![proof.agent_id, proof.message_id],
            |row| row.get(0),
        )?;
        let source = serde_json::from_str(&source)?;
        ensure!(
            !super::work_item_delivery::is_restricted(&source)
                && work.result_brief_id.is_none()
                && work.completion_intent.is_none(),
            conflict()
        );
    }
    let protocol = execution_protocol_repository::load_state_tx(tx, &proof.agent_id)?;
    let execution = protocol
        .work_items
        .get(&proof.work_item_id)
        .context(conflict())?;
    ensure!(
        execution.source_revision == proof.expected_revision,
        conflict()
    );
    let is_target = |attempt: &&crate::domain::execution_protocol::ExecutionAttempt| {
        matches!(&attempt.binding,
        ExecutionBinding::WorkItem { work_item_id } if work_item_id == &proof.work_item_id)
    };
    let attempt = protocol
        .attempts
        .values()
        .filter(is_target)
        .find(|attempt| {
            attempt.turn_id.as_deref() == Some(&proof.turn_id)
                && attempt.source_message_id.as_deref() == Some(&proof.message_id)
        })
        .context(conflict())?;
    let outcome = attempt
        .terminal_outcome_id
        .as_ref()
        .and_then(|id| protocol.outcomes.get(id))
        .context(conflict())?;
    let settled_delivery = if terminal.kind == TurnTerminalKind::Aborted {
        AgentMessageDeliveryState::Failed
    } else {
        AgentMessageDeliveryState::Consumed
    };
    let settled = attempt.state == ExecutionAttemptState::Settled
        && delivery.state == settled_delivery
        && matches!(&outcome.outcome, ExecutionOutcome::WorkItem(WorkItemOutcome::Pause { reason })
            if reason == "work_item_delivery_settled")
        && matches!(&execution.state, WorkItemExecutionState::Paused { reason, .. }
            if reason == "work_item_delivery_settled");
    let cancelled = interrupted
        && attempt.state == ExecutionAttemptState::Interrupted
        && delivery.state == AgentMessageDeliveryState::Dispatched
        && matches!(
            &outcome.outcome,
            ExecutionOutcome::WorkItem(WorkItemOutcome::Interrupted { .. })
        );
    ensure!(
        (settled || cancelled) && outcome.attempt_id == attempt.attempt_id,
        conflict()
    );
    let admitted_revision = attempt.admitted_fences.work_item_source_revision;
    if admitted_revision != Some(proof.expected_revision) {
        // Failed turns can record the initial plan artifact on their way out.
        // Only this Turn's one revision advance can succeed the admitted revision.
        let closed = discarded
            && admitted_revision.and_then(|revision| revision.checked_add(1))
                == Some(proof.expected_revision)
            && work.turn_id.as_deref() == Some(&proof.turn_id)
            && tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM audit_events WHERE kind='work_item_written'
                AND json_extract(data_json,'$.data.agent_id')=?1
                AND json_extract(data_json,'$.data.work_item_id')=?2
                AND json_extract(data_json,'$.data.turn_id')=?3
                AND json_extract(data_json,'$.data.revision')=?4
                AND json_extract(data_json,'$.data.action')='turn_end_committed')",
                params![
                    proof.agent_id,
                    proof.work_item_id,
                    proof.turn_id,
                    proof.expected_revision
                ],
                |row| row.get(0),
            )?;
        ensure!(closed, conflict());
    }
    ensure!(
        !protocol
            .attempts
            .values()
            .filter(is_target)
            .any(|other| other.state == ExecutionAttemptState::Open
                || other.admitted_at > attempt.admitted_at),
        conflict()
    );
    let active_wait: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM wait_conditions WHERE agent_id=?1 AND work_item_id=?2 AND status IN ('active','triggered'))",
        params![proof.agent_id, proof.work_item_id], |row| row.get(0))?;
    let continuation: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM work_item_continuations WHERE agent_id=?1 AND state='active'
        AND (suspended_work_item_id=?2 OR active_work_item_id=?2))",
        params![proof.agent_id, proof.work_item_id],
        |row| row.get(0),
    )?;
    let queued: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM queue_entries q JOIN messages m ON m.evidence_id=q.message_id
        WHERE q.agent_id=?1 AND json_extract(m.payload_json,'$.work_item_id')=?2
        AND q.status IN ('queued','dequeued','interjected','interrupted')
        AND NOT (?3 AND q.message_id=?4 AND q.status='interrupted'))",
        params![
            proof.agent_id,
            proof.work_item_id,
            interrupted,
            proof.message_id
        ],
        |row| row.get(0),
    )?;
    ensure!(!active_wait && !continuation && !queued, conflict());
    let state = super::transitions::agent_state_tx(tx, &proof.agent_id)?.context(conflict())?;
    let binding = state.current_execution_binding.as_ref();
    let target_binding =
        binding.filter(|binding| binding.work_item_id.as_deref() == Some(&proof.work_item_id));
    let target_turn = state.current_turn_work_item_id.as_deref() == Some(&proof.work_item_id);
    // pick_work_item can change current_turn_work_item_id without moving the
    // actual execution binding. Never clear another turn from that projection.
    if target_binding.is_some()
        || target_turn
        || state.current_turn_id.as_deref() == Some(&proof.turn_id)
    {
        let binding = target_binding.context(conflict())?;
        ensure!(
            state.current_run_id.is_none()
                && (discarded || target_turn)
                && binding.turn_id == proof.turn_id
                && binding.source_message_id == proof.message_id
                && binding.activation_id.as_deref() == Some(&attempt.attempt_id)
                && state.current_turn_id.as_deref() == Some(&proof.turn_id)
                && state.turn_index == turn.turn_index,
            conflict()
        );
    }
    if interrupted {
        let payload: String = tx.query_row(
            "SELECT payload_json FROM queue_entries WHERE agent_id=?1 AND message_id=?2 AND status='interrupted'",
            params![proof.agent_id, proof.message_id], |row| row.get(0),
        ).optional()?.context(conflict())?;
        return Ok(Some(super::repositories::decode_queue_entry_payload(
            &payload,
        )?));
    }
    Ok(None)
}

impl super::RuntimeDb {
    pub(crate) fn finish_work_item_delivery(
        &self,
        scope: &InputEvidenceScope,
        proof: &FinishProof,
        command: &WorkItemTransitionCommand,
        execution: &ExecutionProtocolTransition,
        request: &super::work_snapshot::WorkDomainLoadRequest,
    ) -> Result<TransitionCommit> {
        self.transaction(|tx| {
            if lookup(tx, proof)?.is_some() {
                return Ok(TransitionCommit::default());
            }
            let interrupted = validate_tx(tx, proof)?;
            let keys = std::collections::BTreeSet::from([WorkKey::new(
                WorkFamily::Work,
                &proof.work_item_id,
            )]);
            let work_proof = super::work_snapshot::prepare_work_write_tx(tx, scope, &keys)?;
            super::work_snapshot::preflight_work_write_snapshot_tx(tx, &work_proof, request)?;
            let mut command = command.clone();
            let mut dropped_message = None;
            if let Some(expected) = interrupted {
                let mut dropped = expected.clone();
                dropped.status = QueueEntryStatus::Dropped;
                dropped.updated_at = chrono::Utc::now();
                ensure!(
                    super::repositories::compare_and_set_queue_entry_tx(tx, &expected, &dropped)?,
                    conflict()
                );
                ensure!(
                    super::agent_message_delivery::advance_delivery_state_for_message_tx(
                        tx,
                        &dropped.message_id,
                        AgentMessageDeliveryState::Failed,
                        Some("discarded cancelled WorkItem delivery"),
                    )?,
                    conflict()
                );
                let mutation = command
                    .agent_state
                    .as_mut()
                    .context("finish requires AgentState")?;
                let pending = super::current_query::pending_queue_count(tx, &proof.agent_id)?;
                mutation
                    .expected
                    .as_mut()
                    .context("finish requires original AgentState")?
                    .pending = pending;
                mutation.record.pending = pending;
                dropped_message = Some(dropped.message_id);
            }
            let mut commit = self
                .transitions_in_scope(scope)
                .commit_work_item_tx(tx, &command, execution, true)?;
            if let Some(message_id) = dropped_message {
                commit
                    .effects
                    .removed_queue_message_ids
                    .push(message_id.clone());
                commit.effects.current_queue_write_ids.push(message_id);
            }
            let final_state = commit
                .effects
                .agent_state
                .as_ref()
                .context("finish omitted final AgentState")?;
            let result_briefs = commit
                .effects
                .briefs
                .iter()
                .map(|brief| brief.id.clone())
                .collect();
            let facts = super::work_snapshot::register_work_writes_tx(
                tx,
                &work_proof,
                &keys,
                &result_briefs,
                &final_state.record,
                request,
            )?;
            commit.effects.work_delta = Some(facts.delta);
            insert_receipt_tx(tx, proof)?;
            Ok(commit)
        })
    }
}
