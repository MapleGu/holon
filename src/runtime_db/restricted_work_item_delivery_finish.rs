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
use crate::types::{TurnRecord, TurnTerminalKind, WorkItemRecord, WorkItemState};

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
    pub outcome: String,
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
    pub outcome: String,
    pub revision: u64,
}

pub(crate) fn conflict() -> RuntimeError {
    RuntimeError::new(
        RuntimeErrorDomain::Conflict,
        "restricted_work_item_delivery_finish_conflict",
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
            "restricted_work_item_delivery_finish:{}:{delivery_id}",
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
            outcome: self.outcome.clone(),
            revision: self.expected_revision.checked_add(1).context(conflict())?,
        })
    }
}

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

pub(crate) fn validate_tx(tx: &Transaction<'_>, proof: &FinishProof) -> Result<()> {
    let scope = super::work_item_delivery::CancelScope {
        agent: proof.agent_id.clone(),
        incarnation: proof.expected_incarnation,
        principal: proof.principal.clone(),
        request_id: proof.client_request_id.clone(),
        work_item_id: proof.work_item_id.clone(),
        message_id: proof.message_id.clone(),
    };
    let message = scope.exact_message(tx)?;
    ensure!(
        message
            .source_refs
            .get("restricted_delivery_created_work_item")
            .map(String::as_str)
            == Some("true"),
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
    let payload: String = tx
        .query_row(
            "SELECT payload_json FROM work_items WHERE agent_id=?1 AND work_item_id=?2",
            params![proof.agent_id, proof.work_item_id],
            |r| r.get(0),
        )
        .optional()?
        .context(conflict())?;
    let work: WorkItemRecord = serde_json::from_str(&payload)?;
    ensure!(
        work.state == WorkItemState::Open
            && work.revision == proof.expected_revision
            && work.recheck_at.is_none()
            && work.blocked_by_wait_id.is_none()
            && work.completion_intent.is_none()
            && work.result_brief_id.is_none()
            && work.work_refs.is_empty()
            && work.todo_list.is_empty(),
        conflict()
    );
    let another_delivery:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM agent_message_deliveries WHERE target_agent_id=?1 AND outcome='accepted' AND json_extract(payload_json,'$.work_item_id')=?2 AND delivery_id<>?3)",
        params![proof.agent_id,proof.work_item_id,delivery_id],|r|r.get(0))?;
    ensure!(!another_delivery, conflict());
    let protocol = execution_protocol_repository::load_state_tx(tx, &proof.agent_id)?;
    let execution = protocol
        .work_items
        .get(&proof.work_item_id)
        .context(conflict())?;
    ensure!(
        execution.source_revision == proof.expected_revision,
        conflict()
    );
    let attempts:Vec<_>=protocol.attempts.values().filter(|attempt|
        matches!(&attempt.binding,ExecutionBinding::WorkItem {work_item_id} if work_item_id==&proof.work_item_id)).collect();
    let cancelled_queue = matches!(
        scope.plan(tx)?,
        super::work_item_delivery::CancelPlan::Cancelled
    );
    if cancelled_queue {
        ensure!(
            proof.outcome == "discarded"
                && proof.expected_revision == 1
                && scope.cancelled_work_revision(tx)? == Some(proof.expected_revision)
                && proof.turn_id.is_empty()
                && attempts.is_empty()
                && matches!(&execution.state,WorkItemExecutionState::Waiting {wait,..}
                if message.source_refs.get("wait_id")==Some(&wait.wait_id)),
            conflict()
        );
    } else {
        ensure!(
            delivery.turn_id.as_deref() == Some(proof.turn_id.as_str()),
            conflict()
        );
        let payload: String = tx
            .query_row(
                "SELECT payload_json FROM turn_records WHERE agent_id=?1 AND turn_id=?2",
                params![proof.agent_id, proof.turn_id],
                |r| r.get(0),
            )
            .optional()?
            .context(conflict())?;
        let turn: TurnRecord = serde_json::from_str(&payload)?;
        let terminal = turn.terminal.as_ref().context(conflict())?;
        let outcome_matches = match proof.outcome.as_str() {
            "completed" => {
                terminal.kind == TurnTerminalKind::Completed
                    && terminal.no_brief_reason
                        == Some(crate::types::TurnNoBriefReason::StructuredOutputOnly)
            }
            "discarded" => {
                !turn.external_side_effect_possible
                    && (terminal.kind == TurnTerminalKind::Aborted
                        && terminal.reason.as_deref().is_some_and(|reason| {
                            reason == crate::runtime::restricted_work_item_delivery::CANCELLED
                                || reason
                                    == crate::runtime::restricted_work_item_delivery::NO_SUBMISSION
                        })
                        || terminal.kind == TurnTerminalKind::ProviderFailed
                            && terminal.no_brief_reason
                                == Some(crate::types::TurnNoBriefReason::StructuredOutputOnly))
            }
            _ => false,
        };
        ensure!(
            outcome_matches
                && turn.agent_id == proof.agent_id
                && turn.current_work_item_id.as_deref() == Some(proof.work_item_id.as_str())
                && turn.input_message_ids.as_slice() == [proof.message_id.as_str()]
                && turn.idle_input_batch.is_none()
                && turn.live_input_batches.is_empty()
                && turn.produced_brief_ids.is_empty(),
            conflict()
        );
        let attempt = attempts
            .iter()
            .copied()
            .find(|attempt| delivery.activation_id.as_deref() == Some(attempt.attempt_id.as_str()))
            .context(conflict())?;
        // Safe reentry retains interrupted predecessors. They cannot own output
        // or represent another delivery/revision of this WorkItem.
        for prior in attempts
            .iter()
            .copied()
            .filter(|prior| prior.attempt_id != attempt.attempt_id)
        {
            let prior_outcome = prior
                .terminal_outcome_id
                .as_ref()
                .and_then(|id| protocol.outcomes.get(id))
                .context(conflict())?;
            ensure!(
                prior.state == ExecutionAttemptState::Interrupted
                    && prior.agent_id == proof.agent_id
                    && prior.source_message_id.as_deref() == Some(proof.message_id.as_str())
                    && prior.admitted_fences.work_item_source_revision
                        == Some(proof.expected_revision)
                    && prior.source == attempt.source
                    && prior
                        .terminal_at
                        .as_ref()
                        .is_some_and(|at| at <= &attempt.admitted_at)
                    && prior_outcome.attempt_id == prior.attempt_id
                    && matches!(
                        &prior_outcome.outcome,
                        ExecutionOutcome::WorkItem(WorkItemOutcome::Interrupted { .. })
                    ),
                conflict()
            );
        }
        if attempts.len() > 1 {
            let mut query = tx.prepare(
                "SELECT payload_json FROM turn_records WHERE agent_id=?1 AND turn_id<>?2 AND EXISTS(SELECT 1 FROM json_each(turn_records.payload_json,'$.input_message_ids') WHERE value=?3)",
            )?;
            let rows = query.query_map(
                params![proof.agent_id, proof.turn_id, proof.message_id],
                |r| r.get::<_, String>(0),
            )?;
            for payload in rows {
                let prior: TurnRecord = serde_json::from_str(&payload?)?;
                if prior
                    .input_message_ids
                    .iter()
                    .any(|id| id == &proof.message_id)
                {
                    ensure!(
                        prior.current_work_item_id.as_deref() == Some(proof.work_item_id.as_str())
                            && prior.input_message_ids.as_slice() == [proof.message_id.as_str()]
                            && !prior.external_side_effect_possible
                            && prior.produced_brief_ids.is_empty()
                            && prior.idle_input_batch.is_none()
                            && prior.live_input_batches.is_empty()
                            && prior.terminal.as_ref().is_some_and(
                                |terminal| terminal.kind == TurnTerminalKind::Interrupted
                            ),
                        conflict()
                    );
                }
            }
        }
        let outcome = attempt
            .terminal_outcome_id
            .as_ref()
            .and_then(|id| protocol.outcomes.get(id))
            .context(conflict())?;
        ensure!(
            attempt.state == ExecutionAttemptState::Settled
                && delivery.activation_id.as_deref() == Some(attempt.attempt_id.as_str())
                && attempt.source_message_id.as_deref() == Some(proof.message_id.as_str())
                && attempt.admitted_fences.work_item_source_revision
                    == Some(proof.expected_revision)
                && outcome.attempt_id == attempt.attempt_id
                && matches!(&outcome.outcome,ExecutionOutcome::WorkItem(WorkItemOutcome::Pause {reason}) if reason=="work_item_delivery_settled")
                && matches!(&execution.state,WorkItemExecutionState::Paused {reason,..} if reason=="work_item_delivery_settled"),
            conflict()
        );
        let settled:bool=tx.query_row("SELECT result_settled FROM conversation_turn_revisions WHERE agent_id=?1 AND turn_id=?2",
            params![proof.agent_id,proof.turn_id],|r|r.get(0))?;
        ensure!(settled, conflict());
    }
    let active_wait:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM wait_conditions WHERE agent_id=?1 AND work_item_id=?2 AND status IN ('active','triggered'))",
        params![proof.agent_id,proof.work_item_id],|r|r.get(0))?;
    let continuation:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM work_item_continuations WHERE agent_id=?1 AND state='active' AND (suspended_work_item_id=?2 OR active_work_item_id=?2))",
        params![proof.agent_id,proof.work_item_id],|r|r.get(0))?;
    let queued:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM queue_entries q JOIN messages m ON m.evidence_id=q.message_id WHERE q.agent_id=?1 AND json_extract(m.payload_json,'$.work_item_id')=?2 AND q.status IN ('queued','dequeued','interjected','interrupted'))",
        params![proof.agent_id,proof.work_item_id],|r|r.get(0))?;
    ensure!(!active_wait && !continuation && !queued, conflict());
    let state = super::transitions::agent_state_tx(tx, &proof.agent_id)?.context(conflict())?;
    ensure!(
        !state
            .current_execution_binding
            .as_ref()
            .is_some_and(
                |binding| binding.work_item_id.as_deref() == Some(proof.work_item_id.as_str())
            )
            && state.current_turn_work_item_id.as_deref() != Some(proof.work_item_id.as_str()),
        conflict()
    );
    Ok(())
}

impl super::RuntimeDb {
    pub(crate) fn finish_restricted_work_item_delivery(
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
            validate_tx(tx, proof)?;
            let keys = std::collections::BTreeSet::from([WorkKey::new(
                WorkFamily::Work,
                &proof.work_item_id,
            )]);
            let work_proof = super::work_snapshot::prepare_work_write_tx(tx, scope, &keys)?;
            super::work_snapshot::preflight_work_write_snapshot_tx(tx, &work_proof, request)?;
            let mut commit = self
                .transitions_in_scope(scope)
                .commit_work_item_tx(tx, command, execution, true)?;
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
