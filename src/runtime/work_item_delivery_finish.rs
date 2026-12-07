use super::RuntimeHandle;
use crate::domain::execution_protocol::{CompleteWorkItemExecution, ExecutionProtocolCommand};
use crate::runtime_db::{
    transitions::{
        AgentStateMutation, ExecutionProtocolTransition, WorkItemMutation,
        WorkItemTransitionCommand,
    },
    work_item_delivery_finish::{self, FinishOutcome, FinishProof, FinishReceipt},
};
use crate::types::{
    AuditEvent, BriefKind, BriefRecord, CompletionReportRequirement, CompletionReportState,
    WorkItemCompletionIntent, WorkItemState,
};
use anyhow::{Context, Result};
use chrono::Utc;

impl RuntimeHandle {
    pub(crate) async fn finish_work_item_delivery(
        &self,
        proof: FinishProof,
    ) -> Result<FinishReceipt> {
        let db = &self.inner.runtime_db;
        if let Some(receipt) = db.read_for_preparation(|connection| {
            work_item_delivery_finish::lookup(connection, &proof)
        })? {
            return Ok(receipt);
        }
        let _admission = self.execution_admission_lease()?;
        let mut mutation = self.begin_mutation().await?;
        // Another caller may have committed while this request waited for the
        // mutation owner. Read history before checking the now-completed revision.
        if let Some(receipt) = db.read_for_preparation(|connection| {
            work_item_delivery_finish::lookup(connection, &proof)
        })? {
            return Ok(receipt);
        }
        let mut record = self.validate_owned_work_item(&proof.agent_id, &proof.work_item_id)?;
        anyhow::ensure!(
            record.state == WorkItemState::Open && record.revision == proof.expected_revision,
            work_item_delivery_finish::conflict()
        );
        let expected = db
            .transitions()
            .load_execution_protocol_state_if_initialized(&proof.agent_id)?
            .and_then(|state| state.work_items.get(&proof.work_item_id).cloned())
            .context(work_item_delivery_finish::conflict())?;
        let discarded = proof.outcome == Some(FinishOutcome::Discarded);
        let (kind, report) = if discarded {
            (
                BriefKind::Failure,
                format!(
                    "Technical delivery {} was discarded after turn {} ended (message {}).",
                    proof.client_request_id, proof.turn_id, proof.message_id
                ),
            )
        } else {
            (BriefKind::Result, format!("Technical delivery {} settled successfully in turn {} (message {}). This closes only the native execution objective; it is not business completion.", proof.client_request_id, proof.turn_id, proof.message_id))
        };
        let mut brief = BriefRecord::new(&proof.agent_id, kind, &report, None, None);
        brief.work_item_id = Some(proof.work_item_id.clone());
        brief.workspace_id = record.workspace_id.clone();
        if !discarded {
            brief.turn_id = Some(proof.turn_id.clone());
            brief.related_message_id = Some(proof.message_id.clone());
        }
        let now = Utc::now();
        record.state = WorkItemState::Completed;
        record.revision = proof
            .expected_revision
            .checked_add(1)
            .context(work_item_delivery_finish::conflict())?;
        record.updated_at = now;
        record.result_brief_id = Some(brief.id.clone());
        record.result_summary = Some(report);
        record.blocked_by = None;
        record.recheck_consumed_at = None;
        record.completion_intent = Some(WorkItemCompletionIntent {
            work_item_id: proof.work_item_id.clone(),
            source_activation_id: None,
            source_message_id: Some(proof.message_id.clone()),
            source_turn_id: Some(proof.turn_id.clone()),
            expected_work_revision: proof.expected_revision,
            report_requirement: CompletionReportRequirement::Required,
            report_state: CompletionReportState::Bound,
            result_brief_id: Some(brief.id.clone()),
            created_at: now,
            updated_at: now,
        });
        let receipt = proof.receipt()?;
        let mut event = AuditEvent::legacy(
            "work_item_delivery_finished",
            serde_json::json!({"proof":proof,"receipt":receipt}),
        );
        event.id = proof.receipt_id()?;
        let mut state = mutation.committed_state().clone();
        let original_state = state.clone();
        if state.current_work_item_id.as_deref() == Some(&proof.work_item_id) {
            state.current_work_item_id = None;
        }
        if state
            .current_execution_binding
            .as_ref()
            .is_some_and(|binding| {
                binding.work_item_id.as_deref() == Some(&proof.work_item_id)
                    && binding.turn_id == proof.turn_id
                    && binding.source_message_id == proof.message_id
            })
        {
            // validate_tx checks this exact binding and its activation together
            // with the original AgentState CAS before any write can commit.
            state.current_turn_work_item_id = None;
            state.current_turn_id = None;
            state.current_execution_binding = None;
        }
        state.last_brief_at = Some(brief.created_at);
        let command = WorkItemTransitionCommand {
            agent_id: proof.agent_id.clone(),
            mutation: WorkItemMutation::Update {
                record: record.clone(),
                expected_revision: proof.expected_revision,
            },
            agent_state: Some(AgentStateMutation {
                expected: Some(Box::new(original_state)),
                record: Box::new(state),
            }),
            brief_evidence: vec![brief.clone()],
            audit_events: vec![
                crate::types::brief_created_event_for(&brief)?,
                event,
                self.work_item_written_event(
                    "completed",
                    &record,
                    serde_json::json!({"source":"work_item_delivery_finish"}),
                ),
            ],
            index_changes: self.inner.storage.index_changes_for_work_item(&record)?,
            notify_scheduler: true,
            fault: None,
        };
        let execution = ExecutionProtocolTransition {
            bootstrap: None,
            commands: vec![ExecutionProtocolCommand::CompleteWorkItem(Box::new(
                CompleteWorkItemExecution {
                    command_id: proof.receipt_id()?,
                    work_item_id: proof.work_item_id.clone(),
                    expected,
                    completion: brief.id.clone(),
                },
            ))],
        };
        let work_request = mutation.owner_work_load_request()?;
        let result = mutation
            .commit_transition(proof.receipt_id()?, |scope| {
                db.finish_work_item_delivery(scope, &proof, &command, &execution, &work_request)
            })
            .await;
        drop(mutation);
        match result {
            Ok(commit) => {
                self.apply_transition_commit(commit).await;
            }
            Err(error) => {
                if let Some(receipt) = db.read_for_preparation(|connection| {
                    work_item_delivery_finish::lookup(connection, &proof)
                })? {
                    return Ok(receipt);
                }
                return Err(error);
            }
        }
        db.read_for_preparation(|connection| work_item_delivery_finish::lookup(connection, &proof))?
            .context("finish receipt missing after commit")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::tests::support::LifecycleHarness;

    #[tokio::test]
    async fn finish_delivery_rechecks_receipt_after_waiting_for_mutation() -> Result<()> {
        let harness = LifecycleHarness::new();
        let runtime = harness.runtime();
        runtime.await_initial_resources().await;
        let _refresh = runtime.hold_resource_refresh_for_test().await?;
        let mut owner = runtime.begin_mutation().await?;
        let proof = FinishProof {
            agent_id: "default".into(),
            principal: "control".into(),
            work_item_id: "synthetic-work".into(),
            client_request_id: "synthetic-request".into(),
            expected_incarnation: runtime.inner.identity_incarnation,
            expected_revision: 1,
            message_id: "synthetic-message".into(),
            turn_id: "synthetic-turn".into(),
            outcome: None,
        };
        let mut waiting = Box::pin(runtime.finish_work_item_delivery(proof.clone()));
        assert!(futures_util::poll!(waiting.as_mut()).is_pending());
        // The preceding owner publishes the immutable receipt while the retry
        // waits. Current WorkItem validation must never run before this readback.
        let receipt = proof.receipt()?;
        let mut event = AuditEvent::legacy(
            "work_item_delivery_finished",
            serde_json::json!({"proof": proof, "receipt": receipt}),
        );
        event.id = proof.receipt_id()?;
        owner.append_original_audit_event(event).await?;
        runtime
            .inner
            .runtime_db
            .transaction(|tx| work_item_delivery_finish::insert_receipt_tx(tx, &proof))?;
        drop(owner);
        assert_eq!(waiting.await?, receipt);
        let mut foreign = proof.clone();
        foreign.principal = "synthetic-other-principal".into();
        assert!(runtime
            .inner
            .runtime_db
            .read_for_preparation(|db| work_item_delivery_finish::lookup(db, &foreign))?
            .is_none());
        let mut changed = proof;
        changed.message_id = "synthetic-other-message".into();
        assert!(runtime
            .inner
            .runtime_db
            .read_for_preparation(|db| work_item_delivery_finish::lookup(db, &changed))
            .is_err());
        Ok(())
    }
}
