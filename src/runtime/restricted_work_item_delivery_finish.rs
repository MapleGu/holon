use super::RuntimeHandle;
use crate::domain::execution_protocol::{CompleteWorkItemExecution, ExecutionProtocolCommand};
use crate::runtime_db::{
    restricted_work_item_delivery_finish::{
        self as work_item_delivery_finish, FinishProof, FinishReceipt,
    },
    transitions::{
        AgentStateMutation, ExecutionProtocolTransition, WorkItemMutation,
        WorkItemTransitionCommand,
    },
};
use crate::types::{
    AuditEvent, BriefKind, BriefRecord, CompletionReportRequirement, CompletionReportState,
    WorkItemCompletionIntent, WorkItemState,
};
use anyhow::{Context, Result};
use chrono::Utc;

impl RuntimeHandle {
    pub(crate) async fn finish_restricted_work_item_delivery(
        &self,
        mut proof: FinishProof,
    ) -> Result<FinishReceipt> {
        let db = &self.inner.runtime_db;
        proof.turn_id = db.read_for_preparation(|tx| {
            let (_, _, id) = super::AgentMessageDeliveryService::work_item_delivery_locator(
                &proof.principal,
                &proof.agent_id,
                &proof.client_request_id,
            )?;
            Ok(
                crate::runtime_db::agent_message_delivery::delivery_by_id(tx, &id)?
                    .context(work_item_delivery_finish::conflict())?
                    .turn_id
                    .unwrap_or_default(),
            )
        })?;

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
        let report=format!("Restricted delivery {}: native outcome {} for message {} and turn {}. Technical WorkItem retirement only; no business completion or submission is asserted.",proof.client_request_id,proof.outcome,proof.message_id,proof.turn_id);
        let kind = if proof.outcome == "completed" {
            BriefKind::Result
        } else {
            BriefKind::Failure
        };
        let mut brief = BriefRecord::new(&proof.agent_id, kind, &report, None, None);
        brief.work_item_id = Some(proof.work_item_id.clone());
        brief.workspace_id = record.workspace_id.clone();
        // The retirement report belongs to the WorkItem, not the original Turn/result.
        brief.turn_id = None;
        brief.related_message_id = None;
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
            source_turn_id: (!proof.turn_id.is_empty()).then(|| proof.turn_id.clone()),
            expected_work_revision: proof.expected_revision,
            report_requirement: CompletionReportRequirement::Required,
            report_state: CompletionReportState::Bound,
            result_brief_id: Some(brief.id.clone()),
            created_at: now,
            updated_at: now,
        });
        let receipt = proof.receipt()?;
        let mut event = AuditEvent::legacy(
            "restricted_work_item_delivery_finished",
            serde_json::json!({"proof":proof,"receipt":receipt}),
        );
        event.id = proof.receipt_id()?;
        let mut state = mutation.committed_state().clone();
        let original_state = state.clone();
        if state.current_work_item_id.as_deref() == Some(&proof.work_item_id) {
            state.current_work_item_id = None;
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
                db.finish_restricted_work_item_delivery(
                    scope,
                    &proof,
                    &command,
                    &execution,
                    &work_request,
                )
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
