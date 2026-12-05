//! Explicit authority for one authenticated restricted external-evidence delivery.
use super::*;
use crate::domain::execution_protocol::{ExecutionAttemptState, ExecutionBinding};
use crate::runtime_db::transitions::{
    PreparedQueueTransition, QueueMutation, QueueOperation, QueueTransitionCommand,
};
use crate::runtime_db::work_item_delivery::{self, unavailable, CancelPlan, CancelScope};
use anyhow::ensure;

pub(crate) const NO_SUBMISSION: &str = "restricted_work_item_delivery_no_submission";
pub(crate) const CANCELLED: &str = "structured_work_item_delivery_cancelled";

impl RuntimeHandle {
    pub(super) fn has_restricted_delivery_binding(
        &self,
        state: &AgentState,
        message_id: &str,
        turn_id: &str,
    ) -> Result<bool> {
        let Some(binding) = state.current_execution_binding.as_ref() else {
            return Ok(false);
        };
        let Some(work) = binding.work_item_id.as_deref() else {
            return Ok(false);
        };
        if state.current_run_id.is_none()
            || state.current_turn_id.as_deref() != Some(turn_id)
            || state.current_turn_work_item_id.as_deref() != Some(work)
            || binding.source_message_id != message_id
            || binding.turn_id != turn_id
            || !matches!(&binding.owner,Some(crate::types::TurnOwner::WorkItem {work_item_id}) if work_item_id==work)
        {
            return Ok(false);
        }
        let Some(message) = self.inner.storage.read_message_by_id(message_id)? else {
            return Ok(false);
        };
        let Some(scope) =
            work_item_delivery::restricted_scope(&message, self.instance_incarnation())
        else {
            return Ok(false);
        };
        let ledger_matches = self.runtime_db().read_for_preparation(|tx| {
            scope.exact_message(tx)?;
            let (_, _, id) = AgentMessageDeliveryService::work_item_delivery_locator(
                &scope.principal,
                &scope.agent,
                &scope.request_id,
            )?;
            let record = crate::runtime_db::agent_message_delivery::delivery_by_id(tx, &id)?
                .ok_or_else(unavailable)?;
            Ok(record.activation_id == binding.activation_id
                && record.turn_id.as_deref() == Some(turn_id)
                && record.state == crate::types::AgentMessageDeliveryState::Dispatched)
        })?;
        if !ledger_matches {
            return Ok(false);
        }

        let Some(turn) = self.inner.storage.read_turn_by_id(turn_id)? else {
            return Ok(false);
        };
        if turn.terminal.is_some()
            || turn.run_id != state.current_run_id
            || turn.current_work_item_id.as_deref() != Some(work)
            || turn.owner != binding.owner
            || turn.input_message_ids.as_slice() != [message_id]
            || turn.idle_input_batch.is_some()
            || !turn.live_input_batches.is_empty()
        {
            return Ok(false);
        }
        let protocol = self
            .runtime_db()
            .transitions()
            .load_execution_protocol_state_if_initialized(&state.id)?;
        Ok(protocol.as_ref().and_then(|p| binding.activation_id.as_ref().and_then(|id|p.attempts.get(id)))
            .is_some_and(|attempt| attempt.state==ExecutionAttemptState::Open
                && attempt.agent_id==state.id && attempt.source_message_id.as_deref()==Some(message_id)
                && attempt.run_id.as_deref().is_none_or(|run|Some(run)==state.current_run_id.as_deref())
                && attempt.turn_id.as_deref().is_none_or(|turn|turn==turn_id || message.turn_id.as_deref()==Some(turn))
                && matches!(&attempt.binding,ExecutionBinding::WorkItem {work_item_id} if work_item_id==work)))
    }
    pub(crate) async fn is_structured_output_turn(
        &self,
        message_id: Option<&str>,
        turn_id: Option<&str>,
    ) -> Result<bool> {
        let (Some(message_id), Some(turn_id)) = (message_id, turn_id) else {
            return Ok(false);
        };
        let guard = self.inner.agent.lock().await;
        Ok(
            self.has_standalone_structured_binding(&guard.state, message_id, turn_id)?
                || self.has_restricted_delivery_binding(&guard.state, message_id, turn_id)?,
        )
    }
    pub(crate) async fn cancel_restricted_work_item_delivery(
        &self,
        principal: String,
        request: crate::http::work_item_delivery::CancelRequest,
    ) -> Result<serde_json::Value> {
        let _admission = self.execution_admission_lease()?;
        ensure!(
            request.expected_incarnation.get() == self.instance_incarnation(),
            unavailable()
        );
        let policy = self
            .restricted_tool_allowlist()
            .await?
            .ok_or_else(unavailable)?;
        ensure!(policy.structured_output_only(), unavailable());
        let scope = CancelScope {
            agent: self.instance_agent_id().into(),
            incarnation: self.instance_incarnation(),
            principal,
            request_id: request.client_request_id.clone(),
            work_item_id: request.work_item_id.clone(),
            message_id: request.message_id.clone(),
        };
        let mut mutation = self.begin_mutation().await?;
        let plan = self
            .runtime_db()
            .read_for_preparation(|tx| scope.plan(tx))?;
        let receipt = |status: &str,
                       run: Option<&str>,
                       turn: Option<&str>,
                       execution: Option<&str>| {
            serde_json::json!({"agent_id":scope.agent,"incarnation":scope.incarnation,
                "client_request_id":scope.request_id,"work_item_id":scope.work_item_id,"message_id":scope.message_id,
                "status":status,"run_id":run,"turn_id":turn,"execution_id":execution})
        };
        if let Some(run) = request.run_id.as_deref() {
            ensure!(matches!(plan, CancelPlan::Claimed), unavailable());
            let state = &mutation.state;
            let turn = state.current_turn_id.as_deref().ok_or_else(unavailable)?;
            ensure!(
                state.current_run_id.as_deref() == Some(run)
                    && self.has_restricted_delivery_binding(state, &scope.message_id, turn)?,
                unavailable()
            );
            let handle = mutation
                .current_run_abort
                .as_ref()
                .ok_or_else(unavailable)?;
            ensure!(handle.run_id == run, unavailable());
            let mut reason = handle.reason.lock().map_err(|_| unavailable())?;
            if request.complete_structured_output {
                ensure!(
                    policy.completion_tool().is_some() && !handle.token.is_cancelled(),
                    unavailable()
                );
                *reason = super::structured_tool_completion::ACCEPTED_OUTPUT_ABORT.into();
            } else {
                ensure!(
                    !super::claimed_prompt_abort::output_pending(&reason)
                        && (!handle.token.is_cancelled() || *reason == CANCELLED),
                    unavailable()
                );
                *reason = CANCELLED.into();
            }
            handle.token.cancel();
            return Ok(receipt(
                if request.complete_structured_output {
                    "completion_requested"
                } else {
                    "abort_requested"
                },
                Some(run),
                Some(turn),
                state
                    .current_execution_binding
                    .as_ref()
                    .and_then(|b| b.activation_id.as_deref()),
            ));
        }
        ensure!(!request.complete_structured_output, unavailable());
        let expected = match plan {
            CancelPlan::Cancelled => return Ok(receipt("cancelled", None, None, None)),
            CancelPlan::Claimed => return Ok(receipt("already_claimed", None, None, None)),
            CancelPlan::Queued(queue) => queue,
        };
        let mut record = expected.clone();
        record.status = QueueEntryStatus::Dropped;
        record.updated_at = self.now();
        let work_revision = self.runtime_db().read_for_preparation(|tx| {
            Ok(tx.query_row(
                "SELECT revision FROM work_items WHERE agent_id=?1 AND work_item_id=?2",
                rusqlite::params![scope.agent, scope.work_item_id],
                |row| row.get::<_, u64>(0),
            )?)
        })?;
        let mut audit_data = scope.audit_data();
        audit_data["work_item_revision"] = serde_json::json!(work_revision);
        let mut prepared = PreparedQueueTransition::new(QueueTransitionCommand {
            agent_id: scope.agent.clone(),
            operation: QueueOperation::RepairDrop,
            mutation: QueueMutation::CompareAndSet { expected, record },
            scheduler_claim_work_item: None,
            agent_state: None,
            message_evidence: vec![],
            transcript_entries: vec![],
            turn_record: None,
            audit_events: vec![AuditEvent::legacy(
                "restricted_work_item_delivery_cancelled",
                audit_data,
            )],
            notify_scheduler: true,
            fault: self.take_transition_fault(),
            brief_evidence: vec![],
        });
        let mut wait = self
            .runtime_db()
            .read_for_preparation(|tx| scope.queued_wait(tx))?;
        wait.status = crate::types::WaitConditionStatus::Cancelled;
        wait.cancelled_at = Some(self.now());
        wait.updated_at = self.now();
        prepared.extra_wait_conditions.push(wait);
        prepared.work_item_delivery_cancel = Some(scope.clone());
        match mutation
            .commit_prepared_queue(crate::ids::audit_event_id(), prepared)
            .await
        {
            Ok(commit) => {
                self.apply_transition_commit(commit).await;
                Ok(receipt("cancelled", None, None, None))
            }
            Err(error) => {
                mutation.reconcile_known_commit().await?;
                match self
                    .runtime_db()
                    .read_for_preparation(|tx| scope.plan(tx))?
                {
                    CancelPlan::Cancelled => Ok(receipt("cancelled", None, None, None)),
                    CancelPlan::Claimed => Ok(receipt("already_claimed", None, None, None)),
                    CancelPlan::Queued(_) => Err(error),
                }
            }
        }
    }
}
