use anyhow::{ensure, Context, Result};

use super::{provider_recovery, turn::TurnModelSelection, RuntimeHandle};
use crate::domain::execution_protocol::{
    ExecutionAttempt, ExecutionProtocolCommand, ExecutionProtocolState, RegisterWorkItemExecution,
    SetWorkItemWaiting, WaitReference, WorkItemExecutionRecord, WorkItemExecutionState,
    WorkItemOutcome,
};
use crate::runtime_db::transitions::{
    ExecutionProtocolTransition, WaitTransitionCommand, WorkItemMutation,
};
use crate::storage::AppStorage;
use crate::types::{
    AgentMessageDeliveryReceipt, AgentMessageDeliveryRecord, AgentState, MessageEnvelope,
    TurnRecord, WaitConditionKind, WaitConditionRecord, WaitConditionStatus, WakeSource,
    WorkItemRecord, WorkItemState,
};

impl RuntimeHandle {
    pub(crate) async fn enqueue_work_item_delivery(
        &self,
        message: MessageEnvelope,
        delivery: &AgentMessageDeliveryRecord,
        objective: Option<&str>,
    ) -> Result<AgentMessageDeliveryReceipt> {
        let (_, receipt) =
            Box::pin(self.enqueue_internal(message, Some(delivery), None, None, objective)).await?;
        receipt.context("WorkItem delivery admission completed without a receipt")
    }

    pub(super) fn plan_control_external_wait(
        &self,
        work_item: &WorkItemRecord,
        wait_id: &str,
    ) -> Result<ExecutionProtocolTransition> {
        let state = self
            .inner
            .runtime_db
            .transitions()
            .load_execution_protocol_state_if_initialized(&work_item.agent_id)?;
        let expected = state
            .as_ref()
            .and_then(|state| state.work_items.get(&work_item.id))
            .cloned();
        let generation = match &expected {
            Some(record) => record
                .generation()
                .checked_add(1)
                .context("WorkItem generation overflow")?,
            None => work_item.revision,
        };
        Ok(ExecutionProtocolTransition {
            bootstrap: state
                .is_none()
                .then(|| ExecutionProtocolState::empty(&work_item.agent_id)),
            commands: vec![ExecutionProtocolCommand::SetWorkItemWaiting(Box::new(
                SetWorkItemWaiting {
                    command_id: format!("control_work_item_wait:{wait_id}"),
                    work_item_id: work_item.id.clone(),
                    expected,
                    record: WorkItemExecutionRecord {
                        source_revision: work_item.revision,
                        state: WorkItemExecutionState::Waiting {
                            generation,
                            wait: WaitReference {
                                wait_id: wait_id.to_owned(),
                            },
                        },
                    },
                },
            ))],
        })
    }

    pub(super) fn prepare_initial_work_item_delivery(
        &self,
        message: &MessageEnvelope,
        objective: &str,
        state: &AgentState,
    ) -> Result<(WaitTransitionCommand, ExecutionProtocolTransition)> {
        let agent_id = &message.agent_id;
        let wait_id = message
            .source_refs
            .get("wait_id")
            .context("initial WorkItem requires a wait")?;
        let work_item_id = message
            .work_item_id
            .as_ref()
            .context("initial delivery requires WorkItem identity")?;
        let mut work_item = WorkItemRecord::new(agent_id, objective, WorkItemState::Open);
        work_item.id.clone_from(work_item_id);
        if let Some(entry) = &state.active_workspace_entry {
            work_item.workspace_id.clone_from(&entry.workspace_id);
        }
        let wait = WaitConditionRecord {
            id: wait_id.clone(),
            agent_id: agent_id.clone(),
            work_item_id: Some(work_item_id.clone()),
            status: WaitConditionStatus::Active,
            kind: WaitConditionKind::External,
            source: Some("work_item_delivery".into()),
            subject_ref: None,
            waiting_for: "Initial WorkItem delivery".into(),
            wake_sources: vec![WakeSource::WorkItemDelivery],
            continuation: None,
            created_at: message.created_at,
            updated_at: message.created_at,
            expires_at: None,
            resolved_at: None,
            cancelled_at: None,
            turn_id: None,
            trigger_message_id: None,
            triggered_at: None,
        };
        let existing = self
            .inner
            .runtime_db
            .transitions()
            .load_execution_protocol_state_if_initialized(agent_id)?;
        let execution = ExecutionProtocolTransition {
            bootstrap: existing
                .is_none()
                .then(|| ExecutionProtocolState::empty(agent_id)),
            commands: vec![ExecutionProtocolCommand::RegisterWorkItem(Box::new(
                RegisterWorkItemExecution {
                    work_item_id: work_item_id.clone(),
                    record: WorkItemExecutionRecord {
                        source_revision: work_item.revision,
                        state: WorkItemExecutionState::Waiting {
                            generation: work_item.revision,
                            wait: WaitReference {
                                wait_id: wait_id.clone(),
                            },
                        },
                    },
                },
            ))],
        };
        let index_changes = self.inner.storage.index_changes_for_work_item(&work_item)?;
        let audit = self.work_item_written_event("created", &work_item, serde_json::Value::Null);
        let registration = WaitTransitionCommand {
            agent_id: agent_id.clone(),
            work_items: vec![WorkItemMutation::Insert { record: work_item }],
            expected_wait_conditions: Vec::new(),
            wait_conditions: vec![wait],
            timer_wake: None,
            task_result_admission: None,
            agent_state: None,
            audit_events: vec![audit],
            index_changes,
            notify_scheduler: false,
            fault: None,
        };
        Ok((registration, execution))
    }
}

/// A recovered attempt follows the lifecycle of the original evidence delivery.
pub(super) fn settled_outcome(
    storage: &AppStorage,
    state: &ExecutionProtocolState,
    attempt: &ExecutionAttempt,
    message: &MessageEnvelope,
    turn: &TurnRecord,
) -> Result<WorkItemOutcome> {
    let pause = || WorkItemOutcome::Pause {
        reason: "work_item_delivery_settled".into(),
    };
    if crate::wake_contract::is_work_item_delivery(message) {
        return Ok(pause());
    }
    if TurnModelSelection::message_has_provider_recovery_provenance(message) {
        let source = provider_recovery::resolve(storage, message, state)?;
        if crate::wake_contract::is_work_item_delivery(&source.root_message) {
            ensure!(
                source.root_message.work_item_id == message.work_item_id
                    && source.exact_wait_id().is_some()
                    && source.matches_attempt(message, turn, attempt, state, |id| storage
                        .read_turn_by_id(id))?,
                "provider recovery does not match the original WorkItem delivery"
            );
            return Ok(pause());
        }
    }
    Ok(WorkItemOutcome::Continue)
}
