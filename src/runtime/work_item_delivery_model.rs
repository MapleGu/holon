//! A delivered WorkItem's frozen route applies to every native execution of that WorkItem.
use super::*;
use crate::config::ModelRouteRef;
use crate::provider::ProviderAttemptTimeline;
use crate::runtime_db::work_item_delivery_model::{self, mismatch};
use anyhow::ensure;

impl RuntimeHandle {
    pub(super) fn frozen_work_item_model(
        &self,
        state: &AgentState,
    ) -> Result<Option<ModelRouteRef>> {
        // The Turn's original owner/trigger outlives focus changes and detached wrap-up.
        let turn = state
            .current_turn_id
            .as_deref()
            .map(|id| self.inner.storage.read_turn_by_id(id))
            .transpose()?
            .flatten();
        let source = turn
            .as_ref()
            .and_then(|turn| turn.trigger.as_ref())
            .and_then(|trigger| trigger.message_id.as_deref())
            .map(|id| self.inner.storage.read_message_by_id(id))
            .transpose()?
            .flatten();
        let work = turn
            .as_ref()
            .and_then(|turn| match &turn.owner {
                Some(crate::types::TurnOwner::WorkItem { work_item_id }) => {
                    Some(work_item_id.as_str())
                }
                _ => None,
            })
            .or_else(|| {
                source
                    .as_ref()
                    .and_then(|message| message.work_item_id.as_deref())
            })
            .or_else(|| {
                state
                    .current_execution_binding
                    .as_ref()
                    .and_then(|binding| binding.work_item_id.as_deref())
            });
        let Some(work) = work else {
            return Ok(None);
        };
        let model = self.runtime_db().read_for_preparation(|tx| {
            work_item_delivery_model::for_work_item(
                tx,
                &state.id,
                self.instance_incarnation(),
                work,
            )
        })?;
        if model.is_some() {
            ensure!(
                turn.as_ref().is_some_and(|turn| turn.agent_id == state.id)
                    && source
                        .as_ref()
                        .is_some_and(|message| message.agent_id == state.id
                            && message.work_item_id.as_deref() == Some(work)),
                mismatch()
            );
        }
        Ok(model)
    }

    pub(super) async fn frozen_provider_model(&self) -> Result<Option<ModelRouteRef>> {
        let state = self.inner.agent.lock().await.state.clone();
        let Some(expected) = self.frozen_work_item_model(&state)? else {
            return Ok(None);
        };
        let snapshot = self.inner.config_snapshot.load();
        let requested = snapshot
            .model_catalog
            .provider_chain(state.model_override.as_ref())
            .into_iter()
            .next();
        ensure!(requested.as_ref() == Some(&expected), mismatch());
        ensure!(
            self.active_provider_admission()?
                .is_none_or(|admission| admission.model() == &expected),
            mismatch()
        );
        Ok(Some(expected))
    }
}

pub(super) fn validate_response(
    expected: &ModelRouteRef,
    timeline: Option<&ProviderAttemptTimeline>,
) -> Result<()> {
    let timeline = timeline.ok_or_else(mismatch)?;
    let exact =
        |value: &str| ModelRouteRef::parse_compatible(value).is_ok_and(|model| model == *expected);
    ensure!(
        timeline
            .attempts
            .iter()
            .any(|attempt| attempt.outcome == crate::provider::ProviderAttemptOutcome::Succeeded)
            && exact(&timeline.requested_model_ref)
            && timeline.winning_model_ref.as_deref().is_some_and(exact)
            && timeline.active_model_ref.as_deref().is_some_and(exact)
            && timeline
                .attempts
                .iter()
                .all(|attempt| exact(&attempt.model_ref)),
        mismatch()
    );
    Ok(())
}
