//! Exact model ownership comes only from immutable authenticated delivery evidence.
use crate::config::ModelRouteRef;
use crate::runtime_error::{RuntimeError, RuntimeErrorDomain};
use crate::types::{MessageDeliverySurface, MessageEnvelope};
use anyhow::{ensure, Result};
use rusqlite::{params, Connection, OptionalExtension};

pub(crate) const EXPECTED_MODEL: &str = "work_item_delivery_expected_model";

pub(crate) fn mismatch() -> anyhow::Error {
    RuntimeError::new(
        RuntimeErrorDomain::Conflict,
        "work_item_delivery_model_mismatch",
        "WorkItem delivery requires its original exact model route",
    )
    .into()
}

pub(crate) fn canonical(value: &str) -> Result<ModelRouteRef> {
    let model = ModelRouteRef::parse(value)?;
    ensure!(
        model.as_string() == value && !value.chars().any(char::is_control),
        mismatch()
    );
    Ok(model)
}

pub(crate) fn for_work_item(
    c: &Connection,
    agent: &str,
    incarnation: u64,
    work: &str,
) -> Result<Option<ModelRouteRef>> {
    let mut query = c.prepare(
        "SELECT payload_json FROM agent_message_deliveries
        WHERE target_agent_id=?1 AND outcome='accepted'
          AND json_extract(payload_json,'$.expected_incarnation')=?2
          AND json_extract(payload_json,'$.work_item_id')=?3
          AND json_extract(payload_json,'$.expected_model') IS NOT NULL",
    )?;
    let rows = query.query_map(params![agent, incarnation, work], |row| {
        row.get::<_, String>(0)
    })?;
    let mut expected = None;
    for payload in rows {
        let record: crate::types::AgentMessageDeliveryRecord = serde_json::from_str(&payload?)?;
        ensure!(
            record.target_agent_id == agent
                && record.expected_incarnation == Some(incarnation)
                && record.work_item_id.as_deref() == Some(work)
                && record.message_id.is_some()
                && record.accepted_at.is_some()
                && record.caller.delivery_surface
                    == MessageDeliverySurface::HttpControlWorkItemDelivery,
            mismatch()
        );
        let model = record.expected_model.ok_or_else(mismatch)?;
        ensure!(
            expected.as_ref().is_none_or(|old| old == &model),
            mismatch()
        );
        expected = Some(model);
    }
    Ok(expected)
}

pub(crate) fn validate_admission(
    c: &Connection,
    message: &MessageEnvelope,
    incarnation: u64,
) -> Result<()> {
    let Some(value) = message.source_refs.get(EXPECTED_MODEL) else {
        return Ok(());
    };
    let model = canonical(value)?;
    let work = message.work_item_id.as_deref().ok_or_else(mismatch)?;
    let existing = for_work_item(c, &message.agent_id, incarnation, work)?;
    ensure!(existing.is_none_or(|old| old == model), mismatch());
    Ok(())
}

/// Recheck the target pin in the result-writing transaction, including detached reports.
pub(crate) fn validate_completion(
    c: &Connection,
    record: &crate::types::WorkItemRecord,
) -> Result<()> {
    use crate::types::{TurnRecord, WorkItemState};
    use anyhow::Context;
    if record.state != WorkItemState::Completed {
        return Ok(());
    }
    let Some(intent) = record.completion_intent.as_ref() else {
        return Ok(());
    };
    // Explicit control completion has no model report provenance.
    let Some(turn_id) = intent.source_turn_id.as_deref() else {
        return Ok(());
    };
    let pinned: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent_message_deliveries WHERE target_agent_id=?1
        AND outcome='accepted' AND json_extract(payload_json,'$.work_item_id')=?2
        AND json_extract(payload_json,'$.expected_model') IS NOT NULL)",
        params![record.agent_id, record.id],
        |row| row.get(0),
    )?;
    if !pinned {
        return Ok(());
    }
    // This check grants no lifecycle authority; the existing mutation/cleanup
    // proof still authorizes the write, including the same Deleting incarnation.
    let incarnation: u64 = c
        .query_row(
            "SELECT COALESCE(json_extract(payload_json,'$.incarnation'),1)
         FROM agent_identities WHERE agent_id=?1 AND status IN ('active','deleting')",
            [&record.agent_id],
            |row| row.get(0),
        )
        .optional()?
        .context(mismatch())?;
    let Some(expected) = for_work_item(c, &record.agent_id, incarnation, &record.id)? else {
        return Ok(());
    };
    let payload: String = c.query_row(
        "SELECT payload_json FROM turn_records WHERE agent_id=?1 AND turn_id=?2",
        params![record.agent_id, turn_id],
        |row| row.get(0),
    )?;
    let turn: TurnRecord = serde_json::from_str(&payload)?;
    let source = intent.source_message_id.as_deref().ok_or_else(mismatch)?;
    ensure!(
        turn.agent_id == record.agent_id
            && turn
                .trigger
                .as_ref()
                .and_then(|trigger| trigger.message_id.as_deref())
                == Some(source),
        mismatch()
    );
    let payload: String = c.query_row(
        "SELECT payload_json FROM messages WHERE agent_id=?1 AND evidence_id=?2",
        params![record.agent_id, source],
        |row| row.get(0),
    )?;
    let message: MessageEnvelope = serde_json::from_str(&payload)?;
    let source_work = message.work_item_id.as_deref().ok_or_else(mismatch)?;
    ensure!(
        for_work_item(c, &record.agent_id, incarnation, source_work)?.as_ref() == Some(&expected),
        mismatch()
    );
    Ok(())
}
