mod support;

use anyhow::{ensure, Result};
use holon::{host::RuntimeHost, provider::StubProvider};
use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use std::sync::Arc;
use support::{attach_default_workspace, spawn_server_for_host, wait_until, TestConfigBuilder};

async fn accepted(response: reqwest::Response) -> Result<Value> {
    let status = response.status();
    let text = response.text().await?;
    ensure!(status == StatusCode::OK, "{status}: {text}");
    Ok(serde_json::from_str(&text)?)
}

#[tokio::test]
async fn conditional_finish_is_exact_and_retryable_without_cancelling_waits() -> Result<()> {
    let fixture = TestConfigBuilder::new().build();
    let host = RuntimeHost::new_with_provider(
        fixture.config().clone(),
        Arc::new(StubProvider::new("synthetic result")),
    )?;
    attach_default_workspace(&host).await?;
    let runtime = host.default_runtime().await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let receipt = accepted(client.post(format!("{base}/api/control/agents/default/work-item-deliveries"))
        .json(&json!({"client_request_id":"synthetic-finish-delivery","expected_incarnation":1,
            "target":{"kind":"create","objective":"Synthetic technical check"},
            "source":{"kind":"scheduled_task","source_id":"synthetic-tick"},"text":"Synthetic evidence"}))
        .send().await?).await?;
    let work = receipt["work_item_id"].as_str().unwrap();
    let message = receipt["message_id"].as_str().unwrap();
    wait_until(|| {
        Ok(runtime
            .storage()
            .read_recent_turns(20)?
            .iter()
            .any(|t| t.current_work_item_id.as_deref() == Some(work) && t.terminal.is_some()))
    })
    .await?;
    wait_paused(&host, work).await?;
    let turn = runtime
        .storage()
        .read_recent_turns(20)?
        .into_iter()
        .find(|t| t.current_work_item_id.as_deref() == Some(work))
        .unwrap();
    let item = accepted(
        client
            .get(format!("{base}/api/agents/default/work-items/{work}"))
            .send()
            .await?,
    )
    .await?;
    let request = json!({"client_request_id":"synthetic-finish-delivery","expected_incarnation":1,
        "expected_revision":item["revision"],"message_id":message,"turn_id":turn.turn_id});
    let url = format!("{base}/api/control/agents/default/work-items/{work}/finish-delivery");
    for (field, value) in [
        ("message_id", json!("synthetic-wrong")),
        ("turn_id", json!("synthetic-wrong")),
        ("expected_revision", json!(999)),
        ("expected_incarnation", json!(2)),
        ("client_request_id", json!("synthetic-wrong")),
    ] {
        let mut wrong = request.clone();
        wrong[field] = value;
        assert_eq!(
            client.post(&url).json(&wrong).send().await?.status(),
            StatusCode::CONFLICT,
            "{field}"
        );
    }
    let submit = || client.post(&url).json(&request).send();
    let (first, duplicate) = tokio::try_join!(submit(), submit())?;
    let finished = accepted(first).await?;
    assert_eq!(accepted(duplicate).await?, finished);
    assert_eq!(finished["status"], "finished");
    assert_eq!(finished["work_item_id"], work);
    assert_eq!(finished["message_id"], message);
    assert_eq!(finished["turn_id"], turn.turn_id);
    assert_eq!(finished["revision"], item["revision"].as_u64().unwrap() + 1);
    assert_eq!(
        accepted(client.post(&url).json(&request).send().await?).await?,
        finished
    );
    let current = accepted(
        client
            .get(format!("{base}/api/agents/default/work-items/{work}"))
            .send()
            .await?,
    )
    .await?;
    assert_eq!(current["state"], "completed");
    let mut changed = request.clone();
    changed["expected_revision"] = finished["revision"].clone();
    assert_eq!(
        client.post(&url).json(&changed).send().await?.status(),
        StatusCode::CONFLICT
    );
    let count_evidence =
        |host: &RuntimeHost| -> Result<(i64, i64)> {
            Ok(host.runtime_db().connection()?.query_row(
            "SELECT (SELECT count(*) FROM audit_events WHERE kind='work_item_delivery_finished'),
                (SELECT count(*) FROM briefs WHERE agent_id='default' AND work_item_id=?1)",
            [work], |row| Ok((row.get(0)?, row.get(1)?)))?)
        };
    let counts = count_evidence(&host)?;
    assert_eq!(counts.0, 1);
    let receipt_count: i64 = host.runtime_db().connection()?.query_row(
        "SELECT count(*) FROM work_item_delivery_finish_receipts WHERE agent_id='default'",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(receipt_count, 1);
    host.runtime_db().transaction(|tx| {
        tx.execute(
            "DELETE FROM audit_events WHERE kind='work_item_delivery_finished'",
            [],
        )?;
        Ok(())
    })?;
    assert_eq!(count_evidence(&host)?, (0, counts.1));
    host.shutdown().await?;
    server.abort();
    drop(runtime);
    drop(host);
    let restarted = RuntimeHost::new_with_provider(
        fixture.config().clone(),
        Arc::new(StubProvider::new("synthetic result")),
    )?;
    let (base, server) = spawn_server_for_host(restarted.clone()).await?;
    let retry = format!("{base}/api/control/agents/default/work-items/{work}/finish-delivery");
    assert_eq!(
        accepted(client.post(retry).json(&request).send().await?).await?,
        finished
    );
    assert_eq!(count_evidence(&restarted)?, (0, counts.1));
    restarted.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn conditional_finish_does_not_cancel_an_active_target_wait() -> Result<()> {
    let fixture = TestConfigBuilder::new().build();
    let host = RuntimeHost::new_with_provider(
        fixture.config().clone(),
        Arc::new(StubProvider::new("synthetic result")),
    )?;
    attach_default_workspace(&host).await?;
    let runtime = host.default_runtime().await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let receipt = accepted(client.post(format!("{base}/api/control/agents/default/work-item-deliveries"))
        .json(&json!({"client_request_id":"synthetic-wait-delivery","expected_incarnation":1,
            "target":{"kind":"create","objective":"Synthetic technical wait check"},
            "source":{"kind":"scheduled_task","source_id":"synthetic-tick"},"text":"Synthetic evidence"}))
        .send().await?).await?;
    let work = receipt["work_item_id"].as_str().unwrap();
    wait_until(|| {
        Ok(runtime
            .storage()
            .read_recent_turns(20)?
            .iter()
            .any(|t| t.current_work_item_id.as_deref() == Some(work) && t.terminal.is_some()))
    })
    .await?;
    let turn = runtime
        .storage()
        .read_recent_turns(20)?
        .into_iter()
        .find(|t| t.current_work_item_id.as_deref() == Some(work))
        .unwrap();
    let url = format!("{base}/api/control/agents/default/work-items/{work}");
    let waiting = accepted(
        client
            .post(format!("{url}/wait"))
            .json(&json!({"expected_incarnation":1,
        "reason":"Synthetic newer external evidence wait","wake":"external_evidence"}))
            .send()
            .await?,
    )
    .await?;
    let request = json!({"client_request_id":"synthetic-wait-delivery","expected_incarnation":1,
        "expected_revision":waiting["revision"],"message_id":receipt["message_id"],"turn_id":turn.turn_id});
    assert_eq!(
        client
            .post(format!("{url}/finish-delivery"))
            .json(&request)
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    let after = accepted(
        client
            .get(format!("{base}/api/agents/default/work-items/{work}"))
            .send()
            .await?,
    )
    .await?;
    for (key, value) in waiting.as_object().unwrap() {
        assert_eq!(&after[key], value, "field {key} changed");
    }
    assert_eq!(
        after["active_wait_conditions"][0]["id"],
        waiting["blocked_by_wait_id"]
    );
    assert_eq!(after["active_wait_conditions"][0]["status"], "active");
    host.shutdown().await?;
    server.abort();
    Ok(())
}

struct GatedProvider {
    blocked: std::sync::atomic::AtomicBool,
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}
#[async_trait::async_trait]
impl holon::provider::AgentProvider for GatedProvider {
    async fn complete_turn(
        &self,
        request: holon::provider::ProviderTurnRequest,
    ) -> Result<holon::provider::ProviderTurnResponse> {
        if self.blocked.load(std::sync::atomic::Ordering::SeqCst) {
            self.entered.add_permits(1);
            self.release.acquire().await?.forget();
        }
        StubProvider::new("Synthetic technical result")
            .complete_turn(request)
            .await
    }
}

async fn wait_paused(host: &RuntimeHost, work: &str) -> Result<()> {
    wait_until(|| Ok(host.runtime_db().connection()?.query_row(
        "SELECT EXISTS(SELECT 1 FROM execution_protocol_work_items WHERE agent_id='default' AND work_item_id=?1 AND lifecycle_state='paused')",
        [work], |row| row.get(0))?)).await
}

#[tokio::test]
async fn another_work_item_running_on_same_agent_does_not_block_finished_target() -> Result<()> {
    let fixture = TestConfigBuilder::new().build();
    let provider = Arc::new(GatedProvider {
        blocked: false.into(),
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    let host = RuntimeHost::new_with_provider(fixture.config().clone(), provider.clone())?;
    attach_default_workspace(&host).await?;
    let runtime = host.default_runtime().await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let create = |key: &str| {
        json!({"client_request_id":key,"expected_incarnation":1,
        "target":{"kind":"create","objective":"Synthetic technical check"},
        "source":{"kind":"mail","source_id":key},"text":"Synthetic evidence"})
    };
    let admission = format!("{base}/api/control/agents/default/work-item-deliveries");
    let a = accepted(
        client
            .post(&admission)
            .json(&create("synthetic-a"))
            .send()
            .await?,
    )
    .await?;
    let work = a["work_item_id"].as_str().unwrap();
    wait_paused(&host, work).await?;
    let turn = runtime
        .storage()
        .read_recent_turns(20)?
        .into_iter()
        .find(|t| t.current_work_item_id.as_deref() == Some(work))
        .unwrap();
    let item = accepted(
        client
            .get(format!("{base}/api/agents/default/work-items/{work}"))
            .send()
            .await?,
    )
    .await?;
    provider
        .blocked
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let b = accepted(
        client
            .post(&admission)
            .json(&create("synthetic-b"))
            .send()
            .await?,
    )
    .await?;
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        provider.entered.acquire(),
    )
    .await??
    .forget();
    let bwork = b["work_item_id"].as_str().unwrap();
    let bitem = accepted(
        client
            .get(format!("{base}/api/agents/default/work-items/{bwork}"))
            .send()
            .await?,
    )
    .await?;
    let active_turn = runtime
        .storage()
        .read_recent_turns(20)?
        .into_iter()
        .find(|t| t.current_work_item_id.as_deref() == Some(bwork))
        .unwrap();
    assert_eq!(client.post(format!("{base}/api/control/agents/default/work-items/{bwork}/finish-delivery"))
        .json(&json!({"client_request_id":"synthetic-b","expected_incarnation":1,"expected_revision":bitem["revision"],
            "message_id":b["message_id"],"turn_id":active_turn.turn_id})).send().await?.status(),StatusCode::CONFLICT);
    let state_before = host.runtime_db().agent_states().latest("default")?.unwrap();
    assert_eq!(
        state_before.current_turn_work_item_id.as_deref(),
        Some(bwork)
    );
    assert!(state_before.current_run_id.is_some());
    let finished=accepted(client.post(format!("{base}/api/control/agents/default/work-items/{work}/finish-delivery"))
        .json(&json!({"client_request_id":"synthetic-a","expected_incarnation":1,"expected_revision":item["revision"],
            "message_id":a["message_id"],"turn_id":turn.turn_id})).send().await?).await?;
    assert_eq!(finished["status"], "finished");
    let bafter = accepted(
        client
            .get(format!("{base}/api/agents/default/work-items/{bwork}"))
            .send()
            .await?,
    )
    .await?;
    assert_eq!(
        bafter, bitem,
        "unrelated active WorkItem must remain unchanged"
    );
    let state = host.runtime_db().agent_states().latest("default")?.unwrap();
    assert_eq!(
        state.current_work_item_id,
        state_before.current_work_item_id
    );
    assert_eq!(
        state.current_turn_work_item_id,
        state_before.current_turn_work_item_id
    );
    assert_eq!(state.current_turn_id, state_before.current_turn_id);
    assert_eq!(state.current_run_id, state_before.current_run_id);
    assert_eq!(
        state.current_execution_binding,
        state_before.current_execution_binding
    );
    provider
        .blocked
        .store(false, std::sync::atomic::Ordering::SeqCst);
    provider.release.add_permits(1);
    wait_paused(&host, bwork).await?;
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn newer_target_delivery_and_turn_refuse_old_success_even_with_current_revision() -> Result<()>
{
    let fixture = TestConfigBuilder::new().build();
    let host = RuntimeHost::new_with_provider(
        fixture.config().clone(),
        Arc::new(StubProvider::new("Synthetic result")),
    )?;
    attach_default_workspace(&host).await?;
    let runtime = host.default_runtime().await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let url = format!("{base}/api/control/agents/default/work-item-deliveries");
    let first=accepted(client.post(&url).json(&json!({"client_request_id":"synthetic-old","expected_incarnation":1,
        "target":{"kind":"create","objective":"Synthetic technical objective"},"source":{"kind":"mail","source_id":"synthetic-old"},"text":"Synthetic old evidence"}))
        .send().await?).await?;
    let work = first["work_item_id"].as_str().unwrap();
    wait_paused(&host, work).await?;
    let old_turn = runtime
        .storage()
        .read_recent_turns(20)?
        .into_iter()
        .find(|t| t.current_work_item_id.as_deref() == Some(work))
        .unwrap();
    let control = format!("{base}/api/control/agents/default/work-items/{work}");
    let waiting=accepted(client.post(format!("{control}/wait")).json(&json!({"expected_incarnation":1,"reason":"Synthetic new evidence","wake":"external_evidence"})).send().await?).await?;
    let second = accepted(
        client
            .post(&url)
            .json(
                &json!({"client_request_id":"synthetic-new","expected_incarnation":1,
        "target":{"kind":"resume","work_item_id":work,"wait_id":waiting["blocked_by_wait_id"]},
        "source":{"kind":"mail","source_id":"synthetic-new"},"text":"Synthetic new evidence"}),
            )
            .send()
            .await?,
    )
    .await?;
    wait_paused(&host, work).await?;
    let item = accepted(
        client
            .get(format!("{base}/api/agents/default/work-items/{work}"))
            .send()
            .await?,
    )
    .await?;
    let request = json!({"client_request_id":"synthetic-old","expected_incarnation":1,"expected_revision":item["revision"],"message_id":first["message_id"],"turn_id":old_turn.turn_id});
    assert_eq!(
        client
            .post(format!("{control}/finish-delivery"))
            .json(&request)
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    let new_turn = runtime
        .storage()
        .read_recent_turns(20)?
        .into_iter()
        .find(|t| {
            t.input_message_ids
                .iter()
                .any(|m| Some(m.as_str()) == second["message_id"].as_str())
        })
        .unwrap();
    let request = json!({"client_request_id":"synthetic-new","expected_incarnation":1,"expected_revision":item["revision"],"message_id":second["message_id"],"turn_id":new_turn.turn_id});
    assert_eq!(
        accepted(
            client
                .post(format!("{control}/finish-delivery"))
                .json(&request)
                .send()
                .await?
        )
        .await?["status"],
        "finished"
    );
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn failed_delivery_requires_explicit_discard_and_original_identity() -> Result<()> {
    use holon::config::ControlAuthMode;
    let fixture = TestConfigBuilder::new()
        .with_control_auth_mode(ControlAuthMode::Required)
        .with_control_token("synthetic-token")
        .build();
    let host = RuntimeHost::new_with_provider(
        fixture.config().clone(),
        Arc::new(support::RuntimeFailureProvider),
    )?;
    attach_default_workspace(&host).await?;
    let runtime = host.default_runtime().await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let first=accepted(client.post(format!("{base}/api/control/agents/default/work-item-deliveries")).bearer_auth("synthetic-token")
        .json(&json!({"client_request_id":"synthetic-failed","expected_incarnation":1,
            "target":{"kind":"create","objective":"Synthetic technical objective"},"source":{"kind":"scheduled_task","source_id":"synthetic-tick"},"text":"Synthetic evidence"}))
        .send().await?).await?;
    let work = first["work_item_id"].as_str().unwrap();
    let message = first["message_id"].as_str().unwrap();
    wait_until(|| {
        Ok(runtime
            .storage()
            .read_recent_turns(20)?
            .iter()
            .any(|t| t.input_message_ids == [message] && t.terminal.is_some()))
    })
    .await?;
    let turn = runtime
        .storage()
        .read_recent_turns(20)?
        .into_iter()
        .find(|t| t.input_message_ids == [message])
        .unwrap();
    let read = format!("{base}/api/agents/default/work-items/{work}");
    let before = accepted(
        client
            .get(&read)
            .bearer_auth("synthetic-token")
            .send()
            .await?,
    )
    .await?;
    let request = json!({"client_request_id":"synthetic-failed","expected_incarnation":1,"expected_revision":before["revision"],"message_id":first["message_id"],"turn_id":turn.turn_id});
    let finish = format!("{base}/api/control/agents/default/work-items/{work}/finish-delivery");
    assert_eq!(
        client.post(&finish).json(&request).send().await?.status(),
        StatusCode::UNAUTHORIZED
    );
    let mut extra = request.clone();
    extra["report_text"] = json!("must not accept ordinary completion");
    assert_eq!(
        client
            .post(&finish)
            .bearer_auth("synthetic-token")
            .json(&extra)
            .send()
            .await?
            .status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );
    assert_eq!(
        client
            .post(&finish)
            .bearer_auth("synthetic-token")
            .json(&request)
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    let after = accepted(
        client
            .get(&read)
            .bearer_auth("synthetic-token")
            .send()
            .await?,
    )
    .await?;
    assert_eq!(after, before);
    assert_eq!(before["state"], "open");
    let mut discard = request;
    discard["outcome"] = json!("discarded");
    let send_discard = || {
        client
            .post(&finish)
            .bearer_auth("synthetic-token")
            .json(&discard)
            .send()
    };
    let finished = accepted(send_discard().await?).await?;
    assert_eq!(finished["outcome"], "discarded");
    assert_eq!(
        finished["revision"],
        before["revision"].as_u64().unwrap() + 1
    );
    assert_eq!(accepted(send_discard().await?).await?, finished);
    let retired = accepted(
        client
            .get(&read)
            .bearer_auth("synthetic-token")
            .send()
            .await?,
    )
    .await?;
    assert_eq!(retired["state"], "completed");
    let unchanged_turn = runtime
        .storage()
        .read_recent_turns(20)?
        .into_iter()
        .find(|t| t.turn_id == turn.turn_id)
        .unwrap();
    assert_eq!(unchanged_turn.produced_brief_ids, turn.produced_brief_ids);
    let result_briefs: i64 = host.runtime_db().connection()?.query_row(
        "SELECT count(*) FROM briefs WHERE agent_id='default' AND work_item_id=?1 AND kind='result'",
        [work], |row| row.get(0),
    )?;
    assert_eq!(result_briefs, 0);
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn multi_input_turn_cannot_finish_a_single_delivery() -> Result<()> {
    let fixture = TestConfigBuilder::new().build();
    let host = RuntimeHost::new_with_provider(
        fixture.config().clone(),
        Arc::new(StubProvider::new("Synthetic result")),
    )?;
    attach_default_workspace(&host).await?;
    let runtime = host.default_runtime().await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let receipt = accepted(client.post(format!("{base}/api/control/agents/default/work-item-deliveries"))
        .json(&json!({"client_request_id":"synthetic-multi","expected_incarnation":1,
            "target":{"kind":"create","objective":"Synthetic technical check"},
            "source":{"kind":"scheduled_task","source_id":"synthetic-tick"},"text":"Synthetic evidence"}))
        .send().await?).await?;
    let work = receipt["work_item_id"].as_str().unwrap();
    wait_paused(&host, work).await?;
    let turn = runtime
        .storage()
        .read_recent_turns(20)?
        .into_iter()
        .find(|t| t.current_work_item_id.as_deref() == Some(work))
        .unwrap();
    assert_eq!(
        turn.input_message_ids,
        vec![receipt["message_id"].as_str().unwrap()]
    );
    let read = format!("{base}/api/agents/default/work-items/{work}");
    let before = accepted(client.get(&read).send().await?).await?;
    // Synthetic durable evidence fixture: a completed turn also consumed an
    // independent input, so a single delivery cannot prove the whole result.
    host.runtime_db().transaction(|tx| {
        tx.execute("UPDATE turn_records SET payload_json=json_insert(payload_json,'$.input_message_ids[#]',?1)
            WHERE agent_id='default' AND turn_id=?2", rusqlite::params!["synthetic-other-input", turn.turn_id])?;
        Ok(())
    })?;
    let request = json!({"client_request_id":"synthetic-multi","expected_incarnation":1,
        "expected_revision":before["revision"],"message_id":receipt["message_id"],"turn_id":turn.turn_id});
    assert_eq!(
        client
            .post(format!(
                "{base}/api/control/agents/default/work-items/{work}/finish-delivery"
            ))
            .json(&request)
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(accepted(client.get(&read).send().await?).await?, before);
    let count: i64 = host.runtime_db().connection()?.query_row(
        "SELECT count(*) FROM audit_events WHERE kind='work_item_delivery_finished'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(count, 0);
    host.shutdown().await?;
    server.abort();
    Ok(())
}

async fn settled_delivery(
    host: &RuntimeHost,
    client: &Client,
    base: &str,
    key: &str,
) -> Result<(Value, Value)> {
    let receipt = accepted(
        client
            .post(format!(
                "{base}/api/control/agents/default/work-item-deliveries"
            ))
            .json(&json!({"client_request_id":key,"expected_incarnation":1,
            "target":{"kind":"create","objective":"Synthetic original objective"},
            "source":{"kind":"scheduled_task","source_id":key},"text":"Synthetic evidence"}))
            .send()
            .await?,
    )
    .await?;
    let work = receipt["work_item_id"].as_str().unwrap();
    wait_paused(host, work).await?;
    let turn = host
        .default_runtime()
        .await?
        .storage()
        .read_recent_turns(20)?
        .into_iter()
        .find(|t| t.current_work_item_id.as_deref() == Some(work))
        .unwrap();
    let item = accepted(
        client
            .get(format!("{base}/api/agents/default/work-items/{work}"))
            .send()
            .await?,
    )
    .await?;
    let request = json!({"client_request_id":key,"expected_incarnation":1,
        "expected_revision":item["revision"],"message_id":receipt["message_id"],"turn_id":turn.turn_id});
    Ok((receipt, request))
}

fn raw_finish_state(host: &RuntimeHost, work: &str) -> Result<String> {
    Ok(host.runtime_db().connection()?.query_row(
        "SELECT json_array(
            (SELECT payload_json FROM work_items WHERE agent_id='default' AND work_item_id=?1),
            (SELECT payload_json FROM agent_states WHERE agent_id='default'),
            (SELECT payload_json FROM execution_protocol_work_items WHERE agent_id='default' AND work_item_id=?1),
            (SELECT count(*) FROM briefs WHERE agent_id='default'),
            (SELECT count(*) FROM audit_events WHERE kind='work_item_delivery_finished'),
            (SELECT count(*) FROM work_item_delivery_finish_receipts WHERE agent_id='default'))",
        [work], |row| row.get(0))?)
}

#[tokio::test]
async fn changed_objective_cannot_finish_from_old_turn_with_current_revision() -> Result<()> {
    let fixture = TestConfigBuilder::new().build();
    let host = RuntimeHost::new_with_provider(
        fixture.config().clone(),
        Arc::new(StubProvider::new("Synthetic result")),
    )?;
    attach_default_workspace(&host).await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let (receipt, mut request) =
        settled_delivery(&host, &client, &base, "synthetic-objective").await?;
    let work = receipt["work_item_id"].as_str().unwrap();
    let control = format!("{base}/api/control/agents/default/work-items/{work}");
    let updated = accepted(
        client
            .patch(&control)
            .json(&json!({"objective":"Synthetic NEW objective"}))
            .send()
            .await?,
    )
    .await?;
    assert_eq!(updated["objective"], "Synthetic NEW objective");
    assert!(updated["revision"].as_u64().unwrap() > request["expected_revision"].as_u64().unwrap());
    request["expected_revision"] = updated["revision"].clone();
    let before = raw_finish_state(&host, work)?;
    assert_eq!(
        client
            .post(format!("{control}/finish-delivery"))
            .json(&request)
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        raw_finish_state(&host, work)?,
        before,
        "rejected old proof must write nothing"
    );
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn picked_target_with_another_turn_binding_fails_closed_without_state_writes() -> Result<()> {
    let fixture = TestConfigBuilder::new().build();
    let provider = Arc::new(GatedProvider {
        blocked: false.into(),
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    let host = RuntimeHost::new_with_provider(fixture.config().clone(), provider.clone())?;
    attach_default_workspace(&host).await?;
    let runtime = host.default_runtime().await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let (receipt, request) = settled_delivery(&host, &client, &base, "synthetic-picked-a").await?;
    let work = receipt["work_item_id"].as_str().unwrap();
    provider
        .blocked
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let other = accepted(client.post(format!("{base}/api/control/agents/default/work-item-deliveries"))
        .json(&json!({"client_request_id":"synthetic-running-b","expected_incarnation":1,
            "target":{"kind":"create","objective":"Synthetic running B"},
            "source":{"kind":"scheduled_task","source_id":"synthetic-b"},"text":"Synthetic B evidence"}))
        .send().await?).await?;
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        provider.entered.acquire(),
    )
    .await??
    .forget();
    let other_work = other["work_item_id"].as_str().unwrap();
    provider
        .blocked
        .store(false, std::sync::atomic::Ordering::SeqCst);
    provider.release.add_permits(1);
    wait_paused(&host, other_work).await?;
    let control = format!("{base}/api/control/agents/default/work-items/{work}");
    accepted(
        client
            .post(format!("{control}/pick"))
            .json(&json!({}))
            .send()
            .await?,
    )
    .await?;
    let state = host.runtime_db().agent_states().latest("default")?.unwrap();
    assert_eq!(state.current_turn_work_item_id.as_deref(), Some(work));
    assert_eq!(
        state
            .current_execution_binding
            .as_ref()
            .unwrap()
            .work_item_id
            .as_deref(),
        Some(other_work)
    );
    assert_eq!(
        state.current_turn_id.as_deref(),
        Some(
            state
                .current_execution_binding
                .as_ref()
                .unwrap()
                .turn_id
                .as_str()
        )
    );
    assert!(state.current_run_id.is_none());
    let before = raw_finish_state(&host, work)?;
    assert_eq!(
        client
            .post(format!("{control}/finish-delivery"))
            .json(&request)
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        raw_finish_state(&host, work)?,
        before,
        "mixed A/B raw AgentState must remain exact"
    );
    // Keep the loaded runtime alive until the synthetic test completes.
    drop(runtime);
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn receipt_insert_failure_rolls_back_all_finish_writes() -> Result<()> {
    let fixture = TestConfigBuilder::new().build();
    let host = RuntimeHost::new_with_provider(
        fixture.config().clone(),
        Arc::new(StubProvider::new("Synthetic result")),
    )?;
    attach_default_workspace(&host).await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let (receipt, request) = settled_delivery(&host, &client, &base, "synthetic-atomic").await?;
    let work = receipt["work_item_id"].as_str().unwrap();
    host.runtime_db().transaction(|tx| {
        tx.execute_batch("CREATE TRIGGER reject_synthetic_finish_receipt BEFORE INSERT ON work_item_delivery_finish_receipts
            BEGIN SELECT RAISE(ABORT,'synthetic receipt failure'); END")?;
        Ok(())
    })?;
    let before = raw_finish_state(&host, work)?;
    let url = format!("{base}/api/control/agents/default/work-items/{work}/finish-delivery");
    assert_eq!(
        client.post(&url).json(&request).send().await?.status(),
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_eq!(
        raw_finish_state(&host, work)?,
        before,
        "receipt failure must roll back Work, AgentState, Brief and audit writes"
    );
    host.runtime_db().transaction(|tx| {
        tx.execute_batch("DROP TRIGGER reject_synthetic_finish_receipt")?;
        Ok(())
    })?;
    let finished = accepted(client.post(&url).json(&request).send().await?).await?;
    assert_eq!(
        accepted(client.post(&url).json(&request).send().await?).await?,
        finished
    );
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn discarded_cancelled_delivery_does_not_replay_and_allows_reclamation() -> Result<()> {
    let fixture = TestConfigBuilder::new().build();
    let provider = Arc::new(GatedProvider {
        blocked: false.into(),
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    let host = RuntimeHost::new_with_provider(fixture.config().clone(), provider.clone())?;
    attach_default_workspace(&host).await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let control = format!("{base}/api/control/agents/discard-subject");
    client
        .post(format!("{control}/create"))
        .json(&json!({"default_initial_message":false}))
        .send()
        .await?
        .error_for_status()?;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let response = client
                .get(format!("{base}/api/agents/discard-subject/status"))
                .send()
                .await?;
            if response.status().is_success()
                && response.json::<Value>().await?["model"]["effective_model"].is_string()
            {
                return Ok::<_, reqwest::Error>(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        }
    })
    .await??;
    let runtime = host.get_operator_agent("discard-subject").await?;
    provider
        .blocked
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let receipt = accepted(
        client
            .post(format!("{control}/work-item-deliveries"))
            .json(
                &json!({"client_request_id":"synthetic-cancelled", "expected_incarnation":1,
            "target":{"kind":"create","objective":"Synthetic technical check"},
            "source":{"kind":"mail","source_id":"synthetic-message"},"text":"Synthetic evidence"}),
            )
            .send()
            .await?,
    )
    .await?;
    let work = receipt["work_item_id"].as_str().unwrap();
    let message = receipt["message_id"].as_str().unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        provider.entered.acquire(),
    )
    .await??
    .forget();
    accepted(
        client
            .post(format!("{control}/current-run/abort"))
            .json(&json!({"mode":"stop_after_abort"}))
            .send()
            .await?,
    )
    .await?;
    wait_until(|| {
        Ok(runtime
            .storage()
            .latest_queue_entries()?
            .iter()
            .any(|entry| {
                entry.message_id == message
                    && entry.status == holon::types::QueueEntryStatus::Interrupted
            }))
    })
    .await?;
    let turns = runtime.storage().read_recent_turns(20)?;
    let turn = turns
        .iter()
        .find(|turn| turn.input_message_ids == [message])
        .unwrap();
    assert_eq!(
        turn.terminal.as_ref().unwrap().reason.as_deref(),
        Some("operator_aborted")
    );
    let read = format!("{base}/api/agents/discard-subject/work-items/{work}");
    let item = accepted(client.get(&read).send().await?).await?;
    assert_eq!(item["state"], "open");
    let revision = item["revision"].as_u64().unwrap();
    let target = format!("/api/control/agents/discard-subject/work-items/{work}/finish-delivery");
    let body = json!({"client_request_id":"synthetic-cancelled", "expected_incarnation":1,
        "expected_revision":revision, "message_id":message, "turn_id":turn.turn_id, "outcome":"discarded"});
    let before = client
        .delete(&control)
        .json(&json!({"expected_incarnation":1,"archive":true}))
        .send()
        .await?;
    assert_eq!(before.status(), StatusCode::CONFLICT);
    let result = accepted(
        client
            .post(format!("{base}{target}"))
            .json(&body)
            .send()
            .await?,
    )
    .await?;
    assert_eq!(result["revision"], revision + 1);
    let current = accepted(
        client
            .get(format!(
                "{base}/api/agents/discard-subject/work-items/{work}"
            ))
            .send()
            .await?,
    )
    .await?;
    assert_eq!(current["state"], "completed");
    assert!(runtime
        .storage()
        .latest_queue_entries()?
        .iter()
        .any(|entry| entry.message_id == message
            && entry.status == holon::types::QueueEntryStatus::Dropped));
    host.shutdown().await?;
    server.abort();
    drop(runtime);
    drop(host);
    provider
        .blocked
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let restarted = RuntimeHost::new_with_provider(fixture.config().clone(), provider.clone())?;
    let (base, server) = spawn_server_for_host(restarted.clone()).await?;
    assert_eq!(
        accepted(
            client
                .post(format!("{base}{target}"))
                .json(&body)
                .send()
                .await?
        )
        .await?,
        result
    );
    let revived = restarted.get_operator_agent("discard-subject").await?;
    assert_eq!(revived.storage().read_recent_turns(20)?.len(), turns.len());
    assert_eq!(provider.entered.available_permits(), 0);
    restarted.spawn_daemon_deletion_coordinator();
    let deleted = client
        .delete(format!("{base}/api/control/agents/discard-subject"))
        .json(&json!({"expected_incarnation":1,"archive":true}))
        .send()
        .await?;
    ensure!(
        deleted.status().is_success(),
        "delete after discard: {}",
        deleted.text().await?
    );
    restarted.shutdown().await?;
    server.abort();
    Ok(())
}
