mod support;

use anyhow::Result;
use holon::types::{AuthorityClass, MessageOrigin};
use holon::{config::ControlAuthMode, host::RuntimeHost, provider::StubProvider};
use reqwest::{Client, Response, StatusCode};
use serde_json::{json, Value};
use std::sync::Arc;
use support::{attach_default_workspace, spawn_server_for_host, wait_until, TestConfigBuilder};

async fn okay(response: Response) -> Result<Value> {
    let status = response.status();
    let url = response.url().clone();
    let body = response.text().await?;
    anyhow::ensure!(status == StatusCode::OK, "{url} returned {status}: {body}");
    Ok(serde_json::from_str(&body)?)
}

#[tokio::test]
async fn work_item_delivery_retains_exact_receipt_across_restart() -> Result<()> {
    let fixture = TestConfigBuilder::new().build();
    let config = fixture.config().clone();
    let provider = Arc::new(StubProvider::new("synthetic result"));
    let host = RuntimeHost::new_with_provider(config.clone(), provider.clone())?;
    attach_default_workspace(&host).await?;
    let runtime_before = host.default_runtime().await?;
    let prior_turns = runtime_before.storage().read_recent_turns(20)?.len();
    drop(runtime_before);
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let path = "/api/control/agents/default/work-item-deliveries";
    let request = json!({
        "client_request_id": "service-request-1",
        "expected_incarnation": 1,
        "target": {"kind": "create", "objective": "Handle synthetic mail"},
        "source": {"kind": "mail", "source_id": "mail-1"},
        "text": "Synthetic external evidence"
    });
    let submit = || client.post(format!("{base}{path}")).json(&request).send();
    let (first, duplicate) = tokio::try_join!(submit(), submit())?;
    let accepted = okay(first).await?;
    assert_eq!(okay(duplicate).await?, accepted);
    assert_eq!(accepted["status"], "accepted");
    let work_item_id = accepted["work_item_id"].as_str().unwrap();
    let message_id = accepted["message_id"].as_str().unwrap();
    let runtime = host.default_runtime().await?;
    let stored = runtime.storage().read_message_by_id(message_id)?.unwrap();
    assert_eq!(stored.work_item_id.as_deref(), Some(work_item_id));
    assert_eq!(stored.authority_class, AuthorityClass::ExternalEvidence);
    assert_eq!(
        stored.origin,
        MessageOrigin::Channel {
            channel_id: "mail".into(),
            sender_id: None
        }
    );
    assert_eq!(stored.source_refs["source_id"], "mail-1");
    wait_until(|| {
        Ok(runtime.storage().read_recent_turns(20)?.iter().any(|turn| {
            turn.terminal.is_some() && turn.input_message_ids.iter().any(|id| id == message_id)
        }))
    })
    .await?;
    host.shutdown().await?;
    server.abort();
    drop(runtime);
    drop(host);

    let restarted = RuntimeHost::new_with_provider(config, provider)?;
    let (base, server) = spawn_server_for_host(restarted.clone()).await?;
    let lookup = client
        .get(format!("{base}{path}"))
        .header("x-holon-expected-incarnation", "1")
        .query(&[("client_request_id", "service-request-1")]);
    let recovered: Value = lookup
        .try_clone()
        .unwrap()
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(recovered, accepted);
    let replay: Value = client
        .post(format!("{base}{path}"))
        .json(&request)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(replay, accepted);
    let mut changed = request.clone();
    changed["text"] = json!("different payload");
    assert_eq!(
        client
            .post(format!("{base}{path}"))
            .json(&changed)
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    let mut forged = request.clone();
    forged["source"]["authority_class"] = json!("operator_instruction");
    assert!(!client
        .post(format!("{base}{path}"))
        .json(&forged)
        .send()
        .await?
        .status()
        .is_success());
    assert_eq!(
        client
            .get(format!("{base}{path}"))
            .header("x-holon-expected-incarnation", "2")
            .query(&[("client_request_id", "service-request-1")])
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    let runtime = restarted.default_runtime().await?;
    let turns = runtime.storage().read_recent_turns(20)?;
    assert_eq!(
        turns.len(),
        prior_turns + 1,
        "delivery must not start an extra turn for another owner"
    );
    let turns: Vec<_> = turns
        .iter()
        .filter(|turn| turn.current_work_item_id.as_deref() == Some(work_item_id))
        .collect();
    assert_eq!(
        turns.len(),
        1,
        "create, delivery, restart and retries must start one WorkItem turn"
    );
    assert!(turns[0].input_message_ids.iter().any(|id| id == message_id));
    restarted.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn work_item_delivery_requires_control_and_the_exact_external_wait() -> Result<()> {
    let fixture = TestConfigBuilder::new()
        .with_control_auth_mode(ControlAuthMode::Required)
        .with_control_token("synthetic-work-control")
        .build();
    let host = RuntimeHost::new_with_provider(
        fixture.config().clone(),
        Arc::new(StubProvider::new("synthetic result")),
    )?;
    attach_default_workspace(&host).await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let url = format!("{base}/api/control/agents/default/work-item-deliveries");
    let token = "synthetic-work-control";
    let create = json!({
        "client_request_id": "first-delivery",
        "expected_incarnation": 1,
        "target": {"kind": "create", "objective": "Handle synthetic mail"},
        "source": {"kind": "mail", "source_id": "mail-1"},
        "text": "Synthetic external evidence"
    });
    assert_eq!(
        client.post(&url).json(&create).send().await?.status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .get(&url)
            .header("x-holon-expected-incarnation", "1")
            .query(&[("client_request_id", "first-delivery")])
            .send()
            .await?
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let accepted: Value = client
        .post(&url)
        .bearer_auth(token)
        .json(&create)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let work_item_id = accepted["work_item_id"].as_str().unwrap();
    let initial_message = accepted["message_id"].as_str().unwrap();
    let runtime = host.default_runtime().await?;
    wait_until(|| {
        Ok(runtime.storage().read_recent_turns(20)?.iter().any(|turn| {
            turn.terminal.is_some()
                && turn
                    .input_message_ids
                    .iter()
                    .any(|id| id == initial_message)
        }))
    })
    .await?;
    let wait_url = format!("{base}/api/control/agents/default/work-items/{work_item_id}/wait");
    let operator_wait: Value = client
        .post(&wait_url)
        .bearer_auth(token)
        .json(&json!({"expected_incarnation": 1, "reason": "Ask the operator"}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let mut resume = json!({
        "client_request_id": "resume-delivery",
        "expected_incarnation": 1,
        "target": {"kind": "resume", "work_item_id": work_item_id, "wait_id": operator_wait["blocked_by_wait_id"]},
        "source": {"kind": "continuation", "source_id": "reply-1"},
        "text": "Synthetic continuation evidence"
    });
    let response = client
        .post(&url)
        .bearer_auth(token)
        .json(&resume)
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let external_wait: Value = client.post(&wait_url).bearer_auth(token)
        .json(&json!({"expected_incarnation": 1, "reason": "Wait for the mailbox", "wake": "external_evidence"}))
        .send().await?.error_for_status()?.json().await?;
    assert!(
        external_wait["blocked_by_wait_id"].is_string(),
        "{external_wait}"
    );
    resume["target"]["wait_id"] = external_wait["blocked_by_wait_id"].clone();
    host.shutdown().await?;
    server.abort();
    drop(runtime);
    drop(host);

    let host = RuntimeHost::new_with_provider(
        fixture.config().clone(),
        Arc::new(StubProvider::new("synthetic result")),
    )?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let url = format!("{base}/api/control/agents/default/work-item-deliveries");
    let mut wrong = resume.clone();
    wrong["target"]["work_item_id"] = json!("work-not-owned");
    assert_eq!(
        client
            .post(&url)
            .bearer_auth(token)
            .json(&wrong)
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    wrong = resume.clone();
    wrong["expected_incarnation"] = json!(2);
    assert_eq!(
        client
            .post(&url)
            .bearer_auth(token)
            .json(&wrong)
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    let empty: Value = client
        .get(&url)
        .bearer_auth(token)
        .header("x-holon-expected-incarnation", "1")
        .query(&[("client_request_id", "resume-delivery")])
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(empty["status"], "not_found");
    let accepted = okay(
        client
            .post(&url)
            .bearer_auth(token)
            .json(&resume)
            .send()
            .await?,
    )
    .await?;
    assert_eq!(accepted["work_item_id"], work_item_id);
    let message_id = accepted["message_id"].as_str().unwrap();
    let runtime = host.default_runtime().await?;
    let message = runtime.storage().read_message_by_id(message_id)?.unwrap();
    assert_eq!(message.authority_class, AuthorityClass::ExternalEvidence);
    assert_eq!(
        message.origin,
        MessageOrigin::Channel {
            channel_id: "continuation".into(),
            sender_id: None
        }
    );
    assert_eq!(message.source_refs["source_id"], "reply-1");
    let replay = okay(
        client
            .post(&url)
            .bearer_auth(token)
            .json(&resume)
            .send()
            .await?,
    )
    .await?;
    assert_eq!(replay, accepted);
    resume["client_request_id"] = json!("duplicate-resume-with-fresh-key");
    assert_eq!(
        client
            .post(&url)
            .bearer_auth(token)
            .json(&resume)
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    wait_until(|| {
        Ok(runtime.storage().read_recent_turns(20)?.iter().any(|turn| {
            turn.terminal.is_some() && turn.input_message_ids.iter().any(|id| id == message_id)
        }))
    })
    .await?;
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn work_item_delivery_denial_leaves_the_original_key_available() -> Result<()> {
    use holon::types::AgentPolicyEffect;
    use rusqlite::{Connection, OpenFlags};

    let fixture = TestConfigBuilder::new().build();
    let host = RuntimeHost::new_with_provider(
        fixture.config().clone(),
        Arc::new(StubProvider::new("synthetic result")),
    )?;
    attach_default_workspace(&host).await?;
    let relations = host.runtime_db().agent_canonical_relations();
    let original = relations
        .latest("default")?
        .and_then(|projection| projection.message_policy)
        .unwrap();
    let mut deny = original.clone();
    deny.revision += 1;
    deny.rules.clear();
    deny.default_effect = AgentPolicyEffect::Deny;
    relations.upsert_message_policy(&deny)?;
    let counts = || -> Result<Vec<u64>> {
        let db = Connection::open_with_flags(
            fixture.config().runtime_db_path(),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        [
            "agent_message_deliveries",
            "messages",
            "queue_entries",
            "work_items",
            "wait_conditions",
        ]
        .iter()
        .map(|table| {
            Ok(
                db.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                    row.get(0)
                })?,
            )
        })
        .collect()
    };
    let before = counts()?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let url = format!("{base}/api/control/agents/default/work-item-deliveries");
    let client = Client::new();
    let request = json!({
        "client_request_id": "policy-denied-first-time",
        "expected_incarnation": 1,
        "target": {"kind": "create", "objective": "Handle synthetic mail"},
        "source": {"kind": "mail", "source_id": "mail-1"},
        "text": "Synthetic external evidence",
        "attachments": [{"kind":"image", "media_type":"image/png", "data_base64":"iVBORw0KGgo=", "name":"synthetic-denied.png"}]
    });
    assert_eq!(
        client.post(&url).json(&request).send().await?.status(),
        StatusCode::FORBIDDEN
    );
    let runtime = host.default_runtime().await?;
    let inbox = runtime.storage().data_dir().join("media").join("inbox");
    assert_eq!(std::fs::read_dir(&inbox)?.count(), 0);
    let lookup = okay(
        client
            .get(&url)
            .header("x-holon-expected-incarnation", "1")
            .query(&[("client_request_id", "policy-denied-first-time")])
            .send()
            .await?,
    )
    .await?;
    assert_eq!(lookup["status"], "not_found");
    assert_eq!(
        counts()?,
        before,
        "denied request must leave no delivery, message, queue, WorkItem, or wait"
    );
    let mut allow = original;
    allow.revision = deny.revision + 1;
    relations.upsert_message_policy(&allow)?;
    let accepted = okay(client.post(&url).json(&request).send().await?).await?;
    assert_eq!(accepted["status"], "accepted");
    assert_eq!(std::fs::read_dir(inbox)?.count(), 1);
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn work_item_delivery_can_retry_the_same_key_after_agent_start() -> Result<()> {
    use holon::types::{AgentStatus, ControlAction};
    let (host, base, server) = support::spawn_server().await?;
    let runtime = host.default_runtime().await?;
    runtime.control(ControlAction::Stop).await?;
    wait_until(|| {
        Ok(runtime
            .storage()
            .read_agent()?
            .is_some_and(|agent| agent.status == AgentStatus::Stopped))
    })
    .await?;
    let url = format!("{base}/api/control/agents/default/work-item-deliveries");
    let client = Client::new();
    let request = json!({
        "client_request_id": "retry-after-start",
        "expected_incarnation": 1,
        "target": {"kind": "create", "objective": "Handle synthetic mail"},
        "source": {"kind": "mail", "source_id": "mail-1"},
        "text": "Synthetic external evidence"
    });
    let rejected = client.post(&url).json(&request).send().await?;
    assert_eq!(
        rejected.status(),
        StatusCode::CONFLICT,
        "{}",
        rejected.text().await?
    );
    let receipt = okay(
        client
            .get(&url)
            .header("x-holon-expected-incarnation", "1")
            .query(&[("client_request_id", "retry-after-start")])
            .send()
            .await?,
    )
    .await?;
    assert_eq!(receipt["status"], "not_found");
    let started = client
        .post(format!("{base}/api/control/agents/default/control"))
        .json(&json!({"action":"start"}))
        .send()
        .await?;
    assert!(started.status().is_success(), "{}", started.text().await?);
    let accepted = okay(client.post(&url).json(&request).send().await?).await?;
    assert_eq!(accepted["status"], "accepted");
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn work_item_delivery_keeps_one_external_evidence_image_across_retry_and_restart()
-> Result<()> {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use holon::provider::{
        AgentProvider, ConversationMessage, ProviderTurnRequest, ProviderTurnResponse,
    };
    use std::sync::Mutex;

    #[derive(Default)]
    struct CaptureImages(Mutex<Vec<String>>);
    #[async_trait::async_trait]
    impl AgentProvider for CaptureImages {
        async fn complete_turn(
            &self,
            request: ProviderTurnRequest,
        ) -> Result<ProviderTurnResponse> {
            self.0
                .lock()
                .unwrap()
                .extend(
                    request
                        .conversation
                        .iter()
                        .filter_map(|message| match message {
                            ConversationMessage::UserImage { data_base64, .. } => {
                                Some(data_base64.to_string())
                            }
                            _ => None,
                        }),
                );
            StubProvider::new("synthetic result")
                .complete_turn(request)
                .await
        }
    }

    let image = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a1cQAAAAASUVORK5CYII=";
    let fixture = TestConfigBuilder::new().build();
    let config = fixture.config().clone();
    let provider = Arc::new(CaptureImages::default());
    let host = RuntimeHost::new_with_provider(config.clone(), provider.clone())?;
    attach_default_workspace(&host).await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let path = "/api/control/agents/default/work-item-deliveries";
    let request = json!({
        "client_request_id": "service-request-with-image",
        "expected_incarnation": 1,
        "target": {"kind": "create", "objective": "Read synthetic image evidence"},
        "source": {"kind": "mail", "source_id": "image-source"},
        "text": "Synthetic email contains an image",
        "attachments": [{"kind": "image", "name": "synthetic-evidence.png", "media_type": "image/png", "data_base64": image}],
    });
    let (response, duplicate) = tokio::try_join!(
        client.post(format!("{base}{path}")).json(&request).send(),
        client.post(format!("{base}{path}")).json(&request).send(),
    )?;
    let accepted = okay(response).await?;
    assert_eq!(okay(duplicate).await?, accepted);
    let message = accepted["message_id"].as_str().unwrap();
    let work_item = accepted["work_item_id"].as_str().unwrap();
    let runtime = host.default_runtime().await?;
    let inbox = runtime.storage().data_dir().join("media").join("inbox");
    let files = std::fs::read_dir(&inbox)?.collect::<std::io::Result<Vec<_>>>()?;
    assert_eq!(files.len(), 1);
    let saved_image = files[0].path();
    assert_eq!(std::fs::read(&saved_image)?, STANDARD.decode(image)?);
    let stored = runtime.storage().read_message_by_id(message)?.unwrap();
    assert_eq!(stored.authority_class, AuthorityClass::ExternalEvidence);
    assert_eq!(stored.work_item_id.as_deref(), Some(work_item));
    let mut changed = request.clone();
    changed["attachments"][0]["data_base64"] = json!("AA==");
    assert_eq!(
        client
            .post(format!("{base}{path}"))
            .json(&changed)
            .send()
            .await?
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(std::fs::read_dir(&inbox)?.count(), 1);
    wait_until(|| {
        Ok(runtime.storage().read_recent_turns(20)?.iter().any(|turn| {
            turn.terminal.is_some() && turn.input_message_ids.iter().any(|id| id == message)
        }))
    })
    .await?;
    let captured = provider.0.lock().unwrap().clone();
    assert_eq!(
        captured,
        vec![image],
        "the execution must pass the exact image to the model once"
    );
    host.shutdown().await?;
    server.abort();
    drop(runtime);
    drop(host);

    let restarted = RuntimeHost::new_with_provider(config, provider)?;
    let (base, server) = spawn_server_for_host(restarted.clone()).await?;
    let replay = client
        .post(format!("{base}{path}"))
        .json(&request)
        .send()
        .await?;
    assert_eq!(okay(replay).await?, accepted);
    assert_eq!(std::fs::read_dir(&inbox)?.count(), 1);
    assert_eq!(std::fs::read(saved_image)?, STANDARD.decode(image)?);
    let runtime = restarted.default_runtime().await?;
    let turns = runtime.storage().read_recent_turns(20)?;
    assert_eq!(
        turns
            .iter()
            .filter(|turn| turn.current_work_item_id.as_deref() == Some(work_item))
            .count(),
        1
    );
    restarted.shutdown().await?;
    server.abort();
    Ok(())
}
