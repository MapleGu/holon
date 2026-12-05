//! Synthetic provider / loopback fixtures only; no product prompts or real providers.
mod support;
use anyhow::{ensure, Result};
use holon::{host::RuntimeHost, provider::StubProvider};
use reqwest::Client;
use serde_json::{json, Value};
use std::sync::Arc;
use support::{attach_default_workspace, spawn_server_for_host, TestConfigBuilder};

#[tokio::test]
async fn frozen_delivery_model_is_idempotent_and_durable() -> Result<()> {
    let fixture = TestConfigBuilder::new().build();
    let config = fixture.config().clone();
    let model = config.default_model.as_string();
    let host =
        RuntimeHost::new_with_provider(config.clone(), Arc::new(StubProvider::new("synthetic")))?;
    attach_default_workspace(&host).await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let request = json!({"client_request_id":"frozen-event", "expected_incarnation":1,
        "target":{"kind":"create","objective":"Synthetic frozen event"},
        "source":{"kind":"mail","source_id":"synthetic-event"}, "text":"Synthetic evidence",
        "expected_model":model});
    let url = format!("{base}/api/control/agents/default/work-item-deliveries");
    let response = client.post(&url).json(&request).send().await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(status == 200, "{status}: {body}");
    let receipt: Value = serde_json::from_str(&body)?;
    assert_eq!(receipt["expected_model"], model);
    assert_eq!(
        client
            .post(&url)
            .json(&request)
            .send()
            .await?
            .json::<Value>()
            .await?,
        receipt
    );
    let mut changed = request.clone();
    changed["expected_model"] = json!("anthropic@default/substitute");
    assert_eq!(client.post(&url).json(&changed).send().await?.status(), 409);
    host.shutdown().await?;
    server.abort();
    drop(host);
    let restarted =
        RuntimeHost::new_with_provider(config, Arc::new(StubProvider::new("synthetic")))?;
    let (base, server) = spawn_server_for_host(restarted.clone()).await?;
    let read: Value = client
        .get(format!(
            "{base}/api/control/agents/default/work-item-deliveries"
        ))
        .header("x-holon-expected-incarnation", "1")
        .query(&[("client_request_id", "frozen-event")])
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(read, receipt);
    restarted.shutdown().await?;
    server.abort();
    Ok(())
}

use async_trait::async_trait;
use holon::{
    config::ModelRouteRef,
    provider::{
        AgentProvider, ModelBlock, ModelToolCallKind, ProviderAttemptTimeline, ProviderTurnRequest,
        ProviderTurnResponse,
    },
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex,
};
use support::wait_until;
use tokio::time::{sleep, Duration};

const A: &str = "anthropic@default/claude-sonnet-4-6";
const B: &str = "openai@default/gpt-5.4";
const OUTPUT: &str = "SYNTHETIC_SUBSTITUTE_OUTPUT_MUST_NOT_COMMIT";
const EFFECT: &str = "SYNTHETIC_SUBSTITUTE_TOOL_EFFECT";

#[derive(Clone, Copy)]
enum Behavior {
    Correct,
    Substitute,
    Unverified,
    EmptyAttempt,
    WrapSubstitute,
    WrapCorrect,
    Block,
    RestrictedCorrect,
    RestrictedSubstitute,
    LaterSubstitute,
    Detached,
    DetachedCorrect,
}
#[derive(Clone)]
struct SyntheticProvider {
    route: ModelRouteRef,
    behavior: Behavior,
    calls: Arc<AtomicUsize>,
    work: Arc<Mutex<Option<String>>>,
}
impl SyntheticProvider {
    fn new(route: &str, behavior: Behavior) -> Self {
        Self {
            route: ModelRouteRef::parse(route).unwrap(),
            behavior,
            calls: Arc::new(AtomicUsize::new(0)),
            work: Arc::new(Mutex::new(None)),
        }
    }
    async fn run(&self, request: ProviderTurnRequest) -> Result<(ProviderTurnResponse, usize)> {
        let round = self.calls.fetch_add(1, Ordering::SeqCst);
        if matches!(self.behavior, Behavior::Block) {
            std::future::pending::<()>().await;
        }
        let mut response = StubProvider::new(OUTPUT)
            .complete_turn(request.clone())
            .await?;
        if (round == 0 && matches!(self.behavior, Behavior::Substitute | Behavior::Unverified))
            || (round > 0 && matches!(self.behavior, Behavior::LaterSubstitute))
        {
            assert!(request
                .tools
                .iter()
                .any(|tool| tool.name == "CreateWorkItem"));
            response.blocks.push(ModelBlock::ToolUse {
                id: "synthetic-effect".into(),
                name: "CreateWorkItem".into(),
                input: json!({"objective":EFFECT}),
                kind: ModelToolCallKind::Function,
                provider_data: None,
            });
        }
        if matches!(
            self.behavior,
            Behavior::RestrictedCorrect | Behavior::RestrictedSubstitute
        ) {
            response.blocks = vec![ModelBlock::ToolUse {
                id: "synthetic-submit".into(),
                name: "ebrain_mail_step_submit".into(),
                input: json!({}),
                kind: ModelToolCallKind::Function,
                provider_data: None,
            }];
        }
        if (round == 0
            && matches!(
                self.behavior,
                Behavior::WrapSubstitute | Behavior::WrapCorrect
            ))
            || (round == 1
                && matches!(
                    self.behavior,
                    Behavior::Detached | Behavior::DetachedCorrect
                ))
        {
            let work = loop {
                let work = self.work.lock().unwrap().clone();
                if let Some(work) = work {
                    break work;
                }
                sleep(Duration::from_millis(5)).await;
            };
            response.blocks = vec![ModelBlock::ToolUse {
                id: "synthetic-completion".into(),
                name: "CompleteWorkItem".into(),
                input: json!({"work_item_id":work}),
                kind: ModelToolCallKind::Function,
                provider_data: None,
            }];
        }
        Ok((response, round))
    }
}
#[async_trait]
impl AgentProvider for SyntheticProvider {
    async fn complete_turn(&self, request: ProviderTurnRequest) -> Result<ProviderTurnResponse> {
        self.run(request).await.map(|(response, _)| response)
    }
    async fn complete_turn_with_diagnostics(
        &self,
        request: ProviderTurnRequest,
    ) -> Result<(ProviderTurnResponse, Option<ProviderAttemptTimeline>)> {
        let (response, round) = self.run(request).await?;
        if matches!(self.behavior, Behavior::Unverified) {
            return Ok((response, None));
        }
        let winner = if matches!(
            self.behavior,
            Behavior::Substitute | Behavior::RestrictedSubstitute
        ) || matches!(
            self.behavior,
            Behavior::WrapSubstitute | Behavior::LaterSubstitute | Behavior::Detached
        ) && round > 0
        {
            B.to_owned()
        } else {
            self.route.as_string()
        };
        Ok((
            response,
            Some(ProviderAttemptTimeline {
                attempts: if matches!(self.behavior, Behavior::EmptyAttempt) {
                    vec![]
                } else {
                    vec![serde_json::from_value(json!({
                        "provider":"synthetic","model_ref":winner,"attempt":1,"max_attempts":1,
                        "outcome":"succeeded","advanced_to_fallback":false
                    }))?]
                },
                requested_model_ref: self.route.as_string(),
                active_model_ref: Some(winner.clone()),
                winning_model_ref: Some(winner),
                pending_fallback_model_ref: None,
                pending_fallback_disposition: None,
                aggregated_token_usage: None,
            }),
        ))
    }
    fn select_exact_model_lineage(&self, model: &ModelRouteRef) -> Option<Arc<dyn AgentProvider>> {
        (model == &self.route).then(|| Arc::new(self.clone()) as Arc<dyn AgentProvider>)
    }
}
fn delivery(key: &str, model: Option<&str>) -> Value {
    let mut value = json!({"client_request_id":key,"expected_incarnation":1,
        "target":{"kind":"create","objective":"Synthetic frozen event"},
        "source":{"kind":"mail","source_id":"synthetic-event"},"text":"Synthetic evidence"});
    if let Some(model) = model {
        value["expected_model"] = json!(model);
    }
    value
}
async fn accept(client: &Client, base: &str, agent: &str, body: &Value) -> Result<Value> {
    let response = client
        .post(format!(
            "{base}/api/control/agents/{agent}/work-item-deliveries"
        ))
        .json(body)
        .send()
        .await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(status == 200, "{status}: {body}");
    Ok(serde_json::from_str(&body)?)
}
async fn terminal(
    host: &RuntimeHost,
    agent: &str,
    message: &str,
) -> Result<holon::types::TurnRecord> {
    let runtime = host.get_public_agent(agent).await?;
    wait_until(|| {
        Ok(runtime.storage().read_recent_turns(30)?.iter().any(|turn| {
            turn.input_message_ids.iter().any(|id| id == message) && turn.terminal.is_some()
        }))
    })
    .await?;
    Ok(runtime
        .storage()
        .read_recent_turns(30)?
        .into_iter()
        .rev()
        .find(|turn| {
            turn.input_message_ids.iter().any(|id| id == message) && turn.terminal.is_some()
        })
        .unwrap())
}
fn effects(host: &RuntimeHost) -> Result<u64> {
    host.runtime_db().transaction(|tx| {
        Ok(tx.query_row(
            "SELECT count(*) FROM work_items WHERE json_extract(payload_json,'$.objective')=?1",
            [EFFECT],
            |row| row.get(0),
        )?)
    })
}

#[tokio::test]
async fn winning_model_and_missing_evidence_are_rejected_before_tools_and_output() -> Result<()> {
    for (behavior, locked) in [
        (Behavior::Correct, true),
        (Behavior::Substitute, false),
        (Behavior::Substitute, true),
        (Behavior::Unverified, true),
        (Behavior::EmptyAttempt, true),
    ] {
        let fixture = TestConfigBuilder::new().build();
        let provider = Arc::new(SyntheticProvider::new(A, behavior));
        let host = RuntimeHost::new_with_provider(fixture.config().clone(), provider.clone())?;
        attach_default_workspace(&host).await?;
        let (base, server) = spawn_server_for_host(host.clone()).await?;
        let client = Client::new();
        let receipt = accept(
            &client,
            &base,
            "default",
            &delivery("winning-model", locked.then_some(A)),
        )
        .await?;
        let turn = terminal(&host, "default", receipt["message_id"].as_str().unwrap()).await?;
        if matches!(behavior, Behavior::Correct) {
            assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
            assert!(!turn.produced_brief_ids.is_empty());
            assert_eq!(effects(&host)?, 0);
        } else if locked {
            assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
            assert_eq!(effects(&host)?, 0);
            assert_eq!(
                turn.terminal.unwrap().kind,
                holon::types::TurnTerminalKind::ProviderFailed
            );
            assert!(turn.produced_brief_ids.is_empty());
            assert!(turn.tool_execution_ids.is_empty());
        } else {
            assert!(
                effects(&host)? > 0,
                "unlocked control must prove this fixture can execute the tool"
            );
        }
        host.shutdown().await?;
        server.abort();
    }
    Ok(())
}

#[tokio::test]
async fn frozen_model_survives_native_completion_report_wrap_up() -> Result<()> {
    let fixture = TestConfigBuilder::new().build();
    let provider = Arc::new(SyntheticProvider::new(A, Behavior::WrapSubstitute));
    let host = RuntimeHost::new_with_provider(fixture.config().clone(), provider.clone())?;
    attach_default_workspace(&host).await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let receipt = accept(&client, &base, "default", &delivery("wrap-up", Some(A))).await?;
    *provider.work.lock().unwrap() = Some(receipt["work_item_id"].as_str().unwrap().into());
    let turn = terminal(&host, "default", receipt["message_id"].as_str().unwrap()).await?;
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        2,
        "exercise actual native completion report round"
    );
    assert_eq!(
        turn.terminal.unwrap().kind,
        holon::types::TurnTerminalKind::ProviderFailed
    );
    assert!(turn.produced_brief_ids.is_empty());
    let result: Value = client
        .get(format!(
            "{base}/api/agents/default/work-items/{}",
            receipt["work_item_id"].as_str().unwrap()
        ))
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(result["state"], "open");
    assert!(result["result_brief_id"].is_null());
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn restarted_original_delivery_rejects_changed_requested_model_before_dispatch() -> Result<()>
{
    let fixture = TestConfigBuilder::new().build();
    let mut config = fixture.config().clone();
    let first = Arc::new(SyntheticProvider::new(A, Behavior::Block));
    let host = RuntimeHost::new_with_provider(config.clone(), first.clone())?;
    attach_default_workspace(&host).await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let receipt = accept(
        &client,
        &base,
        "default",
        &delivery("restart-frozen", Some(A)),
    )
    .await?;
    wait_until(|| Ok(first.calls.load(Ordering::SeqCst) == 1)).await?;
    host.shutdown().await?;
    server.abort();
    drop(host);
    config.default_model = ModelRouteRef::parse(B)?;
    let substitute = Arc::new(SyntheticProvider::new(B, Behavior::Substitute));
    let host = RuntimeHost::new_with_provider(config, substitute.clone())?;
    host.recover_startup_observed(&holon::startup::StartupObservation::new())
        .await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let original = client
        .get(format!(
            "{base}/api/control/agents/default/work-item-deliveries"
        ))
        .header("x-holon-expected-incarnation", "1")
        .query(&[("client_request_id", "restart-frozen")])
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(original, receipt);
    let runtime = host.default_runtime().await?;
    wait_until(|| {
        Ok(runtime.storage().read_recent_turns(30)?.iter().any(|turn| {
            turn.input_message_ids
                .iter()
                .any(|id| Some(id.as_str()) == receipt["message_id"].as_str())
                && turn
                    .terminal
                    .as_ref()
                    .is_some_and(|t| t.kind == holon::types::TurnTerminalKind::ProviderFailed)
        }))
    })
    .await?;
    assert_eq!(substitute.calls.load(Ordering::SeqCst), 0);
    assert_eq!(effects(&host)?, 0);
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn canonical_validation_and_capability() -> Result<()> {
    let fixture = TestConfigBuilder::new().build();
    let host = RuntimeHost::new_with_provider(
        fixture.config().clone(),
        Arc::new(StubProvider::new("synthetic")),
    )?;
    attach_default_workspace(&host).await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let caps: Value = client
        .get(format!(
            "{base}/api/control/runtime/conditional-work-item-capabilities"
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(caps["work_item_delivery_expected_model"], true);
    for (model, expected) in [
        (json!(null), 422),
        (json!(7), 422),
        (json!("anthropic/claude-sonnet-4-6"), 400),
        (json!(""), 400),
    ] {
        let mut body = delivery("invalid-model", None);
        body["expected_model"] = model;
        assert_eq!(
            client
                .post(format!(
                    "{base}/api/control/agents/default/work-item-deliveries"
                ))
                .json(&body)
                .send()
                .await?
                .status()
                .as_u16(),
            expected
        );
    }
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn real_fallback_chain_exact_selection_has_no_substitute_recovery() -> Result<()> {
    use holon::config::{
        ProviderAuthConfig, ProviderEndpointId, ProviderId, ProviderRuntimeConfig,
        ProviderTransportKind,
    };
    use holon::provider::{build_provider_from_config, provider_attempt_timeline};
    let fixture = TestConfigBuilder::new().build();
    let mut config = fixture.config().clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let app = axum::Router::new().fallback(move || {
        let seen = seen.clone();
        async move {
            seen.fetch_add(1, Ordering::SeqCst);
            (
                axum::http::StatusCode::UNAUTHORIZED,
                axum::Json(
                    json!({"error":{"message":"Synthetic denial","type":"authentication_error"}}),
                ),
            )
        }
    });
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    config.providers.clear();
    for id in [ProviderId::anthropic(), ProviderId::openai()] {
        config.providers.insert(
            id.clone(),
            ProviderRuntimeConfig {
                id: id.clone(),
                route_provider: id,
                route_endpoint: ProviderEndpointId::default_endpoint(),
                transport: ProviderTransportKind::OpenAiChatCompletions,
                base_url: url.clone(),
                auth: ProviderAuthConfig::default(),
                credential: Some("synthetic".into()),
                credential_store_path: None,
                codex_home: None,
                originator: None,
                reasoning_effort: None,
                context_management: Default::default(),
                builtin_web_search: None,
            },
        );
    }
    config.default_model = ModelRouteRef::parse(A)?;
    config.fallback_models = vec![ModelRouteRef::parse(B)?];
    let provider = build_provider_from_config(&config)?;
    let request = ProviderTurnRequest::plain("Synthetic only", vec![], vec![]);
    let error = provider
        .complete_turn_with_diagnostics(request.clone())
        .await
        .unwrap_err();
    assert_eq!(
        provider_attempt_timeline(&error)
            .unwrap()
            .pending_fallback_model_ref
            .as_deref(),
        Some(B)
    );
    let exact = provider
        .select_exact_model_lineage(&ModelRouteRef::parse(A)?)
        .unwrap();
    let error = exact
        .complete_turn_with_diagnostics(request)
        .await
        .unwrap_err();
    let timeline = provider_attempt_timeline(&error).unwrap();
    assert!(timeline.pending_fallback_model_ref.is_none());
    assert!(timeline
        .attempts
        .iter()
        .all(|attempt| attempt.model_ref == A));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    server.abort();
    Ok(())
}

#[tokio::test]
async fn restricted_submit_requires_exact_model_before_authenticated_bridge() -> Result<()> {
    for behavior in [Behavior::RestrictedCorrect, Behavior::RestrictedSubstitute] {
        let fixture = TestConfigBuilder::new().build();
        let provider = Arc::new(SyntheticProvider::new(A, behavior));
        let host = RuntimeHost::new_with_provider(fixture.config().clone(), provider.clone())?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let bridge_url = format!("http://{}/call", listener.local_addr()?);
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let app = axum::Router::new().route(
            "/call",
            axum::routing::post(move |headers: axum::http::HeaderMap| {
                let seen = seen.clone();
                async move {
                    assert_eq!(
                        headers["authorization"],
                        "Bearer synthetic-ephemeral-bearer-0012"
                    );
                    seen.fetch_add(1, Ordering::SeqCst);
                    axum::Json(json!({"ok":true,"complete_turn":true,"result":{"accepted":true}}))
                }
            }),
        );
        let bridge = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (base, server) = spawn_server_for_host(host.clone()).await?;
        let client = Client::new();
        // Bootstrap an ordinary anchor so the restricted subject is not the default agent.
        for (agent, restricted) in [("fixture-anchor", false), ("subject", true)] {
            let path = if restricted {
                "restricted/create"
            } else {
                "create"
            };
            let mut body = json!({"default_initial_message":false});
            if restricted {
                body["tool_allowlist"] = json!({"tool_name_prefix":"ebrain_","structured_output_only":true,
                "completion_tool":"ebrain_mail_step_submit","tools":[{"name":"ebrain_mail_step_submit","description":"Synthetic only","parameters":{"type":"object"}}],
                "bridge":{"url":bridge_url,"bearer":"synthetic-ephemeral-bearer-0012"}});
            }
            client
                .post(format!("{base}/api/control/agents/{agent}/{path}"))
                .json(&body)
                .send()
                .await?
                .error_for_status()?;
            for _ in 0..1000 {
                let response = client
                    .get(format!("{base}/api/agents/{agent}/status"))
                    .send()
                    .await?;
                if response.status().is_success() {
                    let value: Value = response.json().await?;
                    if value["identity"]["status"] == "active"
                        && value["model"]["effective_model"].is_string()
                    {
                        break;
                    }
                }
                sleep(Duration::from_millis(10)).await;
            }
        }
        let mut body = delivery("restricted-frozen", Some(A));
        body["execution_mode"] = json!("restricted_structured_output_only");
        let receipt = accept(&client, &base, "subject", &body).await?;
        let turn = terminal(&host, "subject", receipt["message_id"].as_str().unwrap()).await?;
        let correct = matches!(behavior, Behavior::RestrictedCorrect);
        assert_eq!(calls.load(Ordering::SeqCst), usize::from(correct));
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
        assert!(turn.produced_brief_ids.is_empty());
        if !correct {
            assert!(turn.tool_execution_ids.is_empty());
            assert_eq!(
                turn.terminal.unwrap().kind,
                holon::types::TurnTerminalKind::ProviderFailed
            );
        }
        host.shutdown().await?;
        server.abort();
        bridge.abort();
    }
    Ok(())
}

#[tokio::test]
async fn work_item_pin_conflicts_atomically_and_omission_inherits_it() -> Result<()> {
    let fixture = TestConfigBuilder::new().build();
    let provider = Arc::new(SyntheticProvider::new(A, Behavior::LaterSubstitute));
    let host = RuntimeHost::new_with_provider(fixture.config().clone(), provider.clone())?;
    attach_default_workspace(&host).await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let url = format!("{base}/api/control/agents/default/work-item-deliveries");
    let first = accept(&client, &base, "default", &delivery("pin-owner", Some(A))).await?;
    terminal(&host, "default", first["message_id"].as_str().unwrap()).await?;
    let work = first["work_item_id"].as_str().unwrap();
    let waiting:Value=client.post(format!("{base}/api/control/agents/default/work-items/{work}/wait"))
        .json(&json!({"expected_incarnation":1,"reason":"Synthetic continuation","wake":"external_evidence"}))
        .send().await?.error_for_status()?.json().await?;
    let mut resume = delivery("pin-resume", Some(B));
    resume["target"] =
        json!({"kind":"resume","work_item_id":work,"wait_id":waiting["blocked_by_wait_id"]});
    assert_eq!(client.post(&url).json(&resume).send().await?.status(), 409);
    // The failed conflicting request must leave the wait/key available for a valid retry.
    resume.as_object_mut().unwrap().remove("expected_model");
    let next = accept(&client, &base, "default", &resume).await?;
    assert!(next.get("expected_model").is_none());
    let turn = terminal(&host, "default", next["message_id"].as_str().unwrap()).await?;
    assert!(turn.produced_brief_ids.is_empty());
    assert!(turn.tool_execution_ids.is_empty());
    assert_eq!(
        turn.terminal.unwrap().kind,
        holon::types::TurnTerminalKind::ProviderFailed
    );
    assert_eq!(effects(&host)?, 0);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    // Adding a field to the accepted omitted request cannot reinterpret its digest.
    resume["expected_model"] = json!(A);
    assert_eq!(client.post(&url).json(&resume).send().await?.status(), 409);
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn restricted_recovery_preserves_original_model_pin() -> Result<()> {
    let fixture = TestConfigBuilder::new().build();
    let mut config = fixture.config().clone();
    let first = Arc::new(SyntheticProvider::new(A, Behavior::Block));
    let host = RuntimeHost::new_with_provider(config.clone(), first.clone())?;
    attach_default_workspace(&host).await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    client.post(format!("{base}/api/control/agents/subject/restricted/create"))
        .json(&json!({"default_initial_message":false,"tool_allowlist":{
            "tool_name_prefix":"ebrain_","structured_output_only":true,"completion_tool":"ebrain_mail_step_submit",
            "tools":[{"name":"ebrain_mail_step_submit","description":"Synthetic only","parameters":{"type":"object"}}],
            "bridge":{"url":"http://127.0.0.1:34567/call","bearer":"synthetic-ephemeral-bearer-0012"}}}))
        .send().await?.error_for_status()?;
    for _ in 0..1000 {
        let response = client
            .get(format!("{base}/api/agents/subject/status"))
            .send()
            .await?;
        if response.status().is_success() {
            let value: Value = response.json().await?;
            if value["identity"]["status"] == "active"
                && value["model"]["effective_model"].is_string()
            {
                break;
            }
        }
        sleep(Duration::from_millis(10)).await;
    }
    let mut body = delivery("restricted-restart-frozen", Some(A));
    body["execution_mode"] = json!("restricted_structured_output_only");
    let receipt = accept(&client, &base, "subject", &body).await?;
    wait_until(|| Ok(first.calls.load(Ordering::SeqCst) == 1)).await?;
    host.shutdown().await?;
    server.abort();
    drop(host);
    config.default_model = ModelRouteRef::parse(B)?;
    let substitute = Arc::new(SyntheticProvider::new(B, Behavior::Substitute));
    let host = RuntimeHost::new_with_provider(config, substitute.clone())?;
    host.recover_startup_observed(&holon::startup::StartupObservation::new())
        .await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let original = client
        .get(format!(
            "{base}/api/control/agents/subject/work-item-deliveries"
        ))
        .header("x-holon-expected-incarnation", "1")
        .query(&[("client_request_id", "restricted-restart-frozen")])
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    for (field, value) in receipt.as_object().unwrap() {
        assert_eq!(&original[field], value, "durable receipt field {field}");
    }
    let runtime = host.get_public_agent("subject").await?;
    wait_until(|| {
        Ok(runtime.storage().read_recent_turns(30)?.iter().any(|turn| {
            turn.input_message_ids
                .iter()
                .any(|id| Some(id.as_str()) == receipt["message_id"].as_str())
                && turn
                    .terminal
                    .as_ref()
                    .is_some_and(|t| t.kind == holon::types::TurnTerminalKind::ProviderFailed)
        }))
    })
    .await?;
    assert_eq!(substitute.calls.load(Ordering::SeqCst), 0);
    assert_eq!(effects(&host)?, 0);
    let latest: Value = client
        .get(format!(
            "{base}/api/control/agents/subject/work-item-deliveries"
        ))
        .header("x-holon-expected-incarnation", "1")
        .query(&[("client_request_id", "restricted-restart-frozen")])
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(latest["restricted_execution"]["outcome"], "provider_failed");
    assert_eq!(
        latest["restricted_execution"]["external_side_effect_possible"],
        false
    );
    let actual = runtime
        .storage()
        .read_turn_by_id(latest["restricted_execution"]["turn_id"].as_str().unwrap())?
        .unwrap();
    assert!(actual
        .input_message_ids
        .iter()
        .any(|id| Some(id.as_str()) == receipt["message_id"].as_str()));
    assert_eq!(
        actual.terminal.unwrap().kind,
        holon::types::TurnTerminalKind::ProviderFailed
    );
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn static_provider_restores_full_chain_after_pinned_delivery() -> Result<()> {
    use axum::response::IntoResponse;
    use holon::config::{ProviderId, ProviderTransportKind};
    use holon::provider::build_provider_from_config;
    let fixture = TestConfigBuilder::new().build();
    let mut config = fixture.config().clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base_url = format!("http://{}", listener.local_addr()?);
    let primary = Arc::new(AtomicUsize::new(0));
    let fallback = Arc::new(AtomicUsize::new(0));
    let p = primary.clone();
    let f = fallback.clone();
    let app=axum::Router::new().fallback(move |uri:axum::http::Uri| {let p=p.clone();let f=f.clone();async move {
        let count=if uri.path().starts_with("/primary/") {p.fetch_add(1,Ordering::SeqCst)} else {f.fetch_add(1,Ordering::SeqCst);0};
        if count>0 {return (axum::http::StatusCode::UNAUTHORIZED,axum::Json(json!({"error":{"message":"Synthetic primary unavailable","type":"authentication_error"}}))).into_response();}
        axum::Json(json!({"id":"synthetic-chat", "choices":[{"message":{"role":"assistant","content":"Synthetic exact result"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}})).into_response()
    }});
    let provider_server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    config.providers = holon::config::provider_registry_for_tests(
        Some("synthetic"),
        Some("synthetic"),
        fixture.config().data_dir.join("synthetic-unused"),
    );
    config
        .providers
        .retain(|id, _| *id == ProviderId::anthropic() || *id == ProviderId::openai());
    for (id, provider) in &mut config.providers {
        provider.transport = ProviderTransportKind::OpenAiChatCompletions;
        provider.base_url = format!(
            "{base_url}/{}",
            if *id == ProviderId::anthropic() {
                "primary"
            } else {
                "fallback"
            }
        );
        provider.builtin_web_search = None;
    }
    config.default_model = ModelRouteRef::parse(A)?;
    config.fallback_models = vec![ModelRouteRef::parse(B)?];
    let provider = build_provider_from_config(&config)?;
    // Deliberately static, matching embeddings that inject an existing provider chain.
    let host = RuntimeHost::new_with_provider(config, provider)?;
    attach_default_workspace(&host).await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let first = accept(
        &client,
        &base,
        "default",
        &delivery("static-locked", Some(A)),
    )
    .await?;
    let turn = terminal(&host, "default", first["message_id"].as_str().unwrap()).await?;
    assert!(!turn.produced_brief_ids.is_empty());
    assert_eq!(fallback.load(Ordering::SeqCst), 0);
    accept(
        &client,
        &base,
        "default",
        &delivery("static-unlocked", None),
    )
    .await?;
    wait_until(|| Ok(fallback.load(Ordering::SeqCst) > 0)).await?;
    assert!(primary.load(Ordering::SeqCst) >= 2);
    host.shutdown().await?;
    server.abort();
    provider_server.abort();
    Ok(())
}

#[tokio::test]
async fn unpinned_turn_cannot_commit_detached_result_for_frozen_work_item() -> Result<()> {
    let fixture = TestConfigBuilder::new().build();
    let provider = Arc::new(SyntheticProvider::new(A, Behavior::Detached));
    let host = RuntimeHost::new_with_provider(fixture.config().clone(), provider.clone())?;
    attach_default_workspace(&host).await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let first = accept(
        &client,
        &base,
        "default",
        &delivery("detached-target", Some(A)),
    )
    .await?;
    terminal(&host, "default", first["message_id"].as_str().unwrap()).await?;
    *provider.work.lock().unwrap() = Some(first["work_item_id"].as_str().unwrap().into());
    let other = accept(&client, &base, "default", &delivery("detached-other", None)).await?;
    terminal(&host, "default", other["message_id"].as_str().unwrap()).await?;
    let target: Value = client
        .get(format!(
            "{base}/api/agents/default/work-items/{}",
            first["work_item_id"].as_str().unwrap()
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(target["state"], "open");
    assert!(target["result_brief_id"].is_null());
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn pinned_context_rejection_is_caller_owned_without_failure_brief() -> Result<()> {
    use holon::config::{ProviderId, ProviderTransportKind};
    use holon::provider::build_provider_from_config;
    let fixture = TestConfigBuilder::new().build();
    let mut config = fixture.config().clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let app=axum::Router::new().fallback(move || {let seen=seen.clone();async move {
        seen.fetch_add(1,Ordering::SeqCst);
        (axum::http::StatusCode::BAD_REQUEST,axum::Json(json!({"error":{"code":"context_length_exceeded","type":"invalid_request_error","message":"Synthetic context_length_exceeded"}})))
    }});
    let provider_server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    config
        .providers
        .retain(|id, _| *id == ProviderId::anthropic());
    for provider in config.providers.values_mut() {
        provider.base_url = url.clone();
        provider.transport = ProviderTransportKind::OpenAiChatCompletions;
        provider.builtin_web_search = None;
    }
    let provider = build_provider_from_config(&config)?;
    let host = RuntimeHost::new_with_provider(config, provider)?;
    attach_default_workspace(&host).await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let receipt = accept(
        &client,
        &base,
        "default",
        &delivery("context-rejection", Some(A)),
    )
    .await?;
    let turn = terminal(&host, "default", receipt["message_id"].as_str().unwrap()).await?;
    assert_eq!(
        turn.terminal.unwrap().kind,
        holon::types::TurnTerminalKind::ProviderFailed
    );
    assert!(turn.produced_brief_ids.is_empty());
    assert!(turn.tool_execution_ids.is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let failures: u64 = host.runtime_db().transaction(|tx| {
        Ok(tx.query_row(
            "SELECT count(*) FROM audit_events WHERE kind='provider_attempt_failed'
        AND json_extract(data_json,'$.data.turn_id')=?1 AND json_extract(data_json,'$.data.model_ref')=?2
        AND json_extract(data_json,'$.data.failure_kind')='contract_error'",
            rusqlite::params![turn.turn_id, A],
            |row| row.get(0),
        )?)
    })?;
    assert_eq!(
        failures, 1,
        "retain exact failed-attempt evidence before caller-owned settlement"
    );
    host.shutdown().await?;
    server.abort();
    provider_server.abort();
    Ok(())
}

#[tokio::test]
async fn exact_model_can_commit_native_completion_report_wrap_up() -> Result<()> {
    let fixture = TestConfigBuilder::new().build();
    let provider = Arc::new(SyntheticProvider::new(A, Behavior::WrapCorrect));
    let host = RuntimeHost::new_with_provider(fixture.config().clone(), provider.clone())?;
    attach_default_workspace(&host).await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let receipt = accept(&client, &base, "default", &delivery("wrap-up", Some(A))).await?;
    *provider.work.lock().unwrap() = Some(receipt["work_item_id"].as_str().unwrap().into());
    let turn = terminal(&host, "default", receipt["message_id"].as_str().unwrap()).await?;
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        2,
        "exercise actual native completion report round"
    );
    assert_eq!(
        turn.terminal.unwrap().kind,
        holon::types::TurnTerminalKind::Completed
    );
    let result: Value = client
        .get(format!(
            "{base}/api/agents/default/work-items/{}",
            receipt["work_item_id"].as_str().unwrap()
        ))
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(result["state"], "completed");
    assert!(result["result_brief_id"].is_string());
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn same_exact_model_can_commit_detached_result_for_frozen_work_item() -> Result<()> {
    let fixture = TestConfigBuilder::new().build();
    let provider = Arc::new(SyntheticProvider::new(A, Behavior::DetachedCorrect));
    let host = RuntimeHost::new_with_provider(fixture.config().clone(), provider.clone())?;
    attach_default_workspace(&host).await?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let client = Client::new();
    let first = accept(
        &client,
        &base,
        "default",
        &delivery("detached-target", Some(A)),
    )
    .await?;
    terminal(&host, "default", first["message_id"].as_str().unwrap()).await?;
    *provider.work.lock().unwrap() = Some(first["work_item_id"].as_str().unwrap().into());
    let other = accept(
        &client,
        &base,
        "default",
        &delivery("detached-other", Some(A)),
    )
    .await?;
    terminal(&host, "default", other["message_id"].as_str().unwrap()).await?;
    let target: Value = client
        .get(format!(
            "{base}/api/agents/default/work-items/{}",
            first["work_item_id"].as_str().unwrap()
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(target["state"], "completed");
    assert!(target["result_brief_id"].is_string());
    host.shutdown().await?;
    server.abort();
    Ok(())
}
