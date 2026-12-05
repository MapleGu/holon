//! Synthetic provider and local authenticated HTTP only. No model calls or external effects.
mod support;
use anyhow::{ensure, Result};
use async_trait::async_trait;
use holon::{
    host::RuntimeHost,
    provider::{
        AgentProvider, ModelBlock, ModelToolCallKind, ProviderTurnRequest, ProviderTurnResponse,
        StubProvider,
    },
    types::{QueueEntryStatus, TurnTerminalKind},
};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};
use support::{spawn_server_for_host, TestConfigBuilder};
use tokio::time::{sleep, timeout, Duration, Instant};

#[derive(Default)]
struct BlockingProvider {
    calls: AtomicUsize,
    return_text: AtomicBool,
    fail_after_tool: AtomicBool,
    fail_first: AtomicBool,
    suppress_tool: AtomicBool,
    started: tokio::sync::Notify,
    emit_tool: bool,
    invalid_tool: bool,
    tool_rounds: AtomicUsize,
}
#[async_trait]
impl AgentProvider for BlockingProvider {
    async fn complete_turn(&self, request: ProviderTurnRequest) -> Result<ProviderTurnResponse> {
        let round = self.calls.fetch_add(1, Ordering::SeqCst);
        let first = round == 0 || round < self.tool_rounds.load(Ordering::SeqCst);
        if self.fail_first.load(Ordering::SeqCst)
            || round > 0 && self.fail_after_tool.load(Ordering::SeqCst)
        {
            return Err(anyhow::anyhow!(
                "synthetic ordinary runtime failure after unknown submit"
            ));
        }

        self.started.notify_one();
        if self.emit_tool && first && !self.suppress_tool.load(Ordering::SeqCst) {
            let mut response = StubProvider::new("synthetic submit")
                .complete_turn(request)
                .await?;
            response.blocks = vec![ModelBlock::ToolUse {
                id: format!("synthetic-submit-{round}"),
                name: "ebrain_mail_step_submit".into(),
                input: if self.invalid_tool {
                    json!([])
                } else {
                    json!({})
                },
                kind: ModelToolCallKind::Function,
                provider_data: None,
            }];
            return Ok(response);
        }
        if self.return_text.load(Ordering::SeqCst) {
            return StubProvider::new("Synthetic unsubmitted prose")
                .complete_turn(request)
                .await;
        }
        std::future::pending().await
    }
}
async fn ready(client: &reqwest::Client, base: &str, agent: &str) -> Result<()> {
    let end = Instant::now() + Duration::from_secs(10);
    loop {
        ensure!(Instant::now() < end, "synthetic bootstrap not ready");
        let response = client
            .get(format!("{base}/api/agents/{agent}/status"))
            .bearer_auth("synthetic-control")
            .send()
            .await?;
        if response.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE {
            sleep(Duration::from_millis(10)).await;
            continue;
        }
        let value: Value = response.error_for_status()?.json().await?;
        if value["identity"]["status"] == "active" && value["model"]["effective_model"].is_string()
        {
            return Ok(());
        }
        ensure!(Instant::now() < end, "synthetic bootstrap not ready");
        sleep(Duration::from_millis(10)).await;
    }
}
async fn fixture_with_bridge(
    structured: bool,
    bridge: Option<(u16, bool)>,
    invalid_tool: bool,
) -> Result<(
    support::TestConfig,
    RuntimeHost,
    String,
    support::TestServerHandle,
    reqwest::Client,
    Arc<BlockingProvider>,
)> {
    support::init_test_tracing();
    let mut builder = TestConfigBuilder::new().with_control_token("synthetic-control");
    if let Ok(root) = std::env::var("HOLON_259_CRASH_FIXTURE_ROOT") {
        builder = builder
            .with_data_dir(std::path::Path::new(&root).join("data"))
            .with_workspace_dir(std::path::Path::new(&root).join("workspace"));
    }
    let fixture = builder.build();
    let provider = Arc::new(BlockingProvider {
        emit_tool: bridge.is_some(),
        invalid_tool,
        ..Default::default()
    });
    let host = RuntimeHost::new_with_provider(fixture.config().clone(), provider.clone())?;
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let c = reqwest::Client::new();
    c.post(format!("{base}/api/control/agents/fixture-anchor/create"))
        .bearer_auth("synthetic-control")
        .json(&json!({"default_initial_message":false}))
        .send()
        .await?
        .error_for_status()?;
    ready(&c, &base, "fixture-anchor").await?;
    let mut policy = json!({"tool_name_prefix":"ebrain_", "structured_output_only":structured,
        "tools":[{"name":"ebrain_mail_step_submit","description":"Synthetic only","parameters":{"type":"object"}}],
        "bridge":{"url":format!("http://127.0.0.1:{}/call", bridge.map(|b| b.0).unwrap_or(34567)),"bearer":"synthetic-ephemeral-bearer-0012"}});
    if bridge.is_some_and(|b| b.1) {
        policy["completion_tool"] = json!("ebrain_mail_step_submit");
    }
    c.post(format!(
        "{base}/api/control/agents/subject/restricted/create"
    ))
    .bearer_auth("synthetic-control")
    .json(&json!({"default_initial_message":false,"tool_allowlist":policy}))
    .send()
    .await?
    .error_for_status()?;
    ready(&c, &base, "subject").await?;
    Ok((fixture, host, base, server, c, provider))
}

async fn deliver(c: &reqwest::Client, base: &str, restricted: bool) -> Result<Value> {
    let mut body = json!({"client_request_id":"mail-step", "expected_incarnation":1,
        "target":{"kind":"create","objective":"Synthetic mail step"},
        "source":{"kind":"mail","source_id":"synthetic-mail"},"text":"Synthetic evidence"});
    if restricted {
        body["execution_mode"] = json!("restricted_structured_output_only");
    }
    let response = c
        .post(format!(
            "{base}/api/control/agents/subject/work-item-deliveries"
        ))
        .bearer_auth("synthetic-control")
        .json(&body)
        .send()
        .await?;
    let status = response.status();
    let body: Value = response.json().await?;
    ensure!(status == 200, "admission: {status} {body}");
    Ok(body)
}
async fn binding(host: &RuntimeHost, receipt: &Value) -> Result<Value> {
    let runtime = host.get_public_agent("subject").await?;
    let state = runtime.agent_state().await?;
    Ok(
        json!({"client_request_id":"mail-step","expected_incarnation":1,
        "work_item_id":receipt["work_item_id"],"message_id":receipt["message_id"],
        "run_id":state.current_run_id.unwrap()}),
    )
}
async fn cancel(c: &reqwest::Client, base: &str, body: &Value) -> Result<reqwest::Response> {
    Ok(c.post(format!(
        "{base}/api/control/agents/subject/work-item-deliveries/cancel"
    ))
    .bearer_auth("synthetic-control")
    .json(body)
    .send()
    .await?)
}
async fn finish(
    c: &reqwest::Client,
    base: &str,
    receipt: &Value,
    key: &str,
    outcome: &str,
    revision: u64,
) -> Result<reqwest::Response> {
    Ok(c.post(format!("{base}/api/control/agents/subject/work-item-deliveries/finish-restricted"))
        .bearer_auth("synthetic-control").json(&json!({"client_request_id":key,"expected_incarnation":1,
        "work_item_id":receipt["work_item_id"],"message_id":receipt["message_id"],"expected_revision":revision,"outcome":outcome})).send().await?)
}
async fn delivery_readback(c: &reqwest::Client, base: &str, key: &str) -> Result<Value> {
    Ok(c.get(format!(
        "{base}/api/control/agents/subject/work-item-deliveries"
    ))
    .bearer_auth("synthetic-control")
    .header("x-holon-expected-incarnation", "1")
    .query(&[("client_request_id", key)])
    .send()
    .await?
    .error_for_status()?
    .json()
    .await?)
}
async fn finished(
    c: &reqwest::Client,
    base: &str,
    receipt: &Value,
    key: &str,
    outcome: &str,
) -> Result<()> {
    let before = delivery_readback(c, base, key).await?;
    let execution = &before["restricted_execution"];
    assert_eq!(execution["settled"], true);
    assert_eq!(execution["output_pending_or_unknown"], false);
    assert_eq!(execution["source_work_revision"], 1);
    assert_eq!(execution["work_item_revision"], 1);
    if outcome == "completed" {
        assert_eq!(execution["status"], "settled");
        assert_eq!(execution["outcome"], "completed");
        assert_eq!(execution["discardable"], false);
    } else {
        assert_eq!(execution["discardable"], true);
    }
    assert_eq!(
        finish(c, base, receipt, key, outcome, 999).await?.status(),
        409
    );
    let response = finish(c, base, receipt, key, outcome, 1).await?;
    let status = response.status();
    let body: Value = response.json().await?;
    ensure!(status == 200, "restricted finish {status}: {body}");
    assert_eq!(body["status"], "finished");
    assert_eq!(body["outcome"], outcome);
    assert_eq!(body["revision"], 2);
    let again: Value = finish(c, base, receipt, key, outcome, 1)
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(again, body);
    if let Some(turn_id) = body["turn_id"].as_str().filter(|id| !id.is_empty()) {
        let public: Value = c
            .get(format!("{base}/api/agents/subject/conversation"))
            .bearer_auth("synthetic-control")
            .header("x-holon-expected-incarnation", "1")
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let turn = public["turns"]
            .as_array()
            .unwrap()
            .iter()
            .find(|turn| turn["turn_id"] == turn_id)
            .unwrap();
        assert_eq!(
            turn["result"]["kind"], "none",
            "retirement report must not become the original Turn result"
        );
        assert_eq!(turn["brief_ids"], json!([]));
    }
    Ok(())
}
#[tokio::test]
async fn restricted_delivery_exact_cancel_and_open_work_item_readback() -> Result<()> {
    let (_fixture, host, base, server, c, provider) =
        fixture_with_bridge(true, None, false).await?;
    let caps: Value = c
        .get(format!(
            "{base}/api/control/runtime/conditional-work-item-capabilities"
        ))
        .bearer_auth("synthetic-control")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(caps["restricted_work_item_deliveries"], true);
    let receipt = deliver(&c, &base, true).await?;
    timeout(Duration::from_secs(10), provider.started.notified()).await?;
    let body = binding(&host, &receipt).await?;
    for field in ["client_request_id", "work_item_id", "message_id", "run_id"] {
        let mut wrong = body.clone();
        wrong[field] = json!("foreign");
        assert_eq!(cancel(&c, &base, &wrong).await?.status(), 409, "{field}");
    }
    let mut stale = body.clone();
    stale["expected_incarnation"] = json!(2);
    assert_eq!(cancel(&c, &base, &stale).await?.status(), 409);
    let ack = cancel(&c, &base, &body).await?;
    assert_eq!(ack.status(), 200, "{}", ack.text().await?);
    let runtime = host.get_public_agent("subject").await?;
    timeout(Duration::from_secs(10), async {
        loop {
            let turns = runtime.storage().read_recent_turns(10).unwrap();
            if let Some(turn) = turns
                .iter()
                .find(|t| t.input_message_ids == [receipt["message_id"].as_str().unwrap()])
            {
                if let Some(end) = &turn.terminal {
                    assert_eq!(end.kind, TurnTerminalKind::Aborted);
                    assert_eq!(
                        end.reason.as_deref(),
                        Some("structured_work_item_delivery_cancelled")
                    );
                    assert!(turn.produced_brief_ids.is_empty());
                    if runtime
                        .agent_state()
                        .await
                        .unwrap()
                        .current_execution_binding
                        .is_none()
                    {
                        break;
                    }
                }
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert!(runtime
        .storage()
        .latest_queue_entries()?
        .iter()
        .any(|q| q.message_id == receipt["message_id"].as_str().unwrap()
            && q.status == QueueEntryStatus::Aborted));
    let open: u64 = host.runtime_db().transaction(|tx| Ok(tx.query_row("SELECT count(*) FROM execution_protocol_attempts WHERE agent_id='subject' AND lifecycle_state='open'",[],|r|r.get(0))?))?;
    assert_eq!(open, 0);
    assert_eq!(
        runtime
            .storage()
            .latest_work_items()?
            .iter()
            .find(|w| w.id == receipt["work_item_id"].as_str().unwrap())
            .unwrap()
            .state,
        holon::types::WorkItemState::Open
    );
    assert_eq!(cancel(&c, &base, &body).await?.status(), 409);
    finished(&c, &base, &receipt, "mail-step", "discarded").await?;
    assert_eq!(
        runtime
            .storage()
            .latest_work_items()?
            .iter()
            .find(|w| w.id == receipt["work_item_id"].as_str().unwrap())
            .unwrap()
            .state,
        holon::types::WorkItemState::Completed
    );
    c.post(format!(
        "{base}/api/control/agents/subject/stop-if-incarnation"
    ))
    .bearer_auth("synthetic-control")
    .json(&json!({"expected_incarnation":1}))
    .send()
    .await?
    .error_for_status()?;
    host.spawn_daemon_deletion_coordinator();
    let deleted = c
        .delete(format!("{base}/api/control/agents/subject"))
        .bearer_auth("synthetic-control")
        .json(&json!({"expected_incarnation":1,"archive":true}))
        .send()
        .await?;
    ensure!(
        deleted.status().is_success(),
        "delete after restricted finish: {}",
        deleted.text().await?
    );
    host.shutdown().await?;
    server.abort();
    Ok(())
}
#[tokio::test]
async fn restricted_delivery_bridge_completion_and_uncertain_fence() -> Result<()> {
    for scenario in [
        "complete",
        "rejected",
        "unknown",
        "unknown-then-rejected",
        "pending",
        "recover-accepted",
        "recover-lost-reply",
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let durable_acceptance = tempfile::NamedTempFile::new()?;
        let acceptance_path = Arc::new(durable_acceptance.path().to_path_buf());
        let entered = Arc::new(tokio::sync::Notify::new());
        let seen = Arc::new(AtomicUsize::new(0));
        let app = axum::Router::new().route("/call",axum::routing::post({
            let entered = entered.clone(); let seen=seen.clone(); let acceptance_path=acceptance_path.clone();
            move |headers: axum::http::HeaderMap, axum::Json(body): axum::Json<Value>| {
                let entered = entered.clone(); let seen=seen.clone(); let acceptance_path=acceptance_path.clone(); async move {
                    assert_eq!(headers["authorization"],"Bearer synthetic-ephemeral-bearer-0012");
                    assert_eq!(body["name"],"ebrain_mail_step_submit");
                    assert_eq!(body["args"],json!({}));
                    let n=seen.fetch_add(1,Ordering::SeqCst);
                    if scenario=="recover-accepted" || scenario=="recover-lost-reply" {
                        let db=rusqlite::Connection::open(acceptance_path.as_path()).unwrap();
                        db.execute_batch("CREATE TABLE IF NOT EXISTS submissions (request_key TEXT PRIMARY KEY, accepted_at TEXT NOT NULL, output TEXT NOT NULL);").unwrap();
                        db.execute("INSERT INTO submissions VALUES ('mail-step','synthetic-accepted-at','{\"synthetic_output\":true}')",[]).unwrap();
                    }
                    entered.notify_one();
                    if scenario=="pending" || scenario=="recover-accepted" { std::future::pending::<()>().await; }
                    if scenario=="unknown" || scenario=="recover-lost-reply" || (scenario=="unknown-then-rejected" && n==0) {
                        return (axum::http::StatusCode::SERVICE_UNAVAILABLE, axum::Json(json!({"ok":false})));
                    }
                    let reply=if scenario=="complete" {json!({"ok":true,"complete_turn":true,"result":{"accepted":true}})}
                    else {json!({"ok":true,"result":{"accepted":false,"retryable":false}})};
                    (axum::http::StatusCode::OK,axum::Json(reply))
                }
            }
        }));
        let bridge = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (_fixture, host, base, server, c, provider) =
            fixture_with_bridge(true, Some((port, true)), false).await?;
        let rounds = if scenario == "unknown-then-rejected" {
            2
        } else {
            1
        };
        provider.tool_rounds.store(rounds, Ordering::SeqCst);
        let receipt = deliver(&c, &base, true).await?;
        timeout(Duration::from_secs(10), entered.notified()).await?;
        let runtime = host.get_public_agent("subject").await?;
        if scenario == "complete" {
            timeout(Duration::from_secs(10), async {
                loop {
                    if let Some(turn) = runtime
                        .storage()
                        .read_recent_turns(10)
                        .unwrap()
                        .iter()
                        .find(|t| {
                            t.input_message_ids == [receipt["message_id"].as_str().unwrap()]
                                && t.terminal.is_some()
                        })
                    {
                        assert_eq!(
                            turn.terminal.as_ref().unwrap().kind,
                            TurnTerminalKind::Completed
                        );
                        assert!(turn.produced_brief_ids.is_empty());
                        if runtime
                            .agent_state()
                            .await
                            .unwrap()
                            .current_execution_binding
                            .is_none()
                        {
                            break;
                        }
                    }
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await?;
            assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
            finished(&c, &base, &receipt, "mail-step", "completed").await?;
        } else {
            if scenario != "pending" && scenario != "recover-accepted" {
                timeout(Duration::from_secs(10), async {
                    while provider.calls.load(Ordering::SeqCst) <= rounds {
                        sleep(Duration::from_millis(10)).await;
                    }
                })
                .await?;
            }
            if scenario == "unknown" {
                let patched = c
                    .patch(format!(
                        "{base}/api/control/agents/subject/work-items/{}",
                        receipt["work_item_id"].as_str().unwrap()
                    ))
                    .bearer_auth("synthetic-control")
                    .json(&json!({"objective":"Synthetic changed while unknown"}))
                    .send()
                    .await?;
                assert_eq!(
                    patched.status(),
                    409,
                    "an open restricted attempt must retain its source revision"
                );
            }
            let body = binding(&host, &receipt).await?;
            let response = cancel(&c, &base, &body).await?;
            assert_eq!(
                response.status(),
                if scenario == "rejected" { 200 } else { 409 },
                "{scenario}"
            );
            if scenario == "recover-accepted" || scenario == "recover-lost-reply" {
                let independent = rusqlite::Connection::open_with_flags(
                    acceptance_path.as_path(),
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                )?;
                let (count,accepted_at,output):(u64,String,String)=independent.query_row("SELECT count(*),accepted_at,output FROM submissions WHERE request_key='mail-step'",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
                assert_eq!(count, 1);
                assert!(!accepted_at.is_empty());
                assert_eq!(
                    serde_json::from_str::<Value>(&output)?,
                    json!({"synthetic_output":true})
                );
                let mut complete = body.clone();
                complete["complete_structured_output"] = json!(true);
                let ack = cancel(&c, &base, &complete).await?;
                let status = ack.status();
                let ack: Value = ack.json().await?;
                assert_eq!(status, 200, "{ack}");
                assert_eq!(ack["status"], "completion_requested");
                assert!(ack["execution_id"].is_string() && ack["turn_id"].is_string());
                timeout(Duration::from_secs(10), async {
                    loop {
                        if let Some(turn) = runtime
                            .storage()
                            .read_recent_turns(10)
                            .unwrap()
                            .iter()
                            .find(|t| {
                                t.input_message_ids == [receipt["message_id"].as_str().unwrap()]
                                    && t.terminal.is_some()
                            })
                        {
                            assert_eq!(
                                turn.terminal.as_ref().unwrap().kind,
                                TurnTerminalKind::Completed
                            );
                            if runtime
                                .agent_state()
                                .await
                                .unwrap()
                                .current_execution_binding
                                .is_none()
                            {
                                break;
                            }
                        }
                        sleep(Duration::from_millis(10)).await;
                    }
                })
                .await?;
            }
        }
        if scenario == "recover-accepted" || scenario == "recover-lost-reply" {
            finished(&c, &base, &receipt, "mail-step", "completed").await?;
            assert_eq!(
                seen.load(Ordering::SeqCst),
                1,
                "accepted output was submitted exactly once"
            );
        }
        if scenario == "unknown-then-rejected" {
            assert_eq!(
                seen.load(Ordering::SeqCst),
                1,
                "an unresolved submit must not cross the bridge twice"
            );
        }
        host.shutdown().await?;
        server.abort();
        bridge.abort();
    }
    Ok(())
}
#[tokio::test]
async fn ordinary_work_item_has_no_restricted_cancel_authority() -> Result<()> {
    let (_fixture, host, base, server, c, provider) =
        fixture_with_bridge(true, None, false).await?;
    let receipt = deliver(&c, &base, false).await?;
    timeout(Duration::from_secs(10), provider.started.notified()).await?;
    let body = binding(&host, &receipt).await?;
    assert_eq!(cancel(&c, &base, &body).await?.status(), 409);
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn restricted_delivery_queued_cas_has_no_not_found_fence_and_survives_restart() -> Result<()>
{
    let (fixture, host, base, server, c, provider) = fixture_with_bridge(true, None, false).await?;
    let active = deliver(&c, &base, true).await?;
    timeout(Duration::from_secs(10), provider.started.notified()).await?;
    let queued_request = json!({"client_request_id":"queued-step","expected_incarnation":1,
        "execution_mode":"restricted_structured_output_only",
        "target":{"kind":"create","objective":"Synthetic queued step"},
        "source":{"kind":"mail","source_id":"queued-mail"},"text":"Synthetic queued evidence"});
    let queued: Value = c
        .post(format!(
            "{base}/api/control/agents/subject/work-item-deliveries"
        ))
        .bearer_auth("synthetic-control")
        .json(&queued_request)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let body = json!({"client_request_id":"queued-step","expected_incarnation":1,
        "work_item_id":queued["work_item_id"],"message_id":queued["message_id"]});
    let active_readback = delivery_readback(&c, &base, "mail-step").await?;
    let active_execution = &active_readback["restricted_execution"];
    assert_eq!(active_execution["status"], "running");
    assert_eq!(active_execution["settled"], false);
    assert_eq!(active_execution["discardable"], false);
    assert!(active_execution.get("outcome").is_none());
    assert!(active_execution["run_id"].is_string());
    let queued_readback = delivery_readback(&c, &base, "queued-step").await?;
    let queued_execution = &queued_readback["restricted_execution"];
    assert_eq!(queued_execution["status"], "queued");
    assert_eq!(queued_execution["settled"], false);
    assert_eq!(queued_execution["discardable"], false);
    assert!(queued_execution.get("outcome").is_none());
    for field in ["turn_id", "run_id", "execution_id"] {
        assert!(queued_execution[field].is_null());
    }
    let mut absent = body.clone();
    absent["client_request_id"] = json!("never-admitted");
    assert_eq!(cancel(&c, &base, &absent).await?.status(), 409);
    let ack = cancel(&c, &base, &body).await?;
    let status = ack.status();
    let ack: Value = ack.json().await?;
    assert_eq!(status, 200, "{ack}");
    assert_eq!(ack["status"], "cancelled");
    let again: Value = cancel(&c, &base, &body)
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(again, ack);
    let runtime = host.get_public_agent("subject").await?;
    assert!(runtime
        .storage()
        .latest_queue_entries()?
        .iter()
        .any(|q| q.message_id == queued["message_id"].as_str().unwrap()
            && q.status == QueueEntryStatus::Dropped));
    finished(&c, &base, &queued, "queued-step", "discarded").await?;
    let mut claim = binding(&host, &active).await?;
    claim.as_object_mut().unwrap().remove("run_id");
    let claimed: Value = cancel(&c, &base, &claim)
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(claimed["status"], "already_claimed");
    assert!(runtime.agent_state().await?.current_run_id.is_some());
    let active_body = binding(&host, &active).await?;
    cancel(&c, &base, &active_body).await?.error_for_status()?;
    timeout(Duration::from_secs(10), async {
        while runtime
            .agent_state()
            .await
            .unwrap()
            .current_execution_binding
            .is_some()
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    finished(&c, &base, &active, "mail-step", "discarded").await?;
    let config = fixture.config().clone();
    host.shutdown().await?;
    server.abort();
    drop(runtime);
    drop(host);
    let restarted =
        RuntimeHost::new_with_provider(config, Arc::new(StubProvider::new("synthetic")))?;
    let (base, server) = spawn_server_for_host(restarted.clone()).await?;
    let replay: Value = cancel(&c, &base, &body)
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(replay, ack);
    let admitted: Value = c
        .post(format!(
            "{base}/api/control/agents/subject/work-item-deliveries"
        ))
        .bearer_auth("synthetic-control")
        .json(&queued_request)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(
        admitted, queued,
        "original key remains historical admission only"
    );
    restarted.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn restricted_finish_wire_is_gated() -> Result<()> {
    let (_fixture, host, base, server, c, _provider) =
        fixture_with_bridge(true, None, false).await?;
    let response=c.post(format!("{base}/api/control/agents/subject/work-item-deliveries/finish-restricted"))
        .bearer_auth("synthetic-control").json(&json!({"client_request_id":"absent","expected_incarnation":1,
            "work_item_id":"absent-work","message_id":"absent-message","expected_revision":1,"outcome":"discarded"})).send().await?;
    assert_eq!(response.status(), 409, "{}", response.text().await?);
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn restricted_no_submission_prose_is_failed_and_can_retire() -> Result<()> {
    let (_fixture, host, base, server, c, provider) =
        fixture_with_bridge(true, None, false).await?;
    provider.return_text.store(true, Ordering::SeqCst);
    let receipt = deliver(&c, &base, true).await?;
    let runtime = host.get_public_agent("subject").await?;
    timeout(Duration::from_secs(10), async {
        loop {
            if let Some(turn) = runtime
                .storage()
                .read_recent_turns(10)
                .unwrap()
                .iter()
                .find(|t| {
                    t.input_message_ids == [receipt["message_id"].as_str().unwrap()]
                        && t.terminal.is_some()
                })
            {
                assert_eq!(
                    turn.terminal.as_ref().unwrap().kind,
                    TurnTerminalKind::Aborted
                );
                assert_eq!(
                    turn.terminal.as_ref().unwrap().reason.as_deref(),
                    Some("restricted_work_item_delivery_no_submission")
                );
                assert!(turn.produced_brief_ids.is_empty());
                if runtime
                    .agent_state()
                    .await
                    .unwrap()
                    .current_execution_binding
                    .is_none()
                {
                    break;
                }
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert_eq!(
        finish(&c, &base, &receipt, "mail-step", "completed", 1)
            .await?
            .status(),
        409
    );
    finished(&c, &base, &receipt, "mail-step", "discarded").await?;
    host.shutdown().await?;
    server.abort();
    Ok(())
}

// Child exits without destructors after a real bridge send and durable Turn barrier.
#[tokio::test]
async fn restricted_unknown_crash_child() -> Result<()> {
    let Ok(root) = std::env::var("HOLON_259_CRASH_FIXTURE_ROOT") else {
        return Ok(());
    };
    let port: u16 = std::env::var("HOLON_259_CRASH_BRIDGE_PORT")?.parse()?;
    let stage = std::env::var("HOLON_259_CRASH_STAGE").unwrap_or_else(|_| "normal_submit".into());
    let (host, provider, receipt) = if stage == "recovery_submit" {
        let fixture = TestConfigBuilder::new()
            .with_control_token("synthetic-control")
            .with_data_dir(std::path::Path::new(&root).join("data"))
            .with_workspace_dir(std::path::Path::new(&root).join("workspace"))
            .build();
        let provider = Arc::new(BlockingProvider {
            emit_tool: true,
            ..Default::default()
        });
        let host = RuntimeHost::new_with_provider(fixture.config().clone(), provider.clone())?;
        let (_, dispatch) = host
            .recover_startup_deferred_observed(&holon::startup::StartupObservation::new())
            .await?;
        let (base, server) = spawn_server_for_host(host.clone()).await?;
        let c = reqwest::Client::new();
        let before_started = delivery_readback(&c, &base, "mail-step").await?;
        let execution = &before_started["restricted_execution"];
        assert!(matches!(
            execution["status"].as_str(),
            Some("queued" | "unknown")
        ));
        assert_eq!(execution["settled"], false);
        assert_eq!(execution["discardable"], false);
        assert!(execution.get("outcome").is_none());
        for field in ["turn_id", "run_id", "execution_id"] {
            assert!(execution[field].is_null());
        }
        std::mem::forget(server);
        dispatch.release();
        let receipt: Value = serde_json::from_slice(&std::fs::read(
            std::path::Path::new(&root).join("receipt.json"),
        )?)?;
        (host, provider, receipt)
    } else {
        let (fixture, host, base, server, c, provider) =
            fixture_with_bridge(true, Some((port, true)), false).await?;
        if stage == "before_submit" {
            provider.suppress_tool.store(true, Ordering::SeqCst);
        }
        let receipt = deliver(&c, &base, true).await?;
        // Retain the server/fixture until the deliberate process exit.
        std::mem::forget(fixture);
        std::mem::forget(server);
        (host, provider, receipt)
    };
    let expected_calls = if stage == "before_submit" { 1 } else { 2 };
    timeout(Duration::from_secs(10), async {
        while provider.calls.load(Ordering::SeqCst) < expected_calls {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let runtime = host.get_public_agent("subject").await?;
    let turn = runtime.agent_state().await?.current_turn_id.unwrap();
    if stage == "before_submit" {
        std::fs::write(std::path::Path::new(&root).join("before_turn.txt"), &turn)?;
    }
    if stage == "recovery_submit" {
        let old = std::fs::read_to_string(std::path::Path::new(&root).join("before_turn.txt"))?;
        assert_ne!(old, turn, "safe reentry must have a distinct actual Turn");
        let actual:String=host.runtime_db().transaction(|tx|Ok(tx.query_row(
            "SELECT json_extract(payload_json,'$.turn_id') FROM agent_message_deliveries WHERE message_id=?1",
            [receipt["message_id"].as_str().unwrap()],|r|r.get(0))?))?;
        assert_eq!(
            actual, turn,
            "the original ledger must bind the actual reentry dispatch"
        );
    }
    if std::env::var("HOLON_259_DELETING_FIXTURE").as_deref() == Ok("true") {
        host.runtime_db().transaction(|tx| {
            tx.execute("UPDATE agent_identities SET status='deleting', payload_json=json_set(payload_json,'$.status','deleting') WHERE agent_id='subject'", [])?;
            Ok(())
        })?;
    }
    if std::env::var("HOLON_259_STOP_FIXTURE").as_deref() == Ok("true") {
        let (base, server) = spawn_server_for_host(host.clone()).await?;
        reqwest::Client::new()
            .post(format!("{base}/api/control/agents/subject/control"))
            .bearer_auth("synthetic-control")
            .json(&json!({"action":"stop"}))
            .send()
            .await?
            .error_for_status()?;
        std::mem::forget(server);
    }
    if std::env::var("HOLON_259_SHUTDOWN_FIXTURE").as_deref() == Ok("true") {
        host.shutdown().await?;
    }
    std::fs::write(
        std::path::Path::new(&root).join("receipt.json"),
        serde_json::to_vec(&receipt)?,
    )?;
    std::process::exit(0)
}

#[tokio::test]
async fn restricted_unknown_submit_survives_real_process_exit_without_replay() -> Result<()> {
    for (graceful, reenter, stopped) in [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (false, false, true),
    ] {
        let root = tempfile::tempdir()?;
        let seen = Arc::new(AtomicUsize::new(0));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let app = axum::Router::new().route(
            "/call",
            axum::routing::post({
                let seen = seen.clone();
                move || {
                    let seen = seen.clone();
                    async move {
                        seen.fetch_add(1, Ordering::SeqCst);
                        (
                            axum::http::StatusCode::SERVICE_UNAVAILABLE,
                            axum::Json(json!({"ok":false})),
                        )
                    }
                }
            }),
        );
        let bridge = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        struct ChildGuard(std::process::Child);
        impl Drop for ChildGuard {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
        let stages = if reenter {
            vec!["before_submit", "recovery_submit"]
        } else {
            vec!["normal_submit"]
        };
        for stage in stages {
            let mut child = ChildGuard(
                std::process::Command::new(std::env::current_exe()?)
                    .args(["--exact", "restricted_unknown_crash_child", "--nocapture"])
                    .env("HOLON_259_CRASH_FIXTURE_ROOT", root.path())
                    .env("HOLON_259_CRASH_BRIDGE_PORT", port.to_string())
                    .env("HOLON_259_CRASH_STAGE", stage)
                    .env(
                        "HOLON_259_STOP_FIXTURE",
                        if stopped { "true" } else { "false" },
                    )
                    .env(
                        "HOLON_259_SHUTDOWN_FIXTURE",
                        if graceful { "true" } else { "false" },
                    )
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .spawn()?,
            );
            let status = timeout(Duration::from_secs(20), async {
                loop {
                    if let Some(status) = child.0.try_wait().unwrap() {
                        break status;
                    }
                    sleep(Duration::from_millis(20)).await;
                }
            })
            .await?;
            ensure!(status.success(), "synthetic crash fixture failed");
        }
        assert_eq!(seen.load(Ordering::SeqCst), 1);
        let receipt: Value =
            serde_json::from_slice(&std::fs::read(root.path().join("receipt.json"))?)?;
        let fixture = TestConfigBuilder::new()
            .with_control_token("synthetic-control")
            .with_data_dir(root.path().join("data"))
            .with_workspace_dir(root.path().join("workspace"))
            .build();
        let provider = Arc::new(BlockingProvider::default());
        let host = RuntimeHost::new_with_provider(fixture.config().clone(), provider.clone())?;
        host.recover_startup_observed(&holon::startup::StartupObservation::new())
            .await?;
        let (base, server) = spawn_server_for_host(host.clone()).await?;
        let c = reqwest::Client::new();
        ready(&c, &base, "subject").await?;
        let runtime = host.get_public_agent("subject").await?;
        let turns = runtime.storage().read_recent_turns(10)?;
        let actual_turn:String=host.runtime_db().transaction(|tx|Ok(tx.query_row(
            "SELECT json_extract(payload_json,'$.turn_id') FROM agent_message_deliveries WHERE message_id=?1",
            [receipt["message_id"].as_str().unwrap()],|r|r.get(0))?))?;
        let source = turns
            .iter()
            .find(|turn| turn.turn_id == actual_turn)
            .unwrap();
        assert_eq!(
            source.input_message_ids,
            [receipt["message_id"].as_str().unwrap()]
        );
        if reenter {
            let before = std::fs::read_to_string(root.path().join("before_turn.txt"))?;
            assert_ne!(before, actual_turn);
            let old = turns.iter().find(|turn| turn.turn_id == before).unwrap();
            assert!(!old.external_side_effect_possible);
            assert!(old.terminal.is_some());
            let located:Value=c.post(format!("{base}/api/agents/subject/conversation/locate"))
                .bearer_auth("synthetic-control").header("x-holon-expected-incarnation","1")
                .json(&json!({"source_ref":format!("message:{}",receipt["message_id"].as_str().unwrap()),"limit":10}))
                .send().await?.error_for_status()?.json().await?;
            assert_eq!(
                located["target"]["turn_id"], before,
                "generic conversation input owner must remain stable"
            );
            let authoritative: Value = c
                .get(format!(
                    "{base}/api/control/agents/subject/work-item-deliveries"
                ))
                .bearer_auth("synthetic-control")
                .header("x-holon-expected-incarnation", "1")
                .query(&[("client_request_id", "mail-step")])
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            eprintln!(
                "reentry public locate={}; actual ledger={}; authoritative execution={}",
                located["target"]["turn_id"], actual_turn, authoritative["restricted_execution"]
            );
            assert_eq!(
                authoritative["restricted_execution"]["turn_id"],
                actual_turn
            );
            assert_eq!(authoritative["restricted_execution"]["status"], "settled");
            assert_eq!(
                authoritative["restricted_execution"]["outcome"],
                "interrupted"
            );
            assert_eq!(
                authoritative["restricted_execution"]["external_side_effect_possible"],
                true
            );
            assert_eq!(
                authoritative["restricted_execution"]["output_pending_or_unknown"],
                true
            );
            assert_eq!(authoritative["restricted_execution"]["discardable"], false);
        }
        assert!(source.external_side_effect_possible);
        assert!(source.terminal.is_some());
        let queue = runtime.storage().latest_queue_entries()?;
        assert!(
            queue
                .iter()
                .any(|q| q.message_id == receipt["message_id"].as_str().unwrap()
                    && matches!(
                        q.status,
                        QueueEntryStatus::Aborted | QueueEntryStatus::Quarantined
                    )),
            "graceful={graceful} queue={:?}",
            queue
                .iter()
                .map(|q| (&q.message_id, &q.status))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            finish(&c, &base, &receipt, "mail-step", "discarded", 1)
                .await?
                .status(),
            409
        );
        for _ in 0..10 {
            sleep(Duration::from_millis(20)).await;
            assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
        }
        assert_eq!(
            seen.load(Ordering::SeqCst),
            1,
            "restart must not send the same unknown submit again"
        );
        let execution:String=host.runtime_db().transaction(|tx| Ok(tx.query_row(
        "SELECT payload_json FROM execution_protocol_work_items WHERE agent_id='subject' AND work_item_id=?1",
        [receipt["work_item_id"].as_str().unwrap()],|r|r.get(0))?))?;
        let execution: Value = serde_json::from_str(&execution)?;
        assert_eq!(execution["state"]["state"], "paused");
        assert_eq!(
            execution["state"]["reason"],
            "restricted_output_acceptance_unknown"
        );
        host.shutdown().await?;
        server.abort();
        bridge.abort();
    }
    Ok(())
}

#[tokio::test]
async fn restricted_delivery_control_principals_cannot_cancel_or_retire_each_other() -> Result<()> {
    use holon::authentication::{
        digest_secret, AuthSessionRecord, AuthUserRecord, AuthenticationMode, OidcProviderConfig,
    };
    let mut fixture = TestConfigBuilder::new().build();
    fixture.config_mut().auth.mode = AuthenticationMode::Oidc;
    fixture.config_mut().auth.oidc = Some(OidcProviderConfig {
        issuer_url: "https://issuer.example".into(),
        client_id: "synthetic-client".into(),
        client_secret_env: None,
        redirect_uri: Some("https://holon.example/api/auth/oidc/callback".into()),
    });
    let provider = Arc::new(BlockingProvider::default());
    let host = RuntimeHost::new_with_provider(fixture.config().clone(), provider.clone())?;
    let now = chrono::Utc::now();
    for (user, secret) in [
        ("principal-a", "synthetic-session-a"),
        ("principal-b", "synthetic-session-b"),
    ] {
        host.runtime_db()
            .authentication()
            .upsert_user(&AuthUserRecord {
                user_id: user.into(),
                issuer: "https://issuer.example".into(),
                subject: user.into(),
                display_name: None,
                email: None,
                created_at: now,
                updated_at: now,
                disabled_at: None,
            })?;
        host.runtime_db()
            .authentication()
            .create_session(&AuthSessionRecord {
                session_digest: digest_secret(secret),
                user_id: user.into(),
                auth_method: "oidc".into(),
                created_at: now,
                expires_at: None,
                last_seen_at: now,
                revoked_at: None,
            })?;
    }
    let (base, server) = spawn_server_for_host(host.clone()).await?;
    let c = reqwest::Client::new();
    c.post(format!("{base}/api/control/agents/subject/restricted/create")).bearer_auth("synthetic-session-a")
        .json(&json!({"default_initial_message":false,"tool_allowlist":{"tool_name_prefix":"ebrain_","structured_output_only":true,
            "tools":[],"bridge":{"url":"http://127.0.0.1:9/call","bearer":"synthetic-no-send-bearer"}}}))
        .send().await?.error_for_status()?;
    timeout(Duration::from_secs(10), async {
        loop {
            let response = c
                .get(format!("{base}/api/agents/subject/status"))
                .bearer_auth("synthetic-session-a")
                .send()
                .await
                .unwrap();
            if response.status().is_success() {
                let value: Value = response.json().await.unwrap();
                if value["identity"]["status"] == "active" {
                    break;
                }
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let receipt:Value=c.post(format!("{base}/api/control/agents/subject/work-item-deliveries")).bearer_auth("synthetic-session-a")
        .json(&json!({"client_request_id":"mail-step","expected_incarnation":1,"execution_mode":"restricted_structured_output_only",
        "target":{"kind":"create","objective":"Synthetic scoped step"},"source":{"kind":"mail","source_id":"synthetic-mail"},"text":"Synthetic evidence"}))
        .send().await?.error_for_status()?.json().await?;
    timeout(Duration::from_secs(10), provider.started.notified()).await?;
    let body = binding(&host, &receipt).await?;
    let cancel_url = format!("{base}/api/control/agents/subject/work-item-deliveries/cancel");
    assert_eq!(
        c.post(&cancel_url)
            .bearer_auth("synthetic-session-b")
            .json(&body)
            .send()
            .await?
            .status(),
        409
    );
    assert_eq!(c.post(&cancel_url).json(&body).send().await?.status(), 401);
    c.post(&cancel_url)
        .bearer_auth("synthetic-session-a")
        .json(&body)
        .send()
        .await?
        .error_for_status()?;
    let runtime = host.get_public_agent("subject").await?;
    timeout(Duration::from_secs(10), async {
        while runtime
            .agent_state()
            .await
            .unwrap()
            .current_execution_binding
            .is_some()
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let finish_body = json!({"client_request_id":"mail-step","expected_incarnation":1,"work_item_id":receipt["work_item_id"],
        "message_id":receipt["message_id"],"expected_revision":1,"outcome":"discarded"});
    let finish_url =
        format!("{base}/api/control/agents/subject/work-item-deliveries/finish-restricted");
    assert_eq!(
        c.post(&finish_url)
            .bearer_auth("synthetic-session-b")
            .json(&finish_body)
            .send()
            .await?
            .status(),
        409
    );
    c.post(&finish_url)
        .bearer_auth("synthetic-session-a")
        .json(&finish_body)
        .send()
        .await?
        .error_for_status()?;
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn queued_discard_cannot_retire_a_newer_objective_revision() -> Result<()> {
    let (_fixture, host, base, server, c, provider) =
        fixture_with_bridge(true, None, false).await?;
    let active = deliver(&c, &base, true).await?;
    timeout(Duration::from_secs(10), provider.started.notified()).await?;
    let queued:Value=c.post(format!("{base}/api/control/agents/subject/work-item-deliveries"))
        .bearer_auth("synthetic-control").json(&json!({"client_request_id":"queued-step","expected_incarnation":1,
        "execution_mode":"restricted_structured_output_only","target":{"kind":"create","objective":"Original synthetic objective"},
        "source":{"kind":"mail","source_id":"queued-source"},"text":"Synthetic queued evidence"}))
        .send().await?.error_for_status()?.json().await?;
    let cancel_body = json!({"client_request_id":"queued-step","expected_incarnation":1,
        "work_item_id":queued["work_item_id"],"message_id":queued["message_id"]});
    cancel(&c, &base, &cancel_body).await?.error_for_status()?;
    let work = queued["work_item_id"].as_str().unwrap();
    let newer: Value = c
        .patch(format!(
            "{base}/api/control/agents/subject/work-items/{work}"
        ))
        .bearer_auth("synthetic-control")
        .json(&json!({"objective":"NEW unrelated objective"}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let revision = newer["revision"].as_u64().unwrap();
    assert!(revision > 1);
    assert_eq!(
        finish(&c, &base, &queued, "queued-step", "discarded", revision)
            .await?
            .status(),
        409
    );
    assert_eq!(
        finish(&c, &base, &queued, "queued-step", "discarded", 1)
            .await?
            .status(),
        409
    );
    let runtime = host.get_public_agent("subject").await?;
    let preserved = runtime.storage().latest_work_item(work)?.unwrap();
    assert_eq!(preserved.objective, "NEW unrelated objective");
    assert_eq!(preserved.state, holon::types::WorkItemState::Open);
    let body = binding(&host, &active).await?;
    cancel(&c, &base, &body).await?.error_for_status()?;
    timeout(Duration::from_secs(10), async {
        while runtime
            .agent_state()
            .await
            .unwrap()
            .current_execution_binding
            .is_some()
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn restricted_unknown_submit_runtime_error_never_reenters_or_recovers() -> Result<()> {
    let seen = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let app = axum::Router::new().route(
        "/call",
        axum::routing::post({
            let seen = seen.clone();
            move || {
                let seen = seen.clone();
                async move {
                    seen.fetch_add(1, Ordering::SeqCst);
                    (
                        axum::http::StatusCode::SERVICE_UNAVAILABLE,
                        axum::Json(json!({"ok":false})),
                    )
                }
            }
        }),
    );
    let bridge = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let (_fixture, host, base, server, c, provider) =
        fixture_with_bridge(true, Some((port, true)), false).await?;
    provider.fail_after_tool.store(true, Ordering::SeqCst);
    let receipt = deliver(&c, &base, true).await?;
    let runtime = host.get_public_agent("subject").await?;
    timeout(Duration::from_secs(10), async {
        loop {
            if runtime
                .storage()
                .read_recent_turns(20)
                .unwrap()
                .iter()
                .any(|turn| {
                    turn.input_message_ids == [receipt["message_id"].as_str().unwrap()]
                        && turn.terminal.is_some()
                })
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let execution:String=host.runtime_db().transaction(|tx|Ok(tx.query_row(
        "SELECT payload_json FROM execution_protocol_work_items WHERE agent_id='subject' AND work_item_id=?1",
        [receipt["work_item_id"].as_str().unwrap()],|r|r.get(0))?))?;
    let execution: Value = serde_json::from_str(&execution)?;
    assert_eq!(execution["state"]["state"], "paused");
    assert_eq!(
        execution["state"]["reason"],
        "restricted_output_acceptance_unknown"
    );
    assert_eq!(
        finish(&c, &base, &receipt, "mail-step", "discarded", 1)
            .await?
            .status(),
        409
    );
    let patched = c
        .patch(format!(
            "{base}/api/control/agents/subject/work-items/{}",
            receipt["work_item_id"].as_str().unwrap()
        ))
        .bearer_auth("synthetic-control")
        .json(&json!({"blocked_by":""}))
        .send()
        .await?;
    assert_eq!(
        patched.status(),
        409,
        "ordinary readiness update cannot unlock unknown output"
    );
    for (operation, body) in [
        (
            "wait",
            json!({"expected_incarnation":1,"expected_revision":1,"reason":"synthetic rewait","wake":"external_evidence"}),
        ),
        (
            "complete",
            json!({"expected_incarnation":1,"report_text":"synthetic ordinary completion cannot retire unknown"}),
        ),
    ] {
        let response = c
            .post(format!(
                "{base}/api/control/agents/subject/work-items/{}/{operation}",
                receipt["work_item_id"].as_str().unwrap()
            ))
            .bearer_auth("synthetic-control")
            .json(&body)
            .send()
            .await?;
        assert_eq!(
            response.status(),
            409,
            "{operation} cannot retire or requeue unknown restricted output"
        );
    }
    let after: String = host.runtime_db().transaction(|tx|Ok(tx.query_row(
        "SELECT payload_json FROM execution_protocol_work_items WHERE agent_id='subject' AND work_item_id=?1",
        [receipt["work_item_id"].as_str().unwrap()], |r|r.get(0))?))?;
    assert_eq!(
        serde_json::from_str::<Value>(&after)?,
        execution,
        "denied ordinary mutations must preserve exact unknown Paused execution"
    );
    let work: String = host.runtime_db().transaction(|tx| {
        Ok(tx.query_row(
            "SELECT payload_json FROM work_items WHERE agent_id='subject' AND work_item_id=?1",
            [receipt["work_item_id"].as_str().unwrap()],
            |r| r.get(0),
        )?)
    })?;
    let work: Value = serde_json::from_str(&work)?;
    assert_eq!(work["state"], "open");
    assert_eq!(work["revision"], 1);
    assert!(work["result_brief_id"].is_null());
    assert_eq!(seen.load(Ordering::SeqCst), 1);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    let recovery_messages:u64=host.runtime_db().transaction(|tx|Ok(tx.query_row(
        "SELECT count(*) FROM messages WHERE agent_id='subject' AND json_extract(payload_json,'$.origin.subsystem')='model_lineage_recovery'",[],|r|r.get(0))?))?;
    assert_eq!(recovery_messages, 0);
    for _ in 0..10 {
        sleep(Duration::from_millis(10)).await;
        assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    }
    host.shutdown().await?;
    server.abort();
    bridge.abort();
    Ok(())
}

#[tokio::test]
async fn restricted_unknown_submit_control_stop_start_never_replays() -> Result<()> {
    let seen = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let app = axum::Router::new().route(
        "/call",
        axum::routing::post({
            let seen = seen.clone();
            move || {
                let seen = seen.clone();
                async move {
                    seen.fetch_add(1, Ordering::SeqCst);
                    (
                        axum::http::StatusCode::SERVICE_UNAVAILABLE,
                        axum::Json(json!({"ok":false})),
                    )
                }
            }
        }),
    );
    let bridge = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let (_fixture, host, base, server, c, provider) =
        fixture_with_bridge(true, Some((port, true)), false).await?;
    let receipt = deliver(&c, &base, true).await?;
    timeout(Duration::from_secs(10), async {
        while provider.calls.load(Ordering::SeqCst) < 2 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    c.post(format!("{base}/api/control/agents/subject/control"))
        .bearer_auth("synthetic-control")
        .json(&json!({"action":"stop"}))
        .send()
        .await?
        .error_for_status()?;
    let execution:String=host.runtime_db().transaction(|tx|Ok(tx.query_row(
        "SELECT payload_json FROM execution_protocol_work_items WHERE agent_id='subject' AND work_item_id=?1",
        [receipt["work_item_id"].as_str().unwrap()],|r|r.get(0))?))?;
    let execution: Value = serde_json::from_str(&execution)?;
    assert_eq!(execution["state"]["state"], "paused");
    assert_eq!(
        execution["state"]["reason"],
        "restricted_output_acceptance_unknown"
    );
    c.post(format!("{base}/api/control/agents/subject/control"))
        .bearer_auth("synthetic-control")
        .json(&json!({"action":"start"}))
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(
        finish(&c, &base, &receipt, "mail-step", "discarded", 1)
            .await?
            .status(),
        409
    );
    for _ in 0..10 {
        sleep(Duration::from_millis(10)).await;
        assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    }
    assert_eq!(seen.load(Ordering::SeqCst), 1);
    host.shutdown().await?;
    server.abort();
    bridge.abort();
    Ok(())
}

#[tokio::test]
async fn restricted_provider_failure_without_submit_can_be_discarded() -> Result<()> {
    let (_fixture, host, base, server, c, provider) =
        fixture_with_bridge(true, None, false).await?;
    provider.fail_first.store(true, Ordering::SeqCst);
    let receipt = deliver(&c, &base, true).await?;
    let runtime = host.get_public_agent("subject").await?;
    timeout(Duration::from_secs(10), async {
        loop {
            if let Some(turn) = runtime
                .storage()
                .read_recent_turns(10)
                .unwrap()
                .iter()
                .find(|turn| {
                    turn.input_message_ids == [receipt["message_id"].as_str().unwrap()]
                        && turn.terminal.is_some()
                })
            {
                assert_eq!(
                    turn.terminal.as_ref().unwrap().kind,
                    TurnTerminalKind::ProviderFailed
                );
                assert!(!turn.external_side_effect_possible && turn.produced_brief_ids.is_empty());
                if runtime
                    .agent_state()
                    .await
                    .unwrap()
                    .current_execution_binding
                    .is_none()
                {
                    break;
                }
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    finished(&c, &base, &receipt, "mail-step", "discarded").await?;
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn restricted_readback_rejects_noncanonical_completed_turn() -> Result<()> {
    let (_fixture, host, base, server, c, provider) =
        fixture_with_bridge(true, None, false).await?;
    provider.return_text.store(true, Ordering::SeqCst);
    let receipt = deliver(&c, &base, true).await?;
    let runtime = host.get_public_agent("subject").await?;
    timeout(Duration::from_secs(10), async {
        while runtime
            .agent_state()
            .await
            .unwrap()
            .current_execution_binding
            .is_some()
            || provider.calls.load(Ordering::SeqCst) == 0
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let before = delivery_readback(&c, &base, "mail-step").await?;
    assert_eq!(before["restricted_execution"]["outcome"], "aborted");
    assert_eq!(before["restricted_execution"]["discardable"], true);
    let actual = before["restricted_execution"]["turn_id"].as_str().unwrap();
    let mut turn = runtime.storage().read_turn_by_id(actual)?.unwrap();
    let terminal = turn.terminal.as_mut().unwrap();
    terminal.kind = TurnTerminalKind::Completed;
    terminal.no_brief_reason = None;
    terminal.reason = Some("synthetic_noncanonical_completion".into());
    host.runtime_db().transaction(|tx| {
        tx.execute("UPDATE turn_records SET terminal_kind='completed',payload_json=?1 WHERE agent_id='subject' AND turn_id=?2",
            rusqlite::params![serde_json::to_string(&turn)?,actual])?;
        let payload:String=tx.query_row("SELECT payload_json FROM queue_entries WHERE message_id=?1",
            [receipt["message_id"].as_str().unwrap()],|r|r.get(0))?;
        let mut queue:Value=serde_json::from_str(&payload)?;queue["status"]=json!("processed");
        tx.execute("UPDATE queue_entries SET status='processed',payload_json=?1 WHERE message_id=?2",
            rusqlite::params![serde_json::to_string(&queue)?,receipt["message_id"].as_str().unwrap()])?;
        Ok(())
    })?;
    let rejected = delivery_readback(&c, &base, "mail-step").await?;
    let execution = &rejected["restricted_execution"];
    assert_eq!(execution["status"], "unknown");
    assert_eq!(execution["settled"], false);
    assert_eq!(execution["discardable"], false);
    assert!(execution.get("outcome").is_none());
    assert_eq!(execution["output_pending_or_unknown"], true);
    host.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn restricted_deleting_before_submit_does_not_block_global_recovery() -> Result<()> {
    for stage in ["before_submit", "normal_submit"] {
        let root = tempfile::tempdir()?;
        let mut child = std::process::Command::new(std::env::current_exe()?)
            .args(["--exact", "restricted_unknown_crash_child", "--nocapture"])
            .env("HOLON_259_CRASH_FIXTURE_ROOT", root.path())
            .env("HOLON_259_CRASH_BRIDGE_PORT", "9")
            .env("HOLON_259_CRASH_STAGE", stage)
            .env("HOLON_259_DELETING_FIXTURE", "true")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()?;
        let status = timeout(Duration::from_secs(20), async {
            loop {
                if let Some(status) = child.try_wait()? {
                    break Ok::<_, std::io::Error>(status);
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        if status.is_err() {
            let _ = child.kill();
            let _ = child.wait();
        }
        ensure!(status??.success(), "deleting crash child failed");
        let fixture = TestConfigBuilder::new()
            .with_control_token("synthetic-control")
            .with_data_dir(root.path().join("data"))
            .with_workspace_dir(root.path().join("workspace"))
            .build();
        let provider = Arc::new(BlockingProvider::default());
        let host = RuntimeHost::new_with_provider(fixture.config().clone(), provider.clone())?;
        host.recover_startup_observed(&holon::startup::StartupObservation::new())
            .await?;
        let open: u64 = host.runtime_db().transaction(|tx| Ok(tx.query_row(
        "SELECT count(*) FROM execution_protocol_attempts WHERE agent_id='subject' AND json_extract(payload_json,'$.state')='open'", [], |r|r.get(0))?))?;
        assert_eq!(open, 0);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
        if stage == "normal_submit" {
            let paused: u64 = host.runtime_db().transaction(|tx| Ok(tx.query_row(
            "SELECT count(*) FROM execution_protocol_work_items WHERE agent_id='subject' AND json_extract(payload_json,'$.state.state')='paused' AND json_extract(payload_json,'$.state.reason')='restricted_output_acceptance_unknown'", [], |r|r.get(0))?))?;
            assert_eq!(paused, 1);
        }
        host.shutdown().await?;
    }
    Ok(())
}

#[tokio::test]
async fn restricted_safe_reentry_without_submit_can_finish_discarded() -> Result<()> {
    for completed in [false, true] {
        let accepted = tempfile::NamedTempFile::new()?;
        let path = accepted.path().to_path_buf();
        let seen = Arc::new(AtomicUsize::new(0));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let app = axum::Router::new().route("/call", axum::routing::post({
        let seen = seen.clone();
        move || { let path = path.clone(); let seen = seen.clone(); async move {
            let db = rusqlite::Connection::open(path).unwrap();
            db.execute_batch("CREATE TABLE submissions (accepted_at TEXT NOT NULL, output TEXT NOT NULL); INSERT INTO submissions VALUES ('synthetic-now','{}');").unwrap();
            seen.fetch_add(1, Ordering::SeqCst);
            axum::Json(json!({"ok":true,"complete_turn":true,"result":{"accepted":true}}))
        }}
    }));
        let bridge = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let root = tempfile::tempdir()?;
        let mut child = std::process::Command::new(std::env::current_exe()?)
            .args(["--exact", "restricted_unknown_crash_child", "--nocapture"])
            .env("HOLON_259_CRASH_FIXTURE_ROOT", root.path())
            .env("HOLON_259_CRASH_BRIDGE_PORT", port.to_string())
            .env("HOLON_259_CRASH_STAGE", "before_submit")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()?;
        let status = timeout(Duration::from_secs(20), async {
            loop {
                if let Some(status) = child.try_wait()? {
                    break Ok::<_, std::io::Error>(status);
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        if status.is_err() {
            let _ = child.kill();
            let _ = child.wait();
        }
        ensure!(status??.success(), "safe reentry child failed");
        let receipt: Value =
            serde_json::from_slice(&std::fs::read(root.path().join("receipt.json"))?)?;
        let fixture = TestConfigBuilder::new()
            .with_control_token("synthetic-control")
            .with_data_dir(root.path().join("data"))
            .with_workspace_dir(root.path().join("workspace"))
            .build();
        let provider = Arc::new(BlockingProvider {
            emit_tool: completed,
            ..Default::default()
        });
        provider.return_text.store(!completed, Ordering::SeqCst);
        let host = RuntimeHost::new_with_provider(fixture.config().clone(), provider.clone())?;
        host.recover_startup_observed(&holon::startup::StartupObservation::new())
            .await?;
        let (base, server) = spawn_server_for_host(host.clone()).await?;
        let c = reqwest::Client::new();
        ready(&c, &base, "subject").await?;
        let execution = timeout(Duration::from_secs(10), async {
            loop {
                let value = delivery_readback(&c, &base, "mail-step").await?;
                if value["restricted_execution"]["settled"] == true {
                    break Ok::<_, anyhow::Error>(value["restricted_execution"].clone());
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await??;
        assert_eq!(
            execution["outcome"],
            if completed { "completed" } else { "aborted" }
        );
        assert_eq!(
            execution["discardable"], !completed,
            "actual settled attempt must allow safe predecessor"
        );
        let old = std::fs::read_to_string(root.path().join("before_turn.txt"))?;
        assert_ne!(execution["turn_id"].as_str(), Some(old.as_str()));
        // An older possible effect must prevent retirement even if actual is safe.
        host.runtime_db().transaction(|tx| {
            tx.execute("UPDATE turn_records SET payload_json=json_set(payload_json,'$.external_side_effect_possible',json('true')) WHERE agent_id='subject' AND turn_id=?1", [&old])?;
            Ok(())
        })?;
        let denied = finish(
            &c,
            &base,
            &receipt,
            "mail-step",
            if completed { "completed" } else { "discarded" },
            1,
        )
        .await?;
        assert_eq!(denied.status(), 409);
        host.runtime_db().transaction(|tx| {
            tx.execute("UPDATE turn_records SET payload_json=json_set(payload_json,'$.external_side_effect_possible',json('false')) WHERE agent_id='subject' AND turn_id=?1", [&old])?;
            Ok(())
        })?;

        if completed {
            let db = rusqlite::Connection::open(accepted.path())?;
            let count: u64 = db.query_row("SELECT count(*) FROM submissions WHERE accepted_at IS NOT NULL AND output IS NOT NULL", [], |r|r.get(0))?;
            assert_eq!(count, 1);
        }
        finished(
            &c,
            &base,
            &receipt,
            "mail-step",
            if completed { "completed" } else { "discarded" },
        )
        .await?;
        assert_eq!(seen.load(Ordering::SeqCst), usize::from(completed));
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
        host.shutdown().await?;
        server.abort();
        bridge.abort();
    }
    Ok(())
}
