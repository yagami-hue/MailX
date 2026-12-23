//! Pairing credential is consumed at the transport boundary, never sent to the model.
use mailx_core::assistant::{DelegatedAgent, ReplyReview, key_id};
use rmcp::{
    ErrorData as McpError,
    model::{CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Tool},
};
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::sync::Mutex;

const PLAN: &str = "mailx_delegate_task";
const APPROVE: &str = "mailx_dispatch_approved";
pub(crate) fn tools() -> Vec<Tool> {
    [("mailx_follow_reports","watch","Wait for new reports from MailX on paired approved dispatches. Read-only."),
     (PLAN,"task","Delegate an inbox task to the paired MailX assistant. Never sends."),
     (APPROVE,"proposalId","Consume the exact proposal after explicit human approval. Queues real mail once.")]
    .into_iter().map(|(name,key,desc)|{
        let schema=json!({"type":"object","properties":{"credential":{"type":"string"},(key):{"type":"string"}},"required":["credential",key],"additionalProperties":false});
        Tool::new(name,desc,Arc::new(schema.as_object().unwrap().clone()))
    }).collect()
}
struct Jobs {
    started: Vec<Instant>,
    pending: Vec<(Instant, ReplyReview)>,
}
pub(crate) struct Delegate {
    agent: DelegatedAgent,
    fingerprint: String,
    jobs: Mutex<Jobs>,
    feed: Arc<crate::follow::Feed>,
}
impl Delegate {
    pub(crate) fn new(
        agent: DelegatedAgent,
        fingerprint: String,
        root: std::path::PathBuf,
    ) -> Self {
        Self {
            feed: crate::follow::Feed::start(root, agent.clone(), &fingerprint),
            agent,
            fingerprint,
            jobs: Mutex::new(Jobs {
                started: vec![],
                pending: vec![],
            }),
        }
    }
    pub(crate) async fn call(
        &self,
        request: CallToolRequestParams,
    ) -> Result<CallToolResponse, McpError> {
        let denied = || McpError::invalid_params("not authorized", None);
        let mut args = request.arguments.ok_or_else(denied)?;
        let cred = args.remove("credential").ok_or_else(denied)?;
        let key = cred.as_str().ok_or_else(denied)?;
        if args.len() != 1
            || key.len() != 64
            || !bool::from(key_id(key).as_bytes().ct_eq(self.fingerprint.as_bytes()))
        {
            return Err(denied());
        }
        let res = self.run(request.name.as_ref(), Value::Object(args)).await;
        Ok(match res {
            Ok(v) => CallToolResult::structured(v),
            Err(code) => CallToolResult::error(vec![ContentBlock::text(code)]),
        }
        .into())
    }
    async fn run(&self, name: &str, args: Value) -> Result<Value, &'static str> {
        if name == "mailx_follow_reports" {
            return self
                .feed
                .reports(args["watch"].as_str().ok_or("arguments")?)
                .await;
        }
        let mut jobs = self.jobs.try_lock().map_err(|_| "busy")?;
        jobs.pending
            .retain(|(t, _)| t.elapsed() < Duration::from_secs(24 * 3600));
        match name {
            PLAN => {
                let task = args["task"].as_str().ok_or("arguments")?;
                jobs.started
                    .retain(|t| t.elapsed() < Duration::from_secs(3600));
                if jobs.started.len() >= 20 {
                    return Err("limit");
                }
                jobs.started.push(Instant::now());
                let (record, pending) = tokio::time::timeout(
                    Duration::from_secs(180),
                    self.agent.delegate(task.into()),
                )
                .await
                .map_err(|_| "timeout")??;
                if let Some(p) = pending {
                    if jobs.pending.len() >= 64 {
                        jobs.pending.remove(0);
                    }
                    jobs.pending.push((Instant::now(), p));
                }
                Ok(record)
            }
            APPROVE => {
                let id = args["proposalId"].as_str().ok_or("arguments")?;
                let index = jobs
                    .pending
                    .iter()
                    .position(|(_, p)| p.id() == id)
                    .ok_or("expired")?;
                let (_, p) = jobs.pending.remove(index);
                let result = self.agent.approved(p).await?;
                if let Some(outbox) = result["outboxId"].as_str() {
                    self.feed.enroll(id.to_owned(), outbox.to_owned()).await;
                }
                Ok(result)
            }
            _ => Err("denied"),
        }
    }
}
