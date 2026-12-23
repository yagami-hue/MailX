//! MailX owns durable watches. A waiting paired client receives only new
//! reports for its approved dispatches. Disconnects do not stop the worker.
use mailx_core::assistant::{DelegatedAgent, MailWatch, key_id};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::sync::{Mutex, Notify};
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    proposal: String,
    outbox: String,
    after: usize,
}
#[derive(Default)]
struct State {
    watches: BTreeMap<String, MailWatch>,
    pending: BTreeMap<String, String>,
    denied: BTreeMap<String, String>,
}
pub(crate) struct Feed {
    dir: PathBuf,
    agent: DelegatedAgent,
    state: Mutex<State>,
    wake: Notify,
    updated: Notify,
}
impl Feed {
    pub(crate) fn start(root: PathBuf, agent: DelegatedAgent, fingerprint: &str) -> Arc<Self> {
        let dir = root.join(format!(
            "reports-{}",
            key_id(&format!("{}:{}", agent.binding_id(), fingerprint))
        ));
        let mut state = State::default();
        if let Ok(entries) = std::fs::read_dir(&dir) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.extension().and_then(|v| v.to_str()) != Some("json") {
                    continue;
                }
                if let Ok(bytes) = std::fs::read(&p)
                    && let Ok(w) = serde_json::from_slice::<MailWatch>(&bytes)
                    && Uuid::parse_str(&w.outbox).is_ok()
                    && Uuid::parse_str(&w.proposal).is_ok()
                {
                    state.watches.insert(w.outbox.clone(), w);
                }
            }
        }
        let feed = Arc::new(Self {
            dir,
            agent,
            state: Mutex::new(state),
            wake: Notify::new(),
            updated: Notify::new(),
        });
        tokio::spawn(Self::worker(Arc::downgrade(&feed)));
        feed
    }
    pub(crate) async fn enroll(&self, proposal: String, outbox: String) {
        let mut s = self.state.lock().await;
        if !s.watches.contains_key(&outbox)
            && !s.pending.contains_key(&outbox)
            && s.pending.len() < 256
        {
            s.pending.insert(outbox, proposal);
            self.wake.notify_one();
        }
    }
    async fn worker(weak: Weak<Self>) {
        while let Some(feed) = weak.upgrade() {
            if !feed.agent.following_active() || weak.strong_count() < 2 {
                break;
            }
            let batch = {
                let s = feed.state.lock().await;
                s.pending
                    .iter()
                    .map(|(id, p)| MailWatch::new(p.clone(), id.clone()))
                    .chain(s.watches.values().cloned())
                    .collect::<Vec<_>>()
            };
            for w in batch {
                if !feed.agent.following_active() {
                    return;
                }
                let id = w.outbox.clone();
                let pid = w.proposal.clone();
                let old = serde_json::to_vec(&w).ok();
                match feed.agent.follow_dispatch(w).await {
                    Ok(record) => {
                        if !feed.agent.following_active() {
                            return;
                        }
                        let Ok(bytes) = serde_json::to_vec(&record) else {
                            continue;
                        };
                        let changed = old.as_ref() != Some(&bytes);
                        let path = feed.dir.join(format!("{id}.json"));
                        if changed || !path.exists() {
                            let temp = path.with_extension("tmp");
                            if std::fs::create_dir_all(&feed.dir)
                                .and_then(|_| std::fs::write(&temp, &bytes))
                                .and_then(|_| std::fs::rename(&temp, &path))
                                .is_err()
                            {
                                continue;
                            }
                        }
                        let mut s = feed.state.lock().await;
                        s.pending.remove(&id);
                        s.watches.insert(id, record);
                        if changed {
                            feed.updated.notify_waiters()
                        }
                    }
                    Err("receipt") => {
                        let mut s = feed.state.lock().await;
                        s.pending.remove(&id);
                        if s.denied.len() > 256 {
                            s.denied.clear()
                        }
                        s.denied.insert(id, pid);
                        feed.updated.notify_waiters();
                    }
                    Err(_) => {}
                }
            }
            let _ = tokio::time::timeout(Duration::from_secs(20), feed.wake.notified()).await;
        }
    }
    async fn batch(&self, links: &[Cursor]) -> Vec<Value> {
        let s = self.state.lock().await;
        let mut events = vec![];
        for c in links {
            if let Some(w) = s.watches.get(&c.outbox)
                && w.proposal == c.proposal
            {
                for (idx, e) in w.events.iter().enumerate().skip(c.after) {
                    events.push(
                        json!({"proposal":c.proposal,"outbox":c.outbox,"seq":idx+1,"event":e}),
                    );
                    if events.len() >= 24 {
                        return events;
                    }
                }
            }
        }
        events
    }
    pub(crate) async fn reports(&self, input: &str) -> Result<Value, &'static str> {
        if input.len() > 20000 {
            return Err("arguments");
        }
        let links: Vec<Cursor> = serde_json::from_str(input).map_err(|_| "arguments")?;
        if links.is_empty() || links.len() > 100 {
            return Err("arguments");
        }
        let signal = self.updated.notified();
        for c in &links {
            if Uuid::parse_str(&c.outbox).is_err() || Uuid::parse_str(&c.proposal).is_err() {
                return Err("arguments");
            }
            if self.state.lock().await.denied.get(&c.outbox) != Some(&c.proposal) {
                self.enroll(c.proposal.clone(), c.outbox.clone()).await;
            }
        }
        let mut events = self.batch(&links).await;
        if events.is_empty() {
            let _ = tokio::time::timeout(Duration::from_secs(35), signal).await;
            events = self.batch(&links).await;
        }
        if !self.agent.following_active() {
            return Err("consent");
        }
        Ok(json!({"events":events}))
    }
}
