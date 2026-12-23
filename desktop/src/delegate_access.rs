use super::*;
use mailx_core::assistant::DelegatedAgent;

#[derive(Default)]
pub(crate) struct DelegateServer(
    pub(super) tokio::sync::Mutex<Option<(DelegatedAgent, McpHandle)>>,
);

impl DelegateServer {
    pub(super) async fn update(
        &self,
        app: &tauri::AppHandle,
        state: &DesktopState,
        enabled: Option<bool>,
        restore: bool,
    ) -> Result<McpStatus, AppError> {
        let mut current = self.0.lock().await;
        let dir = state.data_dir()?.join("assistant-delegate");
        let grant = dir.join("paired-prototype-v1");
        let invalid = || AppError::validation("secretary");
        if enabled == Some(false) {
            if let Some((agent, handle)) = current.take() {
                agent.revoke();
                handle.stop().await;
            }
            if grant.exists() {
                std::fs::remove_file(grant).map_err(|_| invalid())?;
            }
            return Ok(McpStatus::Off);
        }
        if let Some((_, handle)) = current.as_ref() {
            return Ok(handle.status());
        }
        if enabled.is_none() && (!restore || !grant.is_file()) {
            return Ok(McpStatus::Off);
        }
        let local = std::env::var_os("LOCALAPPDATA").ok_or_else(invalid)?;
        let request = std::path::PathBuf::from(local)
            .join("DutyKeeper")
            .join("secretary-v1.fingerprint");
        let fingerprint = std::fs::read_to_string(request).map_err(|_| invalid())?;
        if fingerprint.len() != 64 || !fingerprint.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(invalid());
        }
        let agent = state
            .assistant(app)?
            .delegated_agent()
            .await
            .map_err(|_| invalid())?;
        let binding = format!("{}:{}", fingerprint, agent.binding_id());
        std::fs::create_dir_all(&dir).map_err(|_| invalid())?;
        if restore {
            if std::fs::read_to_string(&grant).ok().as_ref() != Some(&binding) {
                return Err(invalid());
            }
        } else {
            std::fs::write(&grant, binding).map_err(|_| invalid())?;
        }
        let handle = McpServer::start_delegate(dir, agent.clone(), fingerprint)
            .await
            .map_err(|_| invalid())?;
        let status = handle.status();
        *current = Some((agent, handle));
        Ok(status)
    }
}
