//! Metadata for the paired assistant's own single-recipient dispatches.
//! Neither account queries nor message identifiers are exported to clients.
use super::AccountService;
use crate::{AppError, ErrorCode, OutboxItem};

pub(crate) struct Incoming {
    pub id: String,
    pub key: String,
    pub sender: String,
    pub subject: String,
    pub at: String,
    pub parent: String,
    pub refs: String,
}

impl AccountService {
    pub(crate) fn delegated_receipt(
        &self,
        account: &str,
        proposal: &str,
        outbox: &str,
    ) -> Result<OutboxItem, AppError> {
        let valid:bool=self.storage.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM outbox WHERE account_id=?1 AND id=?2 AND client_mutation_id=?3
             AND json_array_length(envelope,'$.recipients')=1)",[account,outbox,proposal],|r|r.get(0))?;
        if !valid {
            return Err(AppError::new(ErrorCode::NotFound));
        }
        self.outbox_read(outbox)
    }
    pub(crate) fn follow_candidates(
        &self,
        item: &OutboxItem,
    ) -> Result<(Vec<String>, Vec<Incoming>), AppError> {
        let mut ids = vec![item.message_id.trim_matches(['<', '>']).to_owned()];
        if let Some(copy) = &item.server_copy_message_id {
            let server_id: Option<String> = self.storage.db.query_row(
                "SELECT MAX(message_id_header) FROM messages WHERE id=?1 AND account_id=?2",
                [copy, &item.account_id],
                |r| r.get(0),
            )?;
            if let Some(id) = server_id
                && !id.is_empty()
                && !ids.contains(&id)
            {
                ids.push(id)
            }
        }
        let Some(recipient) = item.recipients.first() else {
            return Err(AppError::new(ErrorCode::NotFound));
        };
        let mut stmt=self.storage.db.prepare(
            "SELECT m.id,COALESCE(NULLIF(m.message_id_header,''),m.id),m.from_address,m.subject,m.received_at,
             COALESCE(m.in_reply_to,''),COALESCE(m.references_header,'')
             FROM messages m JOIN accounts a ON a.id=m.account_id AND a.mailbox_source_id=m.mailbox_source_id
             JOIN folders f ON f.id=m.folder_id AND f.account_id=m.account_id AND f.mailbox_source_id=m.mailbox_source_id
             WHERE m.account_id=?1 AND m.received_at>=?2 AND f.role='inbox' AND f.selectable=1 AND m.remote_state='present'
             AND NOT EXISTS(SELECT 1 FROM message_deletions x WHERE x.message_id=m.id)
             AND (m.from_address=?3 COLLATE NOCASE OR m.from_address LIKE 'mailer-daemon@%' OR m.from_address LIKE 'postmaster@%')
             ORDER BY m.received_at DESC,m.id DESC LIMIT 201")?;
        let mut rows = stmt
            .query_map([&item.account_id, &item.first_queued_at, recipient], |r| {
                Ok(Incoming {
                    id: r.get(0)?,
                    key: r.get(1)?,
                    sender: r.get(2)?,
                    subject: r.get(3)?,
                    at: r.get(4)?,
                    parent: r.get(5)?,
                    refs: r.get(6)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        rows.reverse();
        Ok((ids, rows))
    }
}
