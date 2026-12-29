use payjoin::persist::AsyncSessionPersister;
use payjoin::receive::v2::SessionEvent;
use sqlx::PgPool;

use crate::primitives::PayjoinSessionId;

/// Stores a Payjoin receiver session's event log in `bria_payjoin_session_events`.
#[derive(Clone)]
pub struct PgSessionPersister {
    pool: PgPool,
    id: PayjoinSessionId,
}

impl PgSessionPersister {
    pub fn new(pool: PgPool, id: PayjoinSessionId) -> Self {
        Self { pool, id }
    }
}

impl AsyncSessionPersister for PgSessionPersister {
    type InternalStorageError = sqlx::Error;
    type SessionEvent = SessionEvent;

    fn save_event(
        &self,
        event: SessionEvent,
    ) -> impl std::future::Future<Output = Result<(), sqlx::Error>> + Send {
        let pool = self.pool.clone();
        let id = self.id;
        async move {
            let event =
                serde_json::to_value(&event).map_err(|e| sqlx::Error::Encode(Box::new(e)))?;
            sqlx::query!(
                r#"INSERT INTO bria_payjoin_session_events (id, sequence, event)
                   SELECT $1, COALESCE(MAX(sequence), 0) + 1, $2
                   FROM bria_payjoin_session_events WHERE id = $1"#,
                id as PayjoinSessionId,
                event
            )
            .execute(&pool)
            .await?;
            Ok(())
        }
    }

    #[allow(clippy::type_complexity)]
    fn load(
        &self,
    ) -> impl std::future::Future<
        Output = Result<Box<dyn Iterator<Item = SessionEvent> + Send>, sqlx::Error>,
    > + Send {
        let pool = self.pool.clone();
        let id = self.id;
        async move {
            let rows = sqlx::query!(
                r#"SELECT event FROM bria_payjoin_session_events
                   WHERE id = $1 ORDER BY sequence"#,
                id as PayjoinSessionId,
            )
            .fetch_all(&pool)
            .await?;
            let events = rows
                .into_iter()
                // Decoded from text: `from_value` reads an empty array as unit, which fails
                // for the event log's empty tuple variants.
                .map(|row| serde_json::from_str::<SessionEvent>(&row.event.to_string()))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| sqlx::Error::Decode(Box::new(e)))?;
            Ok(Box::new(events.into_iter()) as Box<dyn Iterator<Item = SessionEvent> + Send>)
        }
    }

    fn close(&self) -> impl std::future::Future<Output = Result<(), sqlx::Error>> + Send {
        let pool = self.pool.clone();
        let id = self.id;
        async move {
            sqlx::query!(
                r#"UPDATE bria_payjoin_sessions SET closed = TRUE, modified_at = NOW()
                   WHERE id = $1"#,
                id as PayjoinSessionId,
            )
            .execute(&pool)
            .await?;
            Ok(())
        }
    }
}
