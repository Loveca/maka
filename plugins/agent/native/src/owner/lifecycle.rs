/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

use super::scheduler::Retry;
use super::*;
use maka_agent_state::{SessionQuiescenceGuard, unarchived_descendants_in_tx};
use maka_event_log::{
    StoreError,
    root_store::SessionArchive,
    sessions::SessionRetirement,
    writeback::{Notification, Prepared, Statement},
};
use maka_plugin_core::operation::RecoveryRef;
use std::collections::BTreeMap;
use tokio::time::Instant;

enum RetirementFailure {
    Retryable(String),
    Permanent(String),
}

impl RetirementFailure {
    fn retryable(error: impl ToString) -> Self {
        Self::Retryable(error.to_string())
    }

    fn permanent(error: impl ToString) -> Self {
        Self::Permanent(error.to_string())
    }

    fn store_is_retryable(error: &StoreError) -> bool {
        matches!(Self::classify(error), Self::Retryable(_))
    }

    fn classify(error: &StoreError) -> Self {
        match Self::leaf(error) {
            StoreError::WriterBusy
            | StoreError::SessionBusy
            | StoreError::ConnectionClosed
            | StoreError::CommitUnknown(_)
            | StoreError::OperationUnknown
            | StoreError::Io(_) => Self::retryable(error),
            StoreError::Sqlite(rusqlite::Error::SqliteFailure(failure, _))
                if matches!(
                    failure.code,
                    rusqlite::ErrorCode::DatabaseBusy
                        | rusqlite::ErrorCode::DatabaseLocked
                        | rusqlite::ErrorCode::OperationInterrupted
                        | rusqlite::ErrorCode::SystemIoFailure
                        | rusqlite::ErrorCode::DiskFull
                        | rusqlite::ErrorCode::CannotOpen
                ) =>
            {
                Self::retryable(error)
            }
            _ => Self::permanent(error),
        }
    }

    fn leaf(error: &StoreError) -> &StoreError {
        match error {
            StoreError::Shared(inner)
            | StoreError::StatementRejected { cause: inner, .. }
            | StoreError::RollbackFailed { cause: inner, .. }
            | StoreError::CompletionUnresolved { cause: inner } => Self::leaf(inner),
            error => error,
        }
    }
}

impl From<StoreError> for RetirementFailure {
    fn from(error: StoreError) -> Self {
        Self::classify(&error)
    }
}

fn log_vanished_fence(session: &str, error: &StoreError) {
    tracing::warn!(%session, %error, "Session retirement fence disappeared");
}

/// Coalesces retirement work per Session. A request that arrives while a task
/// owns the slot only marks it for another pass and wakes the task; the owner
/// observes that mark before releasing the slot, so the request cannot be
/// dropped in the gap between the task finishing and its slot being removed.
#[derive(Default)]
pub(super) struct RetirementSlots {
    slots: std::sync::Mutex<BTreeMap<String, RetirementSlot>>,
}

struct RetirementSlot {
    token: Arc<()>,
    wake: Arc<tokio::sync::Notify>,
    rerun: bool,
}

struct Reservation {
    token: Arc<()>,
    wake: Arc<tokio::sync::Notify>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SlotSettlement {
    Released,
    Rerun,
    Superseded,
}

impl RetirementSlots {
    fn reserve(&self, session: &str) -> Option<Reservation> {
        let mut slots = self.lock();
        match slots.get_mut(session) {
            Some(slot) => {
                slot.rerun = true;
                slot.wake.notify_one();
                None
            }
            None => {
                let token = Arc::new(());
                let wake = Arc::new(tokio::sync::Notify::new());
                slots.insert(
                    session.to_owned(),
                    RetirementSlot {
                        token: token.clone(),
                        wake: wake.clone(),
                        rerun: false,
                    },
                );
                Some(Reservation { token, wake })
            }
        }
    }

    fn settle(&self, session: &str, token: &Arc<()>) -> SlotSettlement {
        let mut slots = self.lock();
        match slots.get_mut(session) {
            Some(slot) if Arc::ptr_eq(&slot.token, token) => {
                if slot.rerun {
                    slot.rerun = false;
                    SlotSettlement::Rerun
                } else {
                    slots.remove(session);
                    SlotSettlement::Released
                }
            }
            _ => SlotSettlement::Superseded,
        }
    }

    fn release(&self, session: &str, token: &Arc<()>) {
        let mut slots = self.lock();
        if slots
            .get(session)
            .is_some_and(|slot| Arc::ptr_eq(&slot.token, token))
        {
            slots.remove(session);
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, RetirementSlot>> {
        self.slots.lock().unwrap_or_else(|error| error.into_inner())
    }
}

struct InFlightRetirement {
    owner: Arc<Owner>,
    session: String,
    token: Arc<()>,
    wake: Arc<tokio::sync::Notify>,
    armed: bool,
}

impl InFlightRetirement {
    fn settle(&mut self) -> bool {
        match self
            .owner
            .retirements_in_flight
            .settle(&self.session, &self.token)
        {
            SlotSettlement::Rerun => true,
            SlotSettlement::Released | SlotSettlement::Superseded => {
                self.armed = false;
                false
            }
        }
    }
}

impl Drop for InFlightRetirement {
    fn drop(&mut self) {
        if self.armed {
            self.owner
                .retirements_in_flight
                .release(&self.session, &self.token);
        }
    }
}

impl Owner {
    pub async fn change_session(
        self: &Arc<Self>,
        input: ChangeSession,
        _operation: &RecoveryRef,
    ) -> Result<NativeMutation<SessionChanged>, String> {
        if !self.owns(&input.session_id) {
            return Ok(session_rejected(Rejection::SessionUnavailable));
        }
        if matches!(input.action, SessionAction::Archive) {
            self.bot.load().await.map_err(|error| error.to_string())?;
        }
        let mut cascade_descendants =
            matches!(input.action, SessionAction::Archive) && self.bot.is(&input.session_id);
        let producer = if matches!(input.action, SessionAction::Restore) || cascade_descendants {
            Some(Arc::new(self.producer_gate.clone().lock_owned().await))
        } else {
            None
        };
        if cascade_descendants {
            self.bot.load().await.map_err(|error| error.to_string())?;
            cascade_descendants = self.bot.is(&input.session_id);
        }
        let (descendants, ordered) = loop {
            if self.stop.is_cancelled() {
                return Ok(session_rejected(Rejection::Closed));
            }
            let descendants = if cascade_descendants {
                self.durable
                    .unarchived_descendants(&self.prefix, &input.session_id)
                    .await
                    .map_err(|error| error.to_string())?
            } else {
                Vec::new()
            };
            let mut lock_ids = BTreeSet::new();
            lock_ids.insert(input.session_id.clone());
            lock_ids.extend(descendants.iter().cloned());
            let mut ordered = Vec::with_capacity(lock_ids.len());
            for id in &lock_ids {
                ordered.push(Arc::new(self.runs.ordered(id).await));
            }
            if !cascade_descendants {
                break (descendants, ordered);
            }
            let refreshed = self
                .durable
                .unarchived_descendants(&self.prefix, &input.session_id)
                .await
                .map_err(|error| error.to_string())?;
            if refreshed == descendants {
                break (descendants, ordered);
            }
        };
        {
            let runs = self.runs.state().await;
            if runs.closing || self.stop.is_cancelled() {
                return Ok(session_rejected(Rejection::Closed));
            }
            if std::iter::once(&input.session_id)
                .chain(&descendants)
                .any(|id| runs.busy(id) || self.mcp_projects.has_any_client(id))
            {
                return Ok(session_rejected(Rejection::Busy));
            }
        }
        if matches!(input.action, SessionAction::Remove)
            && self
                .store
                .session_retirement(&input.session_id)
                .await
                .map_err(|error| error.to_string())?
                .is_some_and(SessionRetirement::removes)
        {
            self.finish_removed_session(
                input.session_id.clone(),
                &tokio::runtime::Handle::current(),
            );
            return Ok(NativeMutation::Returned(SessionChanged::Removed {
                session_id: input.session_id,
            }));
        }
        let guard = self
            .durable
            .quiescence_guard(self.run_owner(), input.session_id.clone())
            .map_err(|error| error.to_string())?;
        if !guard
            .observe()
            .await
            .map_err(|error| error.to_string())?
            .is_quiescent()
        {
            return Ok(session_rejected(Rejection::Busy));
        }
        let mut additional_guards = Vec::with_capacity(descendants.len());
        for descendant in &descendants {
            let descendant_guard = self
                .durable
                .quiescence_guard(self.run_owner(), descendant.clone())
                .map_err(|error| error.to_string())?;
            if !descendant_guard
                .observe()
                .await
                .map_err(|error| error.to_string())?
                .is_quiescent()
            {
                return Ok(session_rejected(Rejection::Busy));
            }
            additional_guards.push(descendant_guard);
        }
        let Some(mut record) = self
            .canonical_catalog()?
            .record(&input.session_id)
            .await
            .map_err(|error| error.to_string())?
        else {
            return Ok(session_rejected(Rejection::SessionUnavailable));
        };
        if record.metadata.revision != input.expected_revision {
            return Ok(NativeMutation::Returned(SessionChanged::RevisionConflict {
                expected: input.expected_revision,
                actual: record.metadata.revision,
            }));
        }
        if !matches!(input.action, SessionAction::Restore) {
            for id in std::iter::once(&input.session_id).chain(&descendants) {
                self.titles
                    .cancel_and_wait(id)
                    .await
                    .map_err(|()| "agent_session_change_unknown".to_owned())?;
            }
        }
        if record.metadata.archived && matches!(input.action, SessionAction::Restore) {
            self.retire_caller_completions(&input.session_id).await?;
        }
        let writer = guard.data_writer().clone();
        let cleanup = matches!(input.action, SessionAction::Remove).then(|| {
            (
                self.clone(),
                input.session_id.clone(),
                tokio::runtime::Handle::current(),
            )
        });
        let statement = SessionLifecycle {
            guard,
            additional_guards,
            ordered,
            producer: cascade_descendants.then(|| producer.clone()).flatten(),
            cleanup,
            cascade_root: cascade_descendants
                .then(|| (self.prefix.clone(), input.session_id.clone())),
        };
        match input.action {
            SessionAction::Remove => match self
                .store
                .prepare_session_removal(
                    &input.session_id,
                    input.expected_revision,
                    &writer,
                    statement,
                )
                .await
            {
                Ok((_, change)) => Ok(NativeMutation::Commit {
                    value: SessionChanged::Removed {
                        session_id: input.session_id,
                    },
                    change,
                }),
                Err(error) => session_change_error(error),
            },
            SessionAction::Archive | SessionAction::Restore => match self
                .store
                .prepare_sessions_archived::<serde_json::Value, _>(
                    SessionArchive {
                        id: &input.session_id,
                        expected: input.expected_revision,
                        additional: &descendants,
                        archived: matches!(input.action, SessionAction::Archive),
                        now: now(),
                    },
                    &writer,
                    statement,
                )
                .await
            {
                Ok((metadata, change)) => {
                    record.metadata = metadata;
                    Ok(NativeMutation::Commit {
                        value: SessionChanged::Changed {
                            session: Box::new(crate::service::summary(self, record)?),
                        },
                        change,
                    })
                }
                Err(error) => session_change_error(error),
            },
        }
    }

    fn finish_removed_session(self: &Arc<Self>, session: String, runtime: &tokio::runtime::Handle) {
        let Some(reservation) = self.retirements_in_flight.reserve(&session) else {
            return;
        };
        let owner = self.clone();
        let mut in_flight = InFlightRetirement {
            owner: owner.clone(),
            session: session.clone(),
            token: reservation.token,
            wake: reservation.wake,
            armed: true,
        };
        self.producers.spawn_on(
            async move {
                let mut reported = false;
                let mut retry = None;
                loop {
                    if owner.stop.is_cancelled() {
                        return;
                    }
                    match owner
                        .finish_removed_session_inner(&session, &in_flight.wake)
                        .await
                    {
                        Ok(()) => {
                            if !in_flight.settle() {
                                return;
                            }
                            reported = false;
                            retry = None;
                        }
                        Err(RetirementFailure::Permanent(error)) => {
                            tracing::error!(%session, %error, "Session retirement cannot settle");
                            if !in_flight.settle() {
                                return;
                            }
                            reported = false;
                            retry = None;
                        }
                        Err(RetirementFailure::Retryable(error)) => {
                            if reported {
                                tracing::debug!(
                                    %session,
                                    %error,
                                    "Session retirement remains unsettled; retrying"
                                );
                            } else {
                                tracing::warn!(
                                    %session,
                                    %error,
                                    "Session retirement remains unsettled; retrying"
                                );
                                reported = true;
                            }
                            let next = Retry::after_failure(retry, Instant::now());
                            retry = Some(next);
                            tokio::select! {
                                _ = owner.stop.cancelled() => return,
                                _ = tokio::time::sleep_until(next.at()) => {}
                            }
                        }
                    }
                }
            },
            runtime,
        );
    }
    async fn finish_removed_session_inner(
        &self,
        session: &str,
        wake: &tokio::sync::Notify,
    ) -> Result<(), RetirementFailure> {
        let mut changed = self.store.subscribe_session(session)?;
        let guard = self
            .durable
            .quiescence_guard(self.run_owner(), session.into())?;
        loop {
            changed.borrow_and_update();
            if self.stop.is_cancelled() {
                return Ok(());
            }
            match self.store.session_retirement(session).await {
                Ok(Some(SessionRetirement::Removed)) => {
                    // Goal retirement reports String errors and is idempotent;
                    // retry rather than guess at a permanence it cannot name.
                    self.retire_goal(session)
                        .await
                        .map_err(RetirementFailure::retryable)?;
                    return Ok(());
                }
                Ok(None) => return Ok(()),
                Ok(Some(SessionRetirement::Removing)) => {}
                Ok(Some(_)) => {
                    return Err(RetirementFailure::permanent(
                        "agent_session_retirement_changed",
                    ));
                }
                Err(StoreError::SessionNotFound | StoreError::SessionRetired) => {
                    // RootStore gates the fence on a visible Session creation.
                    // Leave an unreadable fence for the next recovery pass and
                    // make the invariant violation observable.
                    tracing::warn!(%session, "Session retirement has no visible session");
                    return Ok(());
                }
                Err(error) => return Err(RetirementFailure::from(error)),
            }
            if guard.observe().await?.is_quiescent() {
                tokio::select! {
                    _ = self.stop.cancelled() => return Ok(()),
                    _ = wake.notified() => continue,
                    result = self.store.wait_session_retirement_work(session) => {
                        match result {
                            Ok(()) => {}
                            Err(error) if matches!(
                                error,
                                StoreError::SessionNotFound
                                    | StoreError::SessionRetired
                                    | StoreError::InvalidTransition(_)
                            ) => {
                                log_vanished_fence(session, &error);
                                return Ok(());
                            }
                            Err(error) => return Err(RetirementFailure::from(error)),
                        }
                    }
                }
                if !guard.observe().await?.is_quiescent() {
                    continue;
                }
                let ready = match self.store.session_retirement_ready(session).await {
                    Ok(ready) => ready,
                    Err(error)
                        if matches!(
                            error,
                            StoreError::SessionNotFound | StoreError::SessionRetired
                        ) =>
                    {
                        log_vanished_fence(session, &error);
                        return Ok(());
                    }
                    Err(error) => return Err(RetirementFailure::from(error)),
                };
                if ready {
                    // External executor cleanup also reports String errors and
                    // is idempotent, so an unclassified failure is transient.
                    self.executors
                        .remove_sessions(&[session.to_owned()])
                        .await
                        .map_err(RetirementFailure::retryable)?;
                    self.retire_goal(session)
                        .await
                        .map_err(RetirementFailure::retryable)?;
                    match self
                        .durable
                        .release_removed_session(self.run_owner(), session.to_owned())
                        .await
                    {
                        Ok(()) => {}
                        Err(error)
                            if matches!(
                                error,
                                StoreError::SessionNotFound | StoreError::SessionRetired
                            ) =>
                        {
                            log_vanished_fence(session, &error);
                            return Ok(());
                        }
                        Err(error) => return Err(RetirementFailure::from(error)),
                    }
                    match self.store.finish_session_retirement(session).await {
                        Ok(SessionRetirement::Removed) => return Ok(()),
                        Ok(SessionRetirement::Removing) => {}
                        Err(error @ StoreError::SessionBusy) => {
                            return Err(RetirementFailure::from(error));
                        }
                        Ok(_) => {
                            return Err(RetirementFailure::permanent(
                                "agent_session_retirement_changed",
                            ));
                        }
                        Err(error)
                            if matches!(
                                error,
                                StoreError::SessionNotFound | StoreError::SessionRetired
                            ) =>
                        {
                            log_vanished_fence(session, &error);
                            return Ok(());
                        }
                        Err(error) => return Err(RetirementFailure::from(error)),
                    }
                }
            }
            tokio::select! {
                _ = self.stop.cancelled() => return Ok(()),
                _ = wake.notified() => {}
                result = changed.changed() => result.map_err(RetirementFailure::retryable)?,
            }
        }
    }
    /// Recovery runs on `producers`, not `workers`, so an unavailable store cannot
    /// delay idle retirement or Host shutdown; the durable fence survives either way.
    pub(super) fn recover_removed_sessions(self: &Arc<Self>) {
        let owner = self.clone();
        self.producers.spawn(async move {
            let mut after = None;
            let mut reported = false;
            let mut retry = None;
            loop {
                if owner.stop.is_cancelled() {
                    return;
                }
                match owner.recover_removed_sessions_pages(&mut after).await {
                    Ok(()) => return,
                    Err(error) if !RetirementFailure::store_is_retryable(&error) => {
                        tracing::error!(%error, "Session retirement recovery is unavailable");
                        return;
                    }
                    Err(error) => {
                        if reported {
                            tracing::debug!(
                                %error,
                                "Session retirement recovery is unavailable; retrying"
                            );
                        } else {
                            tracing::warn!(
                                %error,
                                "Session retirement recovery is unavailable; retrying"
                            );
                            reported = true;
                        }
                        let next = Retry::after_failure(retry, Instant::now());
                        retry = Some(next);
                        tokio::select! {
                            _ = owner.stop.cancelled() => return,
                            _ = tokio::time::sleep_until(next.at()) => {}
                        }
                    }
                }
            }
        });
    }
    async fn recover_removed_sessions_pages(
        self: &Arc<Self>,
        after: &mut Option<String>,
    ) -> Result<(), StoreError> {
        let runtime = tokio::runtime::Handle::current();
        loop {
            if self.stop.is_cancelled() {
                return Ok(());
            }
            let sessions = self
                .store
                .pending_session_retirements(after.as_deref())
                .await?;
            if sessions.is_empty() {
                return Ok(());
            }
            for session in &sessions {
                if self.owns(session) {
                    self.finish_removed_session(session.clone(), &runtime);
                }
            }
            *after = sessions.last().cloned();
        }
    }
    pub(super) async fn reconcile_removed_goals(&self) -> Result<(), String> {
        let sessions = {
            let _gate = self.goals.gate.lock().await;
            self.goals
                .repository
                .schedule()
                .await
                .map_err(|error| error.to_string())?
                .sessions
                .into_keys()
                .collect::<Vec<_>>()
        };
        let mut errors = Vec::new();
        for session in sessions {
            if self.stop.is_cancelled() {
                return Ok(());
            }
            match self.store.session_retirement(&session).await {
                Ok(Some(SessionRetirement::Removed)) => {
                    if let Err(error) = self.retire_goal(&session).await {
                        errors.push(format!("{session}: {error}"));
                    }
                }
                Ok(_) => {}
                Err(error) => errors.push(format!("{session}: {error}")),
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("\n"))
        }
    }
}
struct SessionLifecycle {
    guard: SessionQuiescenceGuard,
    additional_guards: Vec<SessionQuiescenceGuard>,
    ordered: Vec<Arc<runs::Ordered>>,
    producer: Option<Arc<tokio::sync::OwnedMutexGuard<()>>>,
    cleanup: Option<(Arc<Owner>, String, tokio::runtime::Handle)>,
    cascade_root: Option<(String, String)>,
}
impl Statement for SessionLifecycle {
    type Value = Option<(Arc<Owner>, String, tokio::runtime::Handle)>;
    type Output = ();
    fn retain(&self) -> Vec<Arc<dyn std::marker::Send + Sync>> {
        let mut retained: Vec<Arc<dyn std::marker::Send + Sync>> = self
            .ordered
            .iter()
            .cloned()
            .map(|ordered| ordered as Arc<dyn std::marker::Send + Sync>)
            .collect();
        if let Some(producer) = &self.producer {
            retained.push(producer.clone());
        }
        retained
    }
    fn execute(
        &self,
        connection: &rusqlite::Connection,
    ) -> Result<Prepared<Self::Value>, StoreError> {
        let (changed, notification) = if let Some((owner, _, _)) = &self.cleanup {
            let released = owner.durable.artifacts().retire_session_in_transaction(
                connection,
                &self.guard,
                &owner.store,
            )?;
            (released.changed, released.notification)
        } else {
            self.guard.validate(connection)?;
            for extra in &self.additional_guards {
                extra.validate(connection)?;
            }
            if let Some((prefix, root)) = &self.cascade_root
                && !unarchived_descendants_in_tx(connection, prefix, root)?.is_empty()
            {
                return Err(StoreError::SessionBusy);
            }
            (false, Notification::NONE)
        };
        Ok(Prepared {
            value: self.cleanup.clone(),
            changed,
            notification: notification.with_topic(maka_event_log::CommitTopic::Queue),
        })
    }
    fn committed(cleanup: Self::Value) {
        if let Some((owner, session, runtime)) = cleanup {
            owner.finish_removed_session(session, &runtime);
        }
    }
    fn isolated_rejection(_: &StoreError) -> bool {
        false
    }
}
fn session_rejected(reason: Rejection) -> NativeMutation<SessionChanged> {
    NativeMutation::Returned(SessionChanged::Rejected { reason })
}
fn session_change_error(error: StoreError) -> Result<NativeMutation<SessionChanged>, String> {
    Ok(match error {
        StoreError::SessionRevisionConflict { expected, actual } => {
            NativeMutation::Returned(SessionChanged::RevisionConflict { expected, actual })
        }
        StoreError::SessionBusy => session_rejected(Rejection::Busy),
        StoreError::SessionNotFound | StoreError::SessionRetired => {
            session_rejected(Rejection::SessionUnavailable)
        }
        error => return Err(format!("agent_session_change_unknown: {error}")),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::{ErrorCode, ffi};

    fn sqlite(code: ErrorCode) -> StoreError {
        StoreError::Sqlite(rusqlite::Error::SqliteFailure(
            ffi::Error {
                code,
                extended_code: 0,
            },
            None,
        ))
    }

    #[test]
    fn retirement_failure_retries_only_transient_store_errors() {
        for error in [
            StoreError::WriterBusy,
            StoreError::SessionBusy,
            StoreError::ConnectionClosed,
            StoreError::OperationUnknown,
            StoreError::Io(std::io::Error::other("interrupted")),
            sqlite(ErrorCode::DatabaseBusy),
            sqlite(ErrorCode::DatabaseLocked),
            sqlite(ErrorCode::OperationInterrupted),
            sqlite(ErrorCode::SystemIoFailure),
            sqlite(ErrorCode::DiskFull),
            sqlite(ErrorCode::CannotOpen),
        ] {
            assert!(RetirementFailure::store_is_retryable(&error), "{error:?}");
        }
        for error in [
            StoreError::UnsupportedDatabase,
            StoreError::SessionNotFound,
            StoreError::SessionRetired,
            StoreError::InvalidTransition("foreign".into()),
            StoreError::Poisoned,
            StoreError::Migration("failed".into()),
            StoreError::Initialization,
            sqlite(ErrorCode::DatabaseCorrupt),
            sqlite(ErrorCode::NotADatabase),
        ] {
            assert!(!RetirementFailure::store_is_retryable(&error), "{error:?}");
        }
    }

    #[test]
    fn retirement_failure_classifies_wrapped_causes() {
        for error in [
            StoreError::Shared(Arc::new(sqlite(ErrorCode::DatabaseBusy))),
            StoreError::StatementRejected {
                diagnostic: "write rejected".into(),
                cause: Arc::new(sqlite(ErrorCode::DatabaseBusy)),
            },
            StoreError::RollbackFailed {
                cause: Arc::new(sqlite(ErrorCode::DatabaseBusy)),
                cleanup: rusqlite::Error::InvalidQuery,
            },
            StoreError::CompletionUnresolved {
                cause: Arc::new(sqlite(ErrorCode::DatabaseBusy)),
            },
        ] {
            assert!(RetirementFailure::store_is_retryable(&error), "{error:?}");
        }
    }

    #[test]
    fn retirement_slots_observe_a_rerun_before_releasing() {
        let slots = RetirementSlots::default();
        let first = slots
            .reserve("session")
            .expect("first request owns the slot");
        assert!(slots.reserve("session").is_none(), "duplicate coalesces");
        assert_eq!(slots.settle("session", &first.token), SlotSettlement::Rerun);
        assert_eq!(
            slots.settle("session", &first.token),
            SlotSettlement::Released
        );

        let second = slots.reserve("session").expect("fresh reservation");
        assert!(!Arc::ptr_eq(&first.token, &second.token));
        slots.release("session", &first.token);
        assert!(
            slots.reserve("session").is_none(),
            "an old task must not release the new slot"
        );
        assert_eq!(
            slots.settle("session", &second.token),
            SlotSettlement::Rerun
        );
        assert_eq!(
            slots.settle("session", &second.token),
            SlotSettlement::Released
        );
        assert!(slots.reserve("session").is_some());
    }
}
