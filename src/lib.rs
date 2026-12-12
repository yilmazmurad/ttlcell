//! # ttlcell
//!
//! A **runtime-agnostic** async cell that holds *one* expiring value — an
//! OAuth access token, a JWKS document, a remote feature-flag snapshot, a
//! service-discovery result — and refreshes it safely under concurrency.
//!
//! * **Single-flight loading** – no matter how many tasks call
//!   [`TtlCell::get_with`] at once, the loader runs at most once at a time;
//!   everybody else waits for (and shares) that result.
//! * **Refresh-ahead** – with [`Builder::refresh_ahead`] the value is
//!   refreshed *before* it expires. Only the caller that triggers the refresh
//!   waits; concurrent callers keep receiving the still-valid value.
//! * **Stale-if-error** – with [`Builder::stale_if_error`] an expired value
//!   keeps being served for a grace period while the upstream is failing.
//! * **Error backoff** – with [`Builder::error_backoff`] a failed load is not
//!   retried by every caller immediately (no hammering a broken upstream).
//! * **Per-value TTL** – loaders can return their own lifetime (e.g. the
//!   `expires_in` of a token) via [`TtlCell::get_with_ttl`].
//! * **Cancellation-safe** – if the task running the loader is dropped, a
//!   waiting task takes over; nobody hangs.
//! * **Zero dependencies, no runtime** – works with Tokio, async-std, smol,
//!   `futures::executor`, embedded executors and WASM. Time comes from a
//!   pluggable [`Clock`].
//!
//! ```
//! use std::time::Duration;
//! use ttlcell::TtlCell;
//!
//! # futures::executor::block_on(async {
//! let cell: TtlCell<String, std::io::Error> = TtlCell::builder(Duration::from_secs(300))
//!     .refresh_ahead(Duration::from_secs(30))
//!     .stale_if_error(Duration::from_secs(60))
//!     .build();
//!
//! let token = cell
//!     .get_with(|| async { Ok("token-123".to_string()) })
//!     .await
//!     .unwrap();
//! assert_eq!(token, "token-123");
//!
//! // Second call is served from the cell; the loader is not called.
//! let again = cell
//!     .get_with(|| async { unreachable!("still fresh") })
//!     .await
//!     .unwrap();
//! assert_eq!(again, "token-123");
//! # });
//! ```
#![forbid(unsafe_code)]
#![warn(missing_docs, missing_debug_implementations)]

mod clock;

pub use clock::{Clock, ManualClock, SystemClock};

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

/// Timing policy of a [`TtlCell`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    /// Default lifetime of a loaded value.
    pub ttl: Duration,
    /// How long *before* expiry a refresh is triggered. `0` disables
    /// refresh-ahead.
    pub refresh_ahead: Duration,
    /// How long *after* expiry the old value may still be served when loading
    /// fails. `0` disables stale-if-error.
    pub stale_if_error: Duration,
    /// After a failed load, how long callers skip new load attempts (serving
    /// the current/stale value or the last error instead). `0` disables it.
    pub error_backoff: Duration,
}

/// Freshness of the value currently stored in a [`TtlCell`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Freshness {
    /// No value has been loaded (or it was invalidated).
    Empty,
    /// The value is valid and no refresh is due.
    Fresh,
    /// The value is still valid but inside the refresh-ahead window.
    RefreshDue,
    /// The value is expired but may still be served if a load fails.
    Stale,
    /// The value is expired and outside the stale-if-error window.
    Expired,
}

/// Builder for [`TtlCell`]. Created with [`TtlCell::builder`].
pub struct Builder {
    config: Config,
    clock: Arc<dyn Clock>,
}

impl Builder {
    /// Starts a builder with the given default TTL.
    pub fn new(ttl: Duration) -> Self {
        Self {
            config: Config {
                ttl,
                refresh_ahead: Duration::ZERO,
                stale_if_error: Duration::ZERO,
                error_backoff: Duration::ZERO,
            },
            clock: Arc::new(SystemClock::new()),
        }
    }

    /// Refresh the value this long before it expires.
    pub fn refresh_ahead(mut self, d: Duration) -> Self {
        self.config.refresh_ahead = d;
        self
    }

    /// Keep serving an expired value for this long while loads fail.
    pub fn stale_if_error(mut self, d: Duration) -> Self {
        self.config.stale_if_error = d;
        self
    }

    /// After a failed load, do not start another one for this long.
    pub fn error_backoff(mut self, d: Duration) -> Self {
        self.config.error_backoff = d;
        self
    }

    /// Uses a custom [`Clock`] (e.g. [`ManualClock`] in tests, or a
    /// `performance.now()`-based clock on WASM).
    pub fn clock(mut self, clock: impl Clock) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// Builds the cell.
    pub fn build<T, E>(self) -> TtlCell<T, E> {
        TtlCell {
            inner: Arc::new(Inner {
                config: self.config,
                clock: self.clock,
                state: Mutex::new(State {
                    entry: None,
                    loading: None,
                    next_attempt: 0,
                    finished: None,
                    last_error: None,
                    epoch: 0,
                    waiters: BTreeMap::new(),
                    next_waiter: 0,
                }),
            }),
        }
    }
}

impl fmt::Debug for Builder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Builder")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

/// An async cell holding one expiring value with single-flight refresh.
///
/// `TtlCell` is cheap to clone (it is an `Arc` internally); clones share the
/// same value. Errors produced by the loader are shared between all waiting
/// callers as `Arc<E>`.
pub struct TtlCell<T, E = Infallible> {
    inner: Arc<Inner<T, E>>,
}

impl<T, E> Clone for TtlCell<T, E> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

struct Inner<T, E> {
    config: Config,
    clock: Arc<dyn Clock>,
    state: Mutex<State<T, E>>,
}

struct Entry<T> {
    value: T,
    loaded_at: Duration,
    expires_at: Duration,
}

impl<T> Entry<T> {
    fn refresh_at(&self, refresh_ahead: Duration) -> Duration {
        self.expires_at
            .saturating_sub(refresh_ahead)
            .max(self.loaded_at)
    }
}

enum Outcome<E> {
    Loaded,
    Failed(Arc<E>),
    Aborted,
}

struct State<T, E> {
    entry: Option<Entry<T>>,
    /// Id of the attempt currently running, if any.
    loading: Option<u64>,
    next_attempt: u64,
    /// Outcome of the most recently finished attempt.
    finished: Option<(u64, Outcome<E>)>,
    /// Last load error and when it happened (cleared on success / set).
    last_error: Option<(Arc<E>, Duration)>,
    /// Bumped by `set`/`invalidate` so in-flight loads don't overwrite them.
    epoch: u64,
    waiters: BTreeMap<u64, Waker>,
    next_waiter: u64,
}

enum Action<T, E> {
    Return(T),
    Fail(Arc<E>),
    Wait(u64),
    Lead { attempt: u64, epoch: u64 },
}

impl TtlCell<(), Infallible> {
    /// Starts building a cell with the given default TTL. The value and error
    /// types are chosen by [`Builder::build`].
    pub fn builder(ttl: Duration) -> Builder {
        Builder::new(ttl)
    }
}

impl<T, E> TtlCell<T, E> {
    /// Creates a cell with the given TTL and no refresh-ahead,
    /// stale-if-error or backoff.
    pub fn new(ttl: Duration) -> Self {
        Builder::new(ttl).build()
    }

    /// The timing policy of this cell.
    pub fn config(&self) -> Config {
        self.inner.config
    }

    fn lock(&self) -> MutexGuard<'_, State<T, E>> {
        self.inner.lock()
    }

    fn now(&self) -> Duration {
        self.inner.clock.now()
    }

    /// Freshness of the current value.
    pub fn freshness(&self) -> Freshness {
        let now = self.now();
        let st = self.lock();
        self.inner.freshness_of(&st, now)
    }

    /// `true` while a loader is running.
    pub fn is_loading(&self) -> bool {
        self.lock().loading.is_some()
    }

    /// `true` if the value is missing, expired or inside the refresh-ahead
    /// window, i.e. the next [`get_with`](Self::get_with) would run the
    /// loader (ignoring error backoff). Handy to trigger a background refresh
    /// on your own runtime.
    pub fn refresh_due(&self) -> bool {
        !matches!(self.freshness(), Freshness::Fresh)
    }

    /// Time left until the current value expires (`None` if empty or
    /// already expired).
    pub fn time_to_live(&self) -> Option<Duration> {
        let now = self.now();
        let st = self.lock();
        st.entry
            .as_ref()
            .and_then(|e| e.expires_at.checked_sub(now))
            .filter(|d| !d.is_zero())
    }

    /// The most recent load error, if the last load failed.
    pub fn last_error(&self) -> Option<Arc<E>> {
        self.lock().last_error.as_ref().map(|(e, _)| Arc::clone(e))
    }

    /// Removes the current value. An in-flight load is not cancelled, but its
    /// result will not be stored (waiters will start a fresh load).
    pub fn invalidate(&self) {
        let mut st = self.lock();
        st.epoch += 1;
        st.entry = None;
        st.last_error = None;
    }

    /// Stores `value` with the default TTL, overriding any in-flight load.
    pub fn set(&self, value: T) {
        self.set_with_ttl(value, self.inner.config.ttl);
    }

    /// Stores `value` with a custom TTL, overriding any in-flight load.
    pub fn set_with_ttl(&self, value: T, ttl: Duration) {
        let now = self.now();
        let mut st = self.lock();
        st.epoch += 1;
        st.entry = Some(Entry {
            value,
            loaded_at: now,
            expires_at: now.saturating_add(ttl),
        });
        st.last_error = None;
    }
}

impl<T: Clone, E> TtlCell<T, E> {
    /// Returns the value if it has not expired, without loading.
    pub fn peek(&self) -> Option<T> {
        let now = self.now();
        let st = self.lock();
        st.entry
            .as_ref()
            .filter(|e| now < e.expires_at)
            .map(|e| e.value.clone())
    }

    /// Returns the value even if it is expired (but still inside the
    /// stale-if-error window), without loading.
    pub fn peek_stale(&self) -> Option<T> {
        let now = self.now();
        let st = self.lock();
        self.inner.stale_value(&st, now)
    }

    /// Returns the cached value, loading it with `loader` if it is missing,
    /// expired or due for refresh-ahead.
    ///
    /// The loader runs at most once at a time across all callers. Callers
    /// that arrive while a load is in progress either receive the
    /// still-valid current value immediately (refresh-ahead) or wait for the
    /// load and share its result.
    pub async fn get_with<F, Fut>(&self, loader: F) -> Result<T, Arc<E>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        self.run(false, || async move { loader().await.map(|v| (v, None)) })
            .await
    }

    /// Like [`get_with`](Self::get_with), but the loader also returns the
    /// lifetime of the value (e.g. an OAuth token's `expires_in`).
    pub async fn get_with_ttl<F, Fut>(&self, loader: F) -> Result<T, Arc<E>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(T, Duration), E>>,
    {
        self.run(false, || async move {
            loader().await.map(|(v, ttl)| (v, Some(ttl)))
        })
        .await
    }

    /// Forces a reload even if the value is fresh (ignoring error backoff).
    /// If a load is already running, waits for it instead of starting a
    /// second one.
    pub async fn refresh<F, Fut>(&self, loader: F) -> Result<T, Arc<E>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        self.run(true, || async move { loader().await.map(|v| (v, None)) })
            .await
    }

    async fn run<F, Fut>(&self, force: bool, loader: F) -> Result<T, Arc<E>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(T, Option<Duration>), E>>,
    {
        let mut loader = Some(loader);
        // `force` only applies until we observe one completed attempt.
        let mut force = force;
        loop {
            let action = {
                let now = self.now();
                let mut st = self.lock();
                self.inner.decide(&mut st, now, force)
            };
            match action {
                Action::Return(v) => return Ok(v),
                Action::Fail(e) => return Err(e),
                Action::Wait(attempt) => {
                    WaitFor {
                        inner: &self.inner,
                        attempt,
                        key: None,
                    }
                    .await;
                    let now = self.now();
                    let st = self.lock();
                    match &st.finished {
                        Some((id, Outcome::Loaded)) if *id == attempt => {
                            if let Some(e) = &st.entry {
                                return Ok(e.value.clone());
                            }
                        }
                        Some((id, Outcome::Failed(err))) if *id == attempt => {
                            let err = Arc::clone(err);
                            return self.inner.after_error(&st, now, err);
                        }
                        _ => {}
                    }
                    force = false;
                }
                Action::Lead { attempt, epoch } => {
                    let loader = loader
                        .take()
                        .expect("a call leads at most one load attempt");
                    let mut guard = LoadGuard {
                        inner: &self.inner,
                        attempt,
                        armed: true,
                    };
                    let result = loader().await;
                    guard.armed = false;
                    return self.inner.complete(attempt, epoch, result);
                }
            }
        }
    }
}

impl<T: Clone> TtlCell<T, Infallible> {
    /// Convenience for infallible loaders.
    ///
    /// ```
    /// # futures::executor::block_on(async {
    /// use std::time::Duration;
    /// let cell = ttlcell::TtlCell::new(Duration::from_secs(60));
    /// assert_eq!(cell.get_or_load(|| async { 42 }).await, 42);
    /// # });
    /// ```
    pub async fn get_or_load<F, Fut>(&self, loader: F) -> T
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = T>,
    {
        match self.get_with(|| async move { Ok(loader().await) }).await {
            Ok(v) => v,
            Err(e) => match *e {},
        }
    }
}

impl<T, E> Inner<T, E> {
    fn lock(&self) -> MutexGuard<'_, State<T, E>> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn freshness_of(&self, st: &State<T, E>, now: Duration) -> Freshness {
        match &st.entry {
            None => Freshness::Empty,
            Some(e) if now < e.refresh_at(self.config.refresh_ahead) => Freshness::Fresh,
            Some(e) if now < e.expires_at => Freshness::RefreshDue,
            Some(e) if now < e.expires_at.saturating_add(self.config.stale_if_error) => {
                Freshness::Stale
            }
            Some(_) => Freshness::Expired,
        }
    }

    fn in_backoff(&self, st: &State<T, E>, now: Duration) -> bool {
        match &st.last_error {
            Some((_, at)) => now < at.saturating_add(self.config.error_backoff),
            None => false,
        }
    }

    fn start(&self, st: &mut State<T, E>) -> Action<T, E> {
        let attempt = st.next_attempt;
        st.next_attempt += 1;
        st.loading = Some(attempt);
        Action::Lead {
            attempt,
            epoch: st.epoch,
        }
    }

    fn wake_all(st: &mut State<T, E>) -> Vec<Waker> {
        std::mem::take(&mut st.waiters).into_values().collect()
    }
}

impl<T: Clone, E> Inner<T, E> {
    fn stale_value(&self, st: &State<T, E>, now: Duration) -> Option<T> {
        st.entry
            .as_ref()
            .filter(|e| now < e.expires_at.saturating_add(self.config.stale_if_error))
            .map(|e| e.value.clone())
    }

    fn decide(&self, st: &mut State<T, E>, now: Duration, force: bool) -> Action<T, E> {
        if force {
            return match st.loading {
                Some(a) => Action::Wait(a),
                None => self.start(st),
            };
        }
        match self.freshness_of(st, now) {
            Freshness::Fresh => Action::Return(st.entry.as_ref().expect("fresh").value.clone()),
            Freshness::RefreshDue => {
                if st.loading.is_some() || self.in_backoff(st, now) {
                    Action::Return(st.entry.as_ref().expect("due").value.clone())
                } else {
                    self.start(st)
                }
            }
            Freshness::Empty | Freshness::Stale | Freshness::Expired => {
                if let Some(a) = st.loading {
                    Action::Wait(a)
                } else if self.in_backoff(st, now) {
                    match (self.stale_value(st, now), &st.last_error) {
                        (Some(v), _) => Action::Return(v),
                        (None, Some((e, _))) => Action::Fail(Arc::clone(e)),
                        (None, None) => self.start(st),
                    }
                } else {
                    self.start(st)
                }
            }
        }
    }

    /// What a caller gets after attempt failed with `err`.
    fn after_error(&self, st: &State<T, E>, now: Duration, err: Arc<E>) -> Result<T, Arc<E>> {
        match &st.entry {
            Some(e) if now < e.expires_at.saturating_add(self.config.stale_if_error) => {
                Ok(e.value.clone())
            }
            _ => Err(err),
        }
    }

    fn complete(
        &self,
        attempt: u64,
        epoch: u64,
        result: Result<(T, Option<Duration>), E>,
    ) -> Result<T, Arc<E>> {
        let now = self.clock.now();
        let mut st = self.lock();
        debug_assert_eq!(st.loading, Some(attempt));
        st.loading = None;
        let ret = match result {
            Ok((value, ttl)) => {
                if st.epoch == epoch {
                    let ttl = ttl.unwrap_or(self.config.ttl);
                    st.entry = Some(Entry {
                        value: value.clone(),
                        loaded_at: now,
                        expires_at: now.saturating_add(ttl),
                    });
                    st.last_error = None;
                    st.finished = Some((attempt, Outcome::Loaded));
                } else {
                    // `set`/`invalidate` happened meanwhile; don't clobber it.
                    st.finished = Some((attempt, Outcome::Aborted));
                }
                Ok(value)
            }
            Err(err) => {
                let err = Arc::new(err);
                st.last_error = Some((Arc::clone(&err), now));
                st.finished = Some((attempt, Outcome::Failed(Arc::clone(&err))));
                self.after_error(&st, now, err)
            }
        };
        let wakers = Self::wake_all(&mut st);
        drop(st);
        wakers.into_iter().for_each(Waker::wake);
        ret
    }
}

/// Marks an attempt as aborted if the leading future is dropped (cancelled
/// or panicked) before completing, and wakes waiters so one can take over.
struct LoadGuard<'a, T, E> {
    inner: &'a Inner<T, E>,
    attempt: u64,
    armed: bool,
}

impl<T, E> Drop for LoadGuard<'_, T, E> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut st = self.inner.lock();
        if st.loading == Some(self.attempt) {
            st.loading = None;
            st.finished = Some((self.attempt, Outcome::Aborted));
        }
        let wakers = Inner::wake_all(&mut st);
        drop(st);
        wakers.into_iter().for_each(Waker::wake);
    }
}

/// Resolves once `attempt` is no longer the running attempt.
struct WaitFor<'a, T, E> {
    inner: &'a Inner<T, E>,
    attempt: u64,
    key: Option<u64>,
}

impl<T, E> Future for WaitFor<'_, T, E> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let mut st = this.inner.lock();
        if st.loading != Some(this.attempt) {
            if let Some(key) = this.key.take() {
                st.waiters.remove(&key);
            }
            return Poll::Ready(());
        }
        let key = *this.key.get_or_insert_with(|| {
            let k = st.next_waiter;
            st.next_waiter += 1;
            k
        });
        match st.waiters.get_mut(&key) {
            Some(w) if w.will_wake(cx.waker()) => {}
            Some(w) => w.clone_from(cx.waker()),
            None => {
                st.waiters.insert(key, cx.waker().clone());
            }
        }
        Poll::Pending
    }
}

impl<T, E> Drop for WaitFor<'_, T, E> {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            self.inner.lock().waiters.remove(&key);
        }
    }
}

impl<T, E> fmt::Debug for TtlCell<T, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let freshness = self.freshness();
        f.debug_struct("TtlCell")
            .field("config", &self.inner.config)
            .field("freshness", &freshness)
            .field("loading", &self.is_loading())
            .finish_non_exhaustive()
    }
}
