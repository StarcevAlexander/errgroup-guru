#![deny(missing_docs)]

//! Go errgroup-style goroutine groups: spawn fallible tasks, keep the
//! first error, wait for all, with optional concurrency limits and a
//! scoped variant for borrowed environments.

use std::panic;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle, Scope, ScopedJoinHandle};

/// An owning group of fallible threads; `wait` joins them all and
/// returns the first error.
pub struct Group<E> {
    handles: Vec<JoinHandle<()>>,
    state: Arc<State<E>>,
    limit: Option<usize>,
}

/// A scoped group spawning tasks that may borrow from `'env`; joined
/// inside [`scope`].
pub struct ScopedGroup<'scope, 'env, E> {
    scope: &'scope Scope<'scope, 'env>,
    handles: Vec<ScopedJoinHandle<'scope, ()>>,
    state: Arc<State<E>>,
    limit: Option<usize>,
}

struct State<E> {
    error: Mutex<Option<E>>,
    active: Mutex<usize>,
    idle: Condvar,
}

impl<E> State<E> {
    fn new() -> Self {
        Self {
            error: Mutex::new(None),
            active: Mutex::new(0),
            idle: Condvar::new(),
        }
    }

    fn commit_error(&self, err: E) {
        let mut guard = self.error.lock().unwrap();
        if guard.is_none() {
            *guard = Some(err);
        }
    }

    fn take_error(&self) -> Option<E> {
        self.error.lock().unwrap().take()
    }

    fn acquire(&self, limit: usize) {
        let mut active = self.active.lock().unwrap();
        while *active >= limit {
            active = self.idle.wait(active).unwrap();
        }
        *active += 1;
    }

    fn try_acquire(&self, limit: usize) -> bool {
        let mut active = self.active.lock().unwrap();
        if *active >= limit {
            return false;
        }
        *active += 1;
        true
    }

    fn release(&self) {
        *self.active.lock().unwrap() -= 1;
        self.idle.notify_all();
    }
}

impl<E> Default for Group<E> {
    fn default() -> Self {
        Self::new()
    }
}

impl<E> Group<E> {
    /// An empty group with no concurrency limit.
    pub fn new() -> Self {
        Self {
            handles: Vec::new(),
            state: Arc::new(State::new()),
            limit: None,
        }
    }

    /// Caps the number of concurrently running tasks.
    pub fn set_limit(&mut self, limit: usize) {
        self.limit = Some(limit.max(1));
    }

    /// Number of spawned tasks.
    pub fn len(&self) -> usize {
        self.handles.len()
    }

    /// Whether no task was spawned.
    pub fn is_empty(&self) -> bool {
        self.handles.is_empty()
    }

    /// Joins every task; returns the first committed error, if any.
    pub fn wait(&mut self) -> Result<(), E> {
        for handle in self.handles.drain(..) {
            if let Err(payload) = handle.join() {
                panic::resume_unwind(payload);
            }
        }
        match self.state.take_error() {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

impl<E: Send + 'static> Group<E> {
    /// Spawns `f`, blocking when the limit is reached.
    pub fn go<F>(&mut self, f: F)
    where
        F: FnOnce() -> Result<(), E> + Send + 'static,
    {
        let limited = self.limit.is_some();
        let state = Arc::clone(&self.state);
        if limited {
            state.acquire(self.limit.unwrap());
        }
        self.handles.push(thread::spawn(move || {
            if let Err(err) = f() {
                state.commit_error(err);
            }
            if limited {
                state.release();
            }
        }));
    }

    /// Spawns `f` only if the limit has a free slot; `false` when full.
    pub fn try_go<F>(&mut self, f: F) -> bool
    where
        F: FnOnce() -> Result<(), E> + Send + 'static,
    {
        let Some(limit) = self.limit else {
            self.go(f);
            return true;
        };
        if !self.state.try_acquire(limit) {
            return false;
        }
        let state = Arc::clone(&self.state);
        self.handles.push(thread::spawn(move || {
            if let Err(err) = f() {
                state.commit_error(err);
            }
            state.release();
        }));
        true
    }
}

impl<'scope, 'env, E: Send + 'env> ScopedGroup<'scope, 'env, E> {
    fn new(scope: &'scope Scope<'scope, 'env>, state: &Arc<State<E>>) -> Self {
        Self {
            scope,
            handles: Vec::new(),
            state: Arc::clone(state),
            limit: None,
        }
    }

    /// Caps the number of concurrently running tasks.
    pub fn set_limit(&mut self, limit: usize) {
        self.limit = Some(limit.max(1));
    }

    /// Number of spawned tasks.
    pub fn len(&self) -> usize {
        self.handles.len()
    }

    /// Whether no task was spawned.
    pub fn is_empty(&self) -> bool {
        self.handles.is_empty()
    }

    /// Spawns `f` on the scoped group, blocking when the limit is reached.
    pub fn go<F>(&mut self, f: F)
    where
        F: FnOnce() -> Result<(), E> + Send + 'env,
    {
        let limited = self.limit.is_some();
        let state = Arc::clone(&self.state);
        if limited {
            state.acquire(self.limit.unwrap());
        }
        self.handles.push(self.scope.spawn(move || {
            if let Err(err) = f() {
                state.commit_error(err);
            }
            if limited {
                state.release();
            }
        }));
    }

    /// Spawns `f` only if the limit has a free slot; `false` when full.
    pub fn try_go<F>(&mut self, f: F) -> bool
    where
        F: FnOnce() -> Result<(), E> + Send + 'env,
    {
        let Some(limit) = self.limit else {
            self.go(f);
            return true;
        };
        if !self.state.try_acquire(limit) {
            return false;
        }
        let state = Arc::clone(&self.state);
        self.handles.push(self.scope.spawn(move || {
            if let Err(err) = f() {
                state.commit_error(err);
            }
            state.release();
        }));
        true
    }

    fn join_all(&mut self) {
        for handle in self.handles.drain(..) {
            if let Err(payload) = handle.join() {
                panic::resume_unwind(payload);
            }
        }
    }
}

/// Runs `f` with a scoped group; returns its value plus the group's
/// first error after all tasks join.
pub fn scope<'env, E, F, R>(f: F) -> (R, Result<(), E>)
where
    E: Send + 'env,
    for<'x> F: FnOnce(&mut ScopedGroup<'x, 'env, E>) -> R,
{
    let state = Arc::new(State::new());
    let mut result_slot: Option<R> = None;
    thread::scope(|s| {
        let mut group = ScopedGroup::new(s, &state);
        result_slot = Some(f(&mut group));
        group.join_all();
    });
    let result = match state.take_error() {
        Some(err) => Err(err),
        None => Ok(()),
    };
    (result_slot.unwrap(), result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    fn wait_until(mut condition: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !condition() {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for a peer task"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn all_tasks_complete() {
        let done = Arc::new(AtomicUsize::new(0));
        let mut group = Group::<String>::new();
        for _ in 0..8 {
            let done = Arc::clone(&done);
            group.go(move || {
                done.fetch_add(1, Ordering::Relaxed);
                Ok(())
            });
        }
        assert_eq!(group.len(), 8);
        assert!(group.wait().is_ok());
        assert_eq!(done.load(Ordering::Relaxed), 8);
    }

    #[test]
    fn first_error_is_returned() {
        let mut group = Group::<String>::new();
        let committed = Arc::clone(&group.state);
        group.go(|| Ok(()));
        group.go(|| Err(String::from("first failed")));
        group.go(move || {
            wait_until(|| committed.error.lock().unwrap().is_some());
            Err(String::from("second failed"))
        });
        assert_eq!(group.wait(), Err(String::from("first failed")));
    }

    #[test]
    fn limit_caps_concurrency() {
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let mut group = Group::<String>::new();
        group.set_limit(2);
        for _ in 0..6 {
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            group.go(move || {
                let current = active.fetch_add(1, Ordering::Relaxed) + 1;
                peak.fetch_max(current, Ordering::Relaxed);
                thread::sleep(Duration::from_millis(20));
                active.fetch_sub(1, Ordering::Relaxed);
                Ok(())
            });
        }
        assert!(group.wait().is_ok());
        assert!(peak.load(Ordering::Relaxed) <= 2);
    }

    #[test]
    fn tasks_run_concurrently() {
        let started = Arc::new(AtomicUsize::new(0));
        let mut group = Group::<String>::new();
        for _ in 0..4 {
            let started = Arc::clone(&started);
            group.go(move || {
                started.fetch_add(1, Ordering::Relaxed);
                let peers = Arc::clone(&started);
                wait_until(|| peers.load(Ordering::Relaxed) == 4);
                Ok(())
            });
        }
        assert!(group.wait().is_ok());
    }

    #[test]
    fn try_go_respects_limit() {
        let release = Arc::new(AtomicUsize::new(0));
        let mut group = Group::<String>::new();
        group.set_limit(1);
        let release_a = Arc::clone(&release);
        group.go(move || {
            wait_until(|| release_a.load(Ordering::Relaxed) != 0);
            Ok(())
        });
        let accepted = group.try_go(|| Ok(()));
        assert!(!accepted);
        release.store(1, Ordering::Relaxed);
        assert!(group.wait().is_ok());
        let accepted = group.try_go(|| Ok(()));
        assert!(accepted);
    }

    #[test]
    fn empty_group_waits_ok() {
        let mut group = Group::<String>::new();
        assert!(group.is_empty());
        assert!(group.wait().is_ok());
    }

    #[test]
    fn scoped_group_borrows_local_state() {
        let squares = Mutex::new(Vec::new());
        let sink = &squares;
        let ((), result) = scope(|g| {
            for i in 0..4u64 {
                g.go(move || {
                    sink.lock().unwrap().push(i * i);
                    if i == 3 {
                        Err(String::from("boom on 3"))
                    } else {
                        Ok(())
                    }
                });
            }
        });
        assert_eq!(result, Err(String::from("boom on 3")));
        let mut squares = squares.into_inner().unwrap();
        squares.sort_unstable();
        assert_eq!(squares, vec![0, 1, 4, 9]);
    }

    #[test]
    fn scoped_group_all_ok_and_limit() {
        let hits = Mutex::new(Vec::new());
        let sink = &hits;
        let (sum, result) = scope(|g: &mut ScopedGroup<'_, '_, String>| {
            g.set_limit(2);
            for i in 0..4u64 {
                g.go(move || {
                    sink.lock().unwrap().push(i);
                    Ok(())
                });
            }
        });
        assert!(result.is_ok());
        assert_eq!(sum, ());
        let mut collected = hits.lock().unwrap().clone();
        collected.sort();
        assert_eq!(collected, vec![0, 1, 2, 3]);
    }

    #[test]
    fn empty_scoped_group_is_ok() {
        let ((), result) = scope::<String, _, ()>(|_g| {});
        assert!(result.is_ok());
    }
}
