use std::cell::RefCell;
use std::panic::AssertUnwindSafe;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::FutureExt;
use futures::channel::oneshot;
use futures::executor::{LocalPool, block_on};
use futures::task::LocalSpawnExt;
use ttlcell::{Freshness, ManualClock, TtlCell};

const SEC: Duration = Duration::from_secs(1);

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

type Cell = TtlCell<u32, String>;

fn cell(clock: &ManualClock, ttl: u64) -> Cell {
    TtlCell::builder(secs(ttl)).clock(clock.clone()).build()
}

/// Spawns `cell.get_with` on a local pool, with a loader that waits for a gate.
#[allow(clippy::type_complexity)]
fn spawn_gated(
    pool: &LocalPool,
    cell: &Cell,
    calls: &Rc<AtomicUsize>,
    gate: Rc<RefCell<Option<oneshot::Receiver<Result<u32, String>>>>>,
) -> Rc<RefCell<Option<Result<u32, Arc<String>>>>> {
    let out = Rc::new(RefCell::new(None));
    let (cell, calls, out2) = (cell.clone(), Rc::clone(calls), Rc::clone(&out));
    pool.spawner()
        .spawn_local(async move {
            let r = cell
                .get_with(|| async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    let rx = gate.borrow_mut().take().expect("loader called twice");
                    rx.await.unwrap()
                })
                .await;
            *out2.borrow_mut() = Some(r);
        })
        .unwrap();
    out
}

#[test]
fn loads_once_then_serves_cached_value() {
    let clock = ManualClock::new();
    let c = cell(&clock, 10);
    let calls = AtomicUsize::new(0);
    for _ in 0..5 {
        let v = block_on(c.get_with(|| async {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(7)
        }));
        assert_eq!(v.unwrap(), 7);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(c.peek(), Some(7));
    assert_eq!(c.freshness(), Freshness::Fresh);
}

#[test]
fn reloads_after_ttl() {
    let clock = ManualClock::new();
    let c = cell(&clock, 10);
    assert_eq!(block_on(c.get_with(|| async { Ok(1) })).unwrap(), 1);
    clock.advance(secs(9));
    assert_eq!(block_on(c.get_with(|| async { Ok(2) })).unwrap(), 1);
    clock.advance(SEC);
    assert_eq!(c.freshness(), Freshness::Expired);
    assert_eq!(c.peek(), None);
    assert_eq!(block_on(c.get_with(|| async { Ok(2) })).unwrap(), 2);
}

#[test]
fn concurrent_callers_share_one_load() {
    let clock = ManualClock::new();
    let c = cell(&clock, 10);
    let mut pool = LocalPool::new();
    let calls = Rc::new(AtomicUsize::new(0));
    let (tx, rx) = oneshot::channel();
    let gate = Rc::new(RefCell::new(Some(rx)));
    let outs: Vec<_> = (0..20)
        .map(|_| spawn_gated(&pool, &c, &calls, Rc::clone(&gate)))
        .collect();
    pool.run_until_stalled();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(c.is_loading());
    assert!(outs.iter().all(|o| o.borrow().is_none()));
    tx.send(Ok(99)).unwrap();
    pool.run();
    assert!(!c.is_loading());
    for o in outs {
        assert_eq!(o.borrow_mut().take().unwrap().unwrap(), 99);
    }
}

#[test]
fn errors_are_shared_with_waiters() {
    let clock = ManualClock::new();
    let c = cell(&clock, 10);
    let mut pool = LocalPool::new();
    let calls = Rc::new(AtomicUsize::new(0));
    let (tx, rx) = oneshot::channel();
    let gate = Rc::new(RefCell::new(Some(rx)));
    let outs: Vec<_> = (0..5)
        .map(|_| spawn_gated(&pool, &c, &calls, Rc::clone(&gate)))
        .collect();
    pool.run_until_stalled();
    tx.send(Err("boom".into())).unwrap();
    pool.run();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let errs: Vec<Arc<String>> = outs
        .iter()
        .map(|o| o.borrow_mut().take().unwrap().unwrap_err())
        .collect();
    assert!(errs.iter().all(|e| Arc::ptr_eq(e, &errs[0])));
    assert_eq!(errs[0].as_str(), "boom");
    assert_eq!(c.last_error().unwrap().as_str(), "boom");
    assert_eq!(c.freshness(), Freshness::Empty);
}

#[test]
fn refresh_ahead_serves_current_value_while_refreshing() {
    let clock = ManualClock::new();
    let c: Cell = TtlCell::builder(secs(10))
        .refresh_ahead(secs(3))
        .clock(clock.clone())
        .build();
    block_on(c.get_with(|| async { Ok(1) })).unwrap();
    clock.advance(secs(6));
    assert_eq!(c.freshness(), Freshness::Fresh);
    assert!(!c.refresh_due());
    clock.advance(secs(1));
    assert_eq!(c.freshness(), Freshness::RefreshDue);
    assert!(c.refresh_due());

    let mut pool = LocalPool::new();
    let calls = Rc::new(AtomicUsize::new(0));
    let (tx, rx) = oneshot::channel();
    let gate = Rc::new(RefCell::new(Some(rx)));
    let leader = spawn_gated(&pool, &c, &calls, Rc::clone(&gate));
    pool.run_until_stalled();
    assert!(c.is_loading());
    // Others get the old (still valid) value immediately, without loading.
    let others: Vec<_> = (0..3)
        .map(|_| spawn_gated(&pool, &c, &calls, Rc::clone(&gate)))
        .collect();
    pool.run_until_stalled();
    for o in &others {
        assert_eq!(o.borrow_mut().take().unwrap().unwrap(), 1);
    }
    assert!(leader.borrow().is_none());
    tx.send(Ok(2)).unwrap();
    pool.run();
    assert_eq!(leader.borrow_mut().take().unwrap().unwrap(), 2);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(c.peek(), Some(2));
    assert_eq!(c.time_to_live(), Some(secs(10)));
}

#[test]
fn failed_refresh_ahead_keeps_valid_value() {
    let clock = ManualClock::new();
    let c: Cell = TtlCell::builder(secs(10))
        .refresh_ahead(secs(5))
        .clock(clock.clone())
        .build();
    block_on(c.get_with(|| async { Ok(1) })).unwrap();
    clock.advance(secs(6));
    let v = block_on(c.get_with(|| async { Err("down".to_string()) }));
    assert_eq!(v.unwrap(), 1);
    assert_eq!(c.last_error().unwrap().as_str(), "down");
    // Next call retries (no backoff configured) and succeeds.
    assert_eq!(block_on(c.get_with(|| async { Ok(3) })).unwrap(), 3);
    assert!(c.last_error().is_none());
}

#[test]
fn stale_if_error_serves_expired_value_within_window() {
    let clock = ManualClock::new();
    let c: Cell = TtlCell::builder(secs(10))
        .stale_if_error(secs(5))
        .clock(clock.clone())
        .build();
    block_on(c.get_with(|| async { Ok(1) })).unwrap();
    clock.advance(secs(12));
    assert_eq!(c.freshness(), Freshness::Stale);
    assert_eq!(c.peek(), None);
    assert_eq!(c.peek_stale(), Some(1));
    let v = block_on(c.get_with(|| async { Err("down".to_string()) }));
    assert_eq!(v.unwrap(), 1);
    clock.advance(secs(3));
    assert_eq!(c.freshness(), Freshness::Expired);
    assert_eq!(c.peek_stale(), None);
    let v = block_on(c.get_with(|| async { Err("still down".to_string()) }));
    assert_eq!(v.unwrap_err().as_str(), "still down");
}

#[test]
fn stale_value_is_not_served_when_load_succeeds() {
    let clock = ManualClock::new();
    let c: Cell = TtlCell::builder(secs(10))
        .stale_if_error(secs(100))
        .clock(clock.clone())
        .build();
    block_on(c.get_with(|| async { Ok(1) })).unwrap();
    clock.advance(secs(11));
    assert_eq!(block_on(c.get_with(|| async { Ok(2) })).unwrap(), 2);
}

#[test]
fn error_backoff_prevents_hammering() {
    let clock = ManualClock::new();
    let c: Cell = TtlCell::builder(secs(10))
        .error_backoff(secs(2))
        .clock(clock.clone())
        .build();
    let calls = AtomicUsize::new(0);
    let fail = || async {
        calls.fetch_add(1, Ordering::SeqCst);
        Err::<u32, _>("down".to_string())
    };
    assert!(block_on(c.get_with(fail)).is_err());
    assert!(block_on(c.get_with(fail)).is_err());
    clock.advance(SEC);
    assert_eq!(block_on(c.get_with(fail)).unwrap_err().as_str(), "down");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    clock.advance(SEC);
    assert!(block_on(c.get_with(fail)).is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    // `refresh` ignores backoff.
    assert_eq!(block_on(c.refresh(|| async { Ok(5) })).unwrap(), 5);
}

#[test]
fn error_backoff_with_stale_value_serves_stale() {
    let clock = ManualClock::new();
    let c: Cell = TtlCell::builder(secs(10))
        .stale_if_error(secs(30))
        .error_backoff(secs(5))
        .clock(clock.clone())
        .build();
    block_on(c.get_with(|| async { Ok(1) })).unwrap();
    clock.advance(secs(10));
    let calls = AtomicUsize::new(0);
    let fail = || async {
        calls.fetch_add(1, Ordering::SeqCst);
        Err::<u32, _>("down".to_string())
    };
    assert_eq!(block_on(c.get_with(fail)).unwrap(), 1);
    assert_eq!(block_on(c.get_with(fail)).unwrap(), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    clock.advance(secs(5));
    assert_eq!(block_on(c.get_with(fail)).unwrap(), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn error_backoff_in_refresh_ahead_window() {
    let clock = ManualClock::new();
    let c: Cell = TtlCell::builder(secs(10))
        .refresh_ahead(secs(5))
        .error_backoff(secs(2))
        .clock(clock.clone())
        .build();
    block_on(c.get_with(|| async { Ok(1) })).unwrap();
    clock.advance(secs(5));
    let calls = AtomicUsize::new(0);
    let fail = || async {
        calls.fetch_add(1, Ordering::SeqCst);
        Err::<u32, _>("down".to_string())
    };
    for _ in 0..3 {
        assert_eq!(block_on(c.get_with(fail)).unwrap(), 1);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn per_value_ttl() {
    let clock = ManualClock::new();
    let c = cell(&clock, 100);
    let v = block_on(c.get_with_ttl(|| async { Ok((1, secs(3))) })).unwrap();
    assert_eq!(v, 1);
    assert_eq!(c.time_to_live(), Some(secs(3)));
    clock.advance(secs(3));
    assert_eq!(c.time_to_live(), None);
    assert_eq!(
        block_on(c.get_with_ttl(|| async { Ok((2, secs(1))) })).unwrap(),
        2
    );
}

#[test]
fn per_value_ttl_shorter_than_refresh_ahead() {
    let clock = ManualClock::new();
    let c: Cell = TtlCell::builder(secs(100))
        .refresh_ahead(secs(30))
        .clock(clock.clone())
        .build();
    block_on(c.get_with_ttl(|| async { Ok((1, secs(10))) })).unwrap();
    // Refresh point is clamped to load time: always due, but still valid.
    assert_eq!(c.freshness(), Freshness::RefreshDue);
    assert_eq!(c.peek(), Some(1));
}

#[test]
fn cancelled_leader_hands_over_to_waiter() {
    let clock = ManualClock::new();
    let c = cell(&clock, 10);
    let mut pool = LocalPool::new();
    let calls = Rc::new(AtomicUsize::new(0));

    // Leader whose loader never finishes; we drop it via a remote handle.
    let (leader, handle) = {
        let c = c.clone();
        let calls = Rc::clone(&calls);
        async move {
            c.get_with(|| async move {
                calls.fetch_add(1, Ordering::SeqCst);
                futures::future::pending::<Result<u32, String>>().await
            })
            .await
        }
        .remote_handle()
    };
    pool.spawner().spawn_local(leader).unwrap();
    pool.run_until_stalled();
    assert!(c.is_loading());

    let (tx, rx) = oneshot::channel();
    let follower = spawn_gated(&pool, &c, &calls, Rc::new(RefCell::new(Some(rx))));
    pool.run_until_stalled();
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    drop(handle); // cancels the leader
    pool.run_until_stalled();
    assert_eq!(calls.load(Ordering::SeqCst), 2, "follower took over");
    tx.send(Ok(5)).unwrap();
    pool.run();
    assert_eq!(follower.borrow_mut().take().unwrap().unwrap(), 5);
    assert_eq!(c.peek(), Some(5));
}

#[test]
fn panicking_loader_does_not_wedge_the_cell() {
    let clock = ManualClock::new();
    let c = cell(&clock, 10);
    let r = block_on(
        AssertUnwindSafe(c.get_with(|| async { panic!("loader panicked") })).catch_unwind(),
    );
    assert!(r.is_err());
    assert!(!c.is_loading());
    assert_eq!(block_on(c.get_with(|| async { Ok(1) })).unwrap(), 1);
}

#[test]
fn invalidate_discards_in_flight_result() {
    let clock = ManualClock::new();
    let c = cell(&clock, 10);
    let mut pool = LocalPool::new();
    let calls = Rc::new(AtomicUsize::new(0));
    let (tx1, rx1) = oneshot::channel();
    let leader = spawn_gated(&pool, &c, &calls, Rc::new(RefCell::new(Some(rx1))));
    pool.run_until_stalled();
    let (tx2, rx2) = oneshot::channel();
    let follower = spawn_gated(&pool, &c, &calls, Rc::new(RefCell::new(Some(rx2))));
    pool.run_until_stalled();

    c.invalidate();
    tx1.send(Ok(1)).unwrap();
    pool.run_until_stalled();
    // The leader's caller still gets what it loaded...
    assert_eq!(leader.borrow_mut().take().unwrap().unwrap(), 1);
    // ...but it was not stored, so the follower starts a fresh load.
    assert_eq!(c.peek(), None);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    tx2.send(Ok(2)).unwrap();
    pool.run();
    assert_eq!(follower.borrow_mut().take().unwrap().unwrap(), 2);
    assert_eq!(c.peek(), Some(2));
}

#[test]
fn set_overrides_in_flight_load_and_wakes_waiters() {
    let clock = ManualClock::new();
    let c = cell(&clock, 10);
    let mut pool = LocalPool::new();
    let calls = Rc::new(AtomicUsize::new(0));
    let (tx, rx) = oneshot::channel();
    let gate = Rc::new(RefCell::new(Some(rx)));
    let leader = spawn_gated(&pool, &c, &calls, Rc::clone(&gate));
    let follower = spawn_gated(&pool, &c, &calls, Rc::clone(&gate));
    pool.run_until_stalled();
    c.set(42);
    tx.send(Ok(1)).unwrap();
    pool.run();
    assert_eq!(leader.borrow_mut().take().unwrap().unwrap(), 1);
    assert_eq!(follower.borrow_mut().take().unwrap().unwrap(), 42);
    assert_eq!(c.peek(), Some(42));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn set_with_ttl_and_invalidate() {
    let clock = ManualClock::new();
    let c = cell(&clock, 10);
    assert_eq!(c.freshness(), Freshness::Empty);
    c.set_with_ttl(3, secs(2));
    assert_eq!(c.peek(), Some(3));
    assert_eq!(c.time_to_live(), Some(secs(2)));
    clock.advance(secs(2));
    assert_eq!(c.peek(), None);
    c.set(4);
    assert_eq!(c.time_to_live(), Some(secs(10)));
    c.invalidate();
    assert_eq!(c.peek(), None);
    assert_eq!(c.freshness(), Freshness::Empty);
}

#[test]
fn refresh_forces_reload_and_dedupes() {
    let clock = ManualClock::new();
    let c = cell(&clock, 10);
    block_on(c.get_with(|| async { Ok(1) })).unwrap();
    assert_eq!(block_on(c.refresh(|| async { Ok(2) })).unwrap(), 2);
    assert_eq!(c.peek(), Some(2));

    let mut pool = LocalPool::new();
    let calls = Rc::new(AtomicUsize::new(0));
    let (tx, rx) = oneshot::channel();
    let leader = {
        let c = c.clone();
        let calls = Rc::clone(&calls);
        let out = Rc::new(RefCell::new(None));
        let out2 = Rc::clone(&out);
        pool.spawner()
            .spawn_local(async move {
                let r = c
                    .refresh(|| async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        rx.await.unwrap()
                    })
                    .await;
                *out2.borrow_mut() = Some(r);
            })
            .unwrap();
        out
    };
    pool.run_until_stalled();
    let second = {
        let c = c.clone();
        let calls = Rc::clone(&calls);
        let out = Rc::new(RefCell::new(None));
        let out2 = Rc::clone(&out);
        pool.spawner()
            .spawn_local(async move {
                let r = c
                    .refresh(|| async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        Ok(100)
                    })
                    .await;
                *out2.borrow_mut() = Some(r);
            })
            .unwrap();
        out
    };
    pool.run_until_stalled();
    tx.send(Ok(3)).unwrap();
    pool.run();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(leader.borrow_mut().take().unwrap().unwrap(), 3);
    assert_eq!(second.borrow_mut().take().unwrap().unwrap(), 3);
}

#[test]
fn get_or_load_infallible() {
    let c: TtlCell<&'static str> = TtlCell::new(secs(60));
    assert_eq!(block_on(c.get_or_load(|| async { "hi" })), "hi");
    assert_eq!(block_on(c.get_or_load(|| async { "other" })), "hi");
}

#[test]
fn clones_share_state() {
    let clock = ManualClock::new();
    let a = cell(&clock, 10);
    let b = a.clone();
    block_on(a.get_with(|| async { Ok(8) })).unwrap();
    assert_eq!(b.peek(), Some(8));
    b.invalidate();
    assert_eq!(a.peek(), None);
}

#[test]
fn closure_clock_and_config() {
    let ticks = Arc::new(AtomicUsize::new(0));
    let t = Arc::clone(&ticks);
    let c: Cell = TtlCell::builder(secs(5))
        .refresh_ahead(SEC)
        .stale_if_error(secs(2))
        .error_backoff(secs(3))
        .clock(move || Duration::from_secs(t.load(Ordering::SeqCst) as u64))
        .build();
    let cfg = c.config();
    assert_eq!(
        (
            cfg.ttl,
            cfg.refresh_ahead,
            cfg.stale_if_error,
            cfg.error_backoff
        ),
        (secs(5), SEC, secs(2), secs(3))
    );
    block_on(c.get_with(|| async { Ok(1) })).unwrap();
    ticks.store(5, Ordering::SeqCst);
    assert_eq!(c.peek(), None);
    assert!(format!("{c:?}").contains("Stale"));
}

#[test]
fn multithreaded_single_flight() {
    use futures::executor::ThreadPool;
    let pool = ThreadPool::builder().pool_size(8).create().unwrap();
    let c: TtlCell<u64, String> = TtlCell::new(secs(60));
    let calls = Arc::new(AtomicUsize::new(0));
    let handles: Vec<_> = (0..64)
        .map(|_| {
            let c = c.clone();
            let calls = Arc::clone(&calls);
            let (fut, handle) = async move {
                c.get_with(|| async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    std::thread::sleep(Duration::from_millis(50));
                    Ok(77)
                })
                .await
            }
            .remote_handle();
            pool.spawn_ok(fut);
            handle
        })
        .collect();
    let results = block_on(futures::future::join_all(handles));
    assert!(results.into_iter().all(|r| r.unwrap() == 77));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn futures_are_send_and_cell_is_sync() {
    fn assert_send<T: Send>(_: &T) {}
    fn assert_sync<T: Send + Sync>() {}
    assert_sync::<TtlCell<String, std::io::Error>>();
    let c: TtlCell<String, std::io::Error> = TtlCell::new(SEC);
    let fut = c.get_with(|| async { Ok(String::new()) });
    assert_send(&fut);
}

#[test]
fn manual_clock_rejects_going_backwards() {
    let clock = ManualClock::new();
    clock.set(secs(5));
    let r = std::panic::catch_unwind(|| clock.set(secs(1)));
    assert!(r.is_err());
    clock.advance(Duration::MAX);
    assert!(format!("{clock:?}").contains("ManualClock"));
}
