//! Telemetry observes attempted work without changing results or default behavior.
use super::*;

#[test]
fn diagnostics_are_opt_in_and_preserve_errors() {
    let before = snapshot()[Stage::LogSync as usize].1.calls;
    measure(Stage::LogSync, || ());
    assert_eq!(snapshot()[Stage::LogSync as usize].1.calls, before);
    set_enabled(true);
    let result: Result<(), &str> = measure(Stage::LogSync, || Err("injected"));
    set_enabled(false);
    assert_eq!(result, Err("injected"));
    let metric = &snapshot()[Stage::LogSync as usize].1;
    assert_eq!(metric.calls, before + 1);
    assert_eq!(metric.buckets.iter().sum::<u64>(), metric.calls);
}

#[test]
fn wal_sync_tag_reflects_activity_at_the_start_of_the_sync() {
    set_enabled(true);
    let active = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    track_snapshot_preparation(active.clone());
    let outside = Timer::start(Stage::BatchSync);
    active.store(true, std::sync::atomic::Ordering::Release);
    drop(outside);

    let during = Timer::start(Stage::BatchSync);
    active.store(false, std::sync::atomic::Ordering::Release);
    drop(during);
    let metrics = snapshot();
    let calls = |name| {
        metrics
            .iter()
            .find(|(stage, _)| *stage == name)
            .unwrap()
            .1
            .calls
    };
    assert_eq!(calls("batch_sync"), 2);
    assert_eq!(calls("batch_sync_during_snapshot_preparation"), 1);
    set_enabled(false);
}

#[test]
fn wal_span_reports_only_tagged_sync_and_can_read_the_completed_counter() {
    use std::{cell::RefCell, rc::Rc, time::Duration};

    set_enabled(true);
    let observed = Rc::new(RefCell::new(Vec::new()));
    let captured = observed.clone();
    trace_slow_wal_syncs(Duration::ZERO, move |start, elapsed| {
        let counters = snapshot();
        assert_eq!(
            counters
                .iter()
                .find(|(name, _)| *name == "batch_sync")
                .unwrap()
                .1
                .calls,
            1,
        );
        captured.borrow_mut().push((start, elapsed));
    });
    measure(Stage::BatchWrite, || ());
    assert!(observed.borrow().is_empty());
    measure(Stage::BatchSync, || ());
    assert_eq!(observed.borrow().len(), 1);
    set_enabled(false);
    measure(Stage::BatchSync, || ());
    assert_eq!(observed.borrow().len(), 1);
}

#[test]
fn wal_io_trace_includes_record_writes_and_data_syncs() {
    use std::{cell::RefCell, rc::Rc, time::Duration};

    set_enabled(true);
    let observed = Rc::new(RefCell::new(Vec::new()));
    let captured = observed.clone();
    trace_slow_wal_io(Duration::ZERO, move |stage, _, _| {
        captured.borrow_mut().push(stage as usize);
    });
    measure(Stage::BatchEncode, || ());
    measure(Stage::BatchWrite, || ());
    measure(Stage::BatchSync, || ());
    assert_eq!(
        *observed.borrow(),
        [Stage::BatchWrite as usize, Stage::BatchSync as usize]
    );
    set_enabled(false);
}
