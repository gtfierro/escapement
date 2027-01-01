//! Pausing a template (`docs/freshness.md`, "Pausing"): once the epoch
//! that applies the pause commits, nothing of the template is evaluated,
//! writes go on being accepted, and the paused instances' frontiers move
//! back over what they dirty. A resume lets the build passes bring them,
//! and their readers, to where a store built from the start would be.
//!
//! The functions are the recomputation tests' ([`super::recompute`]): they
//! record every window evaluated, and a gate holds one evaluation.

use super::recompute::{Probe, a, built, chain, drain, id, numbers, ones, open, small};
use crate::common::fixture::{Builder, activate, put, write};
use crate::common::settings;
use escapement::geometry::{Interval, Window};
use escapement::plan::{InstanceId, Plan, RoleSpec};
use escapement::{Engine, Error, InstanceState, PauseState, Reason, Receipt, RecomputationState};
use std::path::Path;
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(60);

fn pause(engine: &Engine, name: &str, template: &str) -> Receipt {
    engine.pause(id(name), template).unwrap()
}

fn resume(engine: &Engine, name: &str, template: &str) -> Receipt {
    engine.resume(id(name), template).unwrap()
}

/// Why `stream`'s instance is behind, at the latest epoch.
fn reason(engine: &Engine, stream: &str) -> Option<Reason> {
    let found = engine.snapshot().describe(Some(&[stream])).unwrap();
    found[0].behind.as_ref().map(|b| b.reason.clone())
}

/// `out` and `top` as a new store with the same writes and `plan` builds
/// them: what a resumed store must come to.
fn fresh(writes: &[Vec<escapement::series::Row>], plan: Plan) -> [Vec<(i64, f64)>; 2] {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = open(dir.path(), &probe, settings(true));
    for (n, rows) in writes.iter().enumerate() {
        write(&engine, &format!("w{n}"), rows.clone());
    }
    activate(&engine, "p", plan);
    drain(&engine);
    let found = [numbers(&engine, "out"), numbers(&engine, "top")];
    engine.close(true).unwrap();
    found
}

fn outputs(engine: &Engine) -> [Vec<(i64, f64)>; 2] {
    [numbers(engine, "out"), numbers(engine, "top")]
}

/// Admission checks the template against the plan the requests before it
/// leave; a repeated pause or a resume of what is not paused changes
/// nothing; the status follows the epochs that apply them.
#[test]
fn pause_and_resume_are_checked_and_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = built(dir.path(), &probe, settings(true), 30);
    match engine.pause(id("nope"), "missing") {
        Err(Error::Refused(why)) => assert!(why.contains("\"missing\""), "{why}"),
        other => panic!("not refused: {other:?}"),
    }
    // A resume of a template that is not paused is accepted and does
    // nothing.
    resume(&engine, "r0", "t");
    drain(&engine);
    assert!(engine.pauses().is_empty());
    let first = pause(&engine, "p1", "t");
    // Admitted, not applied: no pause yet.
    assert!(engine.pauses().is_empty());
    engine.step().unwrap();
    let applied = engine.snapshot_applied(first, TIMEOUT).unwrap().epoch();
    let status = engine.pauses()["t"];
    assert_eq!((status.since, status.state), (applied, PauseState::Paused));
    pause(&engine, "p2", "t");
    drain(&engine);
    assert_eq!(engine.pauses()["t"].since, applied, "paused twice");
    assert_eq!(
        engine.wait_paused("t", Duration::ZERO).unwrap().since,
        applied
    );
    // A template that the plan admitted before it will add is accepted.
    let v = Builder(chain())
        .template(
            "v",
            "sum",
            Window::buckets(0, 10).unwrap(),
            &[("x", RoleSpec::span(0, 0))],
            &["p"],
        )
        .instance("v", "c", &[("p", "other")], &[("x", "src")])
        .build();
    activate(&engine, "with-v", v);
    pause(&engine, "pv", "v");
    resume(&engine, "r1", "t");
    drain(&engine);
    assert_eq!(engine.pauses().keys().collect::<Vec<_>>(), ["v"]);
    match engine.wait_paused("t", Duration::ZERO) {
        Err(Error::NotFound(_)) => {}
        other => panic!("t is not paused: {other:?}"),
    }
    engine.close(true).unwrap();
}

/// While paused, writes are accepted and nothing of the template, or of
/// its reader, is evaluated; `describe` says why. Late corrections before
/// the frontier, and one reversed while paused, are all brought on resume,
/// and the outputs come to what a store built from the start holds, with
/// each dirty window evaluated once.
#[test]
fn a_paused_template_evaluates_nothing_until_resumed() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = built(dir.path(), &probe, settings(true), 100);
    let before = outputs(&engine);
    pause(&engine, "p", "t");
    drain(&engine);
    let writes = [
        // New readings past the end, a correction far before them, and one
        // made and reversed.
        (100..120).map(|t| put("src", t, 1.)).collect::<Vec<_>>(),
        vec![put("src", 5, 3.)],
        vec![put("src", 55, 4.)],
        vec![put("src", 55, 1.)],
    ];
    for (n, rows) in writes.iter().enumerate() {
        write(&engine, &format!("late{n}"), rows.clone());
        drain(&engine);
    }
    assert_eq!(
        probe.take("t/a"),
        Vec::<i64>::new(),
        "evaluated while paused"
    );
    assert_eq!(probe.take("u/b"), Vec::<i64>::new(), "reader evaluated");
    assert_eq!(outputs(&engine), before, "outputs moved while paused");
    // The sources hold every write.
    let src = numbers(&engine, "src");
    assert_eq!(src.len(), 120);
    assert_eq!(src[5], (5, 3.));
    match reason(&engine, "out") {
        Some(Reason::Paused { .. }) => {}
        other => panic!("out: {other:?}"),
    }
    match reason(&engine, "top") {
        Some(Reason::Held { by }) => assert_eq!(by, vec![a()]),
        other => panic!("top: {other:?}"),
    }

    resume(&engine, "r", "t");
    drain(&engine);
    let mut all = vec![ones(100)];
    all.extend(writes.iter().cloned());
    assert_eq!(outputs(&engine), fresh(&all, chain()));
    // Bucket 0 for the correction, bucket 50 for the reversed one, and the
    // two new buckets: each once.
    assert_eq!(probe.take("t/a"), vec![0, 50, 100, 110]);
    // The reader evaluates where `out` changed: bucket 50 came back the
    // same.
    assert_eq!(probe.take("u/b"), vec![0, 100, 110]);
    assert_eq!(reason(&engine, "out"), None);
    assert_eq!(reason(&engine, "top"), None);
    engine.close(true).unwrap();
}

/// A pause applied during a build takes effect once the pass evaluating
/// the template publishes: until then it is `Pausing`; after it, no new
/// evaluation of the template starts, though its recomputation has work
/// left, which then reads as paused, not failed. An unrelated template's
/// work in the same request goes on. Resume finishes it.
#[test]
fn a_pause_during_a_build_waits_for_the_pass_in_flight() {
    let c = InstanceId::new("v", "c");
    let plan = Builder(chain())
        .template(
            "v",
            "sum",
            Window::buckets(0, 10).unwrap(),
            &[("x", RoleSpec::span(0, 0))],
            &["p"],
        )
        .instance("v", "c", &[("p", "other")], &[("x", "src")])
        .build();
    let mut threaded = small();
    threaded.manual = false;
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = open(dir.path(), &probe, threaded);
    write(&engine, "w", ones(200));
    let done = activate(&engine, "p", plan);
    engine.snapshot_built(done, TIMEOUT).unwrap();
    probe.clear();
    probe.offset(1.);
    probe.hold("t/a", 50);
    let r = engine
        .recompute(id("r"), [a(), c.clone()].into(), None)
        .unwrap();
    probe.wait_held();
    // The build pass evaluating `t/a` at 50 is in flight.
    let paused = pause(&engine, "p", "t");
    engine.snapshot_applied(paused, TIMEOUT).unwrap();
    assert_eq!(engine.pauses()["t"].state, PauseState::Pausing);
    assert!(matches!(
        engine.wait_paused("t", Duration::from_millis(50)),
        Err(Error::Timeout)
    ));
    probe.release();
    let status = engine.wait_paused("t", TIMEOUT).unwrap();
    assert_eq!(status.state, PauseState::Paused);
    // Writes still go through, and the request's other instance finishes.
    let more = write(&engine, "more", vec![put("src", 300, 1.)]);
    engine.snapshot_built(more, TIMEOUT).unwrap();
    let seen = probe.take("t/a");
    let at = |engine: &Engine| {
        let s = engine.recomputation(&id("r")).unwrap();
        (s.state, s.instances[&a()].state, s.instances[&c].state)
    };
    assert_eq!(
        at(&engine),
        (
            RecomputationState::Pending,
            InstanceState::Paused,
            InstanceState::Complete
        )
    );
    // Nothing more of `t/a` starts while paused.
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(probe.take("t/a"), Vec::<i64>::new(), "after {seen:?}");
    let _ = r;
    resume(&engine, "resume", "t");
    let finished = engine.wait_recomputation(&id("r"), TIMEOUT).unwrap();
    assert_eq!(finished.state, RecomputationState::Complete);
    let after = write(&engine, "after", vec![put("src", 301, 1.)]);
    engine.snapshot_built(after, TIMEOUT).unwrap();
    // Every window of `out` under the new code: a sum of ten ones, plus 1.
    let out = numbers(&engine, "out");
    assert!(
        out.iter().filter(|(t, _)| *t < 200).all(|(_, x)| *x == 11.),
        "{out:?}"
    );
    engine.close(true).unwrap();
}

/// A pause survives closing and reopening, with a recomputation admitted
/// while paused, and the reopened engine evaluates nothing of the template
/// before the resume; then a process
/// that exits while the template is paused leaves the pause in place.
#[test]
fn a_pause_survives_reopening() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = built(dir.path(), &probe, settings(true), 50);
    let receipt = pause(&engine, "p", "t");
    engine.step().unwrap();
    let applied = engine.snapshot_applied(receipt, TIMEOUT).unwrap().epoch();
    write(&engine, "late", vec![put("src", 3, 2.)]);
    // A recomputation admitted while paused waits, and is kept.
    let ranges = Some(vec![Interval::new(0, 20)]);
    engine.recompute(id("rq"), [a()].into(), ranges).unwrap();
    drain(&engine);
    let waiting = |engine: &Engine| {
        let status = engine.recomputation(&id("rq")).unwrap();
        (status.state, status.instances[&a()].state)
    };
    assert_eq!(
        waiting(&engine),
        (RecomputationState::Pending, InstanceState::Paused)
    );
    engine.close(true).unwrap();
    let engine = open(dir.path(), &probe, settings(true));
    assert_eq!(engine.pauses()["t"].since, applied);
    assert_eq!(
        waiting(&engine),
        (RecomputationState::Pending, InstanceState::Paused)
    );
    write(&engine, "later", vec![put("src", 13, 2.)]);
    drain(&engine);
    assert_eq!(probe.take("t/a"), Vec::<i64>::new());
    resume(&engine, "r", "t");
    drain(&engine);
    // The writes and the request want the same windows: each runs once.
    assert_eq!(probe.take("t/a"), vec![0, 10]);
    assert_eq!(
        engine.recomputation(&id("rq")).unwrap().state,
        RecomputationState::Complete
    );
    let all = vec![ones(50), vec![put("src", 3, 2.)], vec![put("src", 13, 2.)]];
    assert_eq!(outputs(&engine), fresh(&all, chain()));
    engine.close(true).unwrap();
}

/// The process of [`a_pause_survives_process_exit`]: opens the store at
/// `PAUSE_PATH`, writes, and exits without closing while the evaluator's
/// threads run.
#[test]
fn pause_exit_worker() {
    let Some(path) = std::env::var_os("ESCAPEMENT_PAUSE_PATH") else {
        return;
    };
    let probe = Probe::default();
    let mut threaded = small();
    threaded.manual = false;
    let engine = open(Path::new(&path), &probe, threaded);
    let w = write(&engine, "in-child", vec![put("src", 23, 5.)]);
    engine.snapshot_after(w, TIMEOUT).unwrap();
    assert_eq!(probe.take("t/a"), Vec::<i64>::new());
    crate::common::exit_now(75);
}

/// A process killed with the template paused, after writes it accepted,
/// leaves a store that reopens paused, with the writes kept.
#[test]
fn a_pause_survives_process_exit() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = built(dir.path(), &probe, settings(true), 50);
    pause(&engine, "p", "t");
    drain(&engine);
    engine.close(true).unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "engine::pause::pause_exit_worker"])
        .env("ESCAPEMENT_PAUSE_PATH", dir.path())
        .output()
        .unwrap();
    assert_eq!(
        child.status.code(),
        Some(75),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let engine = open(dir.path(), &probe, settings(true));
    assert!(engine.pauses().contains_key("t"));
    drain(&engine);
    assert_eq!(probe.take("t/a"), Vec::<i64>::new());
    resume(&engine, "r", "t");
    drain(&engine);
    assert_eq!(probe.take("t/a"), vec![20]);
    let all = vec![ones(50), vec![put("src", 23, 5.)]];
    assert_eq!(outputs(&engine), fresh(&all, chain()));
    engine.close(true).unwrap();
}

/// `t` redefined (a max, not a sum), rebound to a new scope with a new
/// instance, and given a narrower activity bound, all while paused: still
/// paused, nothing evaluated, nothing retracted. On resume the store comes
/// to what the last plan builds from the start.
#[test]
fn plan_changes_keep_the_pause() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = built(dir.path(), &probe, settings(true), 60);
    let before = outputs(&engine);
    pause(&engine, "p", "t");
    drain(&engine);
    let redefined = |plan: Plan| {
        let mut plan = plan;
        let function = &mut plan.templates.get_mut("t").unwrap().function;
        function.name = "max".into();
        function.digest = "max-1".into();
        plan
    };
    activate(&engine, "max", redefined(chain()));
    drain(&engine);
    // A new instance of the paused template, in a new scope.
    let wider = Builder(redefined(chain()))
        .instance("t", "z", &[("p", "zout")], &[("x", "src")])
        .active("t", "a", Interval::new(10, 40))
        .build();
    activate(&engine, "wider", wider.clone());
    drain(&engine);
    write(&engine, "late", vec![put("src", 15, 7.)]);
    drain(&engine);
    assert!(engine.pauses().contains_key("t"));
    assert_eq!(probe.take("t/a"), Vec::<i64>::new());
    assert_eq!(probe.take("t/z"), Vec::<i64>::new());
    assert_eq!(probe.take("u/b"), Vec::<i64>::new());
    // Not retracted outside the new bound, and not rebuilt under max.
    assert_eq!(outputs(&engine), before);
    assert!(numbers(&engine, "zout").is_empty());
    resume(&engine, "r", "t");
    drain(&engine);
    let all = vec![ones(60), vec![put("src", 15, 7.)]];
    assert_eq!(outputs(&engine), fresh(&all, wider));
    assert!(!numbers(&engine, "zout").is_empty());
    engine.close(true).unwrap();
}

/// A plan that removes a paused template ends its pause; one that adds a
/// template under the name again starts unpaused and builds.
#[test]
fn removing_a_template_ends_its_pause() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = built(dir.path(), &probe, settings(true), 40);
    pause(&engine, "p", "t");
    drain(&engine);
    // `u` reads the source directly; `t` is gone.
    let without = Builder::new()
        .template(
            "u",
            "max",
            Window::buckets(0, 10).unwrap(),
            &[("x", RoleSpec::span(0, 0))],
            &["p"],
        )
        .instance("u", "b", &[("p", "top")], &[("x", "src")])
        .build();
    activate(&engine, "without", without);
    drain(&engine);
    assert!(engine.pauses().is_empty());
    probe.clear();
    activate(&engine, "again", chain());
    drain(&engine);
    assert_eq!(probe.take("t/a"), vec![0, 10, 20, 30]);
    assert!(engine.pauses().is_empty());
    assert_eq!(outputs(&engine), fresh(&[ones(40)], chain()));
    engine.close(true).unwrap();
}

/// A failed instance paused keeps its failure; a retry sent while paused
/// lifts it without evaluating anything, and the resume builds it.
#[test]
fn a_failed_instance_stays_failed_while_paused() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = built(dir.path(), &probe, settings(true), 40);
    probe.raise("a", true);
    write(&engine, "bad", vec![put("src", 12, 2.)]);
    drain(&engine);
    assert!(matches!(reason(&engine, "out"), Some(Reason::Error(_))));
    pause(&engine, "p", "t");
    drain(&engine);
    // Still reported as failed: the failure is what holds it.
    assert!(matches!(reason(&engine, "out"), Some(Reason::Error(_))));
    probe.raise("a", false);
    probe.clear();
    engine.retry(id("retry"), [a()].into()).unwrap();
    write(&engine, "more", vec![put("src", 33, 2.)]);
    drain(&engine);
    assert_eq!(probe.take("t/a"), Vec::<i64>::new());
    match reason(&engine, "out") {
        Some(Reason::Paused { .. }) => {}
        other => panic!("out: {other:?}"),
    }
    resume(&engine, "r", "t");
    drain(&engine);
    assert_eq!(probe.take("t/a"), vec![10, 30]);
    let all = vec![ones(40), vec![put("src", 12, 2.)], vec![put("src", 33, 2.)]];
    assert_eq!(outputs(&engine), fresh(&all, chain()));
    engine.close(true).unwrap();
}

/// Pausing the reader while its input is recomputed: the input's build
/// changes the reader's built side, which the reader then cannot follow.
/// Its frontier moves back over those windows, and the resume evaluates
/// them, coming to what a store built under the new code holds.
#[test]
fn a_paused_reader_keeps_what_its_input_changed() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = built(dir.path(), &probe, small(), 100);
    pause(&engine, "p", "u");
    drain(&engine);
    probe.offset(1.);
    engine.recompute(id("r"), [a()].into(), None).unwrap();
    drain(&engine);
    assert_eq!(probe.take("t/a").len(), 10);
    assert_eq!(probe.take("u/b"), Vec::<i64>::new());
    match reason(&engine, "top") {
        Some(Reason::Paused { .. }) => {}
        other => panic!("top: {other:?}"),
    }
    resume(&engine, "resume", "u");
    drain(&engine);
    let top = numbers(&engine, "top");
    assert_eq!(top.len(), 10);
    assert!(top.iter().all(|(_, x)| *x == 12.), "{top:?}");
    assert_eq!(reason(&engine, "top"), None);
    engine.close(true).unwrap();
}

/// Paused during a backfill: the pass evaluating it when the pause
/// applied publishes, nothing after it starts, and the resume goes on from
/// there. Over the whole backfill each window is evaluated once, and it
/// ends as a store built from the start.
#[test]
fn a_backfill_stops_while_paused() {
    let mut threaded = small();
    threaded.manual = false;
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = open(dir.path(), &probe, threaded);
    probe.hold("t/a", 100);
    write(&engine, "w", ones(200));
    activate(&engine, "p", chain());
    probe.wait_held();
    let paused = pause(&engine, "pause", "t");
    engine.snapshot_applied(paused, TIMEOUT).unwrap();
    probe.release();
    engine.wait_paused("t", TIMEOUT).unwrap();
    let early = probe.take("t/a");
    assert!(early.len() < 20, "{early:?}");
    // A build wait does not wait for the paused backfill: like a failure,
    // a pause leaves no build pass anything to do.
    let more = write(&engine, "more", vec![put("src", 250, 1.)]);
    engine.snapshot_built(more, TIMEOUT).unwrap();
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(probe.take("t/a"), Vec::<i64>::new(), "after {early:?}");
    let resumed = resume(&engine, "resume", "t");
    engine.snapshot_built(resumed, TIMEOUT).unwrap();
    let rest = probe.take("t/a");
    let mut every: Vec<i64> = early.into_iter().chain(rest).collect();
    every.sort();
    let expected: Vec<i64> = (0..20).map(|n| n * 10).chain([250]).collect();
    assert_eq!(every, expected);
    let all = vec![ones(200), vec![put("src", 250, 1.)]];
    assert_eq!(outputs(&engine), fresh(&all, chain()));
    engine.close(true).unwrap();
}
