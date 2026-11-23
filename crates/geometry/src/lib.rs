//! Window geometry for the Escapement engine.
//!
//! A window has an anchor time `t`, an interval it reads for each role, and
//! an interval it owns, its body. This crate answers three questions about a
//! window shape and nothing that needs data:
//!
//! - [`Window::reads`]: the interval window `t` reads for a role;
//! - [`Window::readers`]: the anchors whose read interval meets an interval;
//! - [`Window::owner`]: the anchor whose body holds a time.
//!
//! Times are whole nanoseconds, UTC. An interval includes its start and
//! excludes its end, so the instant `t` is `[t, t + 1)`. `i64::MIN` and
//! `i64::MAX` stand for "unbounded" and are not valid reading times. All
//! arithmetic saturates at those two values, and no input panics.
//!
//! The design is `docs/plans/data-processing-model.md` in the Acquirium
//! repository, section "Windows".

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod interval;
mod window;

pub use interval::{Interval, IntervalSet, Time, UNBOUNDED_END, UNBOUNDED_START, clip};
pub use window::{AnchorRange, Anchors, Body, Reach, Role, ShapeError, Source, Window};
