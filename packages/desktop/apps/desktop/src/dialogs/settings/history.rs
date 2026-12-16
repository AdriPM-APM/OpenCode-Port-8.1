//! Local database controls. A project or a remote workspace cannot opt the sidecar in.
use super::{DatabaseTab, SETTINGS_PAGES, list, pages::Page, setting};
use crate::App;
use opencode_ui::{
    palette::{Pal, kit},
    widgets::button,
};
use rune::{El, TextStyle, Tx, col, el, row, text};
use rune_kit::ButtonVariant;
use serde::Deserialize;
use serde_json::json;
use std::time::Duration;

pub(super) static HISTORY: opencode_kernel::Slot<Panel> = opencode_kernel::Slot::new();
const PATH: &str = "/api/experimental/history";

#[derive(Clone, Copy, Deserialize, PartialEq, Debug)]
#[serde(rename_all = "lowercase")]
enum Phase {
    Off,
    Packing,
    Restoring,
    Paused,
    Failed,
    Ready,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Debug)]
#[serde(rename_all = "lowercase")]
enum Direction {
    Pack,
    Restore,
}

#[derive(Clone, Copy, Deserialize)]
struct Status {
    available: bool,
    phase: Phase,
    direction: Direction,
    scanned: u64,
    total: u64,
    changed: u64,
    errors: u64,
    before: u64,
    after: u64,
    elapsed: u64,
    file: u64,
    free: u64,
}

impl Status {
    fn running(self) -> bool {
        matches!(self.phase, Phase::Packing | Phase::Restoring)
    }

    fn needs_controls(self) -> bool {
        self.phase != Phase::Off || self.errors > 0 || (self.direction == Direction::Pack && (self.total > 0 || self.changed > 0))
    }

    // Construct from an allowlist. Never copy a raw response, server URL, path or error.
    fn report(self) -> String {
        json!({
            "experiment":"history-zstd-v1","desktop":crate::updater::build_version(),
            "os":std::env::consts::OS,"arch":std::env::consts::ARCH,
            "phase":format!("{:?}",self.phase),"direction":format!("{:?}",self.direction),
            "rowsScanned":self.scanned,"rowsAtStart":self.total,"rowsRewritten":self.changed,
            "verifiedRows":self.changed,"errors":self.errors,"stoppedOnError":self.phase==Phase::Failed,
            "jsonBytesBefore":self.before,"jsonBytesAfter":self.after,
            "sqlitePageBytes":self.file,"sqliteFreePageBytes":self.free,"workMs":self.elapsed
        })
        .to_string()
    }
}

#[derive(Default)]
pub(super) struct Panel {
    state: State,
    request: u64,
}

#[derive(Default)]
enum State {
    #[default]
    Hidden,
    Probing,
    RetryAt(f64),
    Waiting(Option<Status>),
    Failed(Option<Status>),
    Restored(Status),
    Showing(Status),
    Polling(Status, f64),
    Celebrating(Status, f64),
    #[cfg(feature = "stories")]
    Demo(Status, f32, Option<f64>),
}

enum Event {
    Hide,
    Leave,
    Load(Option<&'static str>),
    Reply(u64, Option<Status>),
    Tick,
}

impl Panel {
    fn status(&self) -> Option<Status> {
        match self.state {
            State::Restored(r) | State::Showing(r) | State::Polling(r, _) | State::Celebrating(r, _) => Some(r),
            #[cfg(feature = "stories")]
            State::Demo(r, ..) => Some(r),
            State::Waiting(r) | State::Failed(r) => r,
            _ => None,
        }
    }
    fn step(&mut self, event: Event, now: f64, reduced: bool) -> Option<(u64, Option<&'static str>)> {
        match event {
            Event::Hide => self.state = State::Hidden,
            Event::Leave => {
                if let State::Restored(r) = self.state {
                    self.state = State::Showing(r);
                }
            }
            Event::Reply(ticket, result)
                if ticket == self.request && matches!(self.state, State::Probing | State::Waiting(_)) =>
            {
                self.state = match result {
                    // Retry only the initial read; never repeat a database action.
                    None if matches!(self.state, State::Probing) => State::RetryAt(now + 1.),
                    None => State::Failed(self.status()),
                    Some(r)
                        if r.direction == Direction::Restore
                            && !r.needs_controls()
                            && self.status().is_some_and(Status::needs_controls) =>
                    {
                        State::Restored(r)
                    }
                    Some(r) if r.running() => State::Polling(r, now + 0.4),
                    Some(r)
                        if !reduced
                            && r.errors == 0
                            && r.phase == Phase::Ready
                            && r.before > r.after
                            && self.status().is_some_and(|old| old.phase != Phase::Ready) =>
                    {
                        State::Celebrating(r, now)
                    }
                    Some(r) => State::Showing(r),
                }
            }
            Event::Tick => match self.state {
                State::Hidden => return self.step(Event::Load(None), now, reduced),
                State::RetryAt(due) | State::Polling(_, due) if now >= due => return self.step(Event::Load(None), now, reduced),
                State::Celebrating(r, start) if reduced || now - start >= 1.5 => self.state = State::Showing(r),
                _ => {}
            },
            Event::Load(action) => {
                if matches!(self.state, State::Waiting(_) | State::Probing) {
                    return None;
                }
                self.request += 1;
                self.state = if matches!(self.state, State::Hidden) && action.is_none() {
                    State::Probing
                } else {
                    State::Waiting(self.status())
                };
                return Some((self.request, action));
            }
            _ => {}
        }
        None
    }
}

// The latest pass can rewrite zero rows if a previous one already packed them.
// Keep recovery reachable until a complete, error-free restore proves it is safe.
pub(super) fn tab(s: &App) -> DatabaseTab {
    let panel = s.kernel.slots.get(&HISTORY);
    let Some(r) = panel.status() else {
        return if matches!(panel.state, State::Failed(_)) {
            DatabaseTab::Unavailable
        } else {
            DatabaseTab::Hidden
        };
    };
    let reviewing = s.kernel.slots.get(&SETTINGS_PAGES).page == Page::Database
        && r.direction == Direction::Restore
        && matches!(panel.state, State::Restored(_) | State::Waiting(_) | State::Failed(_));
    #[cfg(feature = "stories")]
    let reviewing = reviewing
        || (matches!(panel.state, State::Demo(..))
            && r.direction == Direction::Restore
            && s.kernel.slots.get(&SETTINGS_PAGES).page == Page::Database);
    let required = r.needs_controls() || reviewing;
    match (r.available, required, s.settings.database_tab || s.settings.lazy_history) {
        (false, false, _) => DatabaseTab::Hidden,
        (false, true, _) => DatabaseTab::Recovery,
        (true, false, false) => DatabaseTab::Offered,
        (true, _, _) => DatabaseTab::Visible,
    }
}

pub(super) fn refresh(s: &mut App) {
    if available(s)
        && !matches!(
            s.kernel.slots.untracked(&HISTORY).state,
            State::Polling(..) | State::Celebrating(..)
        )
    {
        dispatch(s, Event::Load(None));
    }
}

fn available(s: &App) -> bool {
    // An explicit --server also occupies the primary slot, even for a remote URL.
    s.settings_open() && s.live() && !crate::servers::local_server_disabled()
        && crate::servers::runtime::own_server().is_some_and(|server| server.is_local())
}

fn dispatch(s: &mut App, event: Event) {
    if matches!(event, Event::Load(_)) && !available(s) {
        return;
    }
    if matches!(event, Event::Load(Some(_))) && !s.can_write() {
        return;
    }
    let now = *s.clock;
    let reduced = *s.appearance_state.reduced_motion || s.kernel.slots.untracked(&SETTINGS_PAGES).page != Page::Database;
    let Some((ticket, action)) = s.kernel.slots.get_mut(&HISTORY).step(event, now, reduced) else {
        return;
    };
    // Database belongs to this installation. The displayed session and its job
    // mailbox may be parked on another server while Settings stays open.
    let Some(server) = crate::servers::runtime::own_server().filter(|server| server.is_local()) else {
        dispatch(s, Event::Hide);
        return;
    };
    let deliver = s.deliverer();
    if rune::task::spawn("history-storage", move || {
        let result = match action {
            Some(action) => server.write("POST", PATH, Some(json!({"action":action}))),
            None => server.get(PATH),
        }
        .ok()
        .and_then(|v| serde_json::from_value(v).ok());
        deliver(Box::new(move |s: &mut App, tx: &mut Tx| {
            dispatch(s, Event::Reply(ticket, result));
            tx.instant();
        }));
    }).is_err() {
        dispatch(s, Event::Reply(ticket, None));
    }
}

pub(super) fn poll(s: &mut App, now: f64, tx: &mut Tx) -> bool {
    let state = &s.kernel.slots.untracked(&HISTORY).state;
    #[cfg(feature = "stories")]
    if let State::Demo(_, _, start) = state {
        if let Some(from) = *start {
            let t = (now - from) as f32 - 1.6;
            demo_frame(s, (t < 10.2).then_some(from), t);
            tx.animated();
            return true;
        }
        return false;
    }
    if !available(s) {
        if !matches!(state, State::Hidden) {
            dispatch(s, Event::Hide)
        }
        return false;
    }
    // Read status once when Settings opens, including when the switch is off.
    // Track active passes across tabs so recovery unpins when restoration finishes.
    if matches!(state, State::Restored(_)) && s.kernel.slots.untracked(&SETTINGS_PAGES).page != Page::Database {
        dispatch(s, Event::Leave);
        return true;
    }
    match state {
        State::RetryAt(due) | State::Polling(_, due) if now < *due => {
            tx.wake_after(Duration::from_secs_f64(*due - now));
            false
        }
        State::Celebrating(_, start) if now - *start < 1.5 && !*s.appearance_state.reduced_motion => {
            tx.animated();
            true
        }
        State::Hidden | State::RetryAt(_) | State::Polling(..) | State::Celebrating(..) => {
            dispatch(s, Event::Tick);
            true
        }
        _ => false,
    }
}

fn bytes(n: u64) -> String {
    let (scale, unit) = if n >= 1 << 30 {
        (1 << 30, "GiB")
    } else if n >= 1 << 20 {
        (1 << 20, "MiB")
    } else {
        (1024, "KiB")
    };
    format!("{:.1} {unit}", n as f64 / scale as f64)
}

pub(super) fn view(s: &App, p: &Pal) -> El {
    let panel = s.kernel.slots.get(&HISTORY);
    let waiting = matches!(panel.state, State::Waiting(_));
    let control = |title: &'static str, action: Option<&'static str>| {
        button(title, ButtonVariant::Neutral)
            .disabled(waiting)
            .on_press(move |s: &mut App| {
                dispatch(s, Event::Load(action))
            })
            .build(&kit(p))
            .key(title)
    };
    if matches!(panel.state, State::Failed(_)) {
        return list(
            p,
            "history-error",
            vec![setting(
                p,
                "database-retry",
                "Storage unavailable",
                "Check the local server and try again.",
                control("Retry", None),
            )],
        );
    }
    let mut rows = Vec::new();
    let reveal = |target: &'static str, row| super::pages::revealable(s, p, target, 20., row).key(target);
    if panel.status().is_some_and(|r| r.available) {
        rows.push(reveal(
            "lazy-history",
            setting(
                p,
                "lazy-history",
                "Load details on demand",
                "Load long shell output, Code Mode results and reasoning on expansion. Always-open timelines load full pages.",
                super::switch(p, "lazy-switch", s.settings.lazy_history).on_press(|s: &mut App| {
                    super::change_settings(s, |x| x.lazy_history = !x.lazy_history);
                }),
            ),
        ));
    }
    if let Some(r) = panel.status() {
        let restoring = r.direction == Direction::Restore;
        let caption = match r.phase {
            Phase::Off if restoring && r.errors > 0 => "Restoration incomplete · keep this build installed",
            Phase::Off if restoring => "History decompressed",
            Phase::Ready if r.errors > 0 => "Compression incomplete",
            Phase::Ready => "History compression is on",
            Phase::Packing => "Compressing finished history",
            Phase::Restoring => "Decompressing history",
            Phase::Paused if restoring => "Decompression paused",
            Phase::Paused => "Compression paused",
            Phase::Failed if r.errors > 0 => "Verification failed · keep this build installed",
            Phase::Failed => "Stopped safely · retry to continue",
            Phase::Off if !r.available => "History compression is off",
            Phase::Off => "Compress finished history",
        };
        let actions = match r.phase {
            Phase::Packing if !r.available => control("Disable", Some("disable")),
            Phase::Packing | Phase::Restoring => control("Pause", Some("pause")),
            Phase::Paused | Phase::Failed if !r.available && !restoring => control("Disable", Some("disable")),
            Phase::Paused | Phase::Failed => control("Resume", Some("resume")),
            Phase::Off if restoring && r.errors > 0 => control("Retry restore", Some("restore")),
            Phase::Off if !r.available => el(),
            Phase::Off => control("Enable", Some("enable")),
            Phase::Ready => control("Disable", Some("disable")),
        };
        let desc = if !r.running() && r.errors > 0 {
            let retry = if r.phase == Phase::Ready {
                "Disable compression, recover the rows from backup, then enable it again to retry."
            } else {
                "Recover the rows from backup before retrying."
            };
            note(p, format!("Unreadable rows left untouched: {}. {retry}", r.errors))
        } else if r.running() || matches!(r.phase, Phase::Paused | Phase::Failed) {
            let fraction = (r.scanned as f32 / r.total.max(1) as f32).min(1.);
            let width = r.total.to_string().len() as f32 * 9.;
            col()
                .w_full()
                .gap(7.)
                .child(
                    row()
                        .gap(6.)
                        .child(note(p, "Rows scanned".into()))
                        .child(row().w(width).justify_end().child(note(p, r.scanned.to_string())))
                        .child(note(p, format!("/ {}", r.total))),
                )
                .child(
                    el().w_full()
                        .h(4.)
                        .radius(2.)
                        .fill(p.border)
                        .child(el().w_frac(fraction).h(4.).radius(2.).fill(p.accent)),
                )
        } else if r.phase == Phase::Ready {
            note(p, "Disable, then decompress history before downgrading.".into())
        } else if restoring {
            note(p, "History is back in ordinary JSON. Compression is off.".into())
        } else if r.phase == Phase::Off && (r.changed > 0 || r.total > 0) {
            note(p, "Compression is off. Existing compressed history stays readable.".into())
        } else {
            note(
                p,
                "Applies to all local projects. Disable, then decompress before opening this database in an older build.".into(),
            )
        };
        rows.push(reveal(
            "pack-history",
            super::setting_with(p, "pack-history", caption, desc.min_h(29.), actions, true),
        ));
        if r.before > 0 || r.running() || r.phase == Phase::Paused {
            let t = match panel.state {
                State::Celebrating(_, start) => ((*s.clock - start) as f32 / 1.5).clamp(0., 1.),
                #[cfg(feature = "stories")]
                State::Demo(_, t, _) => t,
                _ => 1.,
            };
            rows.push(chart(p, r, t));
        }
        if (r.phase == Phase::Off || (r.available && matches!(r.phase, Phase::Paused | Phase::Failed)))
            && !restoring
            && (r.total > 0 || r.changed > 0)
        {
            let off = r.phase == Phase::Off;
            rows.push(setting(
                p,
                "restore-history",
                if off { "Decompress history" } else { "Stop compression" },
                if off {
                    "Restore ordinary JSON before downgrading. This requires extra disk space."
                } else {
                    "Existing compressed history stays readable. You can decompress it after disabling."
                },
                if off {
                    control("Decompress", Some("restore"))
                } else {
                    control("Disable", Some("disable"))
                },
            ));
        }
        let copy = button("Copy report", ButtonVariant::Neutral)
            .on_press(move |s: &mut App, tx: &mut Tx| {
                tx.copy(r.report());
                crate::status_toast::succeed(s, "History report copied", "");
            })
            .build(&kit(p))
            .key("copy-history");
        let report = setting(
            p,
            "history-report",
            "Diagnostics",
            "Copy counts, sizes, timing, version and platform. No messages, file paths or media.",
            copy,
        );
        col()
            .w_full()
            .gap(24.)
            .child(overview(p, r))
            .child(super::section(p, "History", list(p, "history-storage", rows)))
            .child(list(p, "database-report", vec![reveal("history-report", report)]))
    } else {
        opencode_ui::widgets::status_row(p, "history-loading", "Reading local database…")
    }
}

fn overview(p: &Pal, r: Status) -> El {
    let used = r.file.saturating_sub(r.free);
    let share = used as f32 / r.file.max(1) as f32;
    let value = |title: &'static str, n: u64| {
        col()
            .w_frac(1. / 3.)
            .gap(4.)
            .child(note(p, title.into()))
            .child(text(bytes(n)).font(FIGURES).color(p.text))
    };
    let card = col()
        .w_full()
        .py(18.)
        .gap(14.)
        .child(
            row()
                .w_full()
                .child(value("Allocated", r.file))
                .child(value("In use", used))
                .child(value("Reusable", r.free)),
        )
        .child(
            el().w_full()
                .h(8.)
                .radius(4.)
                .fill(p.border)
                .child(el().w_frac(share).h(8.).radius(4.).fill(p.accent)),
        )
        .child(note(
            p,
            "SQLite reuses free pages. Compression can save space without shrinking the file.".into(),
        ));
    super::section(p, "Storage", list(p, "database-storage", vec![card]))
}

const FIGURES: TextStyle = TextStyle::new(13., 440.).lh(18.).features("'tnum' 1, 'lnum' 1");

fn note(p: &Pal, label: String) -> El {
    text(label).font(FIGURES).color(p.muted).wrap()
}

fn chart(p: &Pal, r: Status, t: f32) -> El {
    let ratio = if r.before > 0 { r.after as f32 / r.before as f32 } else { 1. };
    let restoring = r.direction == Direction::Restore;
    let heading = TextStyle::new(16., 580.).lh(22.).features("'tnum' 1, 'lnum' 1");
    let label = match (restoring, r.errors) {
        (true, 0) => "Restored",
        (true, _) => "Restored so far",
        _ => "Saved",
    };
    let amount = if restoring {
        r.after
    } else {
        r.before.saturating_sub(r.after)
    };
    let highlight = if r.errors > 0 || r.phase == Phase::Failed {
        p.warning
    } else if restoring && r.phase != Phase::Off {
        p.accent
    } else {
        p.success
    };
    let title = row()
        .center_y()
        .gap(8.)
        .child(text(label).font(heading).color(highlight))
        .child(text(bytes(amount)).w(106.).font(heading).color(highlight))
        .children((!restoring && r.before > 0).then(|| {
            text(format!("{:.0}% less JSON", (1. - ratio) * 100.))
                .font(FIGURES)
                .color(p.muted)
        }));
    let width = 180.0 / ratio.max(1.);
    let progress = 1. - (1. - (t * 2.).min(1.)).powi(3);
    let bar = |w: f32, c| el().w(w.max(2.)).h(7.).radius(3.5).fill(c);
    let mut bars = col()
        .w(180.)
        .opacity(if r.before > 0 { 1. } else { 0. })
        .gap(6.)
        .child(bar(width, p.border))
        .child(bar(width * (1. + (ratio - 1.) * progress), highlight));
    if t < 1. {
        for i in 0..32 {
            let x = (i * 97 % 217) as f32;
            let y = (i * i * 13 % 47) as f32;
            let c = [p.success, p.accent, p.warning, p.info][i % 4];
            bars = bars.child(
                el().absolute(90. + (x - 108.) * t.sqrt(), 6. - (35. + y) * 4. * t * (1. - t) + 20. * t)
                    .size(3.5, 6.)
                    .fill(c)
                    .opacity(1. - t),
            );
        }
    }
    // Each column owns its width; growing counts and KiB/MiB changes cannot
    // move the next value. Stack the pairs on narrow Settings panels.
    let metric = |label: &'static str, value: String| {
        col()
            .w_frac(0.5)
            .gap(2.)
            .child(text(label).font(TextStyle::new(12., 440.).lh(16.)).color(p.muted))
            .child(text(value).font(FIGURES).color(p.text))
    };
    let narrow = super::rows_wrap();
    let pair = || row().w_frac(if narrow { 1. } else { 0.5 });
    let numbers = if narrow { col().gap(10.) } else { row() };
    let comparison = if narrow { col().gap(12.) } else { row().center_y().gap(12.) };
    col()
        .key("history-chart")
        .w_full()
        .gap(14.)
        .py(16.)
        .child(comparison.w_full().child(title.grow(1.)).child(bars))
        .child(
            numbers
                .w_full()
                .child(
                    pair()
                        .child(metric("Before", bytes(r.before)))
                        .child(metric("After", bytes(r.after))),
                )
                .child(
                    pair()
                        .child(metric("Verified rows", r.changed.to_string()))
                        .child(metric("Work time", format!("{:.1} s", r.elapsed as f64 / 1000.))),
                ),
        )
}

#[cfg(all(not(target_arch = "wasm32"), feature = "stories"))]
pub(super) fn demo(s: &mut App) {
    let time = crate::arg("--history-time");
    let recovery = time.as_deref() == Some("recovery");
    s.settings.database_tab = !recovery && time.as_deref() != Some("play");
    let start = (time.as_deref() == Some("play")).then_some(*s.clock);
    let t = if start.is_some() {
        -1.6
    } else {
        time.and_then(|v| v.parse().ok()).unwrap_or(4.)
    };
    demo_frame(s, start, if recovery { 7. } else { t });
    if recovery && let State::Demo(r, ..) = &mut s.kernel.slots.get_mut(&HISTORY).state {
        r.available = false;
    }
}

#[cfg(feature = "stories")]
fn demo_frame(s: &mut App, start: Option<f64>, t: f32) {
    // Both endpoints are measured on the same isolated 1,600-message SQLite
    // fixture. Stretch the shorter decompression pass for the walkthrough.
    let restoring = t >= 7.6;
    let f = if restoring { (t - 7.6) / 2.5 } else { t / 2.7 }.clamp(0., 1.);
    let scaled = |v: u64| (v as f64 * f as f64) as u64;
    let status = Status {
        available: true,
        phase: if restoring && f < 1. {
            Phase::Restoring
        } else if t < 0. || t >= 6. {
            Phase::Off
        } else if f < 1. {
            Phase::Packing
        } else {
            Phase::Ready
        },
        direction: if restoring { Direction::Restore } else { Direction::Pack },
        total: if t < 0. { 0 } else { 3200 },
        scanned: scaled(3200),
        changed: scaled(1601),
        errors: 0,
        before: scaled(if restoring { 51159460 } else { 72583097 }),
        after: scaled(if restoring { 72583097 } else { 51159460 }),
        elapsed: scaled(if restoring { 791 } else { 2667 }),
        file: if restoring { 73940992 + scaled(5758976) } else { 73940992 },
        free: if restoring {
            20500480 - scaled(20488192)
        } else {
            scaled(20500480)
        },
    };
    let burst = if status.phase == Phase::Ready && !*s.appearance_state.reduced_motion {
        ((t - 2.7) / 1.5).clamp(0., 1.)
    } else {
        1.
    };
    s.kernel.slots.get_mut(&HISTORY).state = State::Demo(status, burst, start);
}
