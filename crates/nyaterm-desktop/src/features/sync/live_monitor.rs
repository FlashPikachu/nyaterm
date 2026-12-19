//! Non-invasive runtime monitor for cloud synchronization.
//!
//! Kept isolated in a single file so upstream rebases stay trivial: existing
//! call sites only invoke one-line `begin_*` / `finish_*` / `set_phase` /
//! `record_block` hooks and optionally mount `render_strip`.

use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use gpui::{AnyElement, FontWeight, IntoElement, div, prelude::*, px, rgb, rgba};

use crate::theme::ThemePalette;

const BLOCK_NOTICE_TTL: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Owner {
    Auto,
    Manual,
}

#[derive(Debug, Default)]
struct MonitorState {
    owner: Option<Owner>,
    running_label: Option<String>,
    started_at: Option<Instant>,
    last_block_reason: Option<String>,
    last_block_at: Option<Instant>,
    last_v4_trigger: Option<&'static str>,
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub(crate) struct MonitorSnapshot {
    pub running_label: Option<String>,
    pub elapsed_secs: Option<u64>,
    pub block_reason: Option<String>,
}

fn state() -> &'static Mutex<MonitorState> {
    static STATE: OnceLock<Mutex<MonitorState>> = OnceLock::new();
    STATE.get_or_init(|| Mutex::new(MonitorState::default()))
}

fn lock() -> std::sync::MutexGuard<'static, MonitorState> {
    state()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Start tracking a background auto-sync job. Does not overwrite an active
/// manual job so `auto_focus` (`operation_busy`) never clobbers real progress.
pub(crate) fn begin_auto(label: impl Into<String>) {
    let mut guard = lock();
    if guard.owner == Some(Owner::Manual) {
        return;
    }
    guard.owner = Some(Owner::Auto);
    guard.running_label = Some(label.into());
    guard.started_at = Some(Instant::now());
}

/// Finish an auto-sync job. Only clears state when owned by `Owner::Auto`.
pub(crate) fn finish_auto() {
    let mut guard = lock();
    if guard.owner == Some(Owner::Auto) {
        guard.owner = None;
        guard.running_label = None;
        guard.started_at = None;
    }
}

pub(crate) fn begin_manual(label: impl Into<String>) {
    let mut guard = lock();
    guard.owner = Some(Owner::Manual);
    guard.running_label = Some(label.into());
    guard.started_at = Some(Instant::now());
}

pub(crate) fn finish_manual() {
    let mut guard = lock();
    if guard.owner == Some(Owner::Manual) {
        guard.owner = None;
        guard.running_label = None;
        guard.started_at = None;
    }
}

/// Update the active phase description without resetting the elapsed timer.
pub(crate) fn set_phase(label: impl Into<String>) {
    let mut guard = lock();
    if guard.owner.is_some() {
        guard.running_label = Some(label.into());
    }
}

pub(crate) fn set_v4_trigger(trigger: &'static str) {
    let mut guard = lock();
    guard.last_v4_trigger = Some(trigger);
}

pub(crate) fn v4_trigger() -> &'static str {
    lock().last_v4_trigger.unwrap_or("manual_push")
}

pub(crate) fn record_block(reason: impl Into<String>) {
    let reason = reason.into();
    let trimmed = reason.trim();
    if trimmed.is_empty() {
        return;
    }
    let mut guard = lock();
    guard.last_block_reason = Some(trimmed.to_string());
    guard.last_block_at = Some(Instant::now());
}

#[allow(dead_code)]
pub(crate) fn clear_block() {
    let mut guard = lock();
    guard.last_block_reason = None;
    guard.last_block_at = None;
}

pub(crate) fn snapshot() -> MonitorSnapshot {
    let guard = lock();
    let elapsed_secs = guard
        .started_at
        .filter(|_| guard.running_label.is_some())
        .map(|started| started.elapsed().as_secs());
    let block_reason = match (&guard.last_block_reason, guard.last_block_at) {
        (Some(reason), Some(at)) if at.elapsed() <= BLOCK_NOTICE_TTL => Some(reason.clone()),
        _ => None,
    };
    MonitorSnapshot {
        running_label: guard.running_label.clone(),
        elapsed_secs,
        block_reason,
    }
}

pub(crate) fn auto_trigger_label(trigger: super::AutoSyncTrigger) -> &'static str {
    match trigger {
        super::AutoSyncTrigger::Startup => "后台同步（启动检查）",
        super::AutoSyncTrigger::Focus => "后台同步（窗口聚焦检查）",
        super::AutoSyncTrigger::Periodic => "后台同步（定时检查）",
        super::AutoSyncTrigger::Change => "后台同步（本地变更推送）",
        super::AutoSyncTrigger::Settings => "后台同步（配置变更）",
        super::AutoSyncTrigger::DeferredPull => "后台同步（延后拉取）",
        super::AutoSyncTrigger::Retry => "后台同步（失败重试）",
    }
}

/// Renders a compact live status bar when a sync is running or was recently
/// blocked. Returns `None` when idle with no recent block reason.
pub(crate) fn render_strip(palette: ThemePalette) -> Option<AnyElement> {
    let snap = snapshot();
    if let Some(label) = snap.running_label {
        let elapsed = snap.elapsed_secs.unwrap_or(0);
        let text = if elapsed > 0 {
            format!("实时状态：{label}（已耗时 {elapsed}s）")
        } else {
            format!("实时状态：{label}…")
        };
        return Some(
            div()
                .min_w_0()
                .rounded_md()
                .border_1()
                .border_color(rgba((palette.accent << 8) | 0x66))
                .bg(rgba((palette.accent << 8) | 0x1a))
                .px_3()
                .py_2()
                .flex()
                .items_center()
                .gap_2()
                .child(div().size(px(7.)).rounded_full().flex_none().bg(rgb(palette.accent)))
                .child(
                    div()
                        .min_w_0()
                        .text_size(nyaterm_ui::typography::UI_CAPTION_REMS)
                        .font_weight(FontWeight(500.))
                        .text_color(rgb(palette.text))
                        .child(text),
                )
                .into_any_element(),
        );
    }

    if let Some(reason) = snap.block_reason {
        return Some(
            div()
                .min_w_0()
                .rounded_md()
                .border_1()
                .border_color(rgba((palette.warning << 8) | 0x66))
                .bg(rgba((palette.warning << 8) | 0x1a))
                .px_3()
                .py_2()
                .flex()
                .items_center()
                .gap_2()
                .child(div().size(px(7.)).rounded_full().flex_none().bg(rgb(palette.warning)))
                .child(
                    div()
                        .min_w_0()
                        .text_size(nyaterm_ui::typography::UI_CAPTION_REMS)
                        .text_color(rgb(palette.text_muted))
                        .child(format!("上次操作被拦截：{reason}")),
                )
                .into_any_element(),
        );
    }

    None
}
