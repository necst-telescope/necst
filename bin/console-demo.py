#!/usr/bin/env python3
"""Serve a standalone NECST operator-console UI demo.

This tool is intentionally independent of NECST, neclib, ROS, and the real
observation program.  It is a layout and workflow preview for the future
operator console.  All actions are simulated, but every write-like action is
validated both in the browser and on this demo server so the UI can be checked
from the operator's point of view before connecting it to real telescope
commands.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import signal
import sys
import threading
import time
import uuid
import webbrowser
import urllib.parse
from datetime import datetime, timezone
from dataclasses import dataclass, field
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path, PureWindowsPath
from typing import Any, Dict, List, Optional, Tuple


def _load_send_static():
    """Return ``send_static`` from ``necst/web/static_files.py``.

    The demo is standalone (no ROS), so the helper is loaded from its file
    next to this script first, which avoids importing the ``necst`` package.
    Falls back to the installed ``necst.web.static_files``.
    """

    import importlib.util

    helper = Path(__file__).resolve().parents[1] / "necst" / "web" / "static_files.py"
    if helper.is_file():
        spec = importlib.util.spec_from_file_location("_necst_static_files", helper)
        if spec is not None and spec.loader is not None:
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            return module.send_static
    from necst.web.static_files import send_static  # type: ignore

    return send_static


send_static = _load_send_static()


HTML = r"""<!doctype html>
<html lang="en" class="wa-dark">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="dark">
<title>NECST Operator Console Demo</title>
<!-- All assets are served by this process under /static/.  The page makes no external network request (observatory machines may be offline). -->
<link rel="stylesheet" href="/static/vendor/webawesome-3.16.0/styles/webawesome.css">
<link rel="stylesheet" href="/static/necst-theme.css">
<script>
// Browsers refill form controls after reload or "back" by their order in the page, so
// values can move to the wrong fields (e.g. a folder name into El) after an update.
// Saved values are restored by id in setupFormPersistence() instead.
{
  const define = customElements.define;
  customElements.define = function (name, element, options) {
    if (element.prototype.formStateRestoreCallback) element.prototype.formStateRestoreCallback = function () {};
    return define.call(this, name, element, options);
  };
}
</script>
<script type="module" src="/static/vendor/webawesome-3.16.0/webawesome.loader.js" data-webawesome="/static/vendor/webawesome-3.16.0"></script>
<style>
/* ---- console-specific styling on top of Web Awesome + necst-theme.css ---- */
:root {
  --bad: var(--necst-danger-text);
  --ok: var(--necst-success-text);
  --warn: var(--necst-warning-text);
  --faint: var(--necst-text-quiet);
  --mono: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
}
* { box-sizing: border-box; }
body { margin: 0; line-height: 1.45; }
[hidden] { display: none !important; }
small { color: var(--necst-text-quiet); font-size: var(--necst-fs-label); }
code { font-family: var(--mono); }
a { color: var(--necst-brand-text); }

/* ---- Web Awesome control tuning ---- */
wa-button, wa-input, wa-select, wa-textarea { --wa-form-control-height: 36px; font-size: var(--necst-fs-value); }
wa-button { --wa-form-control-padding-inline: 14px; }
wa-button[variant="neutral"] {
  --wa-color-fill-normal: var(--necst-surface-2);
  --wa-color-border-normal: var(--necst-border);
  --wa-color-on-normal: var(--necst-text);
  --wa-color-fill-quiet: #2b3038;
  --wa-color-on-quiet: var(--necst-text);
  --wa-color-border-loud: var(--necst-border);
}
wa-button[variant="brand"][appearance="accent"] {
  --wa-color-fill-loud: var(--necst-brand);
  --wa-color-on-loud: #fff;
}
wa-button[variant="brand"][appearance="plain"] {
  --wa-color-on-quiet: var(--necst-brand-text);
  --wa-color-fill-quiet: var(--necst-brand-quiet);
}
wa-button[variant="danger"][appearance="accent"] {
  --wa-color-fill-loud: var(--necst-danger);
  --wa-color-on-loud: #fff;
}
wa-button[variant="danger"][appearance="filled-outlined"] {
  --wa-color-fill-normal: var(--necst-danger-quiet);
  --wa-color-border-normal: var(--necst-danger-border);
  --wa-color-on-normal: var(--necst-danger-text);
}
wa-button.compact { --wa-form-control-height: 32px; --wa-form-control-padding-inline: 12px; }
wa-button.link { --wa-form-control-padding-inline: 8px; }
wa-button.selected::part(base) { box-shadow: 0 0 0 2px rgba(115,219,153,0.35); border-color: var(--necst-success-text); }
wa-button.busy::part(base) { background: var(--necst-warning-quiet); border-color: var(--necst-warning-border); color: var(--necst-warning-text); }
wa-button.pending::part(base) { background: var(--necst-brand-quiet); border-color: var(--necst-brand); color: var(--necst-brand-text); }
wa-button.recovery-danger[variant="danger"] { --wa-form-control-height: 34px; }
wa-input, wa-textarea, wa-select {
  --wa-form-control-background-color: var(--necst-field);
  --wa-form-control-border-color: var(--necst-border);
  --wa-form-control-value-color: var(--necst-text);
  --wa-form-control-label-color: var(--necst-text-quiet);
  --wa-form-control-label-font-weight: 400;
  --wa-form-control-hint-color: var(--necst-text-quiet);
  --wa-form-control-placeholder-color: #6c7380;
  --wa-form-control-padding-inline: 12px;
}
wa-input::part(form-control-label), wa-textarea::part(form-control-label), wa-select::part(form-control-label) {
  font-size: var(--necst-fs-label); margin-bottom: 4px;
}
wa-input[readonly]::part(input) { color: var(--necst-text-quiet); }
wa-input.invalid::part(base), wa-select.invalid::part(combobox), wa-textarea.invalid::part(base) { border-color: var(--necst-danger) !important; }
wa-input.valid::part(base) { border-color: var(--necst-success-text) !important; }
wa-input.mono::part(input), wa-textarea::part(textarea) { font-family: var(--mono); }
wa-textarea { --wa-form-control-height: auto; }
wa-textarea::part(textarea) { min-height: 150px; font-size: 13px; }
wa-select::part(combobox) { font-size: var(--necst-fs-value); }
wa-option { font-size: var(--necst-fs-value); }
wa-details {
  --spacing: 12px;
  --wa-panel-border-radius: 8px;
  border-color: var(--necst-border);
  background: transparent;
}
wa-details::part(header) { padding: 8px 12px; font-size: var(--necst-fs-body); color: var(--necst-text-quiet); }
wa-details::part(content) { padding: 4px 12px 12px; }
wa-details + wa-details, .stack > wa-details { margin-top: 10px; }
wa-details[open]::part(header) { color: var(--necst-text); }
wa-callout { font-size: var(--necst-fs-body); --wa-panel-border-radius: 8px; }
wa-callout[variant="warning"] { --wa-color-fill-quiet: var(--necst-warning-quiet); --wa-color-fill-normal: var(--necst-warning-quiet); --wa-color-border-normal: var(--necst-warning-border); --wa-color-on-normal: var(--necst-text); }
wa-callout[variant="danger"] { --wa-color-fill-quiet: var(--necst-danger-quiet); --wa-color-fill-normal: var(--necst-danger-quiet); --wa-color-border-normal: var(--necst-danger-border); --wa-color-on-normal: var(--necst-text); }
wa-callout[variant="brand"] { --wa-color-fill-quiet: var(--necst-brand-quiet); --wa-color-fill-normal: var(--necst-brand-quiet); --wa-color-border-normal: #1d4f94; --wa-color-on-normal: var(--necst-text); }
wa-callout .dot { display: inline-block; width: 9px; height: 9px; border-radius: 50%; background: currentColor; margin-right: 6px; vertical-align: 1px; }
#launcherFailureBanner .dot, #obsRecoveryBox .dot { color: var(--necst-danger-text); }
wa-callout[variant="warning"] .dot, wa-callout[variant="warning"] strong { color: var(--necst-warning-text); }
wa-callout[variant="danger"] .dot, wa-callout[variant="danger"] strong.callout-title { color: var(--necst-danger-text); }
wa-callout[variant="brand"] .dot, wa-callout[variant="brand"] strong { color: var(--necst-brand-text); }

/* badges: pill + status dot */
wa-badge {
  font-size: var(--necst-fs-label);
  font-weight: 600;
  padding: 4px 10px;
  background: var(--necst-surface-2);
  color: var(--necst-text-quiet);
  border-color: transparent;
}
wa-badge::part(base)::before { content: ""; display: inline-block; width: 7px; height: 7px; border-radius: 50%; background: currentColor; margin-right: 6px; vertical-align: 1px; }
wa-badge[variant="success"] { background: var(--necst-success-quiet); color: var(--necst-success-text); }
wa-badge[variant="warning"] { background: var(--necst-warning-quiet); color: var(--necst-warning-text); }
wa-badge[variant="danger"] { background: var(--necst-danger-quiet); color: var(--necst-danger-text); }
wa-badge[variant="brand"] { background: var(--necst-brand-quiet); color: var(--necst-brand-text); }
wa-badge.nodot::part(base)::before { display: none; }
wa-badge.mono { font-family: var(--mono); }

/* ---- App bar (shared .necst-appbar styles live in necst-theme.css) ---- */
.authority { text-align: left; line-height: 1.2; }
.authority .auth-main { font-size: var(--necst-fs-body); font-weight: 600; color: var(--necst-text); }
.authority .auth-main.warn { color: var(--necst-warning-text); }
.authority .auth-main.ok { color: var(--necst-success-text); }
.authority small { display: block; font-size: 12px; color: var(--necst-text-quiet); }
.auth-pill { padding-left: 14px; }
.auth-pill wa-button { --wa-form-control-height: 32px; }
.appbar-actions { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
.safety-actions wa-button { --wa-form-control-height: 40px; }
#stopButton::part(base), #abortObs::part(base) { font-weight: 700; letter-spacing: .02em; }
#stopButton::part(base) { padding-inline: 18px; box-shadow: 0 0 0 1px rgba(255,255,255,.08) inset, 0 6px 16px -8px rgba(213,51,60,.9); }
#stopButton::part(label)::before { content: ""; display: inline-block; width: 11px; height: 11px; background: #fff; margin-right: 8px; border-radius: 2px; }

/* ---- Page ---- */
.page { padding: 18px 24px 28px; max-width: 1640px; margin: 0 auto; display: grid; gap: 16px; }
.mode-callout { margin: 0; }

/* status tiles */
.tiles { display: grid; grid-template-columns: repeat(5, minmax(0, 1fr)); gap: 16px; align-items: stretch; }
.tile { border: 1px solid var(--necst-border); border-radius: var(--necst-radius-card); background: var(--necst-surface); padding: 14px 16px 16px; min-width: 0; }
.tile-head { display: flex; justify-content: space-between; align-items: center; gap: 8px; min-height: 24px; color: var(--necst-text-quiet); font-size: var(--necst-fs-body); }
.tile-value { font-size: var(--necst-fs-stat); font-weight: 700; line-height: 1.2; margin-top: 4px; overflow-wrap: anywhere; }
.tile-value.sentence { text-transform: lowercase; }
.tile-value.sentence::first-letter { text-transform: uppercase; }
.tile-sub { color: var(--necst-text-quiet); font-size: var(--necst-fs-body); margin-top: 6px; overflow-wrap: anywhere; }
.tile.dim .tile-value { color: var(--necst-text-quiet); }
.tile.starting { border-color: var(--necst-brand); }
.tile.running { border-color: var(--necst-warning-border); background: #211d14; }
.tile.attention { border-color: var(--necst-danger-border); background: #2a1619; }
.tile.attention .tile-value { color: var(--necst-danger-text); }
.tile.running .tile-value { color: var(--necst-warning-text); }
.tile.warn { border-color: var(--necst-warning-border); }
.tile.warn .tile-value { color: var(--necst-warning-text); }
.tile.bad { border-color: var(--necst-danger-border); }
.tile.bad .tile-value { color: var(--necst-danger-text); }

/* one-line health strip */
.health-strip { --wa-panel-border-radius: 10px; --spacing: 14px; border-color: var(--necst-border); background: var(--necst-surface); }
.health-strip::part(header) { padding: 8px 14px; }
.strip { display: flex; flex-wrap: wrap; gap: 8px 28px; align-items: center; flex: 1; min-width: 0; color: var(--necst-text-quiet); font-size: var(--necst-fs-body); }
.strip-item { display: inline-flex; align-items: center; gap: 8px; min-width: 0; flex-wrap: wrap; }
.strip-item .strip-text { color: var(--necst-text-quiet); }
.strip-item.is-warn .strip-text { color: var(--necst-warning-text); }
.strip-item.is-bad .strip-text { color: var(--necst-danger-text); }
.node-health-details { display: grid; gap: 6px; font-size: var(--necst-fs-body); }
.node-health-row { display: grid; grid-template-columns: 56px minmax(120px, 220px) minmax(180px, 1fr); gap: 8px; align-items: center; min-width: 0; }
.node-health-row .name { overflow-wrap: anywhere; color: var(--necst-text-quiet); }
.node-health-note { color: var(--necst-text-quiet); overflow-wrap: anywhere; }
.node-health-badges { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; margin-bottom: 4px; }

/* main two columns */
.main-grid { --console-left: 59%; display: grid; grid-template-columns: minmax(360px, var(--console-left)) 16px minmax(360px, 1fr); gap: 0; align-items: start; }
/* Drag handle between the two columns (pointer, double-click to reset, arrow keys). */
.col-splitter { align-self: stretch; position: relative; cursor: col-resize; touch-action: none; outline: none; }
.col-splitter::before { content: ""; position: absolute; top: 0; bottom: 0; left: 7px; width: 2px; border-radius: 1px; background: transparent; transition: background .15s; }
.col-splitter:hover::before, .col-splitter:focus-visible::before, .col-splitter.dragging::before { background: var(--necst-brand); }
body.col-resizing { cursor: col-resize; user-select: none; }
/* One vertical rhythm for every card and tab panel: 12px between blocks,
   6px for a caption that belongs to the field just above it. */
.main-grid wa-card::part(body), wa-tab-panel > div { display: flex; flex-direction: column; gap: 12px; }
wa-tab-panel::part(base) { padding: 14px 0 0; }
.main-grid wa-card > :not([slot]), wa-tab-panel > div > * { margin-top: 0 !important; margin-bottom: 0 !important; }
.main-grid wa-card > .obs-full-path, wa-tab-panel > div > .limit-line, wa-tab-panel > div > small { margin-top: -6px !important; }
/* Empty status/notice boxes must not add an extra gap. */
.main-grid wa-card > div:empty, wa-tab-panel > div > div:empty { display: none; }
.col { display: grid; gap: 16px; align-items: start; min-width: 0; }

/* cards */
wa-card.card {
  --spacing: 16px;
  --wa-panel-border-radius: var(--necst-radius-card);
  --necst-card-border: var(--necst-border);
  background: var(--necst-surface);
  border-color: var(--necst-card-border);
  box-shadow: none;
  min-width: 0;
}
wa-card.card::part(header) { padding: 12px 16px; border-color: var(--necst-border); }
wa-card.card::part(body) { padding: 16px; }
wa-card.op-starting { --necst-card-border: var(--necst-brand); }
wa-card.op-running { --necst-card-border: var(--necst-warning-border); }
wa-card.op-attention { --necst-card-border: var(--necst-danger-border); }
.card-head { display: flex; justify-content: space-between; align-items: center; gap: 12px; min-width: 0; }
.card-head .titles { display: flex; align-items: baseline; flex-wrap: wrap; gap: 4px 12px; min-width: 0; }
.card-head h2 { margin: 0; font-size: var(--necst-fs-title); font-weight: 600; }
.card-head .hint { color: var(--necst-text-quiet); font-size: var(--necst-fs-body); }
.card-head .head-right { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; justify-content: flex-end; }
.field { margin-bottom: 12px; min-width: 0; }
.row { display: grid; grid-template-columns: 1fr 1fr; gap: 12px; }
.row3 { display: grid; grid-template-columns: 1.5fr 1fr 1fr; gap: 12px; }
.actions { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
.hint-text { color: var(--necst-text-quiet); font-size: var(--necst-fs-body); }
.stack { display: grid; gap: 12px; }
.mono { font-family: var(--mono); }

/* notices (JS sets className 'notice ok|warn|bad') */
.notice { border-left: 3px solid var(--necst-border); padding: 6px 10px; margin: 8px 0; color: var(--necst-text-quiet); font-size: var(--necst-fs-body); background: rgba(255,255,255,0.03); border-radius: 0 6px 6px 0; overflow-wrap: anywhere; }
.notice.ok { border-left-color: var(--necst-success-text); color: var(--necst-success-text); }
.notice.warn { border-left-color: var(--necst-warning-text); color: var(--necst-warning-text); }
.notice.bad { border-left-color: var(--necst-danger); color: var(--necst-danger-text); }
.callout-line { border-left: 3px solid var(--necst-brand); padding: 6px 10px; margin: 0 0 12px; background: var(--necst-brand-quiet); border-radius: 0 6px 6px 0; color: var(--necst-text-quiet); font-size: var(--necst-fs-body); }
.callout-line b { color: var(--necst-text); font-weight: 600; }

/* observation */
.run-bar { display: grid; grid-template-columns: minmax(0, 1fr) auto; gap: 14px; align-items: center; padding: 12px 14px; border-radius: 10px; background: var(--necst-surface-2); margin-bottom: 12px; }
.run-target { min-width: 0; }
.run-target .name { font-size: 20px; font-weight: 600; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.run-target .sub { color: var(--necst-text-quiet); font-size: var(--necst-fs-body); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.run-actions { display: flex; gap: 8px; align-items: center; }
#startObs::part(label)::before { content: "\25B6"; font-size: 11px; margin-right: 8px; }
.obs-file-line { display: grid; grid-template-columns: 150px minmax(0, 1fr) auto auto; gap: 8px; align-items: end; }
.obs-full-path { color: var(--necst-text-quiet); font-family: var(--mono); font-size: var(--necst-fs-label); overflow-x: auto; white-space: nowrap; }
.obs-check-row { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; margin: 12px 0 4px; }
.obs-check-row .grow { flex: 1 1 auto; }
.obs-output-dir { display: none; margin: 14px 0 0; padding: 10px 14px; border: 1px solid var(--necst-border); border-radius: 8px; background: var(--necst-field); }
.obs-output-dir.visible { display: block; }
.obs-output-dir .output-path-row { display: flex; align-items: center; gap: 12px; min-width: 0; }
.obs-output-dir .output-title { color: var(--necst-text-quiet); font-size: var(--necst-fs-body); white-space: nowrap; }
.obs-output-dir code { flex: 1; min-width: 0; overflow-x: auto; white-space: nowrap; font-size: var(--necst-fs-value); color: var(--necst-text); }
.obs-output-dir .output-meta { color: var(--necst-text-quiet); font-size: var(--necst-fs-label); margin-top: 4px; overflow-wrap: anywhere; }
.obs-output-dir .output-meta code { font-size: var(--necst-fs-label); color: var(--necst-text); }
.recovery-box { margin: 0 0 12px; }
.recovery-box .recovery-title { color: var(--necst-danger-text); font-weight: 600; margin-bottom: 8px; display: block; }
.recovery-box .actions .hint-text { font-size: var(--necst-fs-label); }
.advanced-toggle { margin-top: 12px; }
#obsFile { width: 100%; color: var(--necst-text-quiet); font-size: var(--necst-fs-body); }
#obsFile::file-selector-button { background: var(--necst-surface-2); color: var(--necst-text); border: 1px solid var(--necst-border); border-radius: 6px; padding: 6px 12px; margin-right: 10px; font: inherit; cursor: pointer; }
.native-field { display: grid; gap: 4px; margin-bottom: 12px; }
.native-field label { color: var(--necst-text-quiet); font-size: var(--necst-fs-label); }
input.native, select.native, input[type="text"].native {
  width: 100%; height: 36px; padding: 0 12px; font: inherit; font-size: var(--necst-fs-value);
  color: var(--necst-text); background: var(--necst-field); border: 1px solid var(--necst-border); border-radius: var(--necst-radius-control);
}
input.native:focus, select.native:focus { outline: 2px solid var(--necst-brand); outline-offset: 0; }
.invalid { border-color: var(--necst-danger) !important; }
.valid { border-color: var(--necst-success-text) !important; }

/* manual control */
.encoders { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; margin-bottom: 8px; }
.enc-label { color: var(--necst-text-quiet); font-size: var(--necst-fs-body); }
.enc-value { font-size: var(--necst-fs-big); font-weight: 700; line-height: 1.2; font-variant-numeric: tabular-nums; }
.kv-list { display: grid; gap: 4px; margin: 8px 0 14px; }
.kv { display: grid; grid-template-columns: 150px minmax(0, 1fr); gap: 12px; color: var(--necst-text-quiet); font-size: var(--necst-fs-value); }
.kv b { color: var(--necst-text); font-weight: 400; overflow-wrap: anywhere; }
.kv b.bad { color: var(--necst-danger-text); }
.kv b.warn { color: var(--necst-warning-text); }
wa-tab-group { --indicator-color: var(--necst-brand-text); --track-color: var(--necst-border); --track-width: 1px; }
wa-tab { font-size: var(--necst-fs-value); }
wa-tab::part(base) { padding: 0.7em 1em; }
wa-tab-panel { --padding: 14px 0 0; }
.limit-line { color: var(--necst-text-quiet); font-size: var(--necst-fs-label); }
.remote-summary { display: inline-flex; align-items: center; gap: 12px; }
.subgrid { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 12px; }
.row > *, .row3 > *, .subgrid > *, .obs-file-line > * { min-width: 0; }
.subcard { border: 1px solid var(--necst-border); border-radius: 10px; padding: 12px; background: var(--necst-field); min-width: 0; }
.subcard h3 { margin: 0 0 8px; font-size: var(--necst-fs-value); font-weight: 600; }
.subcard.op-running { border-color: var(--necst-warning-border); }
.subcard.op-starting { border-color: var(--necst-brand); }
.subcard.op-attention { border-color: var(--necst-danger-border); }

/* observation log */
.obslog-current { display: flex; flex-wrap: wrap; align-items: center; gap: 8px 12px; margin-bottom: 4px; }
.obslog-current .file { font-size: var(--necst-fs-value); font-weight: 600; overflow-wrap: anywhere; min-width: 0; }
.obslog-current .started { color: var(--necst-text-quiet); font-size: var(--necst-fs-body); }
.obslog-current .spacer { flex: 1 1 auto; }
.obslog-help-text { margin: 4px 0 8px; padding: 8px 10px; border-radius: 8px; background: var(--necst-brand-quiet); color: var(--necst-text-quiet); font-size: var(--necst-fs-label); white-space: pre-line; }
.obslog-users { display: grid; grid-template-columns: 180px minmax(0, 1fr) auto; gap: 8px 10px; align-items: end; margin: 12px 0 8px; }
.obslog-last { margin-top: 8px; color: var(--necst-text-quiet); font-size: var(--necst-fs-body); overflow-wrap: anywhere; }
.obslog-warning { color: var(--necst-warning-text); font-size: var(--necst-fs-label); margin-top: 4px; }
.obslog-recent { max-height: 220px; overflow: auto; border: 1px solid var(--necst-border); border-radius: 8px; max-width: 100%; margin-top: 4px; }
.obslog-recent table { width: max-content; min-width: 100%; border-collapse: collapse; font-size: var(--necst-fs-label); }
.obslog-recent th, .obslog-recent td { padding: 5px 8px; border-bottom: 1px solid var(--necst-border); text-align: left; vertical-align: top; white-space: nowrap; }
.obslog-recent th { color: var(--necst-text-quiet); font-weight: 600; background: var(--necst-surface-2); position: sticky; top: 0; }
.obslog-recent td:nth-child(4), .obslog-recent td:nth-child(7) { max-width: 260px; overflow: hidden; text-overflow: ellipsis; }
.help-button::part(base) { border-radius: 50%; width: 32px; padding: 0; }
.help-button { --wa-form-control-padding-inline: 0; }
.file-empty { color: var(--necst-text-quiet); padding: 12px; }

/* operation log */
.log { max-height: 300px; overflow: auto; border: 1px solid var(--necst-border); border-radius: 8px; background: var(--necst-field); }
.log-row { display: grid; grid-template-columns: 76px 64px minmax(0, 1fr); gap: 10px; align-items: center; padding: 7px 12px; font-size: var(--necst-fs-value); }
.log-row:nth-child(even) { background: rgba(255,255,255,0.025); }
.log-row .time { color: var(--necst-text-quiet); font-family: var(--mono); font-size: var(--necst-fs-body); }
.log-row .msg { overflow-wrap: anywhere; }
.log-row.is-warn .msg { color: var(--necst-warning-text); }
.log-row.is-bad .msg { color: var(--necst-danger-text); }
.log-empty { padding: 12px; color: var(--necst-text-quiet); }

/* runtime */
.rt-section { margin: 0 0 14px; }
.rt-section h3 { margin: 0 0 6px; font-size: var(--necst-fs-label); font-weight: 600; letter-spacing: 0.06em; text-transform: uppercase; color: var(--necst-text-quiet); }
.rt-list { display: grid; gap: 3px; }
.rt-row { display: grid; grid-template-columns: 140px minmax(0, 1fr); gap: 12px; font-size: var(--necst-fs-value); }
.rt-row > span:first-child { color: var(--necst-text-quiet); }
.rt-row b { font-weight: 400; overflow-wrap: anywhere; word-break: break-word; }
.rt-warnings { color: var(--necst-warning-text); font-size: var(--necst-fs-body); }
.runtime-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); gap: 12px; align-items: start; }
.runtime-card { border: 1px solid var(--necst-border); border-radius: 10px; padding: 12px; background: var(--necst-field); min-width: 0; }
.runtime-card h3 { margin: 0 0 4px; font-size: var(--necst-fs-value); font-weight: 600; color: var(--necst-brand-text); }
.runtime-card .card-hint { margin: 0 0 8px; color: var(--necst-text-quiet); font-size: var(--necst-fs-label); line-height: 1.35; }
.runtime-card.wide { grid-column: 1 / -1; }
.runtime-card.recovery { border-color: var(--necst-warning-border); }
.runtime-list { display: grid; gap: 6px; font-size: var(--necst-fs-body); color: var(--necst-text-quiet); min-width: 0; }
.runtime-list b { color: var(--necst-text); font-weight: 500; overflow-wrap: anywhere; }
.recovery-muted { color: var(--necst-text-quiet); font-size: var(--necst-fs-label); line-height: 1.35; }
.mini-actions { display: flex; flex-wrap: wrap; gap: 8px; margin-top: 8px; align-items: center; }
.process-row { border-top: 1px dashed var(--necst-border); padding-top: 8px; margin-top: 8px; color: var(--necst-text-quiet); }
.process-row:first-child { border-top: 0; margin-top: 0; padding-top: 0; }
.process-row .process-title { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; color: var(--necst-text); font-weight: 600; }
.process-row .process-meta { margin-top: 2px; color: var(--necst-text-quiet); font-size: var(--necst-fs-label); }
.process-row .process-log-paths { margin-top: 4px; font-size: var(--necst-fs-label); overflow-wrap: anywhere; }
.process-row wa-button { margin-top: 8px; }
.runtime-path { overflow-wrap: anywhere; word-break: break-word; line-height: 1.35; }
.log-browser-text { max-height: 260px; overflow: auto; white-space: pre-wrap; word-break: break-word; background: var(--necst-page); border: 1px solid var(--necst-border); border-radius: 8px; padding: 8px; font-family: var(--mono); font-size: var(--necst-fs-label); color: var(--necst-text-quiet); }
.log-choice { display: block; width: 100%; height: auto; min-height: 0; text-align: left; margin-top: 6px; padding: 8px 10px; font: inherit; font-size: var(--necst-fs-body); color: var(--necst-text); background: var(--necst-surface-2); border: 1px solid var(--necst-border); border-radius: 6px; cursor: pointer; }
.log-choice:hover { border-color: var(--necst-brand); }
.log-choice.latest { border-color: var(--necst-success-text); }
.log-choice .log-choice-title { display: block; font-weight: 600; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.log-choice .log-choice-sub { display: block; color: var(--necst-text-quiet); font-size: var(--necst-fs-label); overflow-wrap: anywhere; margin-top: 2px; }
.ok { color: var(--necst-success-text); }
.warn { color: var(--necst-warning-text); }
.bad { color: var(--necst-danger-text); }

/* NTP offsets */
.ntp-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(110px, 1fr)); gap: 8px; }
.ntp-tile { border-radius: 8px; background: var(--necst-surface-2); padding: 8px 12px; min-width: 0; }
.ntp-tile .n { color: var(--necst-text-quiet); font-size: var(--necst-fs-label); overflow-wrap: anywhere; }
.ntp-tile .v { font-weight: 700; font-size: var(--necst-fs-value); font-variant-numeric: tabular-nums; }
.ntp-tile.warn { background: var(--necst-warning-quiet); } .ntp-tile.warn .v { color: var(--necst-warning-text); }
.ntp-tile.bad { background: var(--necst-danger-quiet); } .ntp-tile.bad .v { color: var(--necst-danger-text); }

/* launcher failure */
#launcherFailureBanner .failure-title { color: var(--necst-danger-text); font-weight: 600; }
#launcherFailureBanner .failure-summary { margin-top: 2px; font-size: var(--necst-fs-value); overflow-wrap: anywhere; }
#launcherFailureBanner .failure-meta { margin-top: 4px; color: var(--necst-text-quiet); font-size: var(--necst-fs-label); overflow-wrap: anywhere; }
#launcherFailureBanner .failure-actions { display: flex; flex-wrap: wrap; gap: 8px; margin-top: 10px; align-items: center; }
#launcherFailureBanner pre { margin: 10px 0 0; max-height: 260px; overflow: auto; white-space: pre-wrap; border: 1px solid var(--necst-danger-border); border-radius: 8px; padding: 8px; background: rgba(0,0,0,0.25); color: var(--necst-text); font-size: var(--necst-fs-label); }

/* file chooser dialog */
wa-dialog.obs-chooser { --width: min(980px, calc(100vw - 32px)); --body-spacing: 14px; --header-spacing: 14px; --footer-spacing: 12px; }
wa-dialog.obs-chooser::part(dialog) { background: var(--necst-surface); border: 1px solid var(--necst-border); border-radius: var(--necst-radius-card); }
wa-dialog.obs-chooser::part(title) { font-size: var(--necst-fs-title); }
.file-chooser-toolbar { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; margin-bottom: 10px; }
.file-chooser-toolbar select { flex: 1 1 260px; min-width: 180px; width: auto; }
.file-chooser-path { display: grid; grid-template-columns: 1fr auto; gap: 8px; align-items: center; margin-bottom: 10px; }
.server-file-browser { height: 300px; overflow: auto; border: 1px solid var(--necst-border); border-radius: 8px; background: var(--necst-field); padding: 4px; font-family: var(--mono); font-size: var(--necst-fs-body); }
.file-row { height: auto; min-height: 0; display: grid; grid-template-columns: 28px minmax(0, 1fr) auto; gap: 8px; align-items: center; width: 100%; border: 0; border-radius: 6px; background: transparent; color: var(--necst-text); text-align: left; padding: 6px 8px; cursor: pointer; font: inherit; }
.file-row:hover, .file-row:focus { background: var(--necst-brand-quiet); outline: none; }
.file-row.directory .file-name { color: var(--necst-brand-text); font-weight: 600; }
.file-row .file-name { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.file-row .file-meta { color: var(--necst-text-quiet); font-size: var(--necst-fs-label); white-space: nowrap; }
.file-row.selected { background: var(--necst-success-quiet); box-shadow: inset 0 0 0 1px var(--necst-success-text); }
.dialog-footer { display: flex; align-items: center; justify-content: space-between; gap: 10px; width: 100%; }

.page-foot { color: var(--necst-text-quiet); font-size: var(--necst-fs-label); padding-top: 4px; }

@media (max-width: 1050px) {
  .authority { text-align: left; }
  .page { padding: 14px; }
  .tiles { grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); }
  .main-grid { grid-template-columns: 1fr; gap: 16px; }
  .col-splitter { display: none; }
  .row, .row3, .subgrid, .encoders { grid-template-columns: 1fr; }
  .encoders { grid-template-columns: 1fr 1fr; }
  .run-bar { grid-template-columns: 1fr; }
  .obs-file-line { grid-template-columns: 1fr 1fr; }
  .obs-file-line > wa-select, .obs-file-line > wa-input { grid-column: 1 / -1; }
  .obslog-users { grid-template-columns: 1fr; }
  .kv, .rt-row { grid-template-columns: 1fr; gap: 0; }
  .node-health-row { grid-template-columns: 56px 1fr; }
  .node-health-row .name { grid-column: 1 / -1; }
  .log-row { grid-template-columns: 70px 60px minmax(0, 1fr); }
}
@media (max-width: 760px) {
  .obs-output-dir .output-path-row { flex-wrap: wrap; }
  .dialog-footer { flex-direction: column; align-items: stretch; }
}
</style>
</head>
<body>
<header class="appbar necst-appbar" id="consoleHeader" data-accent="warning">
  <div class="necst-appbar-inner">
    <a class="necst-brand" href="/" title="NECST Operator Console">
      <span class="necst-brand-text"><span class="necst-title"><b>NECST</b> Operator Console</span><span class="necst-site" id="telescopeLabel">site: &ndash;</span></span>
    </a>
    <nav class="necst-seg" aria-label="Pages">
      <span aria-current="page">Console</span>
      <wa-button id="openProgress" appearance="plain" title="Start or open the progress-monitor server managed by this console. If this console exits, only a console-owned progress server stops.">Progress &#8599;</wa-button>
      <a id="navQuicklook" href="#" target="_blank" rel="noopener">Quicklook &#8599;</a>
    </nav>
    <wa-badge id="modeBadge" variant="warning" pill>LIVE</wa-badge>
    <span class="necst-appbar-spacer"></span>
    <div class="necst-pill auth-pill" title="Authority is needed for start / move / calibration actions. STOP and ABORT never need it.">
      <div class="authority">
        <div class="auth-main" id="authorityText">Authority: free</div>
        <small>STOP / ABORT never need it</small>
      </div>
      <wa-button id="authorityButton" variant="brand" appearance="accent" size="s">Acquire authority</wa-button>
    </div>
    <span class="necst-vsep" aria-hidden="true"></span>
    <div class="appbar-actions safety-actions">
      <wa-button id="abortObs" variant="danger" appearance="outlined" title="Abort a running observation sequence and request recorder/gate/progress cleanup. Safety action: kept clickable even if status has not yet detected observing.">ABORT observation</wa-button>
      <wa-button id="stopButton" variant="danger" appearance="accent" title="Stop antenna motion immediately. Safety action: always clickable.">STOP antenna</wa-button>
    </div>
  </div>
</header>
<main class="page">
  <wa-callout id="modeCallout" class="mode-callout" variant="warning">
    <span class="dot" aria-hidden="true"></span>
    <strong id="modeCalloutTitle">Live mode</strong>
    <span id="modeCalloutText">Live writes enabled &mdash; mount, chopper, recorder and SG commands go to hardware. Dry-run shows a blue callout; guarded locks start buttons.</span>
  </wa-callout>

  <wa-callout id="launcherFailureBanner" variant="danger" hidden aria-live="polite">
    <div class="failure-title"><span class="dot" aria-hidden="true"></span> <span id="launcherFailureTitle">Last launcher error</span></div>
    <div class="failure-summary" id="launcherFailureSummary"></div>
    <div class="failure-meta" id="launcherFailureMeta"></div>
    <div class="failure-actions">
      <wa-button id="launcherFailureStderr" variant="neutral" appearance="filled-outlined" class="compact" type="button">Show stderr</wa-button>
      <wa-button id="launcherFailureStdout" variant="neutral" appearance="filled-outlined" class="compact" type="button">Show stdout</wa-button>
      <wa-button id="launcherFailureCopy" variant="neutral" appearance="filled-outlined" class="compact" type="button">Copy summary</wa-button>
      <wa-button id="launcherFailureClear" variant="brand" appearance="plain" class="compact" type="button" title="Hide only this displayed error summary. Logs and CSV records are kept.">Clear</wa-button>
    </div>
    <pre id="launcherFailureText" hidden></pre>
  </wa-callout>

  <section class="tiles" aria-label="Console status">
    <div class="tile ready" id="systemBanner" role="status" aria-live="polite">
      <div class="tile-head"><span>System</span><wa-badge id="systemBadge" variant="success" pill>OK</wa-badge></div>
      <div class="tile-value sentence" id="systemStateLabel">READY</div>
      <div class="tile-sub" id="systemStateDetail">No observation, mount move, or calibration is currently confirmed.</div>
    </div>
    <div class="tile" id="motionTile">
      <div class="tile-head"><span>Motion</span></div>
      <div class="tile-value sentence" id="motionSummary">idle</div>
      <div class="tile-sub">Task: <span id="taskSummary">none</span><span id="motionAgeText"></span></div>
    </div>
    <div class="tile dim" id="obsTile">
      <div class="tile-head"><span>Observation</span></div>
      <div class="tile-value" id="obsTileValue">None</div>
      <div class="tile-sub" id="obsTileSub">No observation recorded</div>
      <wa-button id="copyObsTileDir" variant="brand" appearance="plain" class="link" type="button" title="Copy the record directory name for analysis notebooks." hidden>Copy</wa-button>
    </div>
    <div class="tile" id="launcherTile">
      <div class="tile-head"><span>Launchers</span></div>
      <div class="tile-value" id="launcherTileValue">0 active</div>
      <div class="tile-sub" id="launcherTileSub">0 console warnings</div>
    </div>
    <div class="tile" id="healthTile">
      <div class="tile-head"><span>Health</span><wa-badge id="healthBadge" variant="neutral" pill>&hellip;</wa-badge></div>
      <div class="tile-value" id="healthTileValue">checking</div>
      <div class="tile-sub" id="healthTileSub">nodes &middot; telemetry &middot; progress &middot; NTP</div>
    </div>
  </section>

  <wa-details id="nodeHealthBox" class="health-strip" hidden>
    <div slot="summary" class="strip" id="nodeHealthSummary">
      <span class="strip-item" id="stripRos"><wa-badge variant="neutral" pill>ROS nodes</wa-badge><span class="strip-text">checking&hellip;</span></span>
      <span class="strip-item" id="stripTelemetry"></span>
      <span class="strip-item" id="stripProgress"></span>
      <span class="strip-item" id="stripNtp"></span>
      <span class="strip-item" id="statusBadges"></span>
    </div>
    <div class="node-health-details" id="nodeHealthDetails"></div>
  </wa-details>

  <div class="main-grid" id="mainGrid">
    <div class="col">
      <wa-card class="card" id="observationCard" with-header>
        <div slot="header" class="card-head">
          <div class="titles"><h2>Observation</h2></div>
          <div class="head-right"><wa-badge id="obsStateBadge" variant="neutral" pill>Idle</wa-badge></div>
        </div>

        <wa-callout id="obsRecoveryBox" class="recovery-box" variant="danger" hidden>
          <span class="recovery-title" id="obsRecoveryText">Observation launcher needs recovery. Confirm the telescope and recorder are safe, then recover:</span>
          <div class="actions">
            <wa-button id="terminateObsLauncherQuick" variant="danger" appearance="accent" class="recovery-danger" type="button" disabled title="Force-kill only the local observation launcher started by this console. Use only after Abort does not return and hardware is already confirmed safe.">Force-kill obs launcher</wa-button>
            <wa-button id="clearStaleObs" variant="neutral" appearance="filled-outlined" type="button" disabled title="Recover the console from stale progress state after confirming the telescope/recorder are safe. This archives only current progress pointer files; it does not send hardware commands or delete data.">Clear stale state</wa-button>
            <span class="hint-text">Does not send STOP &middot; telescope is already stopped</span>
          </div>
        </wa-callout>

        <div class="run-bar">
          <div class="run-target">
            <div class="name" id="runBarTitle">No obs file selected</div>
            <div class="sub" id="runBarSub">Set the NECST-side directory and filename. Start will run server-side validation before any simulated command.</div>
          </div>
          <div class="run-actions">
            <wa-button id="startObs" variant="brand" appearance="accent" disabled title="Start the selected observation sequence. Check and Dry run are optional; Start always performs server-side validation before launching.">Start observation</wa-button>
          </div>
        </div>
        <div class="notice warn" id="antennaMotionNotice" hidden></div>
        <p class="hint-text" style="margin:0 0 12px">Start needs authority and always runs server-side validation. Check and Dry run are optional and never change hardware state.</p>

        <div class="obs-file-line">
          <wa-select id="obsMode" label="Mode" value="otf" title="Observation modes supported by the obs-file launcher. RSky and SkyDip are calibration actions, not observation modes.">
            <wa-option value="otf">OTF</wa-option>
            <wa-option value="psw">PSW</wa-option>
            <wa-option value="grid">Grid</wa-option>
            <wa-option value="radio_pointing">Radio Pointing</wa-option>
          </wa-select>
          <wa-input value="" id="obsPath" label="Obs file on NECST side" readonly placeholder="choose an obs file" title="Read-only computed NECST-side path used by Start observation."></wa-input>
          <wa-button id="openObsChooser" variant="neutral" appearance="filled-outlined" type="button" title="Open the NECST-side file chooser in a dialog.">Browse...</wa-button>
          <wa-button id="previewCurrentObs" variant="neutral" appearance="filled-outlined" type="button" title="Preview the file currently shown in Obs file on NECST side.">Preview</wa-button>
        </div>
        <div id="obsPathFull" class="obs-full-path" title="Full NECST-side path used by Preview, Check, Dry run, and Start.">No obs file selected</div>

        <div class="obs-check-row" title="Optional checks. They never move the telescope, move the chopper, start recording, open gates, or apply SG settings.">
          <wa-button id="checkObs" variant="neutral" appearance="filled-outlined" title="Static obs-file check only: path/name, extension, mode, channel override, and defaults that would be applied. No hardware state changes.">Check</wa-button>
          <wa-button id="dryRunObs" variant="neutral" appearance="filled-outlined" disabled title="Build a simulated execution plan. No mount/chopper/recording/gate/SG apply commands are sent.">Dry run</wa-button>
          <span class="grow"></span>
        </div>
        <div id="obsValidation" class="notice">Choose a NECST-side obs file or enter a NECST-side path.</div>

        <wa-details class="advanced-toggle" summary="Advanced" id="obsAdvanced">
          <div class="stack">
            <div class="row">
              <div class="native-field">
                <label for="recentDir" title="Directory on the NECST-side filesystem. This is editable; selecting a file fills it automatically.">Obs directory on NECST side</label>
                <input id="recentDir" class="native" list="recentDirList" placeholder="/path/on/NECST/side" title="Directory used to construct the run path. This is a NECST-side path, not the browser PC path.">
                <datalist id="recentDirList"></datalist>
                <small>NECST-side directory. The file chooser fills this automatically.</small>
              </div>
              <wa-input value="" id="obsFilename" label="Obs filename" placeholder="e.g. orion_otf.obs" title="Filename to combine with the NECST-side directory. Accepts .obs or .toml." hint="NECST-side filename. The file chooser fills this automatically."></wa-input>
            </div>
            <wa-input value="" id="obsChannel" label="Channel override" inputmode="numeric" placeholder="empty = obs file/default"></wa-input>
            <div class="native-field">
              <label for="obsFile" title="This reads a file from the browser computer only. It does not provide a Docker/NECST absolute path and is not used for Start.">Choose local file for visual comparison only (optional local preview)</label>
              <input id="obsFile" type="file" accept=".obs,.toml,.txt" title="Preview only. The browser does not expose the Docker/NECST absolute path.">
              <small>Use this only to compare text. Observation execution uses the NECST-side path above, not the browser local file.</small>
            </div>
          </div>
        </wa-details>

        <wa-details id="obsPreviewDetails" summary="Preview selected obs file">
          <wa-textarea value="" id="obsPreview" label="Preview text" rows="8" resize="vertical" spellcheck="false" placeholder="Select a NECST-side obs file to preview the exact file that Check/Dry run/Start will use." title="NECST-side preview. The Start button uses the same computed run path."></wa-textarea>
          <small id="previewInfo">Preview: empty</small>
        </wa-details>

        <div id="obsOutputDirBox" class="obs-output-dir" aria-live="polite">
          <div class="output-path-row">
            <span class="output-title">Latest data</span>
            <code id="obsOutputDirName">not available yet</code>
            <wa-button id="copyObsOutputDir" variant="brand" appearance="plain" class="link" type="button" title="Copy the record directory name for analysis notebooks.">Copy</wa-button>
          </div>
          <div class="output-meta" id="obsOutputDirMeta">Shown when the console knows the latest record name.</div>
        </div>
      </wa-card>

      <wa-card class="card" id="observationLogCard" with-header>
        <div slot="header" class="card-head">
          <div class="titles"><h2>Observation log</h2><span class="hint">CSV &middot; observer notes</span></div>
          <div class="head-right">
            <wa-badge id="obsLogBadge" variant="brand" pill>loading</wa-badge>
            <wa-button id="obsLogRecentToggle" variant="brand" appearance="plain" class="link" type="button">Recent rows</wa-button>
          </div>
        </div>
        <div class="obslog-current">
          <span class="file mono" id="obsLogFile" title="Current observation CSV log file. This display is read-only. Use 'New timestamped CSV' or 'Use / Append CSV' to change the write target.">loading</span>
          <span class="started">started <span id="obsLogCreated"></span></span>
          <span class="spacer"></span>
          <wa-button id="copyObsLogPath" variant="brand" appearance="plain" class="link" type="button" title="Copy the full container path of the active CSV log.">Copy path</wa-button>
          <wa-button id="newObsLog" variant="neutral" appearance="filled-outlined" class="compact" type="button" title="Create a new CSV using the prefix and current UTC time, e.g. obslog_20260609T134032Z.csv. This does not rename the old file.">New CSV</wa-button>
          <wa-button id="obsLogDirHelp" variant="neutral" appearance="filled-outlined" class="compact help-button" type="button" aria-expanded="false" title="Log directory selection:&#10;1. NECST_OBSLOG_DIR, if set.&#10;2. <record root>/obslogs, if available.&#10;3. ~/.necst/observation_logs as fallback.&#10;This path is inside the console container. Use a bind-mounted path if you need the log on the host.">?</wa-button>
        </div>
        <div id="obsLogHelpText" class="obslog-help-text" hidden></div>

        <wa-details summary="Use specific CSV / filename prefix" style="margin:10px 0 0">
          <div class="obslog-users" style="margin-top:0">
            <wa-input id="obsLogPrefix" label="Prefix" value="obslog" maxlength="64" title="Filename prefix used by 'New timestamped CSV'."></wa-input>
            <wa-input value="" id="obsLogOpenPath" label="Use specific CSV" placeholder="night1 or night1.csv, or /container/path/night1.csv" title="Switch writing to this CSV. If it exists, append to it. If it does not exist, create it. Relative names are resolved inside the current log directory; .csv is added automatically when omitted."></wa-input>
            <wa-button id="openObsLog" variant="neutral" appearance="filled-outlined" type="button" title="Switch writing to the specified CSV. Existing files are appended; missing files are created.">Use / Append CSV</wa-button>
          </div>
        </wa-details>

        <div class="obslog-users">
          <wa-input id="obsLogUser" label="Observer" value="User" maxlength="128" title="Observer name written to subsequent CSV rows."></wa-input>
          <wa-input value="" id="obsLogComment" label="Comment" placeholder="Add a manual observation comment" title="Append a comment row to the active observation CSV log."></wa-input>
          <wa-button id="addObsLogComment" variant="brand" appearance="accent" type="button">Add comment</wa-button>
        </div>
        <div id="obsLogLast" class="obslog-last">No observation-log row yet.</div>
        <div id="obsLogWarning" class="obslog-warning"></div>
        <wa-details id="obsLogRecentDetails" summary="Recent CSV rows">
          <div id="obsLogRecent" class="obslog-recent">No rows.</div>
        </wa-details>
      </wa-card>

      <wa-card class="card" id="operationLogCard" with-header>
        <div slot="header" class="card-head">
          <div class="titles"><h2>Operation log</h2><span class="hint">UTC</span></div>
          <div class="head-right"><wa-button id="clearLog" variant="brand" appearance="plain" class="link" type="button" title="Actions accepted by the console server and validation results.">Clear</wa-button></div>
        </div>
        <div id="log" class="log"></div>
      </wa-card>
    </div>

    <div class="col-splitter" id="colSplitter" role="separator" aria-orientation="vertical" aria-label="Resize columns" aria-valuemin="30" aria-valuemax="75" tabindex="0" title="Drag to resize the columns. Double-click to reset."></div>
    <div class="col">
      <wa-card class="card" id="manualCard" with-header>
        <div slot="header" class="card-head">
          <div class="titles"><h2>Manual control</h2><span class="hint">mechanical mount</span></div>
          <div class="head-right"><wa-badge id="manualBadge" variant="neutral" pill>Ready</wa-badge></div>
        </div>
        <div class="encoders">
          <div><div class="enc-label">Encoder Az</div><div class="enc-value" id="encAzValue">&mdash;</div></div>
          <div><div class="enc-label">Encoder El</div><div class="enc-value" id="encElValue">&mdash;</div></div>
        </div>
        <div class="kv-list">
          <div class="kv"><span>Command Az / El</span><b id="cmdSummary">- / -</b></div>
          <div class="kv"><span>Chopper</span><b id="chopperSummary">OUT / pos 19700</b></div>
        </div>

        <wa-tab-group id="manualTabs">
          <wa-tab slot="nav" panel="mountPanel">Mount</wa-tab>
          <wa-tab slot="nav" panel="targetPanel">Tracking</wa-tab>
          <wa-tab slot="nav" panel="chopperPanel">Chopper</wa-tab>
          <wa-tab slot="nav" panel="calPanel">RSky / SkyDip</wa-tab>
          <wa-tab slot="nav" panel="allanPanel">Allan</wa-tab>

          <wa-tab-panel id="mountPanelTab" name="mountPanel">
            <div id="mountPanel">
              <div class="callout-line"><b>Mount Az/El means mechanical mount angle.</b> Az=360 is not automatically treated as Az=0. Invalid inputs are not sent, and the reason is shown.</div>
              <div class="row">
                <wa-input value="" id="mountAz" label="Command Az [deg]" inputmode="decimal" placeholder="e.g. 180.0" title="Decimal degrees. Mechanical mount Az, not sky Az. Must be within the site TOML Az limit."></wa-input>
                <wa-input value="" id="mountEl" label="Command El [deg]" inputmode="decimal" placeholder="e.g. 45.0" title="Decimal degrees. Mechanical mount El. Must be within the site TOML El limit."></wa-input>
              </div>
              <div class="limit-line" id="limitSummary">Site TOML limit: loading...</div>
              <small>Limits are supplied by the console server and are rechecked server-side before any command is sent.</small>
              <div id="mountValidation" class="notice">Enter Az/El.</div>
              <div class="actions">
                <wa-button id="moveMount" variant="brand" appearance="accent" disabled title="Send a mechanical mount Az/El move only after client and server validation pass.">Move mount</wa-button>
                <wa-button id="dryRunMount" variant="neutral" appearance="filled-outlined" disabled title="Validate and log the mount command without changing demo state.">Dry-run</wa-button>
                <span class="hint-text">Move needs authority</span>
              </div>
              <wa-details id="antennaRemoteDetails">
                <span slot="summary" class="remote-summary">1.85 m LOCAL / REMOTE <wa-badge id="antennaRemoteBadge" variant="neutral" pill>unknown</wa-badge></span>
                <div>
                  <div class="kv-list" style="margin-top:4px">
                    <div class="kv"><span>DO request state</span><b id="antennaRemoteStatus">unknown</b></div>
                  </div>
                  <div class="notice bad" id="antennaRemoteError" hidden></div>
                  <div class="actions">
                    <wa-button id="antennaLocal" variant="neutral" appearance="filled-outlined" type="button">LOCAL (Remote OFF)</wa-button>
                    <wa-button id="antennaRemote" variant="neutral" appearance="filled-outlined" type="button">REMOTE (Remote ON)</wa-button>
                  </div>
                </div>
              </wa-details>
            </div>
          </wa-tab-panel>

          <wa-tab-panel id="targetPanelTab" name="targetPanel">
            <div id="targetPanel">
              <div class="row">
                <wa-select id="targetKind" label="Target kind" value="sun" title="Choose a built-in solar-system target, object name, RA/Dec, or Galactic coordinates.">
                  <wa-option value="sun">Sun</wa-option>
                  <wa-option value="moon">Moon</wa-option>
                  <wa-option value="name">Object name</wa-option>
                  <wa-option value="radec">RA/Dec</wa-option>
                  <wa-option value="galactic">Galactic l/b</wa-option>
                </wa-select>
                <wa-select id="cosCorrection" label="cos correction" value="true" title="Default for offset coordinate handling. The real implementation should use site/user defaults but allow explicit override here.">
                  <wa-option value="true">on</wa-option>
                  <wa-option value="false">off</wa-option>
                </wa-select>
              </div>
              <div id="targetNameBlock" class="field" style="display:none;margin-top:12px">
                <wa-input value="" id="targetName" label="Object name" placeholder="e.g. Orion-KL" title="Object name resolved by the real telescope system. The demo only validates that it is not empty."></wa-input>
              </div>
              <div id="coordBlock" class="row" style="display:none;margin-top:12px">
                <wa-input value="" id="coord1" label="RA or l [deg]" inputmode="text" title="For RA/Dec: RA accepts decimal degrees, HH:MM:SS.s, or 05h35m17.3s. For Galactic: decimal degrees."></wa-input>
                <wa-input value="" id="coord2" label="Dec or b [deg]" inputmode="text" title="For RA/Dec: Dec accepts decimal degrees, ±DD:MM:SS.s, or -05d23m28s. For Galactic: decimal degrees."></wa-input>
              </div>
              <div class="row3">
                <wa-select id="offsetFrame" label="Offset frame" value="target_frame" title="Coordinate frame in which offset X/Y are interpreted.">
                  <wa-option value="target_frame">target frame</wa-option>
                  <wa-option value="altaz">AltAz</wa-option>
                  <wa-option value="radec">RA/Dec</wa-option>
                  <wa-option value="galactic">Galactic</wa-option>
                </wa-select>
                <wa-input id="offsetX" label="Offset X [arcsec]" value="0" inputmode="decimal" title="Offset X in arcseconds. The real implementation converts this to degrees internally."></wa-input>
                <wa-input id="offsetY" label="Offset Y [arcsec]" value="0" inputmode="decimal" title="Offset Y in arcseconds. The real implementation converts this to degrees internally."></wa-input>
              </div>
              <div id="targetValidation" class="notice">Target tracking can be started.</div>
              <div class="actions">
                <wa-button id="startTracking" variant="brand" appearance="accent">Start tracking</wa-button>
                <wa-button id="stopTracking" variant="neutral" appearance="filled-outlined" title="Stops target tracking by sending the same antenna-stop operation used by STOP, but is enabled only for tracking context.">Stop tracking</wa-button>
                <span class="hint-text">Stop tracking = antenna stop (same as STOP)</span>
              </div>
            </div>
          </wa-tab-panel>

          <wa-tab-panel id="chopperPanelTab" name="chopperPanel">
            <div id="chopperPanel">
              <div class="kv-list" style="margin-top:0">
                <div class="kv"><span>Chopper state</span><b id="chopperState">OUT</b></div>
                <div class="kv"><span>Position</span><b id="chopperPos">19700</b></div>
                <div class="kv"><span>Status age</span><b id="chopperAge">live demo</b></div>
              </div>
              <div class="notice ok">The current chopper state is shown continuously. The status button only logs a manual refresh.</div>
              <div class="actions">
                <wa-button id="chopperIn" variant="neutral" appearance="filled-outlined" aria-pressed="false">Chopper IN</wa-button>
                <wa-button id="chopperOut" variant="brand" appearance="accent" class="selected" aria-pressed="true">Chopper OUT (current)</wa-button>
                <wa-button id="chopperStatus" variant="neutral" appearance="plain">Log status</wa-button>
              </div>
              <wa-details summary="Maintenance actions">
                <div class="notice warn">Home/recover/alarm reset are maintenance actions and should not be visually dominant.</div>
                <div class="actions">
                  <wa-button id="chopperAlarmReset" variant="neutral" appearance="filled-outlined">Alarm reset</wa-button>
                  <wa-button id="chopperHome" variant="neutral" appearance="filled-outlined">Home</wa-button>
                  <wa-button id="chopperRecover" variant="danger" appearance="accent">Recover</wa-button>
                </div>
              </wa-details>
            </div>
          </wa-tab-panel>

          <wa-tab-panel id="calPanelTab" name="calPanel">
            <div id="calPanel">
              <div class="notice" id="calStatusNotice">RSky / SkyDip running state is also shown in the header Active badge.</div>
              <div class="subgrid">
                <div class="subcard" id="rskyCard">
                  <h3>RSky</h3>
                  <div class="stack">
                    <wa-input id="rskyN" label="n" type="number" min="1" step="1" value="1" inputmode="numeric"></wa-input>
                    <wa-input id="rskyInteg" label="integ [s]" type="number" min="0.1" step="0.5" value="5" inputmode="decimal"></wa-input>
                  </div>
                  <wa-details summary="Advanced" style="margin:10px 0">
                    <wa-input value="" id="rskyCh" label="channel" placeholder="empty = default"></wa-input>
                  </wa-details>
                  <wa-button id="runRsky" variant="brand" appearance="accent">Run RSky</wa-button>
                </div>
                <div class="subcard" id="skydipCard">
                  <h3>SkyDip</h3>
                  <wa-input id="skydipInteg" label="integ [s]" type="number" min="0.1" step="0.5" value="10" inputmode="decimal"></wa-input>
                  <wa-details summary="Advanced" style="margin:10px 0">
                    <div class="stack">
                      <wa-input value="" id="skydipCh" label="channel" placeholder="empty = default"></wa-input>
                      <div>
                        <wa-input value="" id="skydipTpRange" label="TP channel range" placeholder="blank = default; e.g. 5000 6000 17000 18000" inputmode="numeric" title="Optional. Leave blank for the default SkyDip total-power range, or enter START END integer pairs."></wa-input>
                        <small id="skydipTpRangeHelp">Optional. Leave blank unless a specific total-power channel range is needed. Use integer START END pairs.</small>
                      </div>
                    </div>
                  </wa-details>
                  <wa-button id="runSkydip" variant="brand" appearance="accent">Run SkyDip</wa-button>
                </div>
              </div>
              <p class="hint-text" style="margin:12px 0 0">RSky / SkyDip need authority, like other start actions.</p>
            </div>
          </wa-tab-panel>

          <wa-tab-panel id="allanPanelTab" name="allanPanel">
            <div id="allanPanel">
              <div class="notice" id="allanStatusNotice">Allan running state is also shown in the header Active badge.</div>
              <div class="subcard" id="allanCard">
                <h3>Allan variance</h3>
                <div class="subgrid">
                  <wa-select id="allanLoad" label="Load" value="hot" title="What to look at without interruption. HOT shows the stability of the instrument; SKY includes the atmosphere.">
                    <wa-option value="hot">HOT (instrument)</wa-option>
                    <wa-option value="sky">SKY (with atmosphere)</wa-option>
                  </wa-select>
                  <wa-input id="allanTime" label="time [min]" type="number" min="0" step="10" value="60" inputmode="decimal" title="Length of the continuous section. Integration times up to about 1/9 of this can be evaluated."></wa-input>
                  <wa-select id="allanSave" label="Channels to save" value="full">
                    <wa-option value="full">Full band, binned</wa-option>
                    <wa-option value="obs">Velocity ranges in obs file</wa-option>
                  </wa-select>
                  <wa-input value="" id="allanCh" label="channel" placeholder="empty = 1024" inputmode="numeric" title="Power of 2."></wa-input>
                </div>
                <div id="allanObsBlock" style="margin-top:12px" hidden>
                  <wa-input value="" id="allanObs" label="Obs file (NECST side)" placeholder="/root/obs/orion.obs" title="Only the recording setup and target velocity reference are used. The antenna does not track the target."></wa-input>
                  <div class="actions" style="margin-top:8px">
                    <wa-button id="allanBrowseObs" variant="neutral" appearance="filled-outlined" type="button" title="Choose a file on the NECST side. The file selected in Observation is not changed.">Browse...</wa-button>
                    <wa-button id="allanUseObs" variant="neutral" appearance="plain" type="button">Use file selected in Observation</wa-button>
                  </div>
                </div>
                <wa-details summary="Advanced" style="margin:12px 0">
                  <div class="subgrid">
                    <wa-input id="allanSettle" label="settle [s]" type="number" min="0" step="5" value="30" inputmode="decimal" title="Wait time before the continuous section."></wa-input>
                    <wa-input id="allanCal" label="cal [s]" type="number" min="0" step="5" value="10" inputmode="decimal" title="Calibration with the opposite load, before and after. 0 to skip."></wa-input>
                    <wa-input value="" id="allanAz" label="Az [deg]" placeholder="empty = current" inputmode="decimal"></wa-input>
                    <wa-input value="" id="allanEl" label="El [deg]" placeholder="empty = current" inputmode="decimal"></wa-input>
                  </div>
                </wa-details>
                <div class="notice bad" id="allanError" hidden></div>
                <wa-button id="runAllan" variant="brand" appearance="accent">Run Allan</wa-button>
              </div>
              <p class="hint-text" style="margin:12px 0 0">Allan needs authority, like other start actions.</p>
            </div>
          </wa-tab-panel>
        </wa-tab-group>
      </wa-card>

      <wa-card class="card" id="runtimeCard" with-header>
        <div slot="header" class="card-head">
          <div class="titles"><h2>Runtime</h2><span class="hint">status, data paths, recovery tools</span></div>
          <div class="head-right"><wa-button id="refreshRuntime" variant="brand" appearance="plain" class="link" type="button">Refresh</wa-button></div>
        </div>
        <div class="rt-section">
          <h3>Site and mode</h3>
          <div class="rt-list">
            <div class="rt-row"><span>Action mode</span><b id="runtimeActionMode">loading</b></div>
            <div class="rt-row"><span>Live writes</span><b id="runtimeLiveWrites">loading</b></div>
            <div class="rt-row"><span>Status refresh</span><b id="runtimeStatusRefresh">loading</b></div>
            <div class="rt-row"><span>Live telemetry</span><b id="runtimeLiveTelemetry">loading</b></div>
            <div class="rt-row"><span>Observatory</span><b id="runtimeObservatory">loading</b></div>
            <div class="rt-row"><span>Config source</span><b id="runtimeConfigSource">loading</b></div>
            <div class="rt-row" title="site config path"><span>Path</span><b id="runtimeConfigPath">loading</b></div>
            <div class="rt-row"><span>Capabilities</span><b id="runtimeCapabilities">loading</b></div>
          </div>
        </div>
        <div class="rt-section">
          <h3>Current data</h3>
          <div class="rt-list">
            <div class="rt-row"><span>Record</span><b id="runtimeRecordName">loading</b></div>
            <div class="rt-row" title="Local PC path if configured; otherwise the data path visible to this console is shown."><span>Record path</span><b id="runtimeLocalRecordingDir">loading</b></div>
            <div class="rt-row" title="Expected NECST recorder output directory inside the console/container environment"><span>Container data</span><b id="runtimeRecordingDir">loading</b></div>
            <div class="rt-row" title="Progress sidecar directory"><span>Progress sidecar</span><b id="runtimeProgressRecordDir">loading</b></div>
          </div>
        </div>
        <div class="rt-section">
          <h3>Progress monitor</h3>
          <div class="rt-list">
            <div class="rt-row"><span>State</span><b id="runtimeProgressMonitor">loading</b></div>
            <div class="rt-row" title="launcher log directory"><span>Log dir</span><b id="runtimeLauncherLogDir">loading</b></div>
          </div>
        </div>
        <div class="rt-section">
          <h3>Warnings</h3>
          <div id="runtimeWarnings" class="runtime-list rt-warnings">loading</div>
        </div>

        <wa-details class="runtime-advanced" summary="Advanced recovery &amp; logs">
          <div class="runtime-grid advanced">
            <div class="runtime-card recovery wide">
              <h3>Stuck local launchers (recovery only)</h3>
              <p class="card-hint">Local child processes started by this console. These are not telescope, recorder, or XFFTS nodes.</p>
              <wa-callout variant="warning" style="margin-bottom:10px"><b>Use only when ABORT does not return.</b><br>First press STOP/ABORT and confirm the telescope, recorder, and XFFTS are safe. These buttons only kill local launcher processes started by this console; they do not send any hardware STOP command.</wa-callout>
              <div class="runtime-list">
                <div>Counts: <b id="runtimeProcessCounts">loading</b></div>
                <div id="runtimeProcesses">loading</div>
                <div class="mini-actions">
                  <wa-button id="terminateObsLauncher" variant="danger" appearance="filled-outlined" class="recovery-danger" title="Force-kill only the local observation launcher subprocess. This does not send telescope STOP, recorder STOP, or XFFTS STOP.">Force-kill local observation launcher</wa-button>
                  <wa-button id="terminateCalLauncher" variant="danger" appearance="filled-outlined" class="recovery-danger" title="Force-kill only the local calibration launcher subprocess. This does not send telescope STOP, recorder STOP, or XFFTS STOP.">Force-kill local calibration launcher</wa-button>
                  <wa-button id="terminateAllLaunchers" variant="danger" appearance="filled-outlined" class="recovery-danger" title="Force-kill all local launcher subprocesses started by this console. This does not send telescope STOP, recorder STOP, or XFFTS STOP.">Force-kill all local launchers</wa-button>
                </div>
                <div class="recovery-muted">Normal operation: use STOP and ABORT. Use force-kill only for a stuck local launcher after hardware safety is confirmed.</div>
              </div>
            </div>
            <div class="runtime-card wide">
              <h3>Launcher stdout/stderr files</h3>
              <p class="card-hint">Debug logs for local launcher subprocesses. Latest logs are listed first. Observer-facing history is in the Observation log CSV; internal action history is below.</p>
              <div class="runtime-list">
                <div id="runtimeLogBrowserSummary">Select a launcher log below. Latest first.</div>
                <div id="runtimeLauncherLogChoices"><span class="hint-text">No launcher log recorded.</span></div>
                <div id="runtimeLogBrowserText" class="log-browser-text">Select a launcher stdout/stderr log to display its tail.</div>
              </div>
            </div>
            <div class="runtime-card wide">
              <h3>Internal operator/action log</h3>
              <p class="card-hint">Persistent operator_console.jsonl for internal console actions, API results, recovery/debug traces, and CSV write warnings. Use the Observation log CSV for observer-facing notes.</p>
              <div class="runtime-list">
                <div class="runtime-path" title="internal operator/action JSONL path">Path: <b id="runtimeOperatorLog">loading</b></div>
                <div class="mini-actions">
                  <wa-button id="loadOperatorLog" variant="neutral" appearance="filled-outlined" title="Show the persistent internal operator/action JSONL tail here">Show latest internal log</wa-button>
                </div>
                <div id="runtimeOperatorLogText" class="log-browser-text">Click &ldquo;Show latest internal log&rdquo; to display recent internal console actions and debug traces.</div>
              </div>
            </div>
            <div class="runtime-card">
              <h3>Self-check</h3>
              <p class="card-hint">Read-only console self-check. It does not move hardware.</p>
              <div class="runtime-list">
                <div>Status: <b id="runtimeSelfCheckStatus">not run</b></div>
                <div id="runtimeSelfCheckSummary" class="runtime-path">Run self-check before live operation.</div>
                <div class="mini-actions">
                  <wa-button id="runSelfCheck" variant="neutral" appearance="filled-outlined" title="Run read-only console self-checks; no telescope command is sent">Run self-check</wa-button>
                </div>
              </div>
            </div>
            <div class="runtime-card">
              <h3>Shutdown cleanup</h3>
              <p class="card-hint">What this console would clean up on shutdown. No automatic hardware command is sent from here.</p>
              <div class="runtime-list">
                <div>Status: <b id="runtimeShutdownStatus">loading</b></div>
                <div>Stop local launchers on console shutdown: <b id="runtimeShutdownTerminate">loading</b></div>
                <div>Last cleanup: <b id="runtimeShutdownLast">loading</b></div>
                <div id="runtimeShutdownSummary" class="runtime-path">loading</div>
              </div>
            </div>
          </div>
        </wa-details>
      </wa-card>

      <wa-card class="card" id="ntpCard" with-header>
        <div slot="header" class="card-head">
          <div class="titles"><h2>NTP offsets</h2><span class="hint">warn &gt; 1 ms</span></div>
          <div class="head-right"><span class="hint-text" id="ntpCheckedAt"></span></div>
        </div>
        <div class="ntp-grid" id="ntpOffsets"><span class="hint-text">Waiting for NTP health&hellip;</span></div>
      </wa-card>
    </div>
  </div>

  <wa-dialog id="obsChooserModal" class="obs-chooser" label="Choose NECST-side obs file" with-footer light-dismiss aria-label="Choose NECST-side obs file">
    <p class="hint-text" style="margin:0 0 10px">This behaves like a file chooser for the filesystem visible to the console process.</p>
    <div aria-label="NECST-side file chooser">
      <div class="file-chooser-toolbar">
        <wa-button id="serverObsHome" variant="neutral" appearance="filled-outlined" class="compact" type="button" title="Return to the selected location.">Home</wa-button>
        <wa-button id="serverObsUp" variant="neutral" appearance="filled-outlined" class="compact" type="button" title="Move to the parent directory.">Up</wa-button>
        <wa-button id="refreshServerObs" variant="neutral" appearance="filled-outlined" class="compact" type="button" title="Refresh the NECST-side directory listing.">Refresh</wa-button>
        <select id="serverObsRoot" class="native" title="Quick locations visible to the console process."></select>
      </div>
      <div class="file-chooser-path">
        <wa-input value="" id="serverObsDir" placeholder="type or browse a folder visible to the console" title="Directory to list on the NECST/console side. This is not the browser PC path."></wa-input>
        <wa-button id="goServerObsDir" variant="neutral" appearance="filled-outlined" type="button" title="Open the typed NECST-side folder.">Open</wa-button>
      </div>
      <div id="serverObsFiles" class="server-file-browser" role="listbox" aria-label="NECST-side files">
        <div class="file-empty">Loading...</div>
      </div>
    </div>
    <div slot="footer" class="dialog-footer">
      <small id="serverObsInfo">NECST-side file chooser: not loaded</small>
      <span class="actions">
        <wa-button id="closeObsChooser" variant="neutral" appearance="filled-outlined" type="button">Close</wa-button>
        <wa-button id="useSelectedObs" variant="brand" appearance="accent" type="button" disabled>Use selected file</wa-button>
      </span>
    </div>
  </wa-dialog>

  <div class="page-foot">NECST Operator Console Demo &middot; standalone layout preview / no ROS / no telescope command</div>
</main>
<script>
const qs = (id) => document.getElementById(id);
const state = {
  sessionId: localStorage.getItem('necstConsoleDemoSession') || crypto.randomUUID(),
  obsChecked: false,
  siteLimits: {az_min: 5, az_max: 355, el_min: 5, el_max: 85},
  capabilities: {},
  liveActions: {guarded: false, enabled: false},
  lastSelfCheck: null,
  lastStatus: null,
  timeSync: null,
  pendingOperation: null,
  currentOperation: {phase: 'ready', kind: 'idle', label: 'READY'},
  lastActionResponse: null,
  lastAntennaRemoteResult: null,
  antennaModeChange: null,
  demoObsBrowser: false,
  selectedObsPath: "",
  progressLaunch: {active: false, openedUrl: "", message: ""}
};
localStorage.setItem('necstConsoleDemoSession', state.sessionId);

const FORM_STORAGE_PREFIX = 'necstConsole.form.';
const PERSISTED_FORM_FIELDS = [
  'obsMode', 'recentDir', 'obsFilename', 'obsChannel',
  'mountAz', 'mountEl',
  'targetKind', 'targetName', 'coord1', 'coord2', 'offsetFrame', 'offsetX', 'offsetY', 'cosCorrection',
  'rskyN', 'rskyInteg', 'rskyCh',
  'skydipInteg', 'skydipCh', 'skydipTpRange',
  'allanLoad', 'allanTime', 'allanSave', 'allanCh', 'allanObs', 'allanSettle', 'allanCal', 'allanAz', 'allanEl',
  'obsLogUser', 'obsLogPrefix', 'obsLogOpenPath'
];
function storageKeyForField(id) { return FORM_STORAGE_PREFIX + id; }
function saveFormField(id) {
  const el = qs(id);
  if (!el) return;
  try { localStorage.setItem(storageKeyForField(id), el.value); } catch (_) {}
}
function restoreFormField(id) {
  if (id === 'skydipTpRange') {
    restoreSkydipTpRangeField();
    return;
  }
  const el = qs(id);
  if (!el) return;
  try {
    const saved = localStorage.getItem(storageKeyForField(id));
    if (saved !== null && saved !== undefined) el.value = saved;
  } catch (_) {}
}
function setupFormPersistence() {
  PERSISTED_FORM_FIELDS.forEach(id => {
    restoreFormField(id);
    const el = qs(id);
    if (!el) return;
    ['input', 'change'].forEach(ev => el.addEventListener(ev, () => saveFormField(id)));
  });
}

function numberOrNaN(value) {
  if (String(value).trim() === '') return NaN;
  return Number(value);
}
function finite(value) { return Number.isFinite(value); }
function finiteStatusNumber(value) {
  return value !== null && value !== undefined && String(value).trim() !== '' && Number.isFinite(Number(value));
}
function parseSkydipTpRange(value) {
  const raw = String(value || '').trim();
  if (!raw) return {ok: true, value: '', tokens: []};
  const tokens = raw.replace(/,/g, ' ').split(/\s+/).filter(Boolean);
  const bad = tokens.find(t => !/^[-+]?\d+$/.test(t));
  if (bad) {
    return {ok: false, value: raw, reason: `SkyDip TP channel range must be blank or integer START END pairs. Invalid token: ${bad}`};
  }
  if (tokens.length % 2 !== 0) {
    return {ok: false, value: raw, reason: 'SkyDip TP channel range must contain START END integer pairs.'};
  }
  return {ok: true, value: tokens.map(t => String(Number(t))).join(' '), tokens};
}
function setSkydipTpRangeValidation(result) {
  const input = qs('skydipTpRange');
  const help = qs('skydipTpRangeHelp');
  if (!input || !help) return;
  const ok = !result || result.ok;
  input.classList.toggle('invalid', !ok);
  if (ok) {
    help.textContent = 'Optional. Leave blank unless a specific total-power channel range is needed. Use integer START END pairs.';
    help.style.color = '';
  } else {
    help.textContent = result.reason || 'Invalid TP channel range.';
    help.style.color = 'var(--bad)';
  }
}
function restoreSkydipTpRangeField() {
  const el = qs('skydipTpRange');
  if (!el) return;
  try {
    const saved = localStorage.getItem(storageKeyForField('skydipTpRange'));
    if (saved !== null && saved !== undefined) {
      const parsed = parseSkydipTpRange(saved);
      if (parsed.ok) {
        el.value = parsed.value;
      } else {
        el.value = '';
        localStorage.removeItem(storageKeyForField('skydipTpRange'));
        setSkydipTpRangeValidation({ok: false, reason: 'A previously saved invalid SkyDip TP range was cleared. Leave blank for default.'});
      }
    }
  } catch (_) {}
}
function skydipParamsFromUi() {
  const parsed = parseSkydipTpRange(qs('skydipTpRange') ? qs('skydipTpRange').value : '');
  setSkydipTpRangeValidation(parsed);
  if (!parsed.ok) return {ok: false, reason: parsed.reason};
  if (qs('skydipTpRange')) {
    qs('skydipTpRange').value = parsed.value;
    saveFormField('skydipTpRange');
  }
  return {ok: true, params: {integ: qs('skydipInteg').value, ch: qs('skydipCh').value, tp_range: parsed.value}};
}
function runSkydipFromUi() {
  const prepared = skydipParamsFromUi();
  if (!prepared.ok) {
    const msg = prepared.reason || 'Invalid SkyDip TP channel range.';
    try { console.warn(msg); } catch (_) {}
    const op = {phase: 'attention', kind: 'skydip', label: 'SKYDIP INPUT CHECK', detail: msg};
    state.currentOperation = op;
    applyOperationUi(op);
    return Promise.resolve({ok: false, action: 'run_skydip', reason: msg, local_validation: true});
  }
  return api('run_skydip', prepared.params, 'skydip');
}

function updateAllanSaveUi() {
  const useObs = qs('allanSave').value === 'obs';
  qs('allanCh').hidden = useObs;
  qs('allanObsBlock').hidden = !useObs;
}
function allanParamsFromUi() {
  const value = id => String(qs(id).value || '').trim();
  const useObs = value('allanSave') === 'obs';
  const params = {
    load: value('allanLoad'), time_min: value('allanTime'), settle: value('allanSettle'), cal: value('allanCal'),
    ch: useObs ? '' : value('allanCh'), obs: useObs ? value('allanObs') : '', az: value('allanAz'), el: value('allanEl')
  };
  if (!(numberOrNaN(params.time_min) > 0)) return {ok: false, reason: 'time must be positive.'};
  if (!(numberOrNaN(params.settle) >= 0)) return {ok: false, reason: 'settle must be 0 or more.'};
  if (!(numberOrNaN(params.cal) >= 0)) return {ok: false, reason: 'cal must be 0 or more.'};
  if (useObs && !/\.(obs|toml)$/i.test(params.obs)) return {ok: false, reason: 'Enter an .obs or .toml file on the NECST side.'};
  const ch = numberOrNaN(params.ch);
  if (params.ch && !(Number.isInteger(ch) && ch > 0 && Number.isInteger(Math.log2(ch)))) return {ok: false, reason: 'channel must be a power of 2.'};
  if (Boolean(params.az) !== Boolean(params.el)) return {ok: false, reason: 'Enter both Az and El, or leave both empty.'};
  if (params.az && !(finite(Number(params.az)) && finite(Number(params.el)))) return {ok: false, reason: 'Az and El must be numbers.'};
  return {ok: true, params};
}
function showAllanError(reason) {
  qs('allanError').hidden = !reason;
  qs('allanError').textContent = reason || '';
}
async function runAllanFromUi() {
  const prepared = allanParamsFromUi();
  showAllanError(prepared.reason);
  if (!prepared.ok) return;
  const data = await api('run_allan', prepared.params, 'allan');
  if (data && data.ok === false) showAllanError(data.reason || data.message || 'Not started. See the log.');
}

function parseSexagesimalAngle(value, isRa) {
  const raw = String(value || '').trim();
  if (!raw) return {ok: false, reason: 'empty coordinate'};
  const numeric = Number(raw);
  if (Number.isFinite(numeric) && /^[-+]?\d+(\.\d+)?([eE][-+]?\d+)?$/.test(raw)) {
    return {ok: true, deg: numeric, format: 'decimal degrees'};
  }
  let s = raw.replace(/−/g, '-').trim().toLowerCase();
  let sign = 1;
  if (s.startsWith('+')) s = s.slice(1).trim();
  if (s.startsWith('-')) { sign = -1; s = s.slice(1).trim(); }
  if (isRa && sign < 0) return {ok: false, reason: 'RA cannot be negative'};
  s = s
    .replace(/[hHdD°]/g, ':')
    .replace(/[mM′']/g, ':')
    .replace(/[sS″"]/g, '')
    .replace(/\s+/g, ':')
    .replace(/:+/g, ':')
    .replace(/^:/, '')
    .replace(/:$/, '');
  const parts = s.split(':').filter(x => x !== '').map(Number);
  if (parts.length < 1 || parts.length > 3 || !parts.every(Number.isFinite)) {
    return {ok: false, reason: isRa ? 'RA must be decimal degrees or HH:MM:SS.s' : 'Dec must be decimal degrees or ±DD:MM:SS.s'};
  }
  const a0 = Math.abs(parts[0]);
  const a1 = parts.length > 1 ? parts[1] : 0;
  const a2 = parts.length > 2 ? parts[2] : 0;
  if (a1 < 0 || a1 >= 60 || a2 < 0 || a2 >= 60) {
    return {ok: false, reason: 'sexagesimal minutes/seconds must be in 0..60'};
  }
  const sex = a0 + a1 / 60 + a2 / 3600;
  const deg = isRa ? sex * 15 : sign * sex;
  return {ok: true, deg, format: isRa ? 'sexagesimal hours' : 'sexagesimal degrees'};
}
function setNotice(el, kind, text) {
  el.className = 'notice' + (kind ? ' ' + kind : '');
  el.textContent = text;
}
function markInput(el, ok) {
  el.classList.remove('valid', 'invalid');
  if (ok === true) el.classList.add('valid');
  if (ok === false) el.classList.add('invalid');
}

function setText(id, text) {
  const el = qs(id);
  if (el) el.textContent = text;
}
// Client-side notices (progress launch, copy buttons).  Without this, `log` resolves
// to the <div id="log"> element and every log(...) call throws.
function log(ok, message) {
  try { (ok ? console.info : console.warn)(message); } catch (_) {}
  // Also show the notice on the page: the server-side Operation log is
  // re-rendered on every refresh, so client-only notices go to a toast.
  try {
    let box = document.getElementById('clientNotices');
    if (!box) {
      box = document.createElement('div');
      box.id = 'clientNotices';
      box.setAttribute('role', 'status');
      box.setAttribute('aria-live', 'polite');
      box.style.cssText = 'position:fixed;right:16px;bottom:16px;z-index:1000;display:flex;flex-direction:column;gap:8px;max-width:min(440px,calc(100vw - 32px));';
      document.body.appendChild(box);
    }
    const item = document.createElement('div');
    item.textContent = String(message);
    item.style.cssText = 'padding:10px 14px;border-radius:8px;font-size:var(--necst-fs-body,14px);color:var(--necst-text,#eef0f3);'
      + (ok ? 'background:var(--necst-surface-2,#22262c);border:1px solid var(--necst-border,#343941);'
            : 'background:var(--necst-warning-quiet,#42300d);border:1px solid var(--necst-warning-border,#805e1a);');
    box.appendChild(item);
    setTimeout(() => item.remove(), ok ? 4000 : 8000);
  } catch (_) {}
}
// Tell the progress page where this console lives, for its "Console" link.
function withConsoleParam(url) {
  try {
    const u = new URL(url, window.location.href);
    u.searchParams.set('console', window.location.origin + '/');
    return u.toString();
  } catch (_) {
    return url;
  }
}
// Status badges are Web Awesome <wa-badge>.  kind: ok | warn | bad | brand | info/neutral.
const BADGE_VARIANT = {ok: 'success', warn: 'warning', bad: 'danger', brand: 'brand', info: 'neutral', neutral: 'neutral'};
function badgeHtml(kind, escapedText, extraClass) {
  const cls = extraClass ? ` class="${extraClass}"` : '';
  return `<wa-badge variant="${BADGE_VARIANT[kind] || 'neutral'}" pill${cls}>${escapedText}</wa-badge>`;
}
function setBadge(elOrId, kind, text) {
  const el = typeof elOrId === 'string' ? qs(elOrId) : elOrId;
  if (!el) return;
  el.setAttribute('variant', BADGE_VARIANT[kind] || 'neutral');
  if (text !== undefined) el.textContent = text;
}
function stripItem(kind, label, text) {
  const cls = kind === 'warn' ? ' is-warn' : (kind === 'bad' ? ' is-bad' : '');
  return {cls, html: `${badgeHtml(kind, escapeHtml(label))}${text ? `<span class="strip-text">${escapeHtml(text)}</span>` : ''}`};
}
function setStripItem(id, kind, label, text) {
  const el = qs(id);
  if (!el) return;
  const item = stripItem(kind, label, text);
  el.className = 'strip-item' + item.cls;
  el.innerHTML = item.html;
}
function setDisabled(id, disabled) {
  const el = qs(id);
  if (el) el.disabled = Boolean(disabled);
}
function formatMaybeNumber(value, digits=4) {
  return finiteStatusNumber(value) ? Number(value).toFixed(digits) : '-';
}
const PENDING_ATTENTION_SEC = 15;
function lowerText(value) { return String(value ?? '').trim().toLowerCase(); }
function processCategoryActive(data, category) {
  const records = Array.isArray(data && data.processes) ? data.processes : [];
  const want = lowerText(category);
  return records.some(r => {
    const active = Boolean(r && (r.active || r.is_active || r.status === 'running' || r.status === 'active'));
    if (!active) return false;
    const haystack = [r.category, r.kind, r.name, r.action, r.label, r.command].map(lowerText).join(' ');
    return haystack === want || haystack.includes(want);
  });
}
function processMatchesKind(record, kind) {
  if (!record || !kind) return false;
  const k = lowerText(kind);
  const haystack = [record.category, record.kind, record.name, record.action, record.label, record.command].map(lowerText).join(' ');
  if (k === 'observation') return haystack.includes('observation') || haystack.includes('start_observation');
  if (k === 'rsky') return haystack.includes('rsky');
  if (k === 'skydip') return haystack.includes('skydip');
  if (k === 'allan') return haystack.includes('allan');
  if (k === 'calibration') return haystack.includes('calibration') || haystack.includes('rsky') || haystack.includes('skydip') || haystack.includes('allan');
  return haystack.includes(k);
}
function matchingRecentFinalProcess(data, pending) {
  if (!pending || !['observation', 'rsky', 'skydip', 'allan', 'calibration'].includes(pending.kind)) return null;
  const records = Array.isArray(data && data.processes) ? data.processes : [];
  const startedAt = Number(pending.startedAt || 0) / 1000.0;
  const candidates = records.filter(r => {
    if (!processMatchesKind(r, pending.kind)) return false;
    const status = lowerText(r.status);
    if (!['exited', 'failed', 'lost', 'unknown'].includes(status)) return false;
    const recStart = Number(r.started_at || 0);
    if (Number.isFinite(startedAt) && startedAt > 0 && Number.isFinite(recStart) && recStart + 2.0 < startedAt) return false;
    return true;
  });
  if (!candidates.length) return null;
  candidates.sort((a, b) => Number(b.started_at || 0) - Number(a.started_at || 0));
  return candidates[0];
}
const MOUNT_REACHED_TOL_DEG = 5.0e-4;
function mountPendingReached(data, pending) {
  if (!pending || pending.kind !== 'mount') return false;
  const targetAz = Number(pending.targetAz);
  const targetEl = Number(pending.targetEl);
  const currentAz = Number(data && data.az);
  const currentEl = Number(data && data.el);
  const azDelta = Math.min(Math.abs(currentAz - targetAz), Math.abs(((currentAz - targetAz + 180.0) % 360.0) - 180.0));
  const elDelta = Math.abs(currentEl - targetEl);
  return Number.isFinite(targetAz) && Number.isFinite(targetEl)
    && Number.isFinite(currentAz) && Number.isFinite(currentEl)
    && azDelta <= MOUNT_REACHED_TOL_DEG
    && elDelta <= MOUNT_REACHED_TOL_DEG;
}
function exclusiveStartActionKind(action) {
  const a = lowerText(action || '');
  if (a === 'start_observation') return 'observation';
  if (a === 'mount_move') return 'mount';
  if (a === 'run_rsky') return 'rsky';
  if (a === 'run_skydip') return 'skydip';
  if (a === 'run_allan') return 'allan';
  if (a === 'start_tracking') return 'tracking';
  return '';
}
function operationFromExclusiveStartGuard(data) {
  const guard = data && data.exclusive_start_guard;
  if (!guard || typeof guard !== 'object') return null;
  const kind = exclusiveStartActionKind(guard.action);
  if (!kind) return null;
  const age = Number(guard.age_sec);
  const limit = Number(guard.guard_sec ?? PENDING_ATTENTION_SEC);
  if (!Number.isFinite(age) || !Number.isFinite(limit) || age < 0 || age > limit) return null;
  const text = pendingLabel({kind});
  const message = String(guard.message || guard.action || 'start command');

  // If this page was reloaded after the command and the launcher already
  // finished, do not keep showing STARTING.  A clean quick exit returns to
  // READY; a failed exit becomes ATTENTION so the operator is guided to logs.
  const started = Number(guard.started_at || 0);
  const finalProcess = matchingRecentFinalProcess(data || {}, {kind, startedAt: started > 0 ? started * 1000.0 : 0});
  if (finalProcess) {
    const rc = finalProcess.returncode;
    const okFinal = rc === 0 || rc === '0';
    if (okFinal) {
      return {
        phase: 'ready',
        kind: 'idle',
        label: 'READY',
        detail: `${message} finished before this status view confirmed RUNNING; launcher exited normally.`
      };
    }
    return {
      phase: 'attention',
      kind,
      label: 'ATTENTION',
      detail: `${message} launcher ended with status=${finalProcess.status || 'unknown'}, returncode=${rc ?? 'unknown'}. Check launcher logs before starting again.`
    };
  }

  return {
    phase: 'starting',
    kind,
    label: text.label,
    detail: `${message} was accepted ${age.toFixed(1)} s ago; waiting for status confirmation. This may have been started from another browser or before this page was reloaded.`
  };
}
function statusHasCommand(data) {
  return finiteStatusNumber((data || {}).command_az) && finiteStatusNumber((data || {}).command_el);
}
function safetyReleaseLooksIdle(data, ageSec) {
  data = data || {};
  const sys = lowerText(data.state || 'idle');
  const finalOrIdle = ['idle', 'finished', 'aborted', 'error', 'failed', 'unknown'].includes(sys);
  if (!finalOrIdle || statusHasCommand(data)) return false;
  if (data.operator_safety_release_idle) return true;
  const src = lowerText(data.motion_live_source || '');
  // Backend versions before this patch may keep stale SKY/moving or
  // encoder-delta hysteresis after STOP.  STOP/ABORT are release requests, so
  // once the command is gone and the lifecycle is final/idle, do not let the UI
  // remain in STOP REQUESTED until ATTENTION.  Use a short grace to avoid
  // flipping READY while a command topic is still disappearing.
  if (ageSec >= 1.5 && src !== 'encoder_delta') return true;
  if (ageSec >= 3.0) return true;
  return false;
}
function actualOperationFromStatus(data) {
  data = data || {};
  const stale = data.stale_observation || {};
  if (stale.launcher_stuck || stale.running_stale) {
    const age = Number(stale.age_sec);
    const ageText = Number.isFinite(age) ? `${age.toFixed(1)} s` : 'unknown age';
    const record = stale.record_name || 'unknown record';
    if (stale.launcher_stuck) {
      const safetyAge = Number(stale.safety_release_age_sec);
      const safetyText = Number.isFinite(safetyAge) ? `${safetyAge.toFixed(1)} s since STOP/ABORT` : 'launcher still active';
      return {
        phase: 'attention',
        kind: 'observation',
        label: 'ATTENTION: OBSERVATION LAUNCHER STUCK',
        detail: `Observation launcher still appears active for ${record} while the system is error/abort-stalled (${safetyText}). Confirm hardware is safe, then force-kill the local launcher. Clear stale state may be needed after that.`
      };
    }
    return {
      phase: 'attention',
      kind: 'observation',
      label: 'ATTENTION: STALE OBSERVATION STATE',
      detail: `Progress still says observation is running for ${record}, but no active launcher/fresh progress update is confirmed (${ageText}). Confirm the hardware is safe, then use Clear stale state.`
    };
  }
  const sys = lowerText(data.state || 'idle');
  const manual = lowerText(data.manual_state || 'idle');
  const task = lowerText(data.active_task || 'none');
  const progress = data.progress || {};
  const errorLike = ['error', 'failed', 'stale_observation'].includes(sys);
  const finalOrIdle = ['idle', 'finished', 'aborted', 'error', 'failed', 'stale_observation'].includes(sys);
  if (errorLike && (processCategoryActive(data, 'observation') || Boolean(progress.observation_running))) {
    return {
      phase: 'attention',
      kind: 'observation',
      label: 'ATTENTION: OBSERVATION STATE ERROR',
      detail: 'Observation-related state remains while the system lifecycle is error/failed. Use ABORT first; if it does not clear, force-kill the local launcher and clear stale state after confirming hardware safety.'
    };
  }
  const obsActive = sys === 'observing' || (!finalOrIdle && task.includes('observation')) || (!finalOrIdle && Boolean(progress.observation_running)) || (!finalOrIdle && processCategoryActive(data, 'observation'));
  // The task may only say HOT or SKY, so use the type of the running observation too.
  const calType = finalOrIdle ? '' : lowerText(data.operator_status?.observation?.type || '');
  const calText = `${task} ${['rsky', 'skydip', 'allan'].includes(calType) ? calType : ''}`;
  const calActive = sys === 'calibrating' || (!finalOrIdle && manual === 'calibration') || (!finalOrIdle && (calText.includes('rsky') || calText.includes('skydip') || calText.includes('allan'))) || (!finalOrIdle && processCategoryActive(data, 'calibration'));
  const explicitTrackingActive = task.includes('target tracking');
  const atTargetIdle = Boolean((data.mount_target_reached || data.mount_hold_at_target) && data.motion_live_active === false);
  const commandTargetReached = mountPendingReached(data || {}, {kind: 'mount', targetAz: data.command_az, targetEl: data.command_el});
  const commandTargetPending = Boolean(data.operator_mount_command_pending)
    || (statusHasCommand(data || {}) && !commandTargetReached && !Boolean(data.operator_safety_release_idle));
  const mountActive = !atTargetIdle && (commandTargetPending || manual === 'moving' || (manual === 'tracking' && !explicitTrackingActive) || task.includes('mount move') || task.includes('manual mount'));
  const trackingActive = !atTargetIdle && (explicitTrackingActive || manual === 'target tracking');
  if (obsActive) {
    return {phase: 'running', kind: 'observation', label: 'OBSERVATION RUNNING', detail: 'Observation execution is confirmed by status/progress/launcher state.'};
  }
  if (calActive) {
    const kind = calText.includes('skydip') ? 'skydip' : (calText.includes('rsky') ? 'rsky' : (calText.includes('allan') ? 'allan' : 'calibration'));
    const label = kind === 'skydip' ? 'SKYDIP RUNNING' : (kind === 'rsky' ? 'RSKY RUNNING' : (kind === 'allan' ? 'ALLAN RUNNING' : 'CALIBRATION RUNNING'));
    return {phase: 'running', kind, label, detail: 'Calibration execution is confirmed by status or launcher state.'};
  }
  if (mountActive) {
    return {phase: 'running', kind: 'mount', label: 'MOUNT MOVING', detail: 'Mount motion is confirmed by live/manual status.'};
  }
  if (trackingActive) {
    return {phase: 'running', kind: 'tracking', label: 'TARGET TRACKING', detail: 'Time-dependent target tracking is active. Fixed Az/El mount-move hold is not treated as target tracking.'};
  }
  const guardedStart = operationFromExclusiveStartGuard(data);
  if (guardedStart) return guardedStart;
  return {phase: 'ready', kind: 'idle', label: 'READY', detail: 'No observation, mount move, or calibration is currently confirmed.'};
}
function pendingLabel(pending) {
  if (!pending) return {label: 'STARTING...', detail: 'Command was accepted by the console; waiting for status confirmation.'};
  const map = {
    observation: ['STARTING OBSERVATION...', 'Start was accepted; waiting until observation status/progress confirms running.'],
    mount: ['MOUNT COMMAND SENT', 'Mount command was accepted; waiting for motion confirmation.'],
    rsky: ['STARTING RSKY...', 'RSky command was accepted; waiting for calibration status/launcher confirmation.'],
    skydip: ['STARTING SKYDIP...', 'SkyDip command was accepted; waiting for calibration status/launcher confirmation.'],
    allan: ['STARTING ALLAN...', 'Allan variance command was accepted; waiting for calibration status/launcher confirmation.'],
    tracking: ['STARTING TRACKING...', 'Tracking command was accepted; waiting for tracking status confirmation.'],
    stop: ['STOP REQUESTED...', 'STOP was sent; waiting for idle status.'],
    abort: ['ABORT REQUESTED...', 'ABORT was sent; waiting for idle status.']
  };
  const pair = map[pending.kind] || ['STARTING...', 'Command was accepted; waiting for status confirmation.'];
  return {label: pair[0], detail: pair[1]};
}
function deriveOperationState(data) {
  const actual = actualOperationFromStatus(data || {});
  const pending = state.pendingOperation;
  if (pending) {
    const ageSec = (Date.now() - Number(pending.startedAt || Date.now())) / 1000;
    const text = pendingLabel(pending);
    const isSafetyPending = pending.kind === 'stop' || pending.kind === 'abort';

    // STOP/ABORT are user intent, not normal START operations.  If the real
    // status is still RUNNING immediately after a safety button was pressed,
    // show the operator that the stop/abort request is being waited on rather
    // than snapping the banner back to RUNNING.  External CLI stop/abort still
    // clears this as soon as /api/status reports READY.
    if (isSafetyPending) {
      if (actual.phase === 'ready' || safetyReleaseLooksIdle(data || {}, ageSec)) {
        state.pendingOperation = null;
        return {
          phase: 'ready',
          kind: 'idle',
          label: 'READY',
          detail: 'STOP/ABORT release is complete for the operator console: command output is gone and the system lifecycle is final/idle.'
        };
      }
      if (ageSec > PENDING_ATTENTION_SEC) {
        return {
          phase: 'attention',
          kind: pending.kind,
          label: 'ATTENTION',
          detail: `${text.detail} The system is still not idle after ${Math.round(ageSec)} s. Check progress, launcher logs, and telemetry; STOP/ABORT remain available.`
        };
      }
      return {phase: 'starting', kind: pending.kind, label: text.label, detail: text.detail};
    }

    const finalProcess = matchingRecentFinalProcess(data || {}, pending);
    if (finalProcess && actual.phase === 'ready') {
      state.pendingOperation = null;
      const rc = finalProcess.returncode;
      const okFinal = rc === 0 || rc === '0';
      if (okFinal) {
        return {phase: 'ready', kind: 'idle', label: 'READY', detail: `${text.label.replace(/\.\.\.$/, '')} finished before the next status update; launcher exited normally.`};
      }
      return {phase: 'attention', kind: pending.kind, label: 'ATTENTION', detail: `${text.label.replace(/\.\.\.$/, '')} launcher ended with status=${finalProcess.status || 'unknown'}, returncode=${rc ?? 'unknown'}. Check launcher logs.`};
    }
    if (pending.kind === 'mount' && actual.phase === 'ready' && mountPendingReached(data || {}, pending)) {
      state.pendingOperation = null;
      return {phase: 'ready', kind: 'idle', label: 'READY', detail: 'Mount command is complete or no motion was needed; Current Az/El matches the requested target.'};
    }
    if (actual.phase === 'running') {
      if (pending.kind === actual.kind || pending.kind === 'observation' || pending.kind === 'rsky' || pending.kind === 'skydip' || pending.kind === 'allan' || pending.kind === 'mount' || pending.kind === 'tracking') {
        state.pendingOperation = null;
      }
      return actual;
    }
    if (ageSec > PENDING_ATTENTION_SEC) {
      return {
        phase: 'attention',
        kind: pending.kind,
        label: 'ATTENTION',
        detail: pending.kind === 'mount'
          ? `${text.detail} No motion confirmation after ${Math.round(ageSec)} s. The mount may already be at the target or the motion may have finished quickly; check Current Az/El, telemetry, or use STOP if needed.`
          : `${text.detail} No confirmation after ${Math.round(ageSec)} s. Check telemetry, progress, or use STOP/ABORT if needed.`
      };
    }
    return {phase: 'starting', kind: pending.kind, label: text.label, detail: text.detail};
  }
  return actual;
}
function beginPendingOperation(kind, action, details={}) {
  state.pendingOperation = Object.assign({kind, action, startedAt: Date.now()}, details || {});
  const op = deriveOperationState(state.lastStatus || {});
  applyOperationUi(op);
}
function clearPendingOperation() {
  state.pendingOperation = null;
  applyOperationUi(deriveOperationState(state.lastStatus || {}));
}
function setCardState(id, mode) {
  const el = qs(id);
  if (!el) return;
  el.classList.remove('op-starting', 'op-running', 'op-attention');
  if (mode && mode !== 'ready') el.classList.add('op-' + mode);
}
function setButtonText(id, text) {
  const el = qs(id);
  if (el) el.textContent = text;
}
function setButtonBusyClass(id, mode) {
  const el = qs(id);
  if (!el) return;
  el.classList.remove('busy', 'pending');
  if (mode === 'running') el.classList.add('busy');
  if (mode === 'starting') el.classList.add('pending');
}
function setActionButtonCurrent(id, active, currentText, normalText) {
  const el = qs(id);
  if (!el) return;
  el.classList.toggle('primary', Boolean(active));
  el.classList.toggle('secondary', !active);
  el.classList.toggle('selected', Boolean(active));
  el.setAttribute('variant', active ? 'brand' : 'neutral');
  el.setAttribute('appearance', active ? 'accent' : 'filled-outlined');
  el.setAttribute('aria-pressed', active ? 'true' : 'false');
  if (currentText || normalText) el.textContent = active ? currentText : normalText;
}
function normalizeChopperState(value) {
  return String(value ?? '').trim().toUpperCase().replace(/[?！!]+$/g, '');
}
function updateChopperButtons(chopper) {
  const stateText = normalizeChopperState(chopper && chopper.state);
  const isIn = stateText === 'IN';
  const isOut = stateText === 'OUT';
  setActionButtonCurrent('chopperIn', isIn, 'Chopper IN (current)', 'Chopper IN');
  setActionButtonCurrent('chopperOut', isOut, 'Chopper OUT (current)', 'Chopper OUT');
  const inButton = qs('chopperIn');
  const outButton = qs('chopperOut');
  if (inButton) inButton.title = isIn ? 'Current chopper state is IN.' : 'Move chopper to IN.';
  if (outButton) outButton.title = isOut ? 'Current chopper state is OUT.' : 'Move chopper to OUT.';
}

function updateAntennaRemoteStatus(remoteStatus) {
  const status = remoteStatus || {};
  const remote = status.remote;
  const requestedLabel = remote === true ? 'REMOTE requested' : (remote === false ? 'LOCAL requested' : 'unknown');
  const confirmed = status.physical_state_confirmed === true;
  const lastResult = state.lastAntennaRemoteResult || {};
  const failed = lastResult.status === 'error';
  const simulated = lastResult.status === 'simulated';
  const pending = lastResult.status === 'pending';
  const succeeded = lastResult.status === 'success';
  const requestedMode = lastResult.remote === true ? 'REMOTE' : (lastResult.remote === false ? 'LOCAL' : 'unknown');
  const topicMode = remote === true ? 'REMOTE' : (remote === false ? 'LOCAL' : 'unknown');
  const el = qs('antennaRemoteStatus');
  if (el) {
    el.textContent = failed
      ? `ERROR requesting ${requestedMode} · last DO: ${requestedLabel}`
      : (pending
        ? `REQUESTING ${lastResult.remote === true ? 'REMOTE' : 'LOCAL'}...`
        : (succeeded
          ? `${requestedMode} accepted · current DO: ${topicMode}`
          : (simulated ? 'SIMULATED · DO unchanged' : `${requestedLabel}${confirmed ? '' : ' (DO request only)'}`)));
    el.classList.toggle('bad', failed);
    el.classList.toggle('warn', pending);
    el.title = failed ? String(lastResult.reason || 'Remote switch request failed') : '';
  }
  const errorEl = qs('antennaRemoteError');
  if (errorEl) {
    if (failed) {
      errorEl.hidden = false;
      errorEl.className = 'notice bad';
      errorEl.textContent = `${requestedMode} request failed: ${lastResult.reason || 'unknown error'}`;
    } else if (simulated) {
      errorEl.hidden = false;
      errorEl.className = 'notice warn';
      errorEl.textContent = `Dry run only: ${lastResult.reason || 'no DO output was written'}`;
    } else if (pending) {
      errorEl.hidden = false;
      errorEl.className = 'notice warn';
      errorEl.textContent = `Waiting for the ${requestedMode} service response. The DO output has not been confirmed.`;
    } else if (succeeded && typeof remote === 'boolean' && remote !== lastResult.remote) {
      errorEl.hidden = false;
      errorEl.className = 'notice warn';
      errorEl.textContent = `${requestedMode} service request succeeded, but the latest DO status Topic still reports ${topicMode}.`;
    } else {
      errorEl.hidden = true;
      errorEl.className = 'notice';
      errorEl.textContent = '';
    }
  }
  setBadge('antennaRemoteBadge', remote === true ? 'ok' : (remote === false ? 'info' : 'neutral'), remote === true ? 'Remote ON' : (remote === false ? 'Remote OFF' : 'unknown'));
  setActionButtonCurrent('antennaLocal', remote === false, 'LOCAL (current request)', 'LOCAL (Remote OFF)');
  setActionButtonCurrent('antennaRemote', remote === true, 'REMOTE (current request)', 'REMOTE (Remote ON)');
}

function restoreAntennaRemoteResult(data) {
  if (state.lastAntennaRemoteResult && state.lastAntennaRemoteResult.status === 'pending') return;
  const entries = Array.isArray(data && data.log) ? data.log : [];
  const entry = entries.find(item => item && item.action === 'set_antenna_remote');
  if (!entry) return;
  const result = entry.data && typeof entry.data === 'object' ? entry.data : {};
  state.lastAntennaRemoteResult = {
    status: result.dry_run === true ? 'simulated' : (entry.ok === true ? 'success' : 'error'),
    remote: typeof result.remote === 'boolean' ? result.remote : undefined,
    reason: String(entry.message || '')
  };
}

function basenameFromPath(path) {
  const s = String(path || '').trim().replace(/\/+$/, '');
  if (!s) return '';
  const idx = s.lastIndexOf('/');
  return idx >= 0 ? s.slice(idx + 1) : s;
}
function observationOutputInfo(data) {
  const obs = (data && data.observation) || {};
  const record = String(obs.record_name || '').trim();
  const containerDir = String(obs.recording_dir || '').trim();
  const localDir = String(obs.local_recording_dir || obs.local_data_dir || '').trim();
  const progressDir = String(obs.progress_record_dir || '').trim();
  const mode = String(obs.record_path_display_mode || 'local').trim().toLowerCase();
  const preferContainer = mode === 'container' || mode === 'docker' || mode === 'internal';
  const directoryName = record || basenameFromPath(localDir) || basenameFromPath(containerDir);
  const displayPath = preferContainer ? (containerDir || localDir) : (localDir || containerDir);
  const displayKind = preferContainer ? 'container' : 'local';
  return {directoryName, record, containerDir, localDir, progressDir, displayPath, displayKind};
}
function updateObservationOutputBox(data) {
  const box = qs('obsOutputDirBox');
  const nameEl = qs('obsOutputDirName');
  const metaEl = qs('obsOutputDirMeta');
  const copyBtn = qs('copyObsOutputDir');
  if (!box || !nameEl || !metaEl) return;
  const info = observationOutputInfo(data || {});
  const hasName = Boolean(info.directoryName);
  const tileCopyBtn = qs('copyObsTileDir');
  if (tileCopyBtn) tileCopyBtn.hidden = !hasName;
  box.classList.toggle('visible', hasName);
  nameEl.textContent = hasName ? info.directoryName : 'not available yet';
  nameEl.title = hasName ? 'Directory name copied by the Copy button.' : 'Observation data directory is not available yet.';
  if (hasName) {
    const label = info.displayKind === 'container' ? 'record (container)' : 'record';
    metaEl.innerHTML = info.displayPath ? `${escapeHtml(label)}: <code>${escapeHtml(info.displayPath)}</code>` : 'record: path not available yet';
  } else {
    metaEl.textContent = 'Shown when the console knows the latest record name.';
  }
  if (copyBtn) {
    copyBtn.disabled = !hasName;
    copyBtn.title = hasName ? 'Copy the directory name for analysis notebooks.' : 'No observation data directory is available yet.';
  }
}
async function copyObservationOutputDir(event) {
  const btn = (event && event.currentTarget) || qs('copyObsOutputDir');
  const info = observationOutputInfo(state.lastStatus || {});
  const value = info.directoryName;
  if (!value) {
    log(false, 'No observation data directory name is available to copy.');
    return;
  }
  try {
    if (navigator.clipboard && navigator.clipboard.writeText) {
      await navigator.clipboard.writeText(value);
      log(true, `Copied observation directory name: ${value}`);
      if (btn) {
        const old = btn.textContent;
        btn.textContent = 'Copied';
        setTimeout(() => { btn.textContent = old || 'Copy'; }, 1200);
      }
      return;
    }
  } catch (err) {}
  window.prompt('Copy observation data directory name', value);
}
function progressMonitorSnapshot(data) {
  const progress = (data && data.progress) || {};
  const monitor = progress.monitor || progress;
  const status = String(monitor.status || progress.monitor_status || '').trim().toLowerCase();
  const url = String(monitor.progress_url || monitor.url || progress.url || data.progress_url || '').trim();
  const running = Boolean(monitor.running || progress.running);
  const readyStatus = !status || ['managed', 'external', 'running', 'ready', 'ok'].includes(status);
  const starting = ['managed_starting', 'starting', 'pending'].includes(status);
  const failed = ['exited', 'failed', 'error'].includes(status) || (monitor.returncode !== null && monitor.returncode !== undefined && monitor.returncode !== 0);
  return {running, ready: running && readyStatus, starting, failed, status, url, message: monitor.message || progress.message || ''};
}
function updateProgressLaunchButton(data) {
  const btn = qs('openProgress');
  if (!btn) return;
  const snap = progressMonitorSnapshot(data || state.lastStatus || {});
  if (state.progressLaunch.active) {
    btn.textContent = 'Starting\u2026';
    btn.disabled = true;
    btn.classList.add('selected');
    btn.title = 'Waiting for the progress monitor server to become reachable.';
    return;
  }
  btn.disabled = false;
  btn.classList.remove('selected');
  // The nav item stays short ("Progress"); the full state is in the tooltip.
  if (snap.ready) {
    btn.textContent = 'Progress \u2197';
    btn.title = `Open progress monitor. Progress monitor is reachable: ${snap.url || 'URL unknown'}`;
  } else if (snap.starting) {
    btn.textContent = 'Progress starting\u2026';
    btn.title = snap.message || 'Progress monitor process is starting; click to retry opening when ready.';
  } else if (snap.failed) {
    btn.textContent = 'Retry progress';
    btn.title = snap.message || 'Progress monitor failed or exited; click to retry launch.';
  } else {
    btn.textContent = 'Progress \u2197';
    btn.title = 'Launch progress monitor. Start or open the progress-monitor server managed by this console. If this console exits, only a console-owned progress server stops.';
  }
}
function setProgressLaunchMessage(kind, text) {
  const el = qs('runtimeProgressMonitor');
  if (el) el.textContent = text;
  const btn = qs('openProgress');
  if (btn) btn.title = text;
  if (kind === 'bad') log(false, text);
  else if (kind === 'ok') log(true, text);
}
async function waitForProgressReady(initialUrl) {
  const timeoutMs = 12000;
  const started = Date.now();
  let lastUrl = initialUrl || '';
  let lastMessage = 'Waiting for progress server...';
  state.progressLaunch.active = true;
  updateProgressLaunchButton(state.lastStatus || {});
  try {
    while (Date.now() - started < timeoutMs) {
      await new Promise(resolve => setTimeout(resolve, 350));
      try { await refresh(); } catch (_) {}
      const snap = progressMonitorSnapshot(state.lastStatus || {});
      if (snap.url) lastUrl = snap.url;
      if (snap.message) lastMessage = snap.message;
      if (snap.ready && lastUrl) {
        state.progressLaunch.active = false;
        updateProgressLaunchButton(state.lastStatus || {});
        setProgressLaunchMessage('ok', 'Progress monitor is ready. Opening it now.');
        window.open(withConsoleParam(lastUrl), '_blank');
        return true;
      }
      if (snap.failed && !snap.starting) break;
    }
  } finally {
    state.progressLaunch.active = false;
    updateProgressLaunchButton(state.lastStatus || {});
  }
  setProgressLaunchMessage('bad', `Progress monitor is not reachable yet. ${lastMessage}. Try Open/Retry or inspect progress logs.`);
  if (lastUrl) window.open(withConsoleParam(lastUrl), '_blank');
  return false;
}
async function launchOrOpenProgress() {
  const existing = progressMonitorSnapshot(state.lastStatus || {});
  if (existing.ready && existing.url) {
    window.open(withConsoleParam(existing.url), '_blank');
    return;
  }
  state.progressLaunch.active = true;
  updateProgressLaunchButton(state.lastStatus || {});
  const data = await api('launch_progress');
  const url = data.progress_url || data.url || (data.state && data.state.progress_url) || existing.url;
  if (!data.ok) {
    state.progressLaunch.active = false;
    updateProgressLaunchButton(state.lastStatus || {});
    setProgressLaunchMessage('bad', data.reason || data.message || 'Failed to launch progress monitor.');
    return;
  }
  await waitForProgressReady(url);
}
function operationLocksActive(op) {
  return Boolean(op && ['starting', 'running', 'attention'].includes(op.phase));
}
function applyOperationUi(op) {
  op = op || {phase: 'ready', kind: 'idle', label: 'READY', detail: ''};
  state.currentOperation = op;
  const banner = qs('systemBanner');
  if (banner) {
    banner.classList.remove('ready', 'starting', 'running', 'attention');
    banner.classList.add(op.phase === 'ready' ? 'ready' : op.phase);
  }
  // Tile shows the short head ("Attention"); the remainder of the label and the
  // detail go to the sub line so no information is dropped.
  const fullLabel = String(op.label || 'READY');
  const colon = fullLabel.indexOf(':');
  const headLabel = (colon >= 0 ? fullLabel.slice(0, colon) : fullLabel).trim();
  const tailLabel = colon >= 0 ? fullLabel.slice(colon + 1).trim() : '';
  const tailSentence = tailLabel ? tailLabel.charAt(0).toUpperCase() + tailLabel.slice(1).toLowerCase() + '. ' : '';
  setText('systemStateLabel', headLabel || 'READY');
  setText('systemStateDetail', tailSentence + (op.detail || ''));
  const sysEl = qs('systemStateLabel');
  if (sysEl) sysEl.title = fullLabel;
  setBadge('systemBadge', op.phase === 'attention' ? 'bad' : (op.phase === 'running' ? 'warn' : (op.phase === 'starting' ? 'brand' : 'ok')),
    op.phase === 'attention' ? 'Attention' : (op.phase === 'running' ? 'Running' : (op.phase === 'starting' ? 'Starting' : 'OK')));
  const isObs = op.kind === 'observation';
  const isMount = op.kind === 'mount';
  const isCal = ['rsky', 'skydip', 'allan', 'calibration'].includes(op.kind);
  setCardState('observationCard', isObs ? op.phase : 'ready');
  setCardState('manualCard', (isMount || isCal || op.kind === 'tracking') ? op.phase : 'ready');
  setCardState('rskyCard', (op.kind === 'rsky' || op.kind === 'calibration') ? op.phase : 'ready');
  setCardState('skydipCard', (op.kind === 'skydip' || op.kind === 'calibration') ? op.phase : 'ready');
  setCardState('allanCard', (op.kind === 'allan' || op.kind === 'calibration') ? op.phase : 'ready');
  setButtonText('startObs', isObs ? (op.phase === 'running' ? 'Running...' : (op.phase === 'starting' ? 'Starting...' : (op.phase === 'attention' ? 'Attention' : 'Start observation'))) : 'Start observation');
  setButtonText('moveMount', isMount ? (op.phase === 'running' ? 'Moving...' : (op.phase === 'starting' ? 'Command sent...' : (op.phase === 'attention' ? 'Check mount' : 'Move mount'))) : 'Move mount');
  setButtonText('runRsky', op.kind === 'rsky' ? (op.phase === 'running' ? 'RSky running...' : (op.phase === 'starting' ? 'Starting RSky...' : (op.phase === 'attention' ? 'Attention' : 'Run RSky'))) : 'Run RSky');
  setButtonText('runSkydip', op.kind === 'skydip' ? (op.phase === 'running' ? 'SkyDip running...' : (op.phase === 'starting' ? 'Starting SkyDip...' : (op.phase === 'attention' ? 'Attention' : 'Run SkyDip'))) : 'Run SkyDip');
  setButtonText('runAllan', op.kind === 'allan' ? (op.phase === 'running' ? 'Allan running...' : (op.phase === 'starting' ? 'Starting Allan...' : (op.phase === 'attention' ? 'Attention' : 'Run Allan'))) : 'Run Allan');
  setButtonBusyClass('startObs', isObs ? op.phase : 'ready');
  setButtonBusyClass('moveMount', isMount ? op.phase : 'ready');
  setButtonBusyClass('runRsky', op.kind === 'rsky' ? op.phase : 'ready');
  setButtonBusyClass('runSkydip', op.kind === 'skydip' ? op.phase : 'ready');
  setButtonBusyClass('runAllan', op.kind === 'allan' ? op.phase : 'ready');
  enforceOperationLocks();
}
const ALLAN_FIELDS = ['allanLoad', 'allanTime', 'allanSave', 'allanCh', 'allanObs', 'allanBrowseObs', 'allanUseObs', 'allanSettle', 'allanCal', 'allanAz', 'allanEl'];
function enforceOperationLocks() {
  const op = state.currentOperation || {phase: 'ready', kind: 'idle'};
  const locked = operationLocksActive(op);
  const lockIds = [
    'startObs', 'checkObs', 'dryRunObs', 'openObsChooser', 'previewCurrentObs',
    'recentDir', 'obsFilename', 'obsMode', 'obsChannel', 'obsPreview', 'obsFile',
    'moveMount', 'dryRunMount', 'startTracking', 'runRsky', 'runSkydip', 'runAllan', ...ALLAN_FIELDS,
    'rskyN', 'rskyInteg', 'rskyCh', 'skydipInteg', 'skydipCh', 'skydipTpRange'
  ];
  const formOnlyIds = [
    'openObsChooser', 'previewCurrentObs', 'recentDir', 'obsFilename', 'obsMode',
    'obsChannel', 'obsPreview', 'obsFile', 'rskyN', 'rskyInteg', 'rskyCh',
    'skydipInteg', 'skydipCh', 'skydipTpRange', ...ALLAN_FIELDS
  ];
  if (locked) {
    lockIds.forEach(id => setDisabled(id, true));
  } else {
    // Validation/capability functions own the actual Start buttons.  Restore
    // only form and chooser controls here so a previous RUNNING lock does not
    // leave the UI stuck after an external STOP/ABORT.
    formOnlyIds.forEach(id => setDisabled(id, false));
  }
  // STOP and ABORT are safety actions and must remain clickable even if status is stale.
  setDisabled('stopButton', false);
  setDisabled('abortObs', false);
}
function capabilityText(caps) {
  if (!caps || typeof caps !== 'object') return 'unknown';
  const enabled = Object.entries(caps).filter(([, v]) => Boolean(v)).map(([k]) => k);
  const disabled = Object.entries(caps).filter(([, v]) => !Boolean(v)).map(([k]) => k);
  const head = enabled.length ? enabled.join(', ') : 'none';
  return disabled.length ? `${head}; disabled: ${disabled.join(', ')}` : head;
}
function processSummary(counts) {
  counts = counts || {};
  return `total ${counts.total ?? 0}, active ${counts.active ?? counts.running ?? 0}, running ${counts.running ?? 0}, terminating ${counts.terminating ?? 0}, exited ${counts.exited ?? 0}, failed ${counts.failed ?? 0}, lost ${counts.lost ?? 0}`;
}
function escapeHtml(value) {
  return String(value ?? '').replace(/[&<>"']/g, ch => ({'&':'&amp;', '<':'&lt;', '>':'&gt;', '"':'&quot;', "'":'&#39;'}[ch]));
}
function healthClass(value) {
  const text = String(value || '').toUpperCase();
  if (text === 'OK') return 'ok';
  if (text === 'NG') return 'bad';
  if (text === 'DEGRADED' || text === 'UNKNOWN') return 'warn';
  return 'info';
}
function formatNtpOffsetUs(ms) {
  return typeof ms === 'number' && Number.isFinite(ms) ? `${(ms * 1000).toFixed(0)} µs` : '—';
}
function formatNtpSignedUs(ms) {
  if (typeof ms !== 'number' || !Number.isFinite(ms)) return '—';
  const us = Math.round(ms * 1000);
  return `${us >= 0 ? '+' : '−'}${Math.abs(us)} µs`;
}
function ntpOffsetTextUs(value) {
  return String(value ?? '').replace(/(offset\s+)([+-]?\d+(?:\.\d+)?(?:e[+-]?\d+)?)\s+ms\b/gi, (_, prefix, ms) => prefix + formatNtpOffsetUs(Number(ms)));
}
// NTP health for the header strip, the Health tile, the NTP offsets card and the node-health details.
function ntpHealthView(payload) {
  const enabled = payload?.enabled !== false;
  const statusLabel = value => ({ok:'OK', warn:'WARN', bad:'NG', unknown:'UNKNOWN'}[value] || 'UNKNOWN');
  const statusKind = label => ({OK:'ok', WARN:'warn', NG:'bad', UNKNOWN:'warn', OFF:'info'}[label] || 'warn');
  const label = enabled ? statusLabel(payload?.status) : 'OFF';
  const kind = payload ? statusKind(label) : 'info';
  const hosts = Array.isArray(payload?.hosts) ? payload.hosts : [];
  let text = '';
  if (!payload) {
    text = 'waiting…';
  } else if (!enabled) {
    text = 'disabled';
  } else if (hosts.length) {
    const okCount = hosts.filter(h => h.status === 'ok').length;
    const offsets = hosts.map(h => h.offset_ms).filter(v => typeof v === 'number' && Number.isFinite(v));
    const maxUs = offsets.length ? Math.max(...offsets.map(v => Math.abs(v * 1000))) : null;
    if (kind === 'ok') {
      text = `${okCount} / ${hosts.length}${maxUs === null ? '' : ` · max ${maxUs.toFixed(0)} µs`}`;
    } else {
      const bad = hosts.filter(h => h.status !== 'ok').sort((a, b) => Math.abs(Number(b.offset_ms) || 0) - Math.abs(Number(a.offset_ms) || 0))[0];
      text = bad ? `${bad.name || bad.host || 'host'} ${formatNtpSignedUs(bad.offset_ms)}` : `${okCount} / ${hosts.length}`;
    }
  } else {
    text = ntpOffsetTextUs(payload?.summary || label);
  }
  let details;
  if (!enabled) {
    details = '<div class="node-health-note">NTP monitoring is disabled.</div>';
  } else {
    const rows = hosts.map(host => {
      const mark = statusLabel(host.status);
      const offset = formatNtpOffsetUs(host.offset_ms);
      const info = [host.host, host.method, offset, host.source ? `source: ${host.source}` : '', ntpOffsetTextUs(host.reason)].filter(Boolean).join(' / ');
      return `<div class="node-health-row">${badgeHtml(statusKind(mark), escapeHtml(mark), 'nodot')}<b>${escapeHtml(host.name || host.host || 'host')}</b><span class="name">${escapeHtml(info)}</span></div>`;
    }).join('');
    const checked = typeof payload?.checked_at_unix === 'number' && Number.isFinite(payload.checked_at_unix) ? new Date(payload.checked_at_unix * 1000).toISOString() : '';
    const summary = escapeHtml(ntpOffsetTextUs(payload?.summary || 'Waiting for NTP health'));
    details = `<b>NTP / Time sync: ${escapeHtml(label)}</b><div class="node-health-note">${summary}${checked ? ` / Last checked: ${escapeHtml(checked)}` : ''}</div>${rows}`;
  }
  return {kind, label, text, details, hosts, enabled};
}
function renderNtpOffsets(payload) {
  const el = qs('ntpOffsets');
  const checkedEl = qs('ntpCheckedAt');
  if (!el) return;
  if (!payload) { el.innerHTML = '<span class="hint-text">Waiting for NTP health…</span>'; return; }
  const view = ntpHealthView(payload);
  if (!view.enabled) {
    el.innerHTML = '<span class="hint-text">NTP monitoring is disabled.</span>';
  } else if (!view.hosts.length) {
    el.innerHTML = `<span class="hint-text">${escapeHtml(ntpOffsetTextUs(payload.summary || 'No NTP host reported.'))}</span>`;
  } else {
    el.innerHTML = view.hosts.map(h => {
      const cls = h.status === 'ok' ? '' : (h.status === 'bad' ? ' bad' : ' warn');
      const info = [h.host, h.method, h.source ? `source: ${h.source}` : '', ntpOffsetTextUs(h.reason)].filter(Boolean).join(' / ');
      return `<div class="ntp-tile${cls}" title="${escapeHtml(info)}"><div class="n">${escapeHtml(h.name || h.host || 'host')}</div><div class="v">${escapeHtml(formatNtpSignedUs(h.offset_ms))}</div></div>`;
    }).join('');
  }
  if (checkedEl) {
    const t = typeof payload.checked_at_unix === 'number' && Number.isFinite(payload.checked_at_unix) ? new Date(payload.checked_at_unix * 1000).toISOString().slice(11, 19) + ' UTC' : '';
    checkedEl.textContent = t;
  }
}
function updateHealthTile() {
  const data = state.lastStatus || {};
  const issues = [];
  let worst = 'ok';
  const nh = data.node_health;
  if (nh && nh.enabled === true) {
    const sys = String(nh.system || '').toUpperCase();
    if (sys === 'NG') { issues.push('ROS node down'); worst = 'bad'; }
    else if (sys === 'DEGRADED' || sys === 'UNKNOWN') { issues.push('ROS nodes degraded'); if (worst !== 'bad') worst = 'warn'; }
  }
  const ntp = ntpHealthView(state.timeSync);
  if (state.timeSync && ntp.enabled && ntp.kind !== 'ok') {
    issues.push(ntp.kind === 'bad' ? 'NTP NG' : 'NTP offset');
    if (ntp.kind === 'bad') worst = 'bad'; else if (worst !== 'bad') worst = 'warn';
  }
  const lt = data.live_telemetry;
  if (lt && typeof lt === 'object' && Object.keys(lt).length && lt.requested !== false && lt.available === false) {
    issues.push('telemetry unavailable');
    if (worst !== 'bad') worst = 'warn';
  }
  const tile = qs('healthTile');
  if (tile) { tile.classList.remove('warn', 'bad'); if (issues.length) tile.classList.add(worst); }
  setText('healthTileValue', issues.length ? `${issues.length} issue${issues.length === 1 ? '' : 's'}` : (state.lastStatus ? 'All OK' : 'checking'));
  setText('healthTileSub', issues.length ? issues.join(' · ') : 'nodes · telemetry · progress · NTP');
  setBadge('healthBadge', issues.length ? worst : (state.lastStatus ? 'ok' : 'neutral'), issues.length ? (worst === 'bad' ? 'NG' : 'Warn') : (state.lastStatus ? 'OK' : '…'));
}
function shortNodeName(name) {
  const parts = String(name ?? '').split('/').filter(Boolean);
  return parts.length ? parts[parts.length - 1] : String(name ?? '');
}
function renderNodeHealth(payload) {
  const box = qs('nodeHealthBox');
  const details = qs('nodeHealthDetails');
  if (!box || !details) return;
  const ntp = ntpHealthView(state.timeSync);
  box.hidden = false;
  setStripItem('stripNtp', ntp.kind, 'NTP', ntp.text);
  renderNtpOffsets(state.timeSync);
  if (!payload || payload.enabled !== true) {
    setStripItem('stripRos', 'info', 'ROS nodes', 'not monitored');
    details.innerHTML = ntp.details;
    updateHealthTile();
    return;
  }
  const system = payload.system || 'UNKNOWN';
  const manual = payload.manual_mount || 'UNKNOWN';
  const observation = payload.observation || 'UNKNOWN';
  const missingRequired = Array.isArray(payload.missing_required) ? payload.missing_required : [];
  const missingOptional = Array.isArray(payload.missing_optional) ? payload.missing_optional : [];
  const missingText = missingRequired.length ? `Missing: ${missingRequired.slice(0, 4).join(', ')}${missingRequired.length > 4 ? ', ...' : ''}` : (missingOptional.length ? `Optional missing: ${missingOptional.slice(0, 4).join(', ')}${missingOptional.length > 4 ? ', ...' : ''}` : 'All configured nodes present');
  const rows = Array.isArray(payload.nodes) ? payload.nodes : [];
  const present = rows.filter(n => n.present === true).length;
  const stripNote = [
    rows.length ? `${present} / ${rows.length}` : '',
    missingRequired.length ? `${shortNodeName(missingRequired[0])} down${missingRequired.length > 1 ? ` +${missingRequired.length - 1}` : ''}` : ''
  ].filter(Boolean).join(' · ');
  setStripItem('stripRos', healthClass(system), 'ROS nodes', stripNote);
  const rowHtml = rows.length ? rows.map(node => {
    const isPresent = node.present;
    const cls = isPresent === true ? 'ok' : (isPresent === false ? 'bad' : 'warn');
    const mark = isPresent === true ? 'OK' : (isPresent === false ? 'NG' : '--');
    const label = node.label || node.name || 'node';
    const nodeClass = node.class || 'optional';
    return `<div class="node-health-row">${badgeHtml(cls, mark, 'nodot')}<b>${escapeHtml(label)}</b><span class="name">${escapeHtml(node.name || '')} <small>${escapeHtml(nodeClass)}</small></span></div>`;
  }).join('') : '<div class="node-health-note">No expected nodes are configured.</div>';
  const badgeRow = `<div class="node-health-badges">${[
    badgeHtml(healthClass(system), `Node Health: ${escapeHtml(system)}`),
    badgeHtml(healthClass(manual), `Manual mount: ${escapeHtml(manual)}`),
    badgeHtml(healthClass(observation), `Observation: ${escapeHtml(observation)}`),
    `<span class="node-health-note">${escapeHtml(missingText)}</span>`
  ].join('')}</div>`;
  const errorHtml = payload.error ? `<div class="node-health-note">Error: ${escapeHtml(payload.error)}</div>` : '';
  const warningHtml = Array.isArray(payload.config_warnings) && payload.config_warnings.length ? `<div class="node-health-note">Config warning: ${escapeHtml(payload.config_warnings.join('; '))}</div>` : '';
  const checkedHtml = payload.last_checked_utc ? `<div class="node-health-note">Last checked: ${escapeHtml(payload.last_checked_utc)} / poll ${escapeHtml(payload.poll_interval_sec ?? '')} sec</div>` : '';
  const noteHtml = payload.note ? `<div class="node-health-note">${escapeHtml(payload.note)}</div>` : '';
  details.innerHTML = `${badgeRow}${errorHtml}${warningHtml}${rowHtml}${checkedHtml}${noteHtml}<hr style="border:0;border-top:1px solid var(--necst-border);margin:8px 0">${ntp.details}`;
  updateHealthTile();
}

function parseProcessTime(p) {
  const raw = Number(p && p.started_at);
  if (Number.isFinite(raw)) return raw;
  const parsed = Date.parse((p && p.started_at_iso) || '');
  return Number.isFinite(parsed) ? parsed / 1000 : 0;
}
function sortedProcesses(processes) {
  if (!Array.isArray(processes)) return [];
  return processes.slice().sort((a, b) => parseProcessTime(b) - parseProcessTime(a));
}
function processIsActive(p) {
  return ['running', 'terminating', 'killing'].includes(String((p && p.status) || '')) || Boolean(p && p.can_terminate);
}
function processMatchesCategory(p, category) {
  const haystack = [p && p.category, p && p.action, p && p.label, p && p.command].flat().join(' ').toLowerCase();
  if (category === 'observation') return haystack.includes('observation') || haystack.includes('obs') || haystack.includes('psw') || haystack.includes('otf');
  if (category === 'calibration') return haystack.includes('calibration') || haystack.includes('rsky') || haystack.includes('skydip') || haystack.includes('allan');
  return false;
}
function renderProcessRows(processes) {
  const rows = sortedProcesses(processes);
  if (rows.length === 0) return '<span class="hint-text">No local launcher process recorded.</span>';
  return rows.slice(0, 8).map((p, index) => {
    const rc = (p.returncode === null || p.returncode === undefined) ? '' : ` rc=${escapeHtml(p.returncode)}`;
    const pidValue = p.pid;
    const pid = pidValue === undefined ? 'pid=?' : `pid=${escapeHtml(pidValue)}`;
    const started = escapeHtml(p.started_at_iso || 'time unknown');
    const ended = p.ended_at_iso ? ` → ${escapeHtml(p.ended_at_iso)}` : '';
    const label = escapeHtml(p.label || p.action || 'launcher');
    const status = escapeHtml(p.status || 'unknown');
    const active = processIsActive(p);
    const latest = index === 0 ? ' ' + badgeHtml('ok', 'latest', 'nodot') : '';
    const stdout = p.stdout_path ? `<div title="${escapeHtml(p.stdout_path)}">stdout: ${escapeHtml(p.stdout_path)}</div>` : '';
    const stderr = p.stderr_path ? `<div title="${escapeHtml(p.stderr_path)}">stderr: ${escapeHtml(p.stderr_path)}</div>` : '';
    const canTerminate = active && pidValue !== undefined;
    const button = canTerminate ? `<wa-button variant="danger" appearance="filled-outlined" class="recovery-danger process-stop compact" data-pid="${escapeHtml(pidValue)}">Force-kill this local launcher</wa-button>` : '';
    return `<div class="process-row"><div class="process-title">${label}${latest}</div><div class="process-meta">${pid} · ${status}${rc} · ${started}${ended}</div>${stdout || stderr ? '<div class="process-log-paths">' + stdout + stderr + '</div>' : ''}${button}</div>`;
  }).join('');
}
function shortFileName(path) {
  const text = String(path || '');
  const parts = text.split('/').filter(Boolean);
  return parts.length ? parts[parts.length - 1] : text;
}
function renderLauncherLogChoices(processes) {
  const el = qs('runtimeLauncherLogChoices');
  if (!el) return;
  const choices = [];
  sortedProcesses(processes).forEach((p, pIndex) => {
    const label = p.label || p.action || 'launcher';
    const started = p.started_at_iso || '';
    const status = p.status || 'unknown';
    const rc = (p.returncode === null || p.returncode === undefined) ? '' : `, rc=${p.returncode}`;
    if (p.stdout_path) choices.push({label, stream:'stdout', path:p.stdout_path, pid:p.pid, started, status, rc, pIndex});
    if (p.stderr_path) choices.push({label, stream:'stderr', path:p.stderr_path, pid:p.pid, started, status, rc, pIndex});
  });
  if (!choices.length) {
    el.innerHTML = '<span class="hint-text">No launcher log recorded.</span>';
    return;
  }
  el.innerHTML = choices.slice(0, 12).map((c, index) => {
    const latestClass = c.pIndex === 0 ? ' latest' : '';
    const latestText = c.pIndex === 0 ? 'latest · ' : '';
    const title = `${latestText}${c.label} ${c.stream} pid=${c.pid ?? '?'}`;
    const sub = `${c.started || 'time unknown'} · ${c.status}${c.rc} · ${shortFileName(c.path)}`;
    return `<button class="secondary log-choice${latestClass}" data-path="${escapeHtml(c.path)}"><span class="log-choice-title">${escapeHtml(title)}</span><span class="log-choice-sub">${escapeHtml(sub)}</span></button>`;
  }).join('');
}
function renderLauncherLogBrowser(payload) {
  const summary = qs('runtimeLogBrowserSummary');
  const body = qs('runtimeLogBrowserText');
  if (!summary || !body) return;
  if (!payload) {
    summary.textContent = 'Select a launcher log below. Latest first.';
    body.textContent = 'Select a launcher stdout/stderr log to display its tail.';
    return;
  }
  summary.textContent = payload.path ? `${payload.reason || (payload.ok ? 'log read' : 'log read failed')}: ${payload.path}` : (payload.reason || (payload.ok ? 'log read' : 'log read failed'));
  body.textContent = payload.text || '(log is empty)';
}
function pickFirstText(obj, paths) {
  for (const path of paths) {
    const parts = String(path).split('.');
    let cur = obj;
    for (const part of parts) {
      if (cur == null || typeof cur !== 'object' || !(part in cur)) { cur = undefined; break; }
      cur = cur[part];
    }
    if (cur === null || cur === undefined || cur === '') continue;
    if (typeof cur === 'object') continue;
    return String(cur);
  }
  return '';
}
function renderOperatorLog(payload) {
  const body = qs('runtimeOperatorLogText');
  if (!body) return;
  if (!payload) {
    body.textContent = 'Click “Show latest internal log” to display recent internal console actions and debug traces.';
    return;
  }
  if (Array.isArray(payload.entries)) {
    body.textContent = payload.entries.map(e => {
      const when = e.time_iso || e.time || '';
      const mark = e.ok === false ? 'NG' : 'OK';
      const action = e.action ? ` ${e.action}` : '';
      const msg = e.message || e.reason || '';
      const data = (e && typeof e.data === 'object' && e.data) ? e.data : {};
      const details = [];
      const mode = pickFirstText(data, ['obs_mode', 'mode', 'observation_mode']);
      const channel = pickFirstText(data, ['channel', 'obs_channel']);
      const obsPath = pickFirstText(data, ['obs_path', 'path', 'obs_file', 'obs_file_path', 'run_path']);
      const record = pickFirstText(data, ['record_name', 'record', 'record_dir', 'observation.record_name']);
      const outDir = pickFirstText(data, ['local_recording_dir', 'recording_dir', 'data_directory', 'output_directory', 'record_path', 'observation.recording_dir']);
      const progressDir = pickFirstText(data, ['progress_record_dir', 'progress_dir', 'observation.progress_record_dir']);
      const pid = pickFirstText(data, ['pid']);
      if (mode) details.push(`mode=${mode}`);
      if (channel) details.push(`channel=${channel}`);
      if (obsPath) details.push(`obs=${obsPath}`);
      if (record) details.push(`record=${record}`);
      if (outDir) details.push(`output=${outDir}`);
      if (progressDir) details.push(`progress=${progressDir}`);
      if (pid) details.push(`pid=${pid}`);
      const detailText = details.length ? `\n    ${details.join('\n    ')}` : '';
      return `${when} ${mark}${action}: ${msg}${detailText}`;
    }).join('\n\n') || '(internal operator/action log is empty)';
    return;
  }
  body.textContent = payload.text || payload.reason || '(internal operator/action log is empty)';
}
async function readOperatorLog() {
  const resp = await fetch('/api/operator-log?limit=80');
  const data = await resp.json();
  renderOperatorLog(data);
}
async function readLogFile(path) {
  const resp = await fetch('/api/log-file?max_bytes=32768&path=' + encodeURIComponent(path));
  const data = await resp.json();
  renderLauncherLogBrowser(data);
  return data;
}
function launcherFailurePayload() {
  const payload = (state.lastStatus || {}).last_launcher_failure || {};
  return (payload && typeof payload === 'object') ? payload : {};
}
function renderLauncherFailure(payload) {
  const box = qs('launcherFailureBanner');
  if (!box) return;
  const f = (payload && typeof payload === 'object') ? payload : {};
  const summary = String(f.summary || f.message || '').trim();
  if (!summary) {
    box.hidden = true;
    const text = qs('launcherFailureText');
    if (text) { text.hidden = true; text.textContent = ''; }
    return;
  }
  box.hidden = false;
  const title = f.label || f.category || 'local launcher';
  const rc = (f.returncode === null || f.returncode === undefined || f.returncode === '') ? 'unknown' : f.returncode;
  setText('launcherFailureTitle', `Last ${f.category || 'launcher'} error: ${title}`);
  setText('launcherFailureSummary', summary);
  const meta = [
    f.pid ? `pid=${f.pid}` : '',
    f.status ? `status=${f.status}` : '',
    `returncode=${rc}`,
    f.stream ? `summary from ${f.stream}` : '',
    f.time || ''
  ].filter(Boolean).join(' · ');
  setText('launcherFailureMeta', meta);
  const stderrBtn = qs('launcherFailureStderr');
  const stdoutBtn = qs('launcherFailureStdout');
  if (stderrBtn) stderrBtn.disabled = !f.stderr_path;
  if (stdoutBtn) stdoutBtn.disabled = !f.stdout_path;
}
async function showLauncherFailureLog(stream) {
  const f = launcherFailurePayload();
  const path = stream === 'stdout' ? f.stdout_path : f.stderr_path;
  const out = qs('launcherFailureText');
  if (!path || !out) return;
  out.hidden = false;
  out.textContent = `Loading ${stream} log...\n${path}`;
  try {
    const data = await readLogFile(path);
    const header = `${stream.toUpperCase()} ${data.ok ? 'tail' : 'read failed'}: ${data.path || path}\n${data.reason || ''}\n\n`;
    out.textContent = header + (data.text || '(log is empty)');
  } catch (err) {
    out.textContent = `Failed to read ${stream} log: ${err}`;
  }
}
async function copyLauncherFailureSummary() {
  const f = launcherFailurePayload();
  const text = [
    f.message || f.summary || 'launcher failed',
    f.pid ? `pid=${f.pid}` : '',
    f.returncode !== undefined && f.returncode !== null ? `returncode=${f.returncode}` : '',
    f.stderr_path ? `stderr=${f.stderr_path}` : '',
    f.stdout_path ? `stdout=${f.stdout_path}` : ''
  ].filter(Boolean).join('\n');
  try { await navigator.clipboard.writeText(text); } catch (_) {}
}
function progressMonitorText(progress) {
  const mon = progress && (progress.monitor || progress.monitor_status || progress.progress_monitor);
  if (mon && typeof mon === 'object') {
    const owner = mon.owned_by_console ? 'console-owned' : (mon.running ? 'external/not owned' : 'not running');
    const pid = mon.pid ? ` pid=${mon.pid}` : '';
    return `${mon.status || (mon.running ? 'running' : 'stopped')} (${owner})${pid}`;
  }
  return progress && progress.running ? 'running' : 'not running';
}
function renderSelfCheck(result) {
  const statusEl = qs('runtimeSelfCheckStatus');
  const summaryEl = qs('runtimeSelfCheckSummary');
  if (!statusEl || !summaryEl) return;
  if (!result) {
    statusEl.textContent = 'not run';
    summaryEl.innerHTML = '<span class="hint-text">Run self-check before live operation.</span>';
    return;
  }
  const summary = result.summary || {};
  const status = result.status || (result.ok ? 'ok' : 'error');
  statusEl.textContent = `${status} (${summary.error_count ?? 0} errors, ${summary.warning_count ?? 0} warnings)`;
  const checks = Array.isArray(result.checks) ? result.checks : [];
  summaryEl.innerHTML = checks.slice(0, 10).map(item => {
    const icon = item.ok ? (item.severity === 'warning' ? '⚠' : '✓') : '✗';
    const cls = item.ok ? (item.severity === 'warning' ? 'warn' : 'ok') : 'bad';
    return `<div><span class="${cls}">${icon}</span> <b>${escapeHtml(item.name)}</b>: ${escapeHtml(item.message)}</div>`;
  }).join('') || '<span class="hint-text">No self-check details.</span>';
}
function renderRuntime(data) {
  const site = data.site || {};
  const progress = data.progress || {};
  const processes = Array.isArray(data.processes) ? data.processes : [];
  const counts = data.process_counts || {};
  const liveActions = data.live_actions || {};
  setText('runtimeActionMode', data.action_mode || 'unknown');
  setText('runtimeLiveWrites', liveActions.guarded ? 'guarded by CLI option' : (liveActions.enabled ? 'enabled' : 'dry-run / not live'));
  const refreshMs = Number(data.status_refresh_ms || getStatusRefreshMs());
  setText('runtimeStatusRefresh', `${refreshMs} ms`);
  const liveTelemetry = data.live_telemetry || {};
  let liveTelemetryText = 'disabled';
  if (liveTelemetry.requested !== false) {
    if (liveTelemetry.available) {
      const counts = liveTelemetry.sample_counts || {};
      const topics = Object.entries(counts).filter(([, v]) => Number(v) > 0).map(([k, v]) => `${k}:${v}`).slice(0, 5).join(', ');
      const pos = liveTelemetry.has_position ? 'position OK' : 'waiting for position sample';
      liveTelemetryText = `available (${liveTelemetry.spin_mode || 'spin'}, ${pos}${topics ? '; ' + topics : ''})`;
    } else {
      liveTelemetryText = `unavailable${liveTelemetry.error ? ': ' + liveTelemetry.error : ''}`;
    }
  }
  setText('runtimeLiveTelemetry', liveTelemetryText);
  setText('runtimeObservatory', site.observatory || 'unknown');
  setText('runtimeConfigSource', site.source || 'unknown');
  setText('runtimeConfigPath', site.source_path || '(none)');
  setText('runtimeCapabilities', capabilityText(data.capabilities || {}));
  setText('runtimeProcessCounts', processSummary(counts));
  const processEl = qs('runtimeProcesses');
  if (processEl) processEl.innerHTML = renderProcessRows(processes);
  const activeProcesses = processes.filter(processIsActive);
  const activeObsProcesses = activeProcesses.filter(p => processMatchesCategory(p, 'observation'));
  const activeCalProcesses = activeProcesses.filter(p => processMatchesCategory(p, 'calibration'));
  setDisabled('terminateObsLauncher', activeObsProcesses.length === 0);
  setDisabled('terminateCalLauncher', activeCalProcesses.length === 0);
  setDisabled('terminateAllLaunchers', activeProcesses.length === 0);
  const obs = data.observation || {};
  setText('runtimeRecordName', obs.record_name || '(none)');
  setText('runtimeLocalRecordingDir', obs.local_recording_dir || obs.local_data_dir || obs.recording_dir || '(not available yet)');
  setText('runtimeRecordingDir', obs.recording_dir || '(not available yet)');
  setText('runtimeProgressRecordDir', obs.progress_record_dir || '(not available yet)');
  renderLauncherLogChoices(processes);
  setText('runtimeProgressMonitor', progressMonitorText(progress));
  updateProgressLaunchButton(data);
  setText('runtimeOperatorLog', data.operator_log_path || '(not configured)');
  setText('runtimeLauncherLogDir', data.launcher_log_dir || '(not configured)');
  const shutdown = data.shutdown || {};
  setText('runtimeShutdownStatus', shutdown.status || 'not_started');
  setText('runtimeShutdownTerminate', shutdown.terminate_launchers === false ? 'no' : 'yes');
  setText('runtimeShutdownLast', shutdown.cleanup_finished_at_iso || shutdown.cleanup_started_at_iso || '(none)');
  const shutdownSummary = shutdown.summary || {};
  const shutdownEl = qs('runtimeShutdownSummary');
  if (shutdownEl) {
    const launcher = shutdownSummary.launchers || {};
    const progress = shutdownSummary.progress_monitor || {};
    shutdownEl.innerHTML = [
      launcher.message ? `Launchers: ${escapeHtml(launcher.message)}` : '',
      progress.message ? `Progress: ${escapeHtml(progress.message)}` : ''
    ].filter(Boolean).join('<br>') || '<span class="hint-text">No shutdown cleanup has run in this console process.</span>';
  }
  renderSelfCheck(state.lastSelfCheck);
  const warnings = Array.isArray(data.warnings) ? data.warnings : [];
  const warnEl = qs('runtimeWarnings');
  if (warnEl) warnEl.innerHTML = warnings.length ? warnings.map(w => `<div>⚠ ${String(w)}</div>`).join('') : '<span class="ok">No warning reported.</span>';
}
function antennaMotionBlockReason(data = state.lastStatus || {}) {
  const caps = data.capabilities || state.capabilities || {};
  if (caps.antenna_remote_switch !== true) return '';
  const remoteStatus = ((data.live_telemetry || {}).antenna_remote_status || {});
  const modeChange = state.antennaModeChange;
  if (modeChange && modeChange.phase === 'pending') {
    return 'LOCAL/REMOTE request is in progress. Antenna motion actions are disabled until the DO status is updated.';
  }
  if (modeChange && modeChange.phase === 'awaiting_status') {
    if (remoteStatus.remote !== modeChange.remote) {
      return `Waiting for the DO status Topic to report ${modeChange.remote ? 'REMOTE' : 'LOCAL'} before enabling antenna motion actions.`;
    }
    state.antennaModeChange = null;
  }
  const ageValue = remoteStatus.age_sec;
  const ageSec = (ageValue === null || ageValue === undefined) ? NaN : Number(ageValue);
  const fresh = Number.isFinite(ageSec) && ageSec <= 3.0;
  if (!fresh || typeof remoteStatus.remote !== 'boolean') {
    return 'LOCAL/REMOTE DO request status is unavailable or stale. Antenna motion actions are disabled until fresh status reports REMOTE. The physical switch position is not read back.';
  }
  if (remoteStatus.remote === false) {
    return 'LOCAL was requested via the Remote DO output. Antenna motion actions are disabled until REMOTE is requested. The physical switch position is not read back.';
  }
  return '';
}

function applyCapabilities(data) {
  const caps = data.capabilities || {};
  const liveGuarded = Boolean((data.live_actions || {}).guarded);
  const chopperMoveDisabled = caps.chopper_move === false || liveGuarded;
  setDisabled('chopperIn', chopperMoveDisabled);
  setDisabled('chopperOut', chopperMoveDisabled);
  setDisabled('chopperStatus', caps.chopper_status === false);
  const maintDisabled = caps.chopper_maintenance === false || liveGuarded;
  setDisabled('chopperAlarmReset', maintDisabled);
  setDisabled('chopperHome', maintDisabled);
  setDisabled('chopperRecover', maintDisabled);
  const manualState = String(data.manual_state || '').trim().toLowerCase();
  const motionActive = Boolean(data.motion_live_active) || ['moving', 'tracking', 'calibration', 'observing sequence'].includes(manualState);
  const antennaMotionReason = antennaMotionBlockReason(data);
  const antennaMotionDisabled = Boolean(antennaMotionReason);
  const antennaMotionNotice = qs('antennaMotionNotice');
  if (antennaMotionNotice) {
    antennaMotionNotice.hidden = !antennaMotionDisabled;
    antennaMotionNotice.className = antennaMotionDisabled ? 'notice warn' : 'notice';
    antennaMotionNotice.textContent = antennaMotionReason;
  }
  const controlStatus = ((data.live_telemetry || {}).antenna_control_status || {});
  const controlStatusAge = Number(controlStatus.age_sec);
  const controlStatusFresh = Number.isFinite(controlStatusAge) && controlStatusAge <= 2.0;
  const antennaControlActive = controlStatusFresh && controlStatus.controlled === true;
  const antennaControlUnknown = !controlStatusFresh;
  const remoteRequestPending = state.lastAntennaRemoteResult && state.lastAntennaRemoteResult.status === 'pending';
  const remoteSwitchDisabled = Boolean(
    caps.antenna_remote_switch === false || liveGuarded || motionActive ||
    antennaControlActive || antennaControlUnknown || remoteRequestPending
  );
  const remoteDetails = qs('antennaRemoteDetails');
  if (remoteDetails) remoteDetails.style.display = caps.antenna_remote_switch === false ? 'none' : '';
  setDisabled('antennaLocal', remoteSwitchDisabled);
  setDisabled('antennaRemote', remoteSwitchDisabled);
  if (remoteRequestPending) {
    qs('antennaLocal').title = 'Waiting for the previous LOCAL/REMOTE service request to finish.';
    qs('antennaRemote').title = qs('antennaLocal').title;
  } else if (motionActive) {
    qs('antennaLocal').title = 'Stop antenna control and wait until motion is idle before changing Remote mode.';
    qs('antennaRemote').title = qs('antennaLocal').title;
  } else if (antennaControlActive) {
    qs('antennaLocal').title = 'Antenna control is still active. Press Antenna Stop before changing LOCAL/REMOTE mode.';
    qs('antennaRemote').title = qs('antennaLocal').title;
  } else if (antennaControlUnknown) {
    qs('antennaLocal').title = 'Waiting for fresh antenna control status before enabling LOCAL/REMOTE switching.';
    qs('antennaRemote').title = qs('antennaLocal').title;
  } else {
    qs('antennaLocal').title = 'Write the Remote OFF vector [0, 0, 0, 0].';
    qs('antennaRemote').title = 'Write the Remote ON vector [1, 1, 0, 0].';
  }
  const resultStatus = state.lastAntennaRemoteResult && state.lastAntennaRemoteResult.status;
  const remoteNotice = qs('antennaRemoteError');
  if (remoteNotice && !['error', 'pending', 'simulated'].includes(resultStatus)) {
    let reason = '';
    if (liveGuarded) {
      reason = 'LOCAL/REMOTE switching is disabled by the live write guard.';
    } else if (motionActive) {
      reason = `LOCAL/REMOTE switching is disabled while antenna motion is active (stage: ${manualState || 'unknown'}).`;
    } else if (antennaControlActive) {
      reason = 'Antenna control is still active. After Mount Move, press Antenna Stop before changing LOCAL/REMOTE mode.';
    } else if (antennaControlUnknown) {
      reason = 'LOCAL/REMOTE switching is disabled until fresh antenna control status is available.';
    }
    if (reason) {
      remoteNotice.hidden = false;
      remoteNotice.className = 'notice warn';
      remoteNotice.textContent = reason;
    } else if (resultStatus !== 'success') {
      remoteNotice.hidden = true;
      remoteNotice.className = 'notice bad';
      remoteNotice.textContent = '';
    }
  }
  setDisabled(
    'startTracking',
    liveGuarded || antennaMotionDisabled || caps.target_tracking === false ||
      qs('startTracking').disabled
  );
  setDisabled('runRsky', liveGuarded || antennaMotionDisabled || caps.rsky === false);
  setDisabled('runSkydip', liveGuarded || antennaMotionDisabled || caps.skydip === false);
  setDisabled('runAllan', liveGuarded || antennaMotionDisabled || caps.allan === false);
  if (caps.mount_move === false || liveGuarded || antennaMotionDisabled) {
    setDisabled('moveMount', true);
  }
  if (antennaMotionDisabled) {
    setDisabled('startObs', true);
    qs('startObs').title = antennaMotionReason;
    qs('startTracking').title = antennaMotionReason;
    qs('moveMount').title = antennaMotionReason;
    qs('runRsky').title = antennaMotionReason;
    qs('runSkydip').title = antennaMotionReason;
    qs('runAllan').title = antennaMotionReason;
  } else {
    qs('startObs').title = 'Start the selected observation sequence. Check and Dry run are optional; Start always performs server-side validation before launching.';
    qs('startTracking').title = 'Start tracking the selected target. Stop it with Antenna Stop.';
    qs('moveMount').title = 'Send a mechanical mount Az/El move only after client and server validation pass.';
    qs('runRsky').title = 'Run the RSky calibration sequence.';
    qs('runSkydip').title = 'Run the SkyDip calibration sequence.';
    qs('runAllan').title = 'Hold the antenna and record a constant load without interruption.';
  }
  if (caps.mount_move === false) {
    setDisabled('dryRunMount', true);
  }
}
async function api(action, params={}, pendingKind=null) {
  if (pendingKind) {
    const pendingDetails = (typeof pendingKind === 'object') ? pendingKind : {kind: pendingKind};
    beginPendingOperation(pendingDetails.kind, action, pendingDetails);
  }
  if (action === 'set_antenna_remote') {
    state.lastAntennaRemoteResult = {status: 'pending', remote: params.remote};
    state.antennaModeChange = {phase: 'pending', remote: Boolean(params.remote)};
    const liveStatus = state.lastStatus && state.lastStatus.live_telemetry;
    updateAntennaRemoteStatus(liveStatus ? liveStatus.antenna_remote_status : {});
    if (state.lastStatus) applyCapabilities(state.lastStatus);
  }
  let data;
  try {
    const resp = await fetch('/api/action', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({action, params, session_id: state.sessionId, obslog_user: (qs('obsLogUser') ? qs('obsLogUser').value : '')})
    });
    data = await resp.json();
  } catch (err) {
    data = {ok: false, action, reason: String(err && err.message ? err.message : err)};
  }
  state.lastActionResponse = data;
  if (action === 'set_antenna_remote') {
    const resultData = data.data && typeof data.data === 'object' ? data.data : {};
    if (resultData.dry_run === true) {
      state.antennaModeChange = null;
      state.lastAntennaRemoteResult = {
        status: 'simulated',
        remote: params.remote,
        reason: data.reason || 'no DO output was written'
      };
    } else {
      state.antennaModeChange = data.ok === true
        ? {phase: 'awaiting_status', remote: Boolean(params.remote)}
        : null;
      state.lastAntennaRemoteResult = {
        status: data.ok === true ? 'success' : 'error',
        remote: params.remote,
        reason: data.reason || resultData.service_message || (data.ok === true ? '' : 'unknown error')
      };
    }
    const liveStatus = state.lastStatus && state.lastStatus.live_telemetry;
    updateAntennaRemoteStatus(liveStatus ? liveStatus.antenna_remote_status : {});
    if (state.lastStatus) applyCapabilities(state.lastStatus);
  }
  if (!data.ok || data.dry_run) {
    clearPendingOperation();
  }
  await refresh();
  return data;
}
function renderStatusRefreshError(err) {
  const message = String(err && err.message ? err.message : err);
  const op = {
    phase: 'attention',
    kind: 'status',
    label: 'ATTENTION',
    detail: 'Console status refresh failed. The displayed state may be stale; STOP and ABORT remain available. Error: ' + message
  };
  state.currentOperation = op;
  applyOperationUi(op);
  const badges = qs('statusBadges');
  if (badges) {
    badges.className = 'strip-item is-bad';
    badges.innerHTML = `${badgeHtml('bad', 'Status refresh failed')} ${badgeHtml('warn', 'display may be stale')}`;
  }
}
async function refreshTimeSync() {
  try {
    const resp = await fetch('/api/time-sync', {cache:'no-store'});
    if (!resp.ok) throw new Error('HTTP ' + resp.status);
    state.timeSync = await resp.json();
  } catch (err) {
    state.timeSync = {enabled:true, status:'unknown', summary:'NTP health request failed'};
  } finally {
    renderNodeHealth(state.lastStatus?.node_health);
    setTimeout(refreshTimeSync, 5000);
  }
}
async function refresh() {
  try {
    const resp = await fetch('/api/status');
    if (!resp.ok) throw new Error('HTTP ' + resp.status);
    const data = await resp.json();
    state.lastStatus = data;
    renderStatus(data);
    renderObservationLog(data.observation_log || {});
    renderLog(data.log || []);
  } catch (err) {
    renderStatusRefreshError(err);
  }
}
async function loadServerObsRoots() {
  const rootSel = qs('serverObsRoot');
  const info = qs('serverObsInfo');
  if (!rootSel) return;
  try {
    const resp = await fetch('/api/obs-roots');
    const data = await resp.json();
    const roots = Array.isArray(data.roots) ? data.roots : [];
    state.serverObsRoots = roots;
    rootSel.innerHTML = roots.map(r => `<option value="${escapeHtml(r.path)}">${escapeHtml(r.label || r.path)}</option>`).join('');
    setDirectoryDatalist(roots.map(r => r.path));
    if (roots.length) {
      qs('serverObsDir').value = roots[0].path;
      if (!qs('recentDir').value) qs('recentDir').value = roots[0].path;
      if (info) info.textContent = `NECST-side file chooser: ${roots.length} root(s)`;
      await browseServerObs(roots[0].path);
    } else if (info) {
      info.textContent = 'NECST-side file chooser: no readable locations are available.';
    }
  } catch (err) {
    const reason = String(err && err.message ? err.message : err);
    if (demoObsAllowed()) await useDemoObsBrowser(reason);
    else if (info) info.textContent = 'NECST-side file chooser error: ' + reason;
  }
}
function formatFileSize(size) {
  if (size === null || size === undefined || size === '') return '';
  const n = Number(size);
  if (!Number.isFinite(n)) return '';
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KiB`;
  return `${(n / (1024 * 1024)).toFixed(1)} MiB`;
}

const DEMO_OBS_FILES = {
  '/root/obs': {type: 'directory'},
  '/root/obs/commissioning': {type: 'directory'},
  '/root/obs/commissioning/orion_otf.obs': {type: 'file', text: '# Demo OTF obs file\n[observation]\nmode = "OTF"\nrecord_name = "demo_orion_otf"\n\n[coordinate]\ncoord_sys = "J2000"\n"lambda_on[hms]" = "05:35:17.3"\n"beta_on[dms]" = "-05:23:28"\n'},
  '/root/obs/commissioning/rsky.toml': {type: 'file', text: '# Demo TOML obs/check file\n[observation]\nmode = "PSW"\nrecord_name = "demo_rsky"\n'},
  '/data/observations': {type: 'directory'},
  '/data/observations/current': {type: 'directory'},
  '/data/observations/current/test_grid.obs': {type: 'file', text: '# Demo Grid obs file\n[observation]\nmode = "Grid"\nrecord_name = "demo_grid"\n'}
};
function demoObsRootsPayload() {
  return [
    {path: '/root/obs', label: 'Demo obs folder (/root/obs)'},
    {path: '/data/observations', label: 'Demo observations (/data/observations)'},
    {path: '/', label: 'Demo filesystem root (/)'}
  ];
}
function demoNormalizePath(path) {
  let p = String(path || '/root/obs').trim() || '/root/obs';
  if (!p.startsWith('/')) p = '/root/obs/' + p;
  p = p.replace(/\/+/g, '/');
  if (p.length > 1) p = p.replace(/\/+$/, '');
  return p || '/';
}
function demoListDir(dir) {
  const d = demoNormalizePath(dir);
  const entries = [];
  if (d !== '/') entries.push({type: 'directory', name: '..', path: dirnameOf(d), size: null});
  const seen = new Set();
  for (const [path, node] of Object.entries(DEMO_OBS_FILES)) {
    if (path === d) continue;
    if (!path.startsWith(d === '/' ? '/' : d + '/')) continue;
    const rest = path.slice(d === '/' ? 1 : d.length + 1);
    if (!rest || rest.includes('/')) continue;
    const name = rest;
    if (seen.has(name)) continue;
    seen.add(name);
    entries.push({type: node.type, name, path, size: node.type === 'file' ? (node.text || '').length : null});
  }
  entries.sort((a, b) => (a.type === b.type ? a.name.localeCompare(b.name) : (a.type === 'directory' ? -1 : 1)));
  return {ok: true, directory: d, entries, root_count: 3};
}
function demoPreviewFile(path) {
  const p = demoNormalizePath(path);
  const node = DEMO_OBS_FILES[p];
  if (!node || node.type !== 'file') throw new Error('demo file not found: ' + p);
  const text = node.text || '';
  return {ok: true, path: p, directory: dirnameOf(p), filename: basenameOf(p), text, size_bytes: text.length, returned_bytes: text.length, line_count: text.split('\n').length, truncated: false};
}
// The real console must never show sample files, even if a folder cannot be opened.
function demoObsAllowed() { return !window.NECST_CONSOLE_CONFIG; }
async function useDemoObsBrowser(reason) {
  state.demoObsBrowser = true;
  const roots = demoObsRootsPayload();
  const rootSel = qs('serverObsRoot');
  const info = qs('serverObsInfo');
  state.serverObsRoots = roots;
  rootSel.innerHTML = roots.map(r => `<option value="${escapeHtml(r.path)}">${escapeHtml(r.label || r.path)}</option>`).join('');
  setDirectoryDatalist(roots.map(r => r.path));
  qs('serverObsDir').value = roots[0].path;
  if (!qs('recentDir').value) qs('recentDir').value = roots[0].path;
  if (info) info.textContent = 'Demo NECST-side file chooser shown because the live API is unavailable' + (reason ? ` (${reason})` : '') + '.';
  await browseServerObs(roots[0].path);
}
function renderServerObsEntries(entries, directory) {
  const list = qs('serverObsFiles');
  if (!list) return;
  const safeEntries = Array.isArray(entries) ? entries : [];
  if (!safeEntries.length) {
    list.innerHTML = '<div class="file-empty">No .obs/.toml files or subfolders in this folder.</div>';
    return;
  }
  list.innerHTML = safeEntries.map((e, idx) => {
    const type = e.type === 'directory' ? 'directory' : 'file';
    const icon = type === 'directory' ? (e.name === '..' ? '↩' : '📁') : '📄';
    const meta = type === 'directory' ? 'folder' : formatFileSize(e.size);
    const name = e.name === '..' ? '.. parent folder' : e.name;
    const selected = e.path && e.path === state.selectedObsPath ? ' selected' : '';
    return `<button type="button" class="file-row ${type}${selected}" role="option" data-index="${idx}" data-type="${escapeHtml(type)}" data-path="${escapeHtml(e.path || '')}" title="${escapeHtml(e.path || '')}">` +
      `<span class="file-icon">${icon}</span>` +
      `<span class="file-name">${escapeHtml(name || '')}</span>` +
      `<span class="file-meta">${escapeHtml(meta || '')}</span>` +
      `</button>`;
  }).join('');
}
async function browseServerObs(dir) {
  const info = qs('serverObsInfo');
  const list = qs('serverObsFiles');
  if (!list) return;
  const browseDir = String(dir || qs('serverObsDir').value || qs('serverObsRoot').value || '').trim();
  if (!browseDir) {
    if (info) info.textContent = 'NECST-side file chooser: choose a root or folder.';
    list.innerHTML = '<div class="file-empty">No readable NECST-side location is available.</div>';
    return false;
  }
  try {
    if (info) info.textContent = 'NECST-side file chooser: loading...';
    let data;
    if (state.demoObsBrowser) {
      data = demoListDir(browseDir);
    } else {
      const resp = await fetch('/api/obs-list?dir=' + encodeURIComponent(browseDir));
      data = await resp.json();
    }
    if (!data.ok) throw new Error(data.reason || 'obs list failed');
    const entries = Array.isArray(data.entries) ? data.entries : [];
    qs('serverObsDir').value = data.directory || browseDir;
    if (!qs('recentDir').value) qs('recentDir').value = data.directory || browseDir;
    setDirectoryDatalist([data.directory, ...(state.serverObsRoots || []).map(r => r.path)]);
    renderServerObsEntries(entries, data.directory || browseDir);
    if (info) info.textContent = `${state.demoObsBrowser ? 'Demo ' : ''}NECST-side file chooser: ${entries.length} item(s) in ${data.directory || browseDir}`;
    return true;
  } catch (err) {
    const reason = String(err && err.message ? err.message : err);
    if (!state.demoObsBrowser && demoObsAllowed()) {
      await useDemoObsBrowser(reason);
      return true;
    }
    list.innerHTML = '<div class="file-empty">Cannot open this folder. Check the path.</div>';
    if (info) info.textContent = 'NECST-side file chooser error: ' + reason;
    return false;
  }
}
async function previewServerObsFile(path) {
  const info = qs('previewInfo');
  try {
    let data;
    if (state.demoObsBrowser) {
      data = demoPreviewFile(path);
    } else {
      const resp = await fetch('/api/obs-preview?path=' + encodeURIComponent(path) + '&max_bytes=65536');
      data = await resp.json();
    }
    if (!data.ok) throw new Error(data.reason || 'preview failed');
    state.selectedObsPath = data.path || path;
    const useButton = qs('useSelectedObs');
    if (useButton) useButton.disabled = false;
    setObsPathFromServerPath(data.path || path);
    qs('obsPreview').value = data.text || '';
    const previewDetails = qs('obsPreviewDetails');
    if (previewDetails) previewDetails.open = true;
    updatePreviewInfo();
    if (info) {
      const trunc = data.truncated ? ', truncated' : '';
      info.textContent = `${state.demoObsBrowser ? 'Demo preview' : 'NECST-side preview'}: ${data.line_count || 0} lines, ${data.size_bytes || 0} bytes${trunc}`;
    }
  } catch (err) {
    if (info) info.textContent = 'NECST-side preview failed: ' + err;
  }
}

// The chooser is shared: Observation (default) or the obs file field of Allan.
async function openObsChooser(target = 'observation') {
  const modal = qs('obsChooserModal');
  if (!modal) return;
  state.obsChooserTarget = target;
  const chosen = qs(target === 'allan' ? 'allanObs' : 'obsPath').value.trim();
  state.selectedObsPath = /\.(obs|toml)$/i.test(chosen) ? chosen : '';
  qs('useSelectedObs').disabled = !state.selectedObsPath;
  modal.open = true;
  // Start from the first folder that can be opened.
  if (!(state.serverObsRoots || []).length) await loadServerObsRoots();
  const folderOf = path => /\.(obs|toml)$/i.test(path) ? dirnameOf(path) : path;
  const folders = [chosen, qs('obsPath').value.trim(), qs('serverObsDir').value.trim(), qs('serverObsRoot').value]
    .map(folderOf).filter(path => path.startsWith('/'));
  for (const folder of new Set(folders)) {
    if (await browseServerObs(folder)) break;
  }
  setTimeout(() => { try { qs('serverObsDir').focus(); } catch (_) {} }, 0);
}
async function applyChosenObs(path) {
  if (state.obsChooserTarget === 'allan') {
    qs('allanObs').value = path;
    saveFormField('allanObs');
    showAllanError('');
  } else {
    await previewServerObsFile(path);
  }
  closeObsChooser();
}
function closeObsChooser() {
  const modal = qs('obsChooserModal');
  if (!modal) return;
  modal.open = false;
}

function renderStatus(data) {
  state.lastStatus = data || {};
  restoreAntennaRemoteResult(state.lastStatus);
  const operation = deriveOperationState(state.lastStatus);
  // Store the freshly derived state before validation functions run, so a
  // just-finished external STOP/ABORT does not leave controls disabled by the
  // previous RUNNING lock.
  state.currentOperation = operation;
  const heldByMe = data.authority && data.authority.session_id === state.sessionId;
  state.siteLimits = data.mount_limits || state.siteLimits;
  state.capabilities = data.capabilities || state.capabilities || {};
  state.liveActions = data.live_actions || state.liveActions || {guarded: false, enabled: false};
  const site = data.site || {};
  const siteName = site.observatory || 'unknown site';
  const siteSource = site.source || 'unknown source';
  qs('limitSummary').textContent = `${siteName} ${siteSource}: Az ${state.siteLimits.az_min}..${state.siteLimits.az_max} deg, El ${state.siteLimits.el_min}..${state.siteLimits.el_max} deg`;
  const authHeld = Boolean(data.authority && data.authority.held);
  const authEl = qs('authorityText');
  if (authEl) {
    authEl.textContent = authHeld ? (heldByMe ? 'Authority: held by this browser' : 'Authority: held by another browser') : 'Authority: free';
    authEl.className = 'auth-main' + (authHeld ? (heldByMe ? ' ok' : ' warn') : '');
  }
  const motionAtTargetIdle = Boolean((data.mount_target_reached || data.mount_hold_at_target) && data.motion_live_active === false);
  const motionClass = (!motionAtTargetIdle && (data.manual_state === 'moving' || data.manual_state === 'tracking' || data.manual_state === 'calibration' || data.manual_state === 'observing sequence')) ? 'ok' : (data.manual_state === 'stopped' ? 'warn' : 'info');
  const cmd = (finiteStatusNumber(data.command_az) && finiteStatusNumber(data.command_el)) ? `${Number(data.command_az).toFixed(4)} / ${Number(data.command_el).toFixed(4)}` : '- / -';
  const counts = data.process_counts || {};
  const runningCount = Number(counts.active ?? counts.running ?? 0);
  const staleObs = data.stale_observation || {};
  const upperFirst = (text) => { const t = String(text ?? ''); return t ? t.charAt(0).toUpperCase() + t.slice(1) : t; };

  // --- app bar: telescope, mode badge, mode callout ---
  setText('telescopeLabel', [`site: ${siteName}`, data.telescope ? `telescope: ${data.telescope}` : ''].filter(Boolean).join('  ·  '));
  const guarded = Boolean(state.liveActions.guarded);
  const actionMode = String(data.action_mode || '').trim().toLowerCase();
  let modeBadgeKind = 'warn';
  let modeBadgeText = 'LIVE';
  let calloutVariant = 'warning';
  let calloutTitle = 'Live mode';
  let calloutText = 'Live writes enabled — mount, chopper, recorder and SG commands go to hardware.';
  if (actionMode === 'dry-run') {
    modeBadgeKind = 'brand'; modeBadgeText = 'DRY-RUN'; calloutVariant = 'brand';
    calloutTitle = 'Dry-run mode';
    calloutText = 'No hardware command is sent. Actions are validated and logged only.';
  } else if (guarded) {
    modeBadgeText = 'LIVE · GUARDED';
    calloutTitle = 'Live mode (guarded)';
    calloutText = 'Live write guard is active — start/move buttons are locked and authority cannot be acquired. Use dry-run for validation, or restart without --guard-live-actions for live operation.';
  } else if (actionMode !== 'live') {
    modeBadgeKind = 'brand'; modeBadgeText = actionMode ? actionMode.toUpperCase() : 'DEMO'; calloutVariant = 'brand';
    calloutTitle = actionMode ? `Mode: ${actionMode}` : 'Demo mode';
    calloutText = actionMode ? 'Action mode is not live; check the Runtime section for details.' : 'All actions are simulated; no ROS node and no telescope command is involved.';
  }
  setBadge('modeBadge', modeBadgeKind, modeBadgeText);
  const modeCallout = qs('modeCallout');
  if (modeCallout) modeCallout.setAttribute('variant', calloutVariant);
  const headerEl = qs('consoleHeader');
  if (headerEl) headerEl.dataset.accent = calloutVariant;
  setText('modeCalloutTitle', calloutTitle);
  setText('modeCalloutText', calloutText);

  // --- status tiles ---
  setText('motionSummary', data.manual_state || '-');
  setText('taskSummary', data.active_task || 'none');
  const lt = (data.live_telemetry && typeof data.live_telemetry === 'object') ? data.live_telemetry : {};
  const ltAges = (lt.last_message_age_sec && typeof lt.last_message_age_sec === 'object') ? Object.values(lt.last_message_age_sec).map(Number).filter(Number.isFinite) : [];
  const ltAge = ltAges.length ? Math.min(...ltAges) : null;
  setText('motionAgeText', ltAge === null ? '' : (ltAge < 2 ? ' · encoder fresh' : ` · encoder ${ltAge.toFixed(1)} s old`));
  const motionTile = qs('motionTile');
  if (motionTile) {
    motionTile.classList.remove('running', 'bad');
    if (data.manual_state === 'stopped') motionTile.classList.add('bad');
    else if (motionClass === 'ok') motionTile.classList.add('running');
  }
  const obsRecord = (data.observation || {}).record_name;
  let obsTileVal = 'None';
  let obsTileSub = obsRecord ? `Last: ${obsRecord}` : 'No observation recorded';
  let obsTileCls = 'dim';
  if (operation.kind === 'abort') {
    obsTileVal = 'Aborting'; obsTileSub = operation.detail || obsTileSub;
    obsTileCls = operation.phase === 'attention' ? 'attention' : 'running';
  } else if (operation.kind === 'observation' && operation.phase === 'attention') {
    obsTileVal = 'Attention'; obsTileSub = obsRecord ? `Record: ${obsRecord}` : obsTileSub; obsTileCls = 'attention';
  } else if (operation.kind === 'observation' && operation.phase === 'starting') {
    obsTileVal = 'Starting'; obsTileSub = obsRecord ? `Record: ${obsRecord}` : 'Waiting for status confirmation'; obsTileCls = 'starting';
  } else if (data.state === 'observing' || (operation.kind === 'observation' && operation.phase === 'running')) {
    obsTileVal = 'Observing'; obsTileSub = obsRecord ? `Record: ${obsRecord}` : 'Observation running'; obsTileCls = 'running';
  }
  setText('obsTileValue', obsTileVal);
  setText('obsTileSub', obsTileSub);
  const obsTile = qs('obsTile');
  if (obsTile) { obsTile.classList.remove('dim', 'starting', 'running', 'attention'); if (obsTileCls) obsTile.classList.add(obsTileCls); }
  const launcherStuck = Boolean(staleObs.launcher_stuck);
  setText('launcherTileValue', launcherStuck ? `${Math.max(1, runningCount)} stuck` : `${runningCount} active`);
  const warnCount = Number(data.warning_count || 0);
  setText('launcherTileSub', `${warnCount} console warning${warnCount === 1 ? '' : 's'}`);
  const launcherTile = qs('launcherTile');
  if (launcherTile) {
    launcherTile.classList.remove('warn', 'bad');
    if (launcherStuck) launcherTile.classList.add('bad'); else if (warnCount > 0) launcherTile.classList.add('warn');
  }

  // --- health strip (ROS nodes / NTP are filled by renderNodeHealth) ---
  if (!Object.keys(lt).length) setStripItem('stripTelemetry', 'info', 'Telemetry', 'simulated / not reported');
  else if (lt.requested === false) setStripItem('stripTelemetry', 'info', 'Telemetry', 'disabled');
  else if (lt.available) setStripItem('stripTelemetry', 'ok', 'Telemetry', `ROS live${ltAge === null ? '' : ` · ${ltAge.toFixed(1)} s`}`);
  else setStripItem('stripTelemetry', 'warn', 'Telemetry', 'unavailable');
  const progSnap = progressMonitorSnapshot(data);
  let progPort = '';
  try { progPort = progSnap.url ? new URL(progSnap.url).port : ''; } catch (_) {}
  if (progSnap.ready) setStripItem('stripProgress', 'ok', 'Progress monitor', `running${progPort ? ` · :${progPort}` : ''}`);
  else if (progSnap.starting) setStripItem('stripProgress', 'warn', 'Progress monitor', 'starting…');
  else if (progSnap.failed) setStripItem('stripProgress', 'bad', 'Progress monitor', 'failed or exited');
  else setStripItem('stripProgress', 'info', 'Progress monitor', 'not started');
  const refreshEl = qs('statusBadges');
  if (refreshEl) {
    const ms = Number(data.status_refresh_ms || getStatusRefreshMs());
    refreshEl.className = 'strip-item';
    refreshEl.innerHTML = `${badgeHtml('ok', 'Status refresh')}<span class="strip-text">${escapeHtml((ms / 1000).toFixed(1))} s</span>`;
  }
  renderNodeHealth(data.node_health);
  updateHealthTile();
  renderLauncherFailure(data.last_launcher_failure);
  qs('authorityButton').textContent = heldByMe ? 'Release authority' : 'Acquire authority';
  qs('authorityButton').disabled = Boolean(state.liveActions.guarded) && !heldByMe;
  const obsBadgeText = operation.kind === 'observation' ? String(operation.label || '').split(':')[0].trim() : upperFirst(data.state);
  setBadge('obsStateBadge', operation.kind === 'observation' ? (operation.phase === 'attention' ? 'bad' : (operation.phase === 'running' ? 'warn' : 'info')) : (data.state === 'observing' ? 'ok' : (data.state === 'calibrating' ? 'warn' : 'info')), obsBadgeText);
  qs('obsStateBadge').title = operation.kind === 'observation' ? String(operation.label || '') : '';
  // ABORT is a safety action.  It must stay clickable even when the
  // observation state cannot be inferred from status/progress yet.
  qs('abortObs').disabled = false;
  const terminateQuick = qs('terminateObsLauncherQuick');
  let canTerminate = false;
  let canClearStale = false;
  if (terminateQuick) {
    canTerminate = Boolean(staleObs.can_terminate_launcher || staleObs.launcher_stuck || operation.label === 'ATTENTION: OBSERVATION LAUNCHER STUCK');
    terminateQuick.disabled = !canTerminate;
    terminateQuick.style.display = canTerminate ? '' : 'none';
    if (canTerminate) {
      terminateQuick.title = 'Force-kill only the local observation launcher started by this console. Use only after Abort does not return and hardware is already confirmed safe.';
    }
  }
  const staleButton = qs('clearStaleObs');
  if (staleButton) {
    canClearStale = Boolean(staleObs.can_clear || staleObs.running_stale || operation.label === 'ATTENTION: STALE OBSERVATION STATE');
    staleButton.disabled = !canClearStale;
    staleButton.style.display = canClearStale ? '' : 'none';
    if (canClearStale) {
      const record = staleObs.record_name || 'unknown record';
      staleButton.title = `Clear stale console/progress state for ${record}. Confirm hardware is safe first. This does not send hardware commands or delete data.`;
    }
  }
  // The recovery buttons live in a red callout inside the Observation card; it
  // is visible exactly when at least one recovery button is offered.
  const recoveryBox = qs('obsRecoveryBox');
  if (recoveryBox) {
    recoveryBox.hidden = !(canTerminate || canClearStale);
    setText('obsRecoveryText', String(operation.label || '').startsWith('ATTENTION') && operation.detail
      ? operation.detail
      : 'Observation launcher/state needs recovery. Confirm the telescope and recorder are safe, then recover:');
  }
  setBadge('manualBadge', operation.phase === 'attention' ? 'bad' : (operation.phase === 'running' ? 'warn' : motionClass),
    ['mount', 'tracking', 'rsky', 'skydip', 'allan', 'calibration'].includes(operation.kind) ? operation.label : upperFirst(data.manual_state));
  setText('encAzValue', finiteStatusNumber(data.az) ? `${Number(data.az).toFixed(3)}\u00b0` : '\u2014');
  setText('encElValue', finiteStatusNumber(data.el) ? `${Number(data.el).toFixed(3)}\u00b0` : '\u2014');
  setText('posSummary', `${formatMaybeNumber(data.az)} / ${formatMaybeNumber(data.el)}`);
  setText('cmdSummary', cmd);
  qs('chopperSummary').textContent = `${data.chopper.state} / pos ${data.chopper.position}`;
  qs('chopperState').textContent = data.chopper.state;
  qs('chopperPos').textContent = data.chopper.position;
  qs('chopperAge').textContent = data.chopper.age || 'live demo';
  updateChopperButtons(data.chopper || {});
  updateAntennaRemoteStatus((data.live_telemetry || {}).antenna_remote_status || {});
  updateObservationOutputBox(data);
  qs('stopTracking').disabled = data.manual_state !== 'tracking';
  const calRunning = ['rsky', 'skydip', 'allan', 'calibration'].includes(operation.kind);
  for (const id of ['calStatusNotice', 'allanStatusNotice']) {
    qs(id).textContent = calRunning ? `${operation.label}: ${operation.detail}` : `Calibration state: standby. Current active task: ${data.active_task || 'none'}`;
    qs(id).className = calRunning ? `notice ${operation.phase === 'attention' ? 'bad' : 'warn'}` : 'notice';
  }
  renderRuntime(data);
  applyCapabilities(data);
  // Capabilities/live guard arrive via /api/status after page load.  Re-run
  // validation so Start buttons do not remain disabled until a user edits a field.
  validateObs();
  validateMount();
  validateTarget();
  applyOperationUi(operation);
}

function basenameFromPath(path) {
  const text = String(path || '');
  if (!text) return '';
  const normalized = text.replace(/\\/g, '/');
  return normalized.split('/').filter(Boolean).pop() || text;
}
function compactUtc(value) {
  const text = String(value || '');
  const m = text.match(/^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2}:\d{2})/);
  return m ? `${m[1]} ${m[2]}Z` : text;
}
function renderObservationLog(log) {
  if (log && log.observation_log && !log.csv_path) log = log.observation_log;
  const badge = qs('obsLogBadge');
  if (!log || log.ok === false) {
    if (badge) setBadge(badge, 'warn', 'not configured');
    if (qs('obsLogFile')) { qs('obsLogFile').textContent = 'not configured'; qs('obsLogFile').title = ''; }
    if (qs('obsLogCreated')) qs('obsLogCreated').textContent = '';
    return;
  }
  const csvPath = String(log.csv_path || '');
  const csvName = log.csv_name || basenameFromPath(csvPath) || 'initializing...';
  const writing = Boolean(log.writing) || (Boolean(csvPath) && log.writing !== false);
  if (badge) setBadge(badge, writing ? 'ok' : 'warn', writing ? 'Writing' : 'Closed');
  if (qs('obsLogUser') && document.activeElement !== qs('obsLogUser')) qs('obsLogUser').value = log.observer || qs('obsLogUser').value || 'User';
  if (qs('obsLogPrefix') && document.activeElement !== qs('obsLogPrefix')) qs('obsLogPrefix').value = log.prefix || qs('obsLogPrefix').value || 'obslog';
  if (qs('obsLogFile')) {
    qs('obsLogFile').textContent = csvName;
    const parts = [];
    if (csvPath) parts.push('CSV: ' + csvPath);
    if (log.meta_path) parts.push('Meta JSON: ' + log.meta_path);
    if (log.log_dir) parts.push('Log dir: ' + log.log_dir);
    qs('obsLogFile').title = parts.join('\n');
  }
  if (qs('obsLogCreated')) {
    const created = compactUtc(log.created_utc || '');
    qs('obsLogCreated').textContent = created || '';
    qs('obsLogCreated').title = log.created_utc || '';
  }
  const tooltip = log.tooltips || {};
  if (qs('obsLogDirHelp') && tooltip.directory) qs('obsLogDirHelp').title = tooltip.directory;
  if (qs('obsLogHelpText') && tooltip.directory) qs('obsLogHelpText').textContent = tooltip.directory;
  const rows = Array.isArray(log.last_rows) ? log.last_rows : [];
  const last = rows[0];
  if (qs('obsLogLast')) {
    if (last) {
      const comment = last.comment ? ` comment=${last.comment}` : '';
      qs('obsLogLast').textContent = `Last row \u00b7 ${compactUtc(last.utc_iso || '')} ${last.mode || ''} ${last.event || ''} ${last.action_or_obsfile || ''}${comment}`;
    } else {
      qs('obsLogLast').textContent = 'No observation-log row yet.';
    }
  }
  const warnings = [];
  if (log.last_error) warnings.push(log.last_error);
  if (Array.isArray(log.directory_warnings)) warnings.push(...log.directory_warnings);
  if (!csvPath) warnings.push('active CSV path is not available yet');
  if (qs('obsLogWarning')) qs('obsLogWarning').textContent = warnings.join(' / ');
  if (qs('obsLogRecent')) {
    if (!rows.length) {
      qs('obsLogRecent').innerHTML = '<div class="file-empty">No rows.</div>';
    } else {
      const head = '<tr><th>UTC</th><th>Az</th><th>El</th><th>Comment</th><th>Mode</th><th>Event</th><th>Action/file</th><th>Result</th><th>User</th><th>Record dir</th><th>Session</th><th>Row</th><th>Temp C</th><th>Hum %</th><th>Pressure hPa</th><th>Weather</th></tr>';
      const body = rows.map(r => `<tr><td>${escapeHtml(r.utc_iso)}</td><td>${escapeHtml(r.enc_az_deg)}</td><td>${escapeHtml(r.enc_el_deg)}</td><td>${escapeHtml(r.comment)}</td><td>${escapeHtml(r.mode)}</td><td>${escapeHtml(r.event)}</td><td>${escapeHtml(r.action_or_obsfile)}</td><td>${escapeHtml(r.result)}</td><td>${escapeHtml(r.user)}</td><td>${escapeHtml(r.record_dir)}</td><td>${escapeHtml(r.session_id)}</td><td>${escapeHtml(r.row_id)}</td><td>${escapeHtml(r.temp_C)}</td><td>${escapeHtml(r.humidity_pct)}</td><td>${escapeHtml(r.pressure_hPa)}</td><td>${escapeHtml(r.weather_source)}</td></tr>`).join('');
      qs('obsLogRecent').innerHTML = `<table>${head}${body}</table>`;
    }
  }
}


function renderLog(items) {
  // Newest entries first; ok=false is an error row, item.level ('warn') is honoured when present.
  const rows = Array.isArray(items) ? items.slice().reverse() : [];
  qs('log').innerHTML = rows.map(item => {
    const level = String(item.level || '').toLowerCase();
    const kind = !item.ok ? 'bad' : ((level === 'warn' || level === 'warning') ? 'warn' : 'info');
    const label = kind === 'bad' ? 'Error' : (kind === 'warn' ? 'Warn' : 'Info');
    const rowCls = kind === 'bad' ? ' is-bad' : (kind === 'warn' ? ' is-warn' : '');
    return `<div class="log-row${rowCls}"><span class="time">${escapeHtml(item.time)}</span>${badgeHtml(kind, label)}<span class="msg">${escapeHtml(item.message)}</span></div>`;
  }).join('') || '<div class="log-empty">No operation yet.</div>';
}
function dirnameOf(path) {
  const s = String(path || '').trim();
  const idx = s.lastIndexOf('/');
  if (idx <= 0) return idx === 0 ? '/' : '';
  return s.slice(0, idx);
}
function basenameOf(path) {
  const s = String(path || '').trim();
  const idx = s.lastIndexOf('/');
  return idx >= 0 ? s.slice(idx + 1) : s;
}
function setDirectoryDatalist(dirs) {
  const dl = qs('recentDirList');
  if (!dl) return;
  const unique = Array.from(new Set((dirs || []).filter(Boolean)));
  dl.innerHTML = unique.map(d => `<option value="${escapeHtml(d)}"></option>`).join('');
}
function setObsPathFromServerPath(path) {
  const p = String(path || '').trim();
  if (!p) return;
  qs('recentDir').value = dirnameOf(p);
  qs('obsFilename').value = basenameOf(p);
  saveFormField('recentDir');
  saveFormField('obsFilename');
  if (qs('serverObsDir')) qs('serverObsDir').value = dirnameOf(p);
  state.obsChecked = false;
  validateObs();
}
function updateObsRunPath() {
  const nameRaw = qs('obsFilename').value.trim();
  if (nameRaw.startsWith('/')) {
    qs('obsPath').value = nameRaw;
  } else {
    const dir = qs('recentDir').value.trim().replace(/\/+$/, '');
    const name = nameRaw.replace(/^\/+/, '');
    qs('obsPath').value = (dir && name) ? `${dir}/${name}` : '';
  }
  const fullPath = qs('obsPath').value || '';
  qs('obsPath').title = fullPath || 'Read-only computed NECST-side path used by Start observation.';
  const fullPathEl = qs('obsPathFull');
  if (fullPathEl) {
    fullPathEl.textContent = fullPath || 'No obs file selected';
    fullPathEl.title = fullPath || 'Full NECST-side path used by Preview, Check, Dry run, and Start.';
  }
  qs('runBarTitle').textContent = fullPath ? (basenameOf(fullPath) || fullPath) : 'No obs file selected';
  qs('runBarTitle').title = fullPath;
  const previewLines = qs('obsPreview').value ? qs('obsPreview').value.split(/\r?\n/).length : 0;
  qs('runBarSub').textContent = fullPath ? `${dirnameOf(fullPath)}/ \u00b7 ${String(qs('obsMode').value || '').toUpperCase()} \u00b7 ${state.obsChecked ? 'checked' : 'unchecked, Start will validate'}${previewLines ? ` \u00b7 ${previewLines} lines` : ''}` : 'Set the NECST-side directory and filename.';
}
function updatePreviewInfo() {
  const text = qs('obsPreview').value;
  const lines = text ? text.split(/\r?\n/).length : 0;
  const bytes = new Blob([text]).size;
  qs('previewInfo').textContent = text ? `Preview: ${lines} lines, ${bytes} bytes` : 'Preview: empty';
}
function validateObs() {
  updateObsRunPath();
  updatePreviewInfo();
  const path = qs('obsPath').value.trim();
  const hasPreview = qs('obsPreview').value.trim().length > 0;
  const channel = qs('obsChannel').value.trim();
  let reasons = [];
  if (!path) reasons.push('obs file path/name is empty');
  if (path && !/\.(obs|toml)$/i.test(path)) reasons.push('extension should be .obs or .toml');
  if (channel) {
    const ch = Number(channel);
    if (!Number.isInteger(ch) || ch <= 0) reasons.push('channel override must be a positive integer');
  }
  if (reasons.length) {
    setNotice(qs('obsValidation'), 'bad', 'Cannot start: ' + reasons.join(' / '));
    qs('checkObs').disabled = !path;
    qs('dryRunObs').disabled = true;
    qs('startObs').disabled = true;
    state.obsChecked = false;
    updateObsRunPath();
    enforceOperationLocks();
    return false;
  }
  qs('checkObs').disabled = false;
  qs('dryRunObs').disabled = false;
  const liveGuarded = Boolean(state.liveActions && state.liveActions.guarded);
  const startCapable = state.capabilities.observation_start !== false && !liveGuarded;
  const antennaMotionReason = antennaMotionBlockReason();
  const startAllowed = startCapable && !antennaMotionReason;
  qs('startObs').disabled = !startAllowed;
  const checkText = state.obsChecked ? 'Checked. ' : '';
  const previewText = hasPreview ? 'Preview loaded. ' : 'No preview loaded. ';
  const startText = liveGuarded
    ? 'Live write guard is active; Start is disabled. Use --action-mode dry-run for normal validation, or restart without --guard-live-actions for live operation.'
    : (antennaMotionReason || (startCapable
      ? 'Start is enabled; Check and Dry run are optional. Start will validate again on the server.'
      : 'Observation start is disabled by site capability.'));
  const noticeType = !startCapable ? 'bad' : (antennaMotionReason ? 'warn' : (state.obsChecked ? 'ok' : 'warn'));
  setNotice(qs('obsValidation'), noticeType, checkText + previewText + startText);
  updateObsRunPath();
  enforceOperationLocks();
  return true;
}
function validateMount() {
  const az = numberOrNaN(qs('mountAz').value);
  const el = numberOrNaN(qs('mountEl').value);
  const azMin = Number(state.siteLimits.az_min);
  const azMax = Number(state.siteLimits.az_max);
  const elMin = Number(state.siteLimits.el_min);
  const elMax = Number(state.siteLimits.el_max);
  let reasons = [];
  if (!finite(az)) reasons.push('Az is not a number');
  if (!finite(el)) reasons.push('El is not a number');
  if (![azMin, azMax, elMin, elMax].every(finite)) reasons.push('site TOML limits are not available');
  if (finite(azMin) && finite(azMax) && azMin >= azMax) reasons.push('site TOML Az min/max are invalid');
  if (finite(elMin) && finite(elMax) && elMin >= elMax) reasons.push('site TOML El min/max are invalid');
  if (finite(az) && finite(azMin) && finite(azMax) && (az < azMin || az > azMax)) reasons.push(`Az=${az} deg is outside site TOML range ${azMin}..${azMax} deg`);
  if (finite(el) && finite(elMin) && finite(elMax) && (el < elMin || el > elMax)) reasons.push(`El=${el} deg is outside site TOML range ${elMin}..${elMax} deg`);
  if (state.capabilities.mount_move === false) reasons.push('mount move is disabled by site capability');
  markInput(qs('mountAz'), finite(az) && finite(azMin) && finite(azMax) ? (az >= azMin && az <= azMax) : null);
  markInput(qs('mountEl'), finite(el) && finite(elMin) && finite(elMax) ? (el >= elMin && el <= elMax) : null);
  const ok = reasons.length === 0;
  const liveGuarded = Boolean(state.liveActions && state.liveActions.guarded);
  const antennaMotionReason = antennaMotionBlockReason();
  if (ok && liveGuarded) setNotice(qs('mountValidation'), 'warn', `Dry-run is allowed, but live mount move is guarded by --guard-live-actions.`);
  else if (ok && antennaMotionReason) setNotice(qs('mountValidation'), 'warn', antennaMotionReason);
  else if (ok) setNotice(qs('mountValidation'), 'ok', `Ready to move: command Az=${az.toFixed(6)} deg, El=${el.toFixed(6)} deg`);
  else setNotice(qs('mountValidation'), 'bad', 'Not movable: ' + reasons.join(' / '));
  qs('moveMount').disabled = !ok || liveGuarded || Boolean(antennaMotionReason);
  qs('dryRunMount').disabled = !ok;
  enforceOperationLocks();
  return {ok, reasons, az, el};
}
function validateTarget() {
  const kind = qs('targetKind').value;
  const ox = numberOrNaN(qs('offsetX').value);
  const oy = numberOrNaN(qs('offsetY').value);
  let reasons = [];
  if (!finite(ox) || !finite(oy)) reasons.push('offset must be numeric');
  if (finite(ox) && Math.abs(ox) > 36000) reasons.push('Offset X is larger than the demo limit of 36000 arcsec');
  if (finite(oy) && Math.abs(oy) > 36000) reasons.push('Offset Y is larger than the demo limit of 36000 arcsec');
  if (kind === 'name' && !qs('targetName').value.trim()) reasons.push('object name is empty');
  if (kind === 'radec') {
    const ra = parseSexagesimalAngle(qs('coord1').value, true);
    const dec = parseSexagesimalAngle(qs('coord2').value, false);
    if (!ra.ok) reasons.push('RA: ' + ra.reason);
    if (!dec.ok) reasons.push('Dec: ' + dec.reason);
    if (ra.ok && (ra.deg < 0 || ra.deg >= 360)) reasons.push('RA must satisfy 0 <= value < 360 deg');
    if (dec.ok && (dec.deg < -90 || dec.deg > 90)) reasons.push('Dec must satisfy -90..90 deg');
  }
  if (kind === 'galactic') {
    const c1 = numberOrNaN(qs('coord1').value);
    const c2 = numberOrNaN(qs('coord2').value);
    if (!finite(c1) || !finite(c2)) reasons.push('Galactic coordinates must be decimal degrees');
    if (finite(c1) && (c1 < 0 || c1 >= 360)) reasons.push('l must satisfy 0 <= value < 360 deg');
    if (finite(c2) && (c2 < -90 || c2 > 90)) reasons.push('b must satisfy -90..90 deg');
  }
  if (state.capabilities.target_tracking === false) reasons.push('target tracking is disabled by site capability');
  const liveGuarded = Boolean(state.liveActions && state.liveActions.guarded);
  const antennaMotionReason = antennaMotionBlockReason();
  const ok = reasons.length === 0;
  if (ok && liveGuarded) setNotice(qs('targetValidation'), 'warn', 'Target is valid, but live tracking is guarded by --guard-live-actions.');
  else if (ok && antennaMotionReason) setNotice(qs('targetValidation'), 'warn', antennaMotionReason);
  else setNotice(qs('targetValidation'), ok ? 'ok' : 'bad', ok ? 'Target tracking can be started. Stop it with STOP.' : 'Cannot track: ' + reasons.join(' / '));
  qs('startTracking').disabled = !ok || liveGuarded || Boolean(antennaMotionReason);
  enforceOperationLocks();
  return {ok, reasons};
}
function updateTargetFields() {
  const kind = qs('targetKind').value;
  qs('targetNameBlock').style.display = kind === 'name' ? '' : 'none';
  qs('coordBlock').style.display = (kind === 'radec' || kind === 'galactic') ? '' : 'none';
  if (kind === 'radec') { qs('coord1').label = 'RA [deg or HH:MM:SS]'; qs('coord2').label = 'Dec [deg or ±DD:MM:SS]'; }
  if (kind === 'galactic') { qs('coord1').label = 'l [deg]'; qs('coord2').label = 'b [deg]'; }
  validateTarget();
}
// Manual-control tabs are a <wa-tab-group>; Web Awesome handles tab/panel switching.
['recentDir','obsFilename','obsPreview','obsChannel','obsMode'].forEach(id => qs(id).addEventListener('input', () => { state.obsChecked = false; validateObs(); }));
if (qs('skydipTpRange')) qs('skydipTpRange').addEventListener('input', () => setSkydipTpRangeValidation(parseSkydipTpRange(qs('skydipTpRange').value)));
['mountAz','mountEl'].forEach(id => qs(id).addEventListener('input', validateMount));
['targetKind','targetName','coord1','coord2','offsetFrame','offsetX','offsetY','cosCorrection'].forEach(id => qs(id).addEventListener('input', updateTargetFields));
qs('obsFile').addEventListener('change', async (ev) => {
  const file = ev.target.files[0];
  if (!file) return;
  qs('obsPreview').value = await file.text();
  state.obsChecked = false;
  updatePreviewInfo();
  setNotice(qs('obsValidation'), 'warn', 'Local preview loaded for visual comparison only. Start still uses the NECST-side computed run path.');
});
qs('openObsChooser').addEventListener('click', () => openObsChooser());
qs('allanBrowseObs').addEventListener('click', () => openObsChooser('allan'));
qs('closeObsChooser').addEventListener('click', closeObsChooser);
// Backdrop click and Escape are handled by <wa-dialog light-dismiss>.
qs('previewCurrentObs').addEventListener('click', async () => {
  const path = qs('obsPath').value.trim();
  if (path) await previewServerObsFile(path);
});
qs('useSelectedObs').addEventListener('click', async () => {
  if (!state.selectedObsPath) return;
  await applyChosenObs(state.selectedObsPath);
});
qs('serverObsRoot').addEventListener('change', async () => {
  qs('serverObsDir').value = qs('serverObsRoot').value;
  await browseServerObs(qs('serverObsRoot').value);
});
qs('serverObsHome').addEventListener('click', async () => {
  const root = qs('serverObsRoot').value;
  qs('serverObsDir').value = root;
  await browseServerObs(root);
});
qs('serverObsUp').addEventListener('click', async () => {
  const current = qs('serverObsDir').value.trim();
  const parent = dirnameOf(current);
  await browseServerObs(parent || qs('serverObsRoot').value);
});
qs('goServerObsDir').addEventListener('click', async () => { await browseServerObs(qs('serverObsDir').value || qs('serverObsRoot').value); });
qs('serverObsDir').addEventListener('keydown', async (ev) => {
  if (ev.key === 'Enter') {
    ev.preventDefault();
    await browseServerObs(qs('serverObsDir').value || qs('serverObsRoot').value);
  }
});
qs('refreshServerObs').addEventListener('click', async () => { await browseServerObs(qs('serverObsDir').value || qs('serverObsRoot').value); });
qs('serverObsFiles').addEventListener('click', async (ev) => {
  const row = ev.target.closest('.file-row');
  if (!row) return;
  document.querySelectorAll('.file-row.selected').forEach(el => el.classList.remove('selected'));
  row.classList.add('selected');
  const path = row.dataset.path || '';
  const type = row.dataset.type || '';
  if (type === 'directory') {
    qs('serverObsDir').value = path;
    await browseServerObs(path);
  } else {
    state.selectedObsPath = path;
    const useButton = qs('useSelectedObs');
    if (useButton) useButton.disabled = false;
    await applyChosenObs(path);
  }
});
qs('serverObsFiles').addEventListener('keydown', async (ev) => {
  const row = ev.target.closest('.file-row');
  if (!row || (ev.key !== 'Enter' && ev.key !== ' ')) return;
  ev.preventDefault();
  row.click();
});
qs('recentDir').addEventListener('change', () => { state.obsChecked = false; validateObs(); });
qs('checkObs').addEventListener('click', async () => {
  if (!validateObs()) return;
  const data = await api('check_observation', {mode: qs('obsMode').value, file: qs('obsPath').value, channel: qs('obsChannel').value, preview: qs('obsPreview').value});
  state.obsChecked = Boolean(data.ok);
  if (data.ok) {
    validateObs();
  } else {
    state.obsChecked = false;
    validateObs();
    setNotice(qs('obsValidation'), 'bad', 'Check failed: ' + (data.reason || 'unknown reason'));
  }
});
qs('dryRunObs').addEventListener('click', async () => {
  if (!validateObs()) return;
  const data = await api('dry_run_observation', {mode: qs('obsMode').value, file: qs('obsPath').value, channel: qs('obsChannel').value, preview: qs('obsPreview').value});
  if (data.ok) {
    setNotice(qs('obsValidation'), 'ok', data.reason || 'Dry run OK. Start observation remains enabled.');
  } else {
    setNotice(qs('obsValidation'), 'bad', 'Dry run failed: ' + (data.reason || 'unknown reason'));
  }
});
qs('startObs').addEventListener('click', async () => {
  if (!validateObs()) return;
  await api('start_observation', {mode: qs('obsMode').value, file: qs('obsPath').value, channel: qs('obsChannel').value}, 'observation');
});
qs('abortObs').addEventListener('click', async () => {
  if (confirm('Abort current observation and request recorder/gate/progress cleanup?')) await api('abort_observation', {}, 'abort');
});
qs('terminateObsLauncherQuick').addEventListener('click', async () => {
  if (!confirm('Force-kill the local observation launcher started by this console?\n\nUse this only when ABORT does not return and you have confirmed the telescope, recorder, and XFFTS are safe.\n\nThis does NOT send telescope STOP, recorder STOP, or XFFTS STOP.')) return;
  clearPendingOperation();
  const resp = await api('terminate_observation_launcher');
  if (!resp.ok) alert('Force-kill local observation launcher failed: ' + (resp.reason || 'unknown reason'));
});
qs('clearStaleObs').addEventListener('click', async () => {
  const stale = (state.lastStatus || {}).stale_observation || {};
  const record = stale.record_name || 'unknown record';
  if (!confirm(`Clear stale observation/progress state for ${record}?\n\nOnly use this after confirming the telescope, recorder, and XFFTS are safe. This does not send hardware commands and does not delete observation data.`)) return;
  clearPendingOperation();
  const resp = await api('clear_stale_observation_state');
  if (!resp.ok) alert('Clear stale state failed: ' + (resp.reason || 'unknown reason'));
});
qs('copyObsOutputDir').addEventListener('click', copyObservationOutputDir);
qs('copyObsTileDir').addEventListener('click', copyObservationOutputDir);
qs('authorityButton').addEventListener('click', async () => {
  const resp = await fetch('/api/status');
  const data = await resp.json();
  const heldByMe = data.authority && data.authority.session_id === state.sessionId;
  await api(heldByMe ? 'release_authority' : 'acquire_authority');
});
qs('stopButton').addEventListener('click', async () => { await api('stop', {}, 'stop'); });
qs('moveMount').addEventListener('click', async () => {
  const v = validateMount();
  if (!v.ok) return;
  await api('mount_move', {az: qs('mountAz').value, el: qs('mountEl').value}, {kind: 'mount', targetAz: Number(qs('mountAz').value), targetEl: Number(qs('mountEl').value)});
});
qs('dryRunMount').addEventListener('click', async () => {
  const v = validateMount();
  if (!v.ok) return;
  await api('mount_move_dry_run', {az: qs('mountAz').value, el: qs('mountEl').value});
});
qs('startTracking').addEventListener('click', async () => {
  if (!validateTarget().ok) return;
  await api('start_tracking', {
    kind: qs('targetKind').value,
    name: qs('targetName').value,
    coord1: qs('coord1').value,
    coord2: qs('coord2').value,
    offset_frame: qs('offsetFrame').value,
    offset_x_arcsec: qs('offsetX').value,
    offset_y_arcsec: qs('offsetY').value,
    cos_correction: qs('cosCorrection').value
  }, 'tracking');
});
qs('stopTracking').addEventListener('click', async () => { await api('stop_tracking', {}, 'stop'); });
qs('chopperIn').addEventListener('click', () => api('chopper_in'));
qs('chopperOut').addEventListener('click', () => api('chopper_out'));
qs('chopperStatus').addEventListener('click', () => api('chopper_status'));
qs('chopperAlarmReset').addEventListener('click', () => api('chopper_alarm_reset'));
qs('chopperHome').addEventListener('click', () => api('chopper_home'));
qs('chopperRecover').addEventListener('click', () => api('chopper_recover'));
qs('antennaLocal').addEventListener('click', () => api('set_antenna_remote', {remote: false}));
qs('antennaRemote').addEventListener('click', () => api('set_antenna_remote', {remote: true}));
qs('runRsky').addEventListener('click', () => api('run_rsky', {n: qs('rskyN').value, integ: qs('rskyInteg').value, ch: qs('rskyCh').value}, 'rsky'));
qs('runSkydip').addEventListener('click', () => runSkydipFromUi());
qs('runAllan').addEventListener('click', () => runAllanFromUi());
qs('allanUseObs').addEventListener('click', () => { qs('allanObs').value = qs('obsPath').value; saveFormField('allanObs'); });
['input', 'change'].forEach(ev => qs('allanSave').addEventListener(ev, updateAllanSaveUi));
qs('addObsLogComment').addEventListener('click', async () => {
  const comment = qs('obsLogComment').value;
  const data = await api('obslog_comment', {comment});
  if (data.ok) qs('obsLogComment').value = '';
});
qs('obsLogComment').addEventListener('keydown', async (ev) => {
  if (ev.key === 'Enter' && !ev.shiftKey) {
    ev.preventDefault();
    qs('addObsLogComment').click();
  }
});
qs('newObsLog').addEventListener('click', async () => {
  await api('obslog_new', {prefix: qs('obsLogPrefix').value, user: qs('obsLogUser').value});
});
qs('openObsLog').addEventListener('click', async () => {
  const path = qs('obsLogOpenPath').value.trim();
  if (!path) { alert('Enter a CSV filename or a full container path. Existing files are appended; missing files are created.'); return; }
  await api('obslog_open_existing', {path, user: qs('obsLogUser').value});
});
qs('copyObsLogPath').addEventListener('click', async () => {
  const log = (state.lastStatus || {}).observation_log || {};
  const text = String(log.csv_path || qs('obsLogFile').title || '').split('\n')[0].replace(/^CSV:\s*/, '').trim();
  if (!text || text === 'loading' || text === 'not configured' || text === 'initializing...') return;
  try { await navigator.clipboard.writeText(text); qs('copyObsLogPath').textContent = 'Copied'; setTimeout(() => qs('copyObsLogPath').textContent = 'Copy path', 900); } catch (_) {}
});
qs('obsLogDirHelp').addEventListener('click', () => {
  const box = qs('obsLogHelpText');
  const btn = qs('obsLogDirHelp');
  const willShow = box.hidden;
  box.hidden = !willShow;
  btn.setAttribute('aria-expanded', String(willShow));
});
qs('clearLog').addEventListener('click', () => api('clear_log'));
qs('obsLogRecentToggle').addEventListener('click', () => {
  const details = qs('obsLogRecentDetails');
  if (details) details.open = !details.open;
});
qs('refreshRuntime').addEventListener('click', refresh);
qs('loadOperatorLog').addEventListener('click', readOperatorLog);
qs('runtimeLauncherLogChoices').addEventListener('click', async (ev) => {
  const btn = ev.target && ev.target.closest ? ev.target.closest('.log-choice') : null;
  if (!btn) return;
  await readLogFile(btn.dataset.path);
});
qs('launcherFailureStderr').addEventListener('click', () => showLauncherFailureLog('stderr'));
qs('launcherFailureStdout').addEventListener('click', () => showLauncherFailureLog('stdout'));
qs('launcherFailureCopy').addEventListener('click', copyLauncherFailureSummary);
qs('launcherFailureClear').addEventListener('click', async () => {
  const box = qs('launcherFailureBanner');
  if (box) box.hidden = true;
  const text = qs('launcherFailureText');
  if (text) { text.hidden = true; text.textContent = ''; }
  await api('clear_launcher_failure');
});
qs('runSelfCheck').addEventListener('click', async () => {
  const resp = await fetch('/api/self-check');
  const data = await resp.json();
  state.lastSelfCheck = data;
  renderSelfCheck(data);
  await refresh();
});
qs('terminateObsLauncher').addEventListener('click', async () => { if (confirm('Force-kill the local observation launcher started by this console?\n\nUse only when ABORT does not return and the telescope, recorder, and XFFTS are already confirmed safe.\n\nThis does NOT send telescope STOP, recorder STOP, or XFFTS STOP.')) await api('terminate_observation_launcher'); });
qs('terminateCalLauncher').addEventListener('click', async () => { if (confirm('Force-kill the local calibration launcher started by this console?\n\nUse only when the calibration action is stuck and hardware is already confirmed safe.\n\nThis does NOT send telescope STOP, recorder STOP, or XFFTS STOP.')) await api('terminate_calibration_launcher'); });
qs('terminateAllLaunchers').addEventListener('click', async () => { if (confirm('Force-kill ALL local launchers started by this console?\n\nUse only for recovery after confirming the telescope, recorder, and XFFTS are safe.\n\nThis does NOT send telescope STOP, recorder STOP, or XFFTS STOP.')) await api('terminate_all_launchers'); });
qs('runtimeProcesses').addEventListener('click', async (ev) => {
  const btn = ev.target && ev.target.closest ? ev.target.closest('.process-stop') : null;
  if (!btn) return;
  const pid = btn.dataset.pid;
  if (confirm(`Force-kill local launcher pid=${pid}?\n\nUse only when this local launcher is stuck and hardware is already confirmed safe.\n\nThis does NOT send telescope STOP, recorder STOP, or XFFTS STOP.`)) await api('terminate_process', {pid});
});
qs('openProgress').addEventListener('click', launchOrOpenProgress);
// Spectral quicklook viewer (necst-quicklook viewer).  Set once with
// ?quicklook=URL; default is port 8094 on the console host.
(function setupQuicklookLink() {
  const link = qs('navQuicklook');
  if (!link) return;
  let url = '';
  try {
    const q = new URLSearchParams(window.location.search).get('quicklook');
    if (q) { url = q; localStorage.setItem('necst-quicklook-url', q); }
    else url = localStorage.getItem('necst-quicklook-url') || '';
  } catch (_) {}
  link.href = url || `${window.location.protocol}//${window.location.hostname}:8094/`;
  link.title = 'Spectral quicklook viewer (set with ?quicklook=URL; default port 8094)';
})();
// Resizable two-column layout.  The left column width is stored per browser.
(function setupColumnSplitter() {
  const grid = qs('mainGrid'), handle = qs('colSplitter');
  if (!grid || !handle) return;
  const KEY = 'necstConsoleLeftColumnPct', DEFAULT = 59, MIN = 30, MAX = 75;
  const clamp = v => Math.min(MAX, Math.max(MIN, v));
  const apply = (pct, save) => {
    const v = clamp(Number(pct) || DEFAULT);
    grid.style.setProperty('--console-left', v.toFixed(1) + '%');
    handle.setAttribute('aria-valuenow', String(Math.round(v)));
    if (save) { try { localStorage.setItem(KEY, v.toFixed(1)); } catch (_) {} }
    return v;
  };
  let current = DEFAULT;
  try { current = apply(localStorage.getItem(KEY) ?? DEFAULT, false); } catch (_) { current = apply(DEFAULT, false); }
  handle.addEventListener('pointerdown', (ev) => {
    if (ev.button !== 0) return;
    ev.preventDefault();
    handle.setPointerCapture(ev.pointerId);
    handle.classList.add('dragging');
    document.body.classList.add('col-resizing');
    const rect = grid.getBoundingClientRect();
    const move = (e) => { current = apply(((e.clientX - rect.left) / rect.width) * 100, false); };
    const up = () => {
      handle.classList.remove('dragging');
      document.body.classList.remove('col-resizing');
      handle.removeEventListener('pointermove', move);
      handle.removeEventListener('pointerup', up);
      handle.removeEventListener('pointercancel', up);
      apply(current, true);
    };
    handle.addEventListener('pointermove', move);
    handle.addEventListener('pointerup', up);
    handle.addEventListener('pointercancel', up);
  });
  handle.addEventListener('dblclick', () => { current = apply(DEFAULT, true); });
  handle.addEventListener('keydown', (ev) => {
    const step = ev.shiftKey ? 5 : 2;
    if (ev.key === 'ArrowLeft') current = apply(current - step, true);
    else if (ev.key === 'ArrowRight') current = apply(current + step, true);
    else if (ev.key === 'Home') current = apply(MIN, true);
    else if (ev.key === 'End') current = apply(MAX, true);
    else return;
    ev.preventDefault();
  });
})();
function getStatusRefreshMs() {
  const cfg = window.NECST_CONSOLE_CONFIG || {};
  const raw = Number(cfg.statusRefreshMs ?? cfg.status_refresh_ms ?? 1000);
  if (!Number.isFinite(raw)) return 1000;
  return Math.max(200, Math.round(raw));
}
const statusRefreshMs = getStatusRefreshMs();
function bootConsole() {
  setupFormPersistence(); updateAllanSaveUi(); loadServerObsRoots(); validateObs(); updatePreviewInfo(); validateMount(); updateTargetFields(); refresh(); setInterval(refresh, statusRefreshMs); refreshTimeSync();
}
// Start after the Web Awesome form controls are upgraded so restored values
// (localStorage) are applied to the real components.  If the components do not
// load within a few seconds the console still starts (native fallbacks).
const waFormTags = ['wa-button', 'wa-input', 'wa-select', 'wa-textarea', 'wa-badge', 'wa-details', 'wa-dialog'];
Promise.race([
  Promise.all(waFormTags.map(tag => customElements.whenDefined(tag))),
  new Promise(resolve => setTimeout(resolve, 4000))
]).then(bootConsole);
</script>
</body>
</html>
"""


PROGRESS_HTML = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>NECST Progress Monitor Demo</title>
<style>
body { margin:0; background:#08101f; color:#eaf0ff; font:14px/1.45 -apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif; }
main { max-width:1100px; margin:0 auto; padding:18px; }
.card { border:1px solid #28324a; border-radius:16px; background:#11182c; padding:14px; margin:12px 0; }
.badge { display:inline-block; border:1px solid #365076; border-radius:999px; padding:4px 10px; margin:3px; color:#9fd1ff; }
.grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(220px,1fr)); gap:12px; }
.kv { color:#aab6d4; }
.kv b { color:#eaf0ff; }
</style>
</head>
<body>
<main>
  <h1>NECST Progress Monitor Demo</h1>
  <p>This is a lightweight placeholder launched and owned by the console demo. No ROS or telescope data are used.</p>
  <div class="card">
    <span class="badge">Lifecycle: idle/demo</span>
    <span class="badge">IRIG-B: demo</span>
    <span class="badge">Recording: demo</span>
    <span class="badge">Weather: demo</span>
  </div>
  <div class="grid">
    <div class="card"><div class="kv">Current item<br><b>none</b></div></div>
    <div class="card"><div class="kv">Antenna<br><b>Az/El from console demo</b></div></div>
    <div class="card"><div class="kv">Spectrometer<br><b>demo status only</b></div></div>
    <div class="card"><div class="kv">Chopper<br><b>demo status only</b></div></div>
  </div>
  <div class="card">
    <b>Lifecycle policy:</b> because this progress monitor was launched by the console demo, it will stop when the console process exits.
  </div>
</main>
</body>
</html>
"""



DEMO_CSV_HEADER = [
    "utc_iso",
    "enc_az_deg",
    "enc_el_deg",
    "comment",
    "mode",
    "event",
    "action_or_obsfile",
    "result",
    "user",
    "record_dir",
    "session_id",
    "row_id",
    "temp_C",
    "humidity_pct",
    "pressure_hPa",
    "weather_source",
]


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _utc_iso(dt: Optional[datetime] = None) -> str:
    return (dt or _utc_now()).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _utc_stamp(dt: Optional[datetime] = None) -> str:
    return (dt or _utc_now()).strftime("%Y%m%dT%H%M%SZ")




def _demo_last_path_component(value: Any) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    trimmed = text.rstrip("/\\")
    if not trimmed:
        return text
    if "\\" in trimmed and "/" not in trimmed:
        name = PureWindowsPath(trimmed).name
    else:
        name = Path(trimmed).name
    return name or trimmed


def _safe_prefix(text: Any) -> str:
    raw = str(text or "obslog").strip() or "obslog"
    out = "".join(ch if ch.isalnum() or ch in "_.-" else "_" for ch in raw).strip("._-")
    return (out or "obslog")[:64]


class DemoObservationLog:
    """Small real CSV writer for the standalone demo.

    The real console uses necst.web.observation_log.  The demo intentionally
    stays independent from ROS/NECST imports, but it should still behave like an
    observer-facing append-only CSV logger so the UI can be tested honestly.
    """

    def __init__(self, *, prefix: str = "obslog", observer: str = "User") -> None:
        self.log_dir = Path(os.environ.get("NECST_OBSLOG_DIR", "")).expanduser() if os.environ.get("NECST_OBSLOG_DIR") else Path.home() / ".necst" / "demo_observation_logs"
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.prefix = _safe_prefix(prefix)
        self.observer = str(observer or "User").strip() or "User"
        created = _utc_now()
        self.created_utc = _utc_iso(created)
        self.session_id = f"{_utc_stamp(created)}-{uuid.uuid4().hex[:4]}"
        self.row_id = 0
        self.last_rows: List[Dict[str, Any]] = []
        self.last_error = ""
        self.closed_utc: Optional[str] = None
        self.csv_path = self._default_path(self.prefix, created)
        self.meta_path = self.csv_path.with_suffix(self.csv_path.suffix + ".meta.json")
        self._fh: Any = None
        self._writer: Optional[csv.writer] = None
        self._lock = threading.RLock()
        self._open(self.csv_path)
        self.write_event(mode="Console", event="console_start", action_or_obsfile="demo console started", result="success")

    def _default_path(self, prefix: str, created: Optional[datetime] = None) -> Path:
        stamp = _utc_stamp(created)
        path = self.log_dir / f"{_safe_prefix(prefix)}_{stamp}.csv"
        if not path.exists():
            return path
        for idx in range(2, 1000):
            candidate = self.log_dir / f"{_safe_prefix(prefix)}_{stamp}_{idx}.csv"
            if not candidate.exists():
                return candidate
        return self.log_dir / f"{_safe_prefix(prefix)}_{stamp}_{uuid.uuid4().hex[:6]}.csv"

    def _sync(self) -> None:
        if self._fh is None:
            return
        self._fh.flush()
        os.fsync(self._fh.fileno())

    def _write_meta(self) -> None:
        payload = {
            "schema_version": "demo-1.0",
            "session_id": self.session_id,
            "created_utc": self.created_utc,
            "closed_utc": self.closed_utc,
            "observer": self.observer,
            "prefix": self.prefix,
            "csv_path": str(self.csv_path),
            "meta_path": str(self.meta_path),
            "log_dir": str(self.log_dir),
            "log_dir_source": "NECST_OBSLOG_DIR" if os.environ.get("NECST_OBSLOG_DIR") else "demo_home_fallback",
            "notes": "Standalone demo observation log. Paths are inside the console container/process environment.",
        }
        tmp = self.meta_path.with_suffix(self.meta_path.suffix + ".tmp")
        with tmp.open("w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2, sort_keys=True)
            fh.write("\n")
            fh.flush()
            try:
                os.fsync(fh.fileno())
            except Exception:
                pass
        tmp.replace(self.meta_path)

    def _open(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        existed = path.exists()
        size = path.stat().st_size if existed else 0
        self.csv_path = path
        self.meta_path = path.with_suffix(path.suffix + ".meta.json")
        self.last_rows = []
        self._fh = path.open("a", encoding="utf-8", newline="")
        self._writer = csv.writer(self._fh)
        if size == 0:
            self.row_id = 0
            self._writer.writerow(DEMO_CSV_HEADER)
            self._sync()
        else:
            try:
                with path.open("r", encoding="utf-8", newline="") as fh:
                    reader = csv.reader(fh)
                    header = next(reader, [])
                    row_count = 0
                    max_existing_row_id = 0
                    recent: List[Dict[str, Any]] = []
                    for row in reader:
                        if not row or not any(str(cell).strip() for cell in row):
                            continue
                        row_count += 1
                        if header == DEMO_CSV_HEADER:
                            values = list(row)[: len(DEMO_CSV_HEADER)]
                            if len(values) < len(DEMO_CSV_HEADER):
                                values.extend([""] * (len(DEMO_CSV_HEADER) - len(values)))
                            row_dict = dict(zip(DEMO_CSV_HEADER, values))
                            try:
                                max_existing_row_id = max(max_existing_row_id, int(str(row_dict.get("row_id") or "0")))
                            except Exception:
                                pass
                            recent.append(row_dict)
                            if len(recent) > 20:
                                del recent[0]
                self.row_id = max_existing_row_id if header == DEMO_CSV_HEADER and max_existing_row_id > 0 else row_count
                if header == DEMO_CSV_HEADER:
                    self.last_rows = list(reversed(recent))
                else:
                    self.last_error = "CSV header differs from the demo observation-log schema; appending anyway"
            except Exception as exc:
                self.row_id = 0
                self.last_error = f"failed to inspect existing CSV header; appending anyway: {exc}"
        self._write_meta()

    def _resolve_user_csv_path(self, path_text: Any) -> Path:
        raw = str(path_text or "").strip()
        if not raw:
            raise ValueError("CSV path is empty")
        path = Path(raw).expanduser()
        if not path.is_absolute():
            if any(part == ".." for part in path.parts):
                raise ValueError("relative observation log path must not contain '..'")
            path = self.log_dir / path
        if raw.endswith(("/", "\\")):
            raise ValueError("observation log path must include a CSV filename")
        if path.suffix == "":
            path = path.with_suffix(".csv")
        elif path.suffix.lower() != ".csv":
            raise ValueError("observation log path must end with .csv")
        return path

    def _preflight_csv_path(self, path: Path) -> None:
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("a", encoding="utf-8", newline="") as fh:
                fh.flush()
                try:
                    os.fsync(fh.fileno())
                except Exception:
                    pass
        except Exception as exc:
            raise OSError(f"observation log path is not writable: {path}: {exc}") from exc

    def _record_open_failure(self, path: Path, exc: BaseException) -> None:
        self.write_event(comment=str(exc), mode="Console", event="log_open_failed", action_or_obsfile=str(path), result="failed")

    def _restore_previous_after_switch_failure(self, previous: Optional[Path], target: Path, exc: BaseException) -> None:
        try:
            if self._fh is not None:
                self._fh.close()
        except Exception:
            pass
        self._fh = None
        self._writer = None
        if previous is None:
            self.last_error = str(exc)
            return
        try:
            self.closed_utc = None
            self._open(previous)
            self.write_event(comment=str(exc), mode="Console", event="log_open_failed", action_or_obsfile=str(target), result="failed")
        except Exception as restore_exc:
            self.last_error = f"failed to open {target}: {exc}; failed to restore {previous}: {restore_exc}"

    def update_observer(self, observer: Any) -> None:
        with self._lock:
            self._update_observer_unlocked(observer)

    def _update_observer_unlocked(self, observer: Any) -> None:
        new = str(observer or "").strip()
        if new and new != self.observer:
            old = self.observer
            self.observer = new[:128]
            self.write_event(mode="Console", event="observer_changed", action_or_obsfile=f"{old} -> {self.observer}", result="success")
            self._write_meta()

    def open_new(self, *, prefix: Any = None, observer: Any = None) -> None:
        with self._lock:
            self._open_new_unlocked(prefix=prefix, observer=observer)

    def _open_new_unlocked(self, *, prefix: Any = None, observer: Any = None) -> None:
        old_observer = self.observer
        old_prefix = self.prefix
        if observer:
            self.observer = str(observer).strip()[:128] or "User"
        if prefix:
            self.prefix = _safe_prefix(prefix)
        new_path = self._default_path(self.prefix)
        previous = getattr(self, "csv_path", None)
        try:
            self._preflight_csv_path(new_path)
        except Exception as exc:
            self.observer = old_observer
            self.prefix = old_prefix
            self._record_open_failure(new_path, exc)
            raise
        self.write_event(mode="Console", event="log_closed", action_or_obsfile=str(new_path), result="success")
        self.close(write_log_closed=False)
        self.closed_utc = None
        self.created_utc = _utc_iso()
        try:
            self._open(new_path)
        except Exception as exc:
            self._restore_previous_after_switch_failure(previous, new_path, exc)
            raise
        self.write_event(mode="Console", event="log_opened", action_or_obsfile=f"from {previous}", result="success")

    def open_existing(self, path_text: Any, *, observer: Any = None) -> None:
        with self._lock:
            self._open_existing_unlocked(path_text, observer=observer)

    def _open_existing_unlocked(self, path_text: Any, *, observer: Any = None) -> None:
        try:
            path = self._resolve_user_csv_path(path_text)
        except Exception as exc:
            fallback = self.log_dir / str(path_text or "")
            self._record_open_failure(fallback, exc)
            raise
        old_observer = self.observer
        if observer:
            self.observer = str(observer).strip()[:128] or "User"
        previous = getattr(self, "csv_path", None)
        try:
            self._preflight_csv_path(path)
        except Exception as exc:
            self.observer = old_observer
            self._record_open_failure(path, exc)
            raise
        self.write_event(mode="Console", event="log_closed", action_or_obsfile=str(path), result="success")
        self.close(write_log_closed=False)
        self.closed_utc = None
        self.created_utc = _utc_iso()
        try:
            self._open(path)
        except Exception as exc:
            self._restore_previous_after_switch_failure(previous, path, exc)
            raise
        self.write_event(mode="Console", event="log_opened", action_or_obsfile=f"from {previous}", result="success")

    def write_event(self, *, state: Optional["DemoState"] = None, comment: str = "", mode: str = "Console", event: str = "event", action_or_obsfile: str = "", result: str = "unknown", record_dir: str = "") -> bool:
        with self._lock:
            return self._write_event_unlocked(state=state, comment=comment, mode=mode, event=event, action_or_obsfile=action_or_obsfile, result=result, record_dir=record_dir)

    def _write_event_unlocked(self, *, state: Optional["DemoState"] = None, comment: str = "", mode: str = "Console", event: str = "event", action_or_obsfile: str = "", result: str = "unknown", record_dir: str = "") -> bool:
        if self._writer is None:
            return False
        try:
            az = f"{float(state.az):.4f}" if state is not None else ""
            el = f"{float(state.el):.4f}" if state is not None else ""
            if not record_dir and state is not None:
                record_dir = state.local_recording_dir or state.recording_dir or state.progress_record_dir or ""
            record_dir = _demo_last_path_component(record_dir)
            next_row_id = self.row_id + 1
            row = [
                _utc_iso(), az, el, str(comment or ""), str(mode or ""), str(event or ""), str(action_or_obsfile or ""), str(result or ""),
                self.observer, str(record_dir or ""), self.session_id, next_row_id, "", "", "", "",
            ]
            self._writer.writerow(row)
            self._fh.flush()
            fsync_error = ""
            try:
                os.fsync(self._fh.fileno())
            except Exception as exc:
                fsync_error = str(exc)
            self.row_id = next_row_id
            row_dict = dict(zip(DEMO_CSV_HEADER, row))
            self.last_rows.insert(0, row_dict)
            del self.last_rows[20:]
            self.last_error = fsync_error
            return not bool(fsync_error)
        except Exception as exc:
            self.last_error = str(exc)
            return False

    def close(self, *, write_log_closed: bool = True) -> None:
        with self._lock:
            self._close_unlocked(write_log_closed=write_log_closed)

    def _close_unlocked(self, *, write_log_closed: bool = True) -> None:
        if self._fh is None:
            return
        if write_log_closed:
            self.write_event(mode="Console", event="log_closed", action_or_obsfile="demo console stopping", result="success")
        self.closed_utc = _utc_iso()
        try:
            self._write_meta()
        except Exception as exc:
            self.last_error = str(exc)
        try:
            self._sync()
        finally:
            try:
                self._fh.close()
            finally:
                self._fh = None
                self._writer = None

    def status(self) -> Dict[str, Any]:
        with self._lock:
            return self._status_unlocked()

    def _status_unlocked(self) -> Dict[str, Any]:
        return {
            "ok": self._writer is not None,
            "writing": self._writer is not None,
            "csv_path": str(self.csv_path),
            "csv_name": self.csv_path.name,
            "meta_path": str(self.meta_path),
            "meta_name": self.meta_path.name,
            "created_utc": self.created_utc,
            "closed_utc": self.closed_utc,
            "log_dir": str(self.log_dir),
            "log_dir_source": "NECST_OBSLOG_DIR" if os.environ.get("NECST_OBSLOG_DIR") else "demo_home_fallback",
            "record_root": None,
            "prefix": self.prefix,
            "observer": self.observer,
            "session_id": self.session_id,
            "row_id": self.row_id,
            "schema_version": "demo-1.0",
            "columns": list(DEMO_CSV_HEADER),
            "last_rows": list(self.last_rows),
            "last_error": self.last_error,
            "directory_warnings": [],
            "tooltips": {
                "directory": "Log directory selection:\n1. NECST_OBSLOG_DIR, if set.\n2. <record root>/obslogs, if available.\n3. ~/.necst/observation_logs as fallback.\nThis path is inside the console container. Use a bind-mounted path if you need the log on the host.",
                "file": "A new log file is created when the console server starts. Reloading the web page does not change the log file.",
                "switch": "Close the current log file and continue writing to a new or selected CSV file. This does not rename the existing file.",
            },
        }

@dataclass
class LogEntry:
    time: str
    ok: bool
    message: str



DEMO_NODE_HEALTH_NODES = [
    {
        "name": "/necst/OMU1P85M/ctrl/antenna/encoder_readout",
        "label": "Antenna encoder",
        "class": "manual_mount_required",
        "present": True,
    },
    {
        "name": "/necst/OMU1P85M/ctrl/antenna/motor_driver",
        "label": "Antenna motor",
        "class": "manual_mount_required",
        "present": True,
    },
    {
        "name": "/necst/OMU1P85M/ctrl/antenna/controller",
        "label": "Antenna controller",
        "class": "manual_mount_required",
        "present": True,
    },
    {
        "name": "/necst/OMU1P85M/ctrl/antenna/altaz_coord",
        "label": "AltAz coordinate",
        "class": "manual_mount_required",
        "present": True,
    },
    {
        "name": "/necst/OMU1P85M/rx/spectrometer",
        "label": "Spectrometer",
        "class": "observation_required",
        "present": True,
    },
    {
        "name": "/necst/OMU1P85M/core/recorder",
        "label": "Recorder",
        "class": "observation_required",
        "present": True,
    },
    {
        "name": "/necst/OMU1P85M/ctrl/calib/chopper",
        "label": "Chopper",
        "class": "optional",
        "present": True,
    },
    {
        "name": "/necst/OMU1P85M/thermometer_reader",
        "label": "Weather station",
        "class": "optional",
        "present": True,
    },
]


def demo_node_health_payload() -> Dict[str, Any]:
    """Return a static ROS-node-health payload for the standalone demo.

    The real console intentionally hides node health when [console.health] is
    absent from the site TOML.  The standalone demo has no site TOML or ROS
    graph, so it publishes a small simulated payload to make the compact UI
    strip and details view directly checkable.
    """

    return {
        "enabled": True,
        "demo": True,
        "system": "OK",
        "manual_mount": "OK",
        "observation": "OK",
        "poll_interval_sec": 2.0,
        "last_checked_utc": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "missing_required": [],
        "missing_optional": [],
        "nodes": [dict(node) for node in DEMO_NODE_HEALTH_NODES],
        "note": "console-demo uses simulated ROS node health; the real console still requires [console.health] in the site TOML.",
    }


@dataclass
class DemoState:
    telescope: str = "OMU1.85m demo"
    progress_url: str = "http://127.0.0.1:8091/"
    progress_running: bool = False
    progress_owned_by_console: bool = False
    state: str = "idle"
    manual_state: str = "idle"
    active_task: str = "none"
    az: float = 180.0
    el: float = 45.0
    command_az: Optional[float] = None
    command_el: Optional[float] = None
    mount_limits: Dict[str, float] = field(default_factory=lambda: {
        "az_min": 5.0,
        "az_max": 355.0,
        "el_min": 5.0,
        "el_max": 85.0,
    })
    warning_count: int = 0
    authority_held: bool = False
    authority_session_id: Optional[str] = None
    chopper_state: str = "OUT"
    chopper_position: int = 19700
    exclusive_start_action: Optional[str] = None
    exclusive_start_started_at: Optional[float] = None
    exclusive_start_message: str = ""
    record_name: Optional[str] = None
    recording_dir: Optional[str] = None
    local_recording_dir: Optional[str] = None
    progress_record_dir: Optional[str] = None
    last_launcher_failure: Dict[str, Any] = field(default_factory=dict)
    log: List[LogEntry] = field(default_factory=list)

    def prune_exclusive_start_guard(self) -> None:
        if self.exclusive_start_started_at is None:
            return
        try:
            age = max(0.0, time.time() - float(self.exclusive_start_started_at))
        except Exception:
            age = 999.0
        if age > EXCLUSIVE_START_STATUS_SEC:
            self.exclusive_start_action = None
            self.exclusive_start_started_at = None
            self.exclusive_start_message = ""

    def to_dict(self) -> Dict[str, Any]:
        self.prune_exclusive_start_guard()
        return {
            "telescope": self.telescope,
            "progress_url": self.progress_url,
            "progress": {
                "url": self.progress_url,
                "running": self.progress_running,
                "owned_by_console": self.progress_owned_by_console,
            },
            "stale_observation": {
                "running_stale": False,
                "can_clear": False,
                "record_name": self.record_name,
            },
            "state": self.state,
            "observation": {
                "record_name": self.record_name,
                "recording_dir": self.recording_dir,
                "local_recording_dir": self.local_recording_dir,
                "progress_record_dir": self.progress_record_dir,
            },
            "manual_state": self.manual_state,
            "active_task": self.active_task,
            "az": self.az,
            "el": self.el,
            "command_az": self.command_az,
            "command_el": self.command_el,
            "mount_limits": self.mount_limits,
            "warning_count": self.warning_count,
            "authority": {
                "held": self.authority_held,
                "session_id": self.authority_session_id,
            },
            "chopper": {
                "state": self.chopper_state,
                "position": self.chopper_position,
                "age": "live demo",
            },
            "exclusive_start_guard": {
                "action": self.exclusive_start_action,
                "started_at": self.exclusive_start_started_at,
                "age_sec": (
                    max(0.0, time.time() - float(self.exclusive_start_started_at))
                    if self.exclusive_start_started_at is not None
                    else None
                ),
                "message": self.exclusive_start_message,
                "guard_sec": EXCLUSIVE_START_STATUS_SEC,
                "blocking_sec": EXCLUSIVE_START_BLOCK_SEC,
            },
            "log": [entry.__dict__ for entry in self.log[-80:]],
            "node_health": demo_node_health_payload(),
            "last_launcher_failure": dict(self.last_launcher_failure or {}),
        }


class ConsoleDemoServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(
        self,
        server_address: Tuple[str, int],
        request_handler_class: type[BaseHTTPRequestHandler],
        *,
        telescope: str,
        progress_url: str,
        quiet: bool,
        progress_host: str,
        progress_port: int,
    ) -> None:
        super().__init__(server_address, request_handler_class)
        self.state = DemoState(telescope=telescope, progress_url=progress_url)
        self.lock = threading.RLock()
        self.quiet = quiet
        self.progress_host = progress_host
        self.progress_port = int(progress_port)
        self._progress_server: Optional[ThreadingHTTPServer] = None
        self._progress_thread: Optional[threading.Thread] = None
        self.observation_log = DemoObservationLog(prefix=os.environ.get("NECST_OBSLOG_PREFIX", "obslog"), observer=os.environ.get("NECST_OBSLOG_USER", "User"))
        self.add_log(True, "console demo v7 started; no real telescope command is sent")

    def add_log(self, ok: bool, message: str) -> None:
        timestamp = time.strftime("%H:%M:%S")
        self.state.log.append(LogEntry(timestamp, ok, message))
        if len(self.state.log) > 200:
            self.state.log = self.state.log[-200:]

    def launch_progress(self) -> Tuple[bool, str, str]:
        if self._progress_server is not None:
            return True, "managed progress monitor is already running", self.state.progress_url
        bind_host = self.progress_host
        display_host = "127.0.0.1" if bind_host in {"", "0.0.0.0"} else bind_host
        try:
            progress_server = ThreadingHTTPServer((bind_host, self.progress_port), ProgressHandler)
        except OSError as exc:
            self.state.progress_running = False
            self.state.progress_owned_by_console = False
            return False, f"failed to start progress monitor demo: {exc}", self.state.progress_url
        progress_server.daemon_threads = True
        thread = threading.Thread(target=progress_server.serve_forever, name="console-demo-progress", daemon=True)
        thread.start()
        self._progress_server = progress_server
        self._progress_thread = thread
        self.state.progress_url = f"http://{display_host}:{self.progress_port}/"
        self.state.progress_running = True
        self.state.progress_owned_by_console = True
        return True, "managed progress monitor demo started", self.state.progress_url

    def stop_progress(self) -> None:
        progress_server = self._progress_server
        progress_thread = self._progress_thread
        self._progress_server = None
        self._progress_thread = None
        if progress_server is not None:
            progress_server.shutdown()
            progress_server.server_close()
        if progress_thread is not None:
            progress_thread.join(timeout=2.0)
        self.state.progress_running = False
        self.state.progress_owned_by_console = False


class ProgressHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args: Any) -> None:
        return

    def do_GET(self) -> None:  # noqa: N802 - stdlib API name
        if self.path not in {"/", "/index.html", "/health"}:
            self.send_error(HTTPStatus.NOT_FOUND, "not found")
            return
        if self.path == "/health":
            data = json.dumps({"ok": True}).encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        data = PROGRESS_HTML.encode("utf-8")
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)


class Handler(BaseHTTPRequestHandler):
    server: ConsoleDemoServer

    def log_message(self, fmt: str, *args: Any) -> None:
        if not self.server.quiet:
            super().log_message(fmt, *args)

    def _send_json(self, payload: Dict[str, Any], status: int = 200) -> None:
        data = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def _send_html(self) -> None:
        data = HTML.encode("utf-8")
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:  # noqa: N802 - stdlib API name
        if self.path in {"/", "/index.html"}:
            self._send_html()
            return
        if send_static(self, self.path):
            return
        if self.path == "/api/time-sync":
            self._send_json({
                "enabled": True,
                "status": "ok",
                "summary": "Demo only: time sync OK, 2/2 OK",
                "checked_at_unix": time.time(),
                "hosts": [
                    {"name": "localhost", "status": "ok", "offset_ms": 0.12, "method": "chrony", "reason": "simulated"},
                    {"name": "xffts", "status": "ok", "offset_ms": 0.38, "method": "ntpq", "reason": "simulated"},
                ],
            })
            return
        if self.path == "/api/status":
            with self.server.lock:
                payload = self.server.state.to_dict()
                payload["observation_log"] = self.server.observation_log.status()
                self._send_json(payload)
            return
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/api/operator-log":
            with self.server.lock:
                entries = []
                for idx, entry in enumerate(self.server.state.log[-80:], start=1):
                    payload = dict(entry.__dict__)
                    payload["_line"] = idx
                    payload["time_iso"] = payload.get("time")
                    entries.append(payload)
                self._send_json({
                    "ok": True,
                    "reason": "demo operator log read",
                    "path": "demo://operator_console.jsonl",
                    "entries": entries,
                    "returned_count": len(entries),
                })
            return
        if parsed.path == "/api/log-file":
            query = urllib.parse.parse_qs(parsed.query)
            requested = (query.get("path") or ["demo://launcher.log"])[0]
            if requested.startswith("demo://start_observation.stderr"):
                text = (
                    "Traceback (most recent call last):\n"
                    "  File \"/root/ros2_ws/src/necst/bin/psw_file.py\", line 36, in <module>\n"
                    "    obs.execute()\n"
                    "  File \"/root/ros2_ws/build/necst/necst/rx/spectral_recording_sg.py\", line 597, in poll_sg_readback\n"
                    "    raise SpectralRecordingSGValidationError(message)\n"
                    "necst.rx.spectral_recording_sg.SpectralRecordingSGValidationError: output_required=true but readback output is off\n"
                )
            elif requested.startswith("demo://start_observation.stdout"):
                text = (
                    "2026-06-10 06:04:28,941: [INFO] Importing configuration from /root/.necst/OMU1p85m_config.toml\n"
                    "2026-06-10 06:04:42,549: [INFO] Observation finished, took 0.21 min.\n"
                    "2026-06-10 06:04:42,549: [INFO] Record name: necst_psw_20260610_060429_irc+10216\n"
                )
            else:
                text = "This is the standalone console demo. No real launcher log file exists.\n"
            self._send_json({
                "ok": True,
                "reason": "demo launcher log read",
                "path": requested,
                "size_bytes": len(text.encode("utf-8")),
                "returned_bytes": len(text.encode("utf-8")),
                "truncated_head": False,
                "text": text,
            })
            return
        if parsed.path == "/api/self-check":
            with self.server.lock:
                self._send_json({
                    "ok": True,
                    "status": "warning",
                    "summary": {
                        "ok": True,
                        "status": "warning",
                        "error_count": 0,
                        "warning_count": 1,
                        "check_count": 3,
                        "telescope": self.server.state.telescope,
                        "action_mode": "demo",
                    },
                    "checks": [
                        {"name": "demo_mode", "ok": True, "severity": "warning", "message": "standalone demo; no real telescope command is sent", "data": {}},
                        {"name": "layout", "ok": True, "severity": "info", "message": "v7 layout is available", "data": {}},
                        {"name": "progress_demo", "ok": True, "severity": "info", "message": "progress demo can be launched from this console", "data": {"url": self.server.state.progress_url}},
                    ],
                })
            return
        if parsed.path == "/health":
            self._send_json({"ok": True})
            return
        self.send_error(HTTPStatus.NOT_FOUND, "not found")

    def do_POST(self) -> None:  # noqa: N802 - stdlib API name
        if self.path != "/api/action":
            self.send_error(HTTPStatus.NOT_FOUND, "not found")
            return
        length = int(self.headers.get("Content-Length") or 0)
        try:
            body = self.rfile.read(length).decode("utf-8")
            payload = json.loads(body or "{}")
        except Exception as exc:
            self._send_json({"ok": False, "reason": f"invalid JSON: {exc}"}, 400)
            return
        action = str(payload.get("action") or "")
        params = payload.get("params") or {}
        session_id = str(payload.get("session_id") or "anonymous")
        if not isinstance(params, dict):
            self._send_json({"ok": False, "reason": "params must be an object"}, 400)
            return
        obslog_user = str(payload.get("obslog_user") or "").strip()
        with self.server.lock:
            if obslog_user:
                self.server.observation_log.update_observer(obslog_user)
            ok, reason = handle_action(self.server, action, params, session_id)
            if not action.startswith("obslog_"):
                _demo_write_observation_log_for_action(self.server, action, params, ok, reason)
            state_payload = self.server.state.to_dict()
            state_payload["observation_log"] = self.server.observation_log.status()
            self._send_json({"ok": ok, "reason": reason, "state": state_payload, "observation_log": self.server.observation_log.status()})


def _as_float(value: Any, name: str) -> Tuple[Optional[float], Optional[str]]:
    try:
        number = float(value)
    except Exception:
        return None, f"{name} is not a number"
    if not math.isfinite(number):
        return None, f"{name} is not finite"
    return number, None


def _as_optional_int(value: Any, name: str) -> Tuple[Optional[int], Optional[str]]:
    if value is None or str(value).strip() == "":
        return None, None
    try:
        number = int(str(value).strip())
    except Exception:
        return None, f"{name} must be an integer"
    if number <= 0:
        return None, f"{name} must be positive"
    return number, None


def _parse_sexagesimal_angle(value: Any, name: str, *, is_ra: bool) -> Tuple[Optional[float], Optional[str]]:
    text = str(value or "").strip()
    if not text:
        return None, f"{name} is empty"
    try:
        number = float(text)
    except Exception:
        number = None
    if number is not None and math.isfinite(number):
        return number, None
    s = text.replace("−", "-").strip().lower()
    sign = 1.0
    if s.startswith("+"):
        s = s[1:].strip()
    if s.startswith("-"):
        sign = -1.0
        s = s[1:].strip()
    if is_ra and sign < 0:
        return None, "RA cannot be negative"
    for old in ["h", "d", "°"]:
        s = s.replace(old, ":")
    for old in ["m", "′", "'"]:
        s = s.replace(old, ":")
    for old in ["s", "″", '"']:
        s = s.replace(old, "")
    s = ":".join(part for part in s.replace("\t", " ").split(" ") if part)
    while "::" in s:
        s = s.replace("::", ":")
    s = s.strip(":")
    try:
        parts = [float(x) for x in s.split(":") if x != ""]
    except Exception:
        return None, f"{name} must be decimal degrees or sexagesimal"
    if len(parts) < 1 or len(parts) > 3 or not all(math.isfinite(x) for x in parts):
        return None, f"{name} must be decimal degrees or sexagesimal"
    a0 = abs(parts[0])
    a1 = parts[1] if len(parts) > 1 else 0.0
    a2 = parts[2] if len(parts) > 2 else 0.0
    if not (0 <= a1 < 60) or not (0 <= a2 < 60):
        return None, "sexagesimal minutes/seconds must be in 0..60"
    value_abs = a0 + a1 / 60.0 + a2 / 3600.0
    degrees = value_abs * 15.0 if is_ra else sign * value_abs
    return degrees, None


def _validate_mount(params: Dict[str, Any], limits: Optional[Dict[str, float]] = None) -> Tuple[bool, str, Optional[float], Optional[float]]:
    az, err = _as_float(params.get("az"), "Az")
    if err:
        return False, err, None, None
    el, err = _as_float(params.get("el"), "El")
    if err:
        return False, err, None, None
    limits = limits or (params.get("limits") if isinstance(params.get("limits"), dict) else {})
    az_min, err = _as_float(limits.get("az_min", 5), "Az min")
    if err:
        return False, err, None, None
    az_max, err = _as_float(limits.get("az_max", 355), "Az max")
    if err:
        return False, err, None, None
    el_min, err = _as_float(limits.get("el_min", 5), "El min")
    if err:
        return False, err, None, None
    el_max, err = _as_float(limits.get("el_max", 85), "El max")
    if err:
        return False, err, None, None
    assert az is not None and el is not None
    assert az_min is not None and az_max is not None
    assert el_min is not None and el_max is not None
    if az_min >= az_max:
        return False, "Az min/max are invalid", None, None
    if el_min >= el_max:
        return False, "El min/max are invalid", None, None
    if not (az_min <= az <= az_max):
        return False, f"Az={az:g} deg is outside allowed range {az_min:g}..{az_max:g} deg", None, None
    if not (el_min <= el <= el_max):
        return False, f"El={el:g} deg is outside allowed range {el_min:g}..{el_max:g} deg", None, None
    return True, "ok", az, el


def _validate_observation(params: Dict[str, Any]) -> Tuple[bool, str]:
    mode = str(params.get("mode") or "")
    path = str(params.get("file") or "").strip()
    if mode not in {"otf", "psw", "grid", "radio_pointing"}:
        return False, f"unsupported observation mode: {mode!r}"
    if not path:
        return False, "obs file path/name is empty"
    if not path.lower().endswith((".obs", ".toml")):
        return False, "obs file extension should be .obs or .toml"
    channel, err = _as_optional_int(params.get("channel"), "channel")
    if err:
        return False, err
    if channel is not None and channel > 30:
        return False, "channel override is too large for this demo"
    return True, "ok"


def _observation_check_summary(params: Dict[str, Any]) -> str:
    mode = str(params.get("mode") or "")
    path = str(params.get("file") or "").strip()
    channel, _err = _as_optional_int(params.get("channel"), "channel")
    preview = str(params.get("preview") or "")
    defaults = "defaults: cos_correction=true, use_scan_block=true, sg_preflight_policy=verify_only, sg_preflight_scope=active_lo_chains"
    ch_text = f", channel override={channel}" if channel is not None else ", channel=obs file/default"
    preview_text = f", preview={len(preview.splitlines()) if preview else 0} lines"
    return f"mode={mode}, file={path}{ch_text}{preview_text}, {defaults}"


def _observation_dry_run_summary(params: Dict[str, Any]) -> str:
    mode = str(params.get("mode") or "")
    path = str(params.get("file") or "").strip()
    preview = str(params.get("preview") or "")
    preview_lines = len(preview.splitlines()) if preview else 0
    if mode == "otf":
        plan = "plan=OTF sequence: parse obs -> apply defaults -> build scan blocks when available -> verify SG targets"
    elif mode == "psw":
        plan = "plan=PSW sequence: parse obs -> apply defaults -> build ON/OFF/HOT cadence -> verify SG targets"
    elif mode == "grid":
        plan = "plan=Grid sequence: parse obs -> apply defaults -> build grid point list -> verify SG targets"
    elif mode == "radio_pointing":
        plan = "plan=Radio Pointing sequence: parse obs -> apply defaults -> build pointing scans -> verify SG targets"
    else:
        plan = "plan=unknown"
    return f"Dry run OK: file={path}, preview={preview_lines} lines, {plan}. No mount/chopper/recording/gate/SG apply commands were sent."


def _validate_tracking(params: Dict[str, Any]) -> Tuple[bool, str]:
    kind = str(params.get("kind") or "")
    if kind not in {"sun", "moon", "name", "radec", "galactic"}:
        return False, f"unsupported target kind: {kind!r}"
    if kind == "name" and not str(params.get("name") or "").strip():
        return False, "object name is empty"
    if kind == "radec":
        ra_deg, err = _parse_sexagesimal_angle(params.get("coord1"), "RA", is_ra=True)
        if err:
            return False, err
        dec_deg, err = _parse_sexagesimal_angle(params.get("coord2"), "Dec", is_ra=False)
        if err:
            return False, err
        assert ra_deg is not None and dec_deg is not None
        if not (0.0 <= ra_deg < 360.0):
            return False, "RA must satisfy 0 <= value < 360 deg"
        if not (-90.0 <= dec_deg <= 90.0):
            return False, "Dec must satisfy -90 <= value <= 90 deg"
    if kind == "galactic":
        c1, err = _as_float(params.get("coord1"), "Galactic l")
        if err:
            return False, err
        c2, err = _as_float(params.get("coord2"), "Galactic b")
        if err:
            return False, err
        assert c1 is not None and c2 is not None
        if not (0.0 <= c1 < 360.0):
            return False, "Galactic l must satisfy 0 <= value < 360 deg"
        if not (-90.0 <= c2 <= 90.0):
            return False, "Galactic b must satisfy -90 <= value <= 90 deg"
    off_x, err = _as_float(params.get("offset_x_arcsec", 0), "offset X")
    if err:
        return False, err
    off_y, err = _as_float(params.get("offset_y_arcsec", 0), "offset Y")
    if err:
        return False, err
    assert off_x is not None and off_y is not None
    if abs(off_x) > 36000 or abs(off_y) > 36000:
        return False, "offset is larger than demo limit 36000 arcsec"
    return True, "ok"


def _validate_positive_float(value: Any, name: str) -> Tuple[bool, str, Optional[float]]:
    number, err = _as_float(value, name)
    if err:
        return False, err, None
    assert number is not None
    if number <= 0:
        return False, f"{name} must be positive", None
    return True, "ok", number


def _demo_parse_skydip_tp_range(value: Any) -> Tuple[bool, str, List[int]]:
    raw = str(value or "").strip()
    if not raw:
        return True, "", []
    tokens = raw.replace(",", " ").split()
    values: List[int] = []
    for token in tokens:
        try:
            values.append(int(token))
        except Exception:
            return False, f"SkyDip TP channel range must be blank or integer START END pairs (invalid token: {token!r})", []
    if len(values) % 2 != 0:
        return False, "SkyDip TP channel range must contain START END integer pairs", []
    return True, "", values


def _with_authority(server: ConsoleDemoServer, session_id: str, action_text: str) -> str:
    state = server.state
    if state.authority_held:
        if state.authority_session_id == session_id:
            return f"{action_text} using held authority"
        return f"{action_text} rejected: authority is held by another browser session"
    return f"{action_text} with temporary authority acquire/release"



EXCLUSIVE_START_ACTIONS = {
    "mount_move",
    "start_tracking",
    "start_observation",
    "run_rsky",
    "run_skydip",
    "run_allan",
}
EXCLUSIVE_START_BLOCK_SEC = 3.0
EXCLUSIVE_START_STATUS_SEC = 15.0


def _demo_clear_exclusive_start_guard(state: DemoState) -> None:
    state.exclusive_start_action = None
    state.exclusive_start_started_at = None
    state.exclusive_start_message = ""



def _demo_set_record(state: DemoState, record_name: str) -> None:
    record = str(record_name or '').strip() or 'demo_record'
    state.record_name = record
    state.recording_dir = f"/root/data/{record}"
    state.local_recording_dir = f"/local/necst/data/{record}"
    state.progress_record_dir = f"/tmp/necst_progress/{record}"

def _demo_mark_exclusive_start_guard(state: DemoState, action: str, message: str) -> None:
    if action not in EXCLUSIVE_START_ACTIONS:
        return
    state.exclusive_start_action = str(action)
    state.exclusive_start_started_at = time.time()
    state.exclusive_start_message = str(message or action)


def _demo_active_operation_reason(state: DemoState, requested_action: str) -> Optional[str]:
    """Reject non-safety start actions while another operation is active.

    Browser-side disabled buttons are helpful, but operators can double-click,
    keep stale tabs open, or hit the HTTP endpoint directly.  The demo server
    mirrors the real console guard so the UI never relies on frontend state as
    the only protection against conflicting starts.
    """

    if requested_action not in EXCLUSIVE_START_ACTIONS:
        return None
    guard_action = str(state.exclusive_start_action or "").strip()
    guard_started = state.exclusive_start_started_at
    if guard_action and guard_started is not None:
        age = max(0.0, time.time() - float(guard_started))
        if age <= EXCLUSIVE_START_BLOCK_SEC:
            message = state.exclusive_start_message or guard_action
            return f"cannot start {requested_action}: {message} was accepted {age:.1f} s ago; wait for READY or use STOP/ABORT"
        _demo_clear_exclusive_start_guard(state)
    sys_state = str(state.state or "").strip().lower()
    manual = str(state.manual_state or "").strip().lower()
    task = str(state.active_task or "").strip().lower()
    if sys_state in {"observing", "calibrating"}:
        return f"cannot start {requested_action}: system is {state.state}; use STOP or ABORT before starting another operation"
    if manual in {"moving", "tracking", "calibration", "observing sequence"}:
        return f"cannot start {requested_action}: current manual state is {state.manual_state}; use STOP or wait until READY"
    if task not in {"", "none", "idle", "unknown"}:
        return f"cannot start {requested_action}: active task is {state.active_task}; use STOP/ABORT or wait until READY"
    return None


def _demo_obslog_mode_for_action(action: str, params: Dict[str, Any]) -> str:
    if action in {"start_observation", "check_observation", "dry_run_observation", "abort_observation"}:
        mode = str(params.get("mode") or "Observation")
        return mode.upper() if mode else "Observation"
    if action.startswith("chopper_"):
        return "Chopper"
    if action in {"mount_move", "mount_move_dry_run"}:
        return "Mount"
    if action in {"start_tracking", "stop_tracking"}:
        return "Tracking"
    if action == "run_rsky":
        return "RSky"
    if action == "run_skydip":
        return "SkyDip"
    if action == "run_allan":
        return "Allan"
    if action.startswith("terminate_") or action in {"kill_process"}:
        return "Recovery"
    return "Console"


def _demo_obslog_event_for_action(action: str) -> Optional[str]:
    mapping = {
        "check_observation": "check_clicked",
        "dry_run_observation": "dry_run_clicked",
        "start_observation": "observation_start_clicked",
        "abort_observation": "abort_clicked",
        "stop": "stop_clicked",
        "mount_move": "mount_move_clicked",
        "mount_move_dry_run": "mount_move_dry_run_clicked",
        "start_tracking": "tracking_start_clicked",
        "stop_tracking": "tracking_stop_clicked",
        "chopper_in": "chopper_in_clicked",
        "chopper_out": "chopper_out_clicked",
        "chopper_status": "chopper_status_clicked",
        "chopper_alarm_reset": "chopper_alarm_reset_clicked",
        "chopper_home": "chopper_home_clicked",
        "chopper_recover": "chopper_recover_clicked",
        "run_rsky": "rsky_clicked",
        "run_skydip": "skydip_clicked",
        "run_allan": "allan_clicked",
        "terminate_process": "local_launcher_force_kill_clicked",
        "kill_process": "local_launcher_force_kill_clicked",
        "terminate_observation_launcher": "local_observation_launcher_force_kill_clicked",
        "terminate_calibration_launcher": "local_calibration_launcher_force_kill_clicked",
        "terminate_all_launchers": "local_launchers_force_kill_clicked",
    }
    return mapping.get(action)


def _demo_obslog_action_text(action: str, params: Dict[str, Any]) -> str:
    if action in {"start_observation", "check_observation", "dry_run_observation"}:
        return _demo_last_path_component(params.get("file") or "")
    if action in {"mount_move", "mount_move_dry_run"}:
        return f"Az={params.get('az', '')}, El={params.get('el', '')}"
    if action == "start_tracking":
        return str(params.get("kind") or "target")
    if action in {"run_rsky", "run_skydip", "run_allan"}:
        bits = []
        for key in ("n", "load", "time_min", "integ", "ch", "tp_range", "obs", "settle", "cal", "az", "el"):
            if params.get(key) not in (None, ""):
                bits.append(f"{key}={params.get(key)}")
        return ", ".join(bits)
    if action.startswith("terminate_") or action in {"kill_process"}:
        pid = params.get("pid")
        return f"{action}" + (f" pid={pid}" if pid not in (None, "") else "")
    return action


def _demo_write_observation_log_for_action(server: ConsoleDemoServer, action: str, params: Dict[str, Any], ok: bool, reason: str) -> None:
    event = _demo_obslog_event_for_action(action)
    if event is None:
        return
    result = "success" if ok else "failed"
    if action == "start_observation" and ok:
        result = "running"
    if action == "abort_observation" and ok:
        result = "aborted"
    if action == "stop" and ok:
        result = "stopped"
    server.observation_log.write_event(
        state=server.state,
        mode=_demo_obslog_mode_for_action(action, params),
        event=event,
        action_or_obsfile=_demo_obslog_action_text(action, params),
        result=result,
    )

def handle_action(
    server: ConsoleDemoServer, action: str, params: Dict[str, Any], session_id: str
) -> Tuple[bool, str]:
    state = server.state

    active_reason = _demo_active_operation_reason(state, action)
    if active_reason is not None:
        server.add_log(False, active_reason)
        return False, active_reason

    if action == "obslog_comment":
        comment = str(params.get("comment") or "").strip()
        if not comment:
            server.add_log(False, "observation-log comment not written: empty comment")
            return False, "comment is empty; no observation-log row was written"
        written = server.observation_log.write_event(state=state, comment=comment, mode="Comment", event="comment", action_or_obsfile="manual comment", result="success")
        if not written:
            reason = f"failed to append observation CSV log comment: {server.observation_log.last_error or 'unknown error'}"
            server.add_log(False, reason)
            return False, reason
        server.add_log(True, "observation-log comment appended")
        return True, "comment appended to observation CSV log"

    if action == "obslog_new":
        server.observation_log.open_new(prefix=params.get("prefix") or server.observation_log.prefix, observer=params.get("user") or server.observation_log.observer)
        server.add_log(True, f"new observation CSV log opened: {server.observation_log.csv_path.name}")
        return True, "new observation CSV log opened"

    if action == "obslog_open_existing":
        try:
            server.observation_log.open_existing(params.get("path"), observer=params.get("user") or server.observation_log.observer)
        except Exception as exc:
            server.add_log(False, f"observation CSV open/append failed: {exc}")
            return False, str(exc)
        server.add_log(True, f"observation CSV log opened for append: {server.observation_log.csv_path.name}")
        return True, "existing observation CSV log opened for append"

    if action == "launch_progress":
        ok, reason, url = server.launch_progress()
        server.add_log(ok, f"{reason}: {url}")
        return ok, reason

    if action == "clear_log":
        state.log.clear()
        server.add_log(True, "operation log cleared")
        return True, "cleared"

    if action == "clear_launcher_failure":
        had_failure = bool(state.last_launcher_failure)
        state.last_launcher_failure = {}
        server.add_log(True, "last launcher error display cleared" if had_failure else "last launcher error display was already clear")
        return True, "last launcher error display cleared"

    if action == "clear_stale_observation_state":
        _demo_clear_exclusive_start_guard(state)
        state.state = "idle"
        state.manual_state = "idle"
        state.active_task = "none"
        state.command_az = None
        state.command_el = None
        server.add_log(True, "stale observation state cleared in demo")
        return True, "stale observation state cleared"

    if action == "acquire_authority":
        if state.authority_held and state.authority_session_id != session_id:
            reason = "authority is already held by another browser session"
            server.add_log(False, reason)
            return False, reason
        state.authority_held = True
        state.authority_session_id = session_id
        server.add_log(True, "authority acquired")
        return True, "authority acquired"

    if action == "release_authority":
        if not state.authority_held:
            server.add_log(True, "authority was already free")
            return True, "authority already free"
        if state.authority_session_id != session_id:
            reason = "cannot release authority held by another browser session"
            server.add_log(False, reason)
            return False, reason
        state.authority_held = False
        state.authority_session_id = None
        server.add_log(True, "authority released")
        return True, "authority released"

    if action == "stop_tracking":
        if state.manual_state != "tracking":
            reason = "target tracking is not running"
            server.add_log(False, reason)
            return False, reason
        _demo_clear_exclusive_start_guard(state)
        state.command_az = None
        state.command_el = None
        state.manual_state = "stopped"
        state.active_task = "none"
        server.add_log(True, "Stop tracking sent: same antenna-stop operation as STOP, limited to tracking context")
        return True, "tracking stopped"

    if action == "stop":
        _demo_clear_exclusive_start_guard(state)
        state.command_az = None
        state.command_el = None
        state.manual_state = "stopped"
        if state.state == "observing":
            state.active_task = "observation; antenna STOP sent"
            server.add_log(True, "STOP sent: antenna/manual motion stopped; observation cleanup is not performed")
        elif state.state == "calibrating":
            state.active_task = "calibration; STOP sent"
            server.add_log(True, "STOP sent: motion stopped during calibration; procedure cleanup is not simulated")
        else:
            state.active_task = "none"
            server.add_log(True, "STOP sent: manual motion/tracking stopped")
        return True, "stopped"

    if action == "mount_move" or action == "mount_move_dry_run":
        ok, reason, az, el = _validate_mount(params, state.mount_limits)
        if not ok:
            server.add_log(False, f"mount move not sent: {reason}")
            return False, reason
        assert az is not None and el is not None
        prefix = "dry-run mount move" if action == "mount_move_dry_run" else "mount move"
        authority_msg = _with_authority(server, session_id, prefix)
        if "rejected" in authority_msg:
            server.add_log(False, authority_msg)
            return False, authority_msg
        if action == "mount_move":
            _demo_mark_exclusive_start_guard(state, action, f"mount move Az={az:.4f} deg El={el:.4f} deg")
            state.command_az = az
            state.command_el = el
            state.az = az
            state.el = el
            state.manual_state = "moving"
            state.active_task = "manual mount move"
        server.add_log(True, f"{authority_msg}: Az={az:.6f} deg, El={el:.6f} deg")
        return True, "ok"

    if action == "check_observation":
        ok, reason = _validate_observation(params)
        if ok:
            summary = _observation_check_summary(params)
            server.add_log(True, f"observation Check OK: {summary}")
            return True, "Check OK: obs file selection and static options are valid"
        server.add_log(False, f"observation Check failed: {reason}")
        return False, reason

    if action == "dry_run_observation":
        ok, reason = _validate_observation(params)
        if not ok:
            server.add_log(False, f"observation Dry run failed before planning: {reason}")
            return False, reason
        summary = _observation_dry_run_summary(params)
        server.add_log(True, summary)
        return True, summary

    if action == "start_observation":
        ok, reason = _validate_observation(params)
        if not ok:
            server.add_log(False, f"observation not started: {reason}")
            return False, reason
        authority_msg = _with_authority(server, session_id, "start observation")
        if "rejected" in authority_msg:
            server.add_log(False, authority_msg)
            return False, authority_msg
        _demo_mark_exclusive_start_guard(state, action, "observation")
        state.command_az = None
        state.command_el = None
        state.state = "observing"
        state.manual_state = "observing sequence"
        state.active_task = "observation"
        mode = str(params.get("mode") or "")
        path = str(params.get("file") or "").strip()
        stem = Path(path).name.rsplit('.', 1)[0] if path else 'demo_observation'
        _demo_set_record(state, f"{stem}_{int(time.time())}")
        if "fail" in path.lower() or "sgfail" in path.lower():
            _demo_clear_exclusive_start_guard(state)
            state.state = "idle"
            state.manual_state = "idle"
            state.active_task = "none"
            state.last_launcher_failure = {
                "ok": False,
                "category": "observation",
                "label": f"observation:{mode}",
                "action": "start_observation",
                "pid": 12345,
                "status": "exited",
                "returncode": 1,
                "summary": "necst.rx.spectral_recording_sg.SpectralRecordingSGValidationError: output_required=true but readback output is off",
                "message": "observation launcher failed: output_required=true but readback output is off",
                "stream": "stderr",
                "stderr_path": "demo://start_observation.stderr.log",
                "stdout_path": "demo://start_observation.stdout.log",
                "time": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
            }
            server.add_log(False, "demo observation launcher failed: output_required=true but readback output is off")
            return False, "demo observation launcher failed; see Last observation error"
        state.last_launcher_failure = {}
        server.add_log(True, f"{authority_msg}: mode={mode}, file={path}")
        return True, "observation started"

    if action == "abort_observation":
        if state.state != "observing":
            reason = "no running observation to abort"
            server.add_log(False, reason)
            return False, reason
        _demo_clear_exclusive_start_guard(state)
        state.command_az = None
        state.command_el = None
        state.state = "idle"
        state.manual_state = "idle"
        state.active_task = "none"
        server.add_log(True, "ABORT sent: observation cleanup requested")
        return True, "observation aborted"

    if action == "start_tracking":
        ok, reason = _validate_tracking(params)
        if not ok:
            server.add_log(False, f"tracking not started: {reason}")
            return False, reason
        authority_msg = _with_authority(server, session_id, "start tracking")
        if "rejected" in authority_msg:
            server.add_log(False, authority_msg)
            return False, authority_msg
        _demo_mark_exclusive_start_guard(state, action, "target tracking")
        state.command_az = None
        state.command_el = None
        state.manual_state = "tracking"
        state.active_task = "target tracking"
        kind = str(params.get("kind") or "")
        off_x = float(params.get("offset_x_arcsec") or 0)
        off_y = float(params.get("offset_y_arcsec") or 0)
        server.add_log(
            True,
            f"{authority_msg}: target={kind}, offset=({off_x:g}, {off_y:g}) arcsec; stop with STOP",
        )
        return True, "tracking started"

    if action.startswith("chopper_"):
        authority_msg = _with_authority(server, session_id, action.replace("_", " "))
        if "rejected" in authority_msg:
            server.add_log(False, authority_msg)
            return False, authority_msg
        if action == "chopper_in":
            state.chopper_state = "IN"
            state.chopper_position = 4750
        elif action == "chopper_out":
            state.chopper_state = "OUT"
            state.chopper_position = 19700
        elif action == "chopper_home":
            state.chopper_state = "HOME"
            state.chopper_position = 0
        elif action == "chopper_recover":
            state.chopper_state = "HOME"
            state.chopper_position = 0
        elif action == "chopper_alarm_reset":
            pass
        elif action == "chopper_status":
            server.add_log(True, f"chopper status: {state.chopper_state}, position={state.chopper_position}")
            return True, "status"
        else:
            return False, f"unknown chopper action: {action}"
        server.add_log(True, f"{authority_msg}: state={state.chopper_state}, position={state.chopper_position}")
        return True, "ok"

    if action == "run_rsky":
        n, err = _as_optional_int(params.get("n"), "RSky n")
        if err:
            server.add_log(False, f"RSky not started: {err}")
            return False, err
        ok, reason, integ = _validate_positive_float(params.get("integ", 5), "RSky integ")
        if not ok:
            server.add_log(False, f"RSky not started: {reason}")
            return False, reason
        _ch, err = _as_optional_int(params.get("ch"), "RSky channel")
        if err:
            server.add_log(False, f"RSky not started: {err}")
            return False, err
        authority_msg = _with_authority(server, session_id, "RSky")
        if "rejected" in authority_msg:
            server.add_log(False, authority_msg)
            return False, authority_msg
        _demo_mark_exclusive_start_guard(state, action, "RSky")
        state.command_az = None
        state.command_el = None
        state.state = "calibrating"
        state.manual_state = "calibration"
        state.active_task = "RSky"
        _demo_set_record(state, f"necst_rsky_{time.strftime('%Y%m%d_%H%M%S')}")
        server.add_log(True, f"{authority_msg}: n={n or 1}, integ={integ:g} s")
        return True, "RSky started"

    if action == "run_skydip":
        ok, reason, integ = _validate_positive_float(params.get("integ", 10), "SkyDip integ")
        if not ok:
            server.add_log(False, f"SkyDip not started: {reason}")
            return False, reason
        _ch, err = _as_optional_int(params.get("ch"), "SkyDip channel")
        if err:
            server.add_log(False, f"SkyDip not started: {err}")
            return False, err
        tp_ok, tp_reason, _tp_values = _demo_parse_skydip_tp_range(params.get("tp_range"))
        if not tp_ok:
            server.add_log(False, f"SkyDip not started: {tp_reason}")
            return False, tp_reason
        authority_msg = _with_authority(server, session_id, "SkyDip")
        if "rejected" in authority_msg:
            server.add_log(False, authority_msg)
            return False, authority_msg
        _demo_mark_exclusive_start_guard(state, action, "SkyDip")
        state.command_az = None
        state.command_el = None
        state.state = "calibrating"
        state.manual_state = "calibration"
        state.active_task = "SkyDip"
        _demo_set_record(state, f"necst_skydip_{time.strftime('%Y%m%d_%H%M%S')}")
        server.add_log(True, f"{authority_msg}: integ={integ:g} s")
        return True, "SkyDip started"

    if action == "run_allan":
        ok, reason, minutes = _validate_positive_float(params.get("time_min", 60), "Allan time")
        if not ok:
            server.add_log(False, f"Allan not started: {reason}")
            return False, reason
        authority_msg = _with_authority(server, session_id, "Allan")
        if "rejected" in authority_msg:
            server.add_log(False, authority_msg)
            return False, authority_msg
        _demo_mark_exclusive_start_guard(state, action, "Allan")
        state.command_az = None
        state.command_el = None
        state.state = "calibrating"
        state.manual_state = "calibration"
        state.active_task = "Allan"
        _demo_set_record(state, f"necst_allan_{time.strftime('%Y%m%d_%H%M%S')}")
        server.add_log(True, f"{authority_msg}: load={params.get('load', 'hot')}, time={minutes:g} min")
        return True, "Allan started"

    reason = f"unknown action: {action!r}"
    server.add_log(False, reason)
    return False, reason


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Preview a standalone NECST operator-console GUI demo"
    )
    parser.add_argument("--host", default="127.0.0.1", help="web bind address")
    parser.add_argument("--port", type=int, default=8090, help="web bind port")
    parser.add_argument(
        "--telescope", default="OMU1.85m demo", help="telescope label shown in the UI"
    )
    parser.add_argument(
        "--progress-url",
        default="http://127.0.0.1:8091/",
        help="initial Progress monitor URL label before the managed demo progress server is launched",
    )
    parser.add_argument("--progress-host", default="127.0.0.1", help="bind address for the managed demo progress-monitor server")
    parser.add_argument("--progress-port", type=int, default=8091, help="port for the managed demo progress-monitor server")
    parser.add_argument("--open", action="store_true", help="open the URL in a browser")
    parser.add_argument("--quiet", action="store_true", help="suppress HTTP request logs")
    parser.add_argument("--az-min", type=float, default=5.0, help="demo Az lower limit, standing in for site TOML")
    parser.add_argument("--az-max", type=float, default=355.0, help="demo Az upper limit, standing in for site TOML")
    parser.add_argument("--el-min", type=float, default=5.0, help="demo El lower limit, standing in for site TOML")
    parser.add_argument("--el-max", type=float, default=85.0, help="demo El upper limit, standing in for site TOML")
    args = parser.parse_args(argv)

    server = ConsoleDemoServer(
        (str(args.host), int(args.port)),
        Handler,
        telescope=str(args.telescope),
        progress_url=str(args.progress_url),
        quiet=bool(args.quiet),
        progress_host=str(args.progress_host),
        progress_port=int(args.progress_port),
    )
    server.state.mount_limits = {
        "az_min": float(args.az_min),
        "az_max": float(args.az_max),
        "el_min": float(args.el_min),
        "el_max": float(args.el_max),
    }
    url = f"http://{args.host}:{args.port}/"
    print("NECST operator console demo v7")
    print("  standalone: no NECST/neclib/ROS import")
    print("  real telescope commands: disabled")
    print(f"  managed progress demo: http://{args.progress_host}:{args.progress_port}/ (launched from the UI)")
    print(f"  demo site limits: Az {args.az_min}..{args.az_max} deg, El {args.el_min}..{args.el_max} deg")
    print(f"  URL: {url}")
    if args.open:
        try:
            webbrowser.open(url)
        except Exception:
            pass

    stop_event = threading.Event()

    def _signal_handler(_signum: int, _frame: Any) -> None:
        stop_event.set()
        server.shutdown()

    old_int = signal.signal(signal.SIGINT, _signal_handler)
    old_term = signal.signal(signal.SIGTERM, _signal_handler)
    thread = threading.Thread(target=server.serve_forever, name="console-demo", daemon=True)
    thread.start()
    try:
        while not stop_event.wait(0.2):
            pass
    finally:
        signal.signal(signal.SIGINT, old_int)
        signal.signal(signal.SIGTERM, old_term)
        try:
            server.observation_log.close(write_log_closed=True)
        except Exception:
            pass
        server.stop_progress()
        server.server_close()
        thread.join(timeout=2.0)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
