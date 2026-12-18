'use strict';
// NECST spectral quicklook viewer. Polls /api/* of necst.quicklook.viewer.
// Layout and plotting rules follow the v3.12 reference simulator
// (necst/web/quicklook_simulator): TP heatmap, OBSMODE bar and selected TP share
// one time mapping and one left margin; product selection is a viewer-only
// state that never affects the producer or rsync.

const TP_TIME_MARGIN = {l: 88, r: 18};
const GRIDLINE_COLOR = 'rgba(255,255,255,.13)';
const ZERO_LINE_COLOR = 'rgba(255,255,255,.48)';
const MODE_COLOR = {HOT: '#f08b36', OFF: '#4f83e6', ON: '#2fc66c', SKY: '#9ad95d', OTHER: '#777'};
const TP_BINS = 720;

const state = {
  session: null,
  follow: true,
  product: null,
  tpScale: 'raw',
  tpView: 'last300',
  refreshSec: 2,
  apiState: null,
  tp: null,
  spectra: null,
  spectraStamp: null,
  timer: null,
  busy: false,
};

// ------------------------------------------------------------------ utils
const $ = (id) => document.getElementById(id);
function clamp(v, a, b) { return Math.max(a, Math.min(b, v)); }
function fin(v) { return typeof v === 'number' && Number.isFinite(v); }
function fmt(v, n = 3) { return fin(v) ? (Math.abs(v) >= 1e4 ? v.toExponential(3) : v.toFixed(n)) : '--'; }
function fmtTime(sec) {
  if (!fin(sec)) return '--';
  if (sec >= 3600) { const h = Math.floor(sec / 3600), m = Math.floor((sec % 3600) / 60), s = Math.floor(sec % 60); return `${h}:${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`; }
  if (sec >= 60) { const m = Math.floor(sec / 60), s = Math.floor(sec % 60); return `${m}:${String(s).padStart(2, '0')}`; }
  return `${sec.toFixed(1)} s`;
}
function escapeHtml(text) { return String(text ?? '').replace(/[&<>"']/g, (c) => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[c])); }
function metricHtml(k, v, small = '') { return `<div class="metric"><span>${escapeHtml(k)}</span><b>${escapeHtml(v)}</b>${small ? `<small>${escapeHtml(small)}</small>` : ''}</div>`; }
async function getJson(path, params = {}) {
  const url = new URL(path, location.href);
  for (const [k, v] of Object.entries(params)) if (v !== null && v !== undefined && v !== '') url.searchParams.set(k, v);
  const res = await fetch(url, {cache: 'no-store'});
  if (!res.ok) throw new Error(`${path}: HTTP ${res.status}`);
  return res.json();
}
function products() { return state.apiState?.catalog?.products || []; }
function productIndex(id) { const i = products().findIndex((p) => p.product_id === id); return i >= 0 ? i : 0; }
function selectedProduct() { return products()[productIndex(state.product)] || null; }
function productConfig(id) { return (state.apiState?.config?.products || []).find((c) => c.product_id === id) || null; }
function productStatus(id) { return (state.apiState?.product_status?.products || []).find((r) => r.product_id === id) || null; }
function spectrumEntry(id) { return (state.spectra?.products || []).find((p) => p.product_id === id) || null; }

// --------------------------------------------------------------- plotting
function fitCanvas(canvas, cssH) {
  const rect = canvas.getBoundingClientRect();
  const ratio = window.devicePixelRatio || 1;
  const w = Math.max(320, Math.floor(rect.width || canvas.clientWidth || 800));
  const h = Math.max(80, cssH);
  const tw = Math.floor(w * ratio), th = Math.floor(h * ratio);
  if (canvas.width !== tw || canvas.height !== th) { canvas.width = tw; canvas.height = th; canvas.style.height = cssH + 'px'; }
  const ctx = canvas.getContext('2d');
  ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
  return {ctx, w, h};
}
function clearCanvas(ctx, w, h) { ctx.fillStyle = '#081018'; ctx.fillRect(0, 0, w, h); }
function niceNumber(x, round) {
  if (!fin(x) || x <= 0) return 1;
  const e = Math.floor(Math.log10(x)), f = x / Math.pow(10, e);
  let nf;
  if (round) nf = f < 1.5 ? 1 : f < 3 ? 2 : f < 7 ? 5 : 10; else nf = f <= 1 ? 1 : f <= 2 ? 2 : f <= 5 ? 5 : 10;
  return nf * Math.pow(10, e);
}
function niceAxis(ymin, ymax, opts = {}) {
  let lo = fin(ymin) ? ymin : -1, hi = fin(ymax) ? ymax : 1;
  if (lo === hi) { const d = Math.abs(lo) || 1; lo -= 0.5 * d; hi += 0.5 * d; }
  if (opts.includeZero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
  const pad = (hi - lo) * 0.06; lo -= pad; hi += pad;
  const step = niceNumber((hi - lo) / Math.max(1, (opts.targetTicks || 5) - 1), true);
  const min = Math.floor(lo / step) * step, max = Math.ceil(hi / step) * step;
  const ticks = [];
  for (let v = min, g = 0; v <= max + step * 0.5 && g < 32; v += step, g++) ticks.push(Math.abs(v) < Math.abs(step) * 1e-10 ? 0 : v);
  return {min, max, ticks, step};
}
function formatTick(v, step) {
  const a = Math.abs(step || 1);
  let dec = 0;
  if (a < 1) dec = Math.min(4, Math.max(1, Math.ceil(-Math.log10(a)) + 1)); else if (a < 10 && Math.abs(v) < 20) dec = 1;
  const text = v.toFixed(dec).replace(/\.0+$/, '').replace(/(\.\d*?)0+$/, '$1').replace(/\.$/, '');
  return text === '-0' ? '0' : text;
}
function drawAxes(ctx, m, w, h, xlabel, ylabel, axis, opts = {}) {
  ctx.strokeStyle = 'rgba(210,230,255,.38)'; ctx.lineWidth = 1;
  ctx.beginPath(); ctx.moveTo(m.l, m.t); ctx.lineTo(m.l, h - m.b); ctx.lineTo(w - m.r, h - m.b); ctx.stroke();
  const ph = h - m.t - m.b;
  if (axis) {
    ctx.font = '10px system-ui'; ctx.textAlign = 'right'; ctx.fillStyle = '#c7d8e8';
    for (const val of axis.ticks) {
      if (val < axis.min - axis.step * 0.1 || val > axis.max + axis.step * 0.1) continue;
      const y = m.t + ph - (val - axis.min) / (axis.max - axis.min) * ph;
      const zero = Math.abs(val) < axis.step * 1e-8 && opts.zeroLine;
      ctx.strokeStyle = zero ? ZERO_LINE_COLOR : GRIDLINE_COLOR; ctx.lineWidth = zero ? 1.6 : 1;
      ctx.beginPath(); ctx.moveTo(m.l - 4, y); ctx.lineTo(w - m.r, y); ctx.stroke();
      ctx.fillText(formatTick(val, axis.step), m.l - 7, y + 3);
    }
  }
  ctx.fillStyle = '#c7d8e8'; ctx.font = '11px system-ui'; ctx.textAlign = 'center';
  ctx.fillText(xlabel, m.l + (w - m.l - m.r) / 2, h - 8);
  ctx.save(); ctx.translate(14, m.t + ph / 2); ctx.rotate(-Math.PI / 2); ctx.fillText(ylabel, 0, 0); ctx.restore();
}
function drawTimeTicks(ctx, m, w, h, t0, t1) {
  const pw = w - m.l - m.r, y = h - m.b;
  ctx.fillStyle = '#c7d8e8'; ctx.font = '10px system-ui'; ctx.textAlign = 'center'; ctx.strokeStyle = 'rgba(255,255,255,.20)';
  for (let i = 0; i <= 6; i++) {
    const f = i / 6, x = m.l + f * pw;
    ctx.beginPath(); ctx.moveTo(x, y); ctx.lineTo(x, y + 4); ctx.stroke();
    ctx.fillText(fmtTime(t0 + (t1 - t0) * f), x, y + 16);
  }
}
function colorForZ(z) { z = clamp(z, 0, 1); const r = Math.round(30 + 220 * z), g = Math.round(70 + 130 * (1 - Math.abs(z - 0.55))), b = Math.round(120 + 90 * (1 - z)); return `rgb(${r},${g},${b})`; }
function tpElapsed() {
  const tp = state.tp; if (!tp || !tp.bins) return null;
  return {t0: tp.t_start_unix - tp.t_first_unix, t1: tp.t_end_unix - tp.t_first_unix};
}

function drawTPHeatmap() {
  const canvas = $('tpHeatmap'); const {ctx, w, h} = fitCanvas(canvas, 300); clearCanvas(ctx, w, h);
  const tp = state.tp, list = products();
  const m = {...TP_TIME_MARGIN, t: 14, b: 44};
  if (!tp || !tp.bins || !list.length) { $('tpMonitorCaption').textContent = 'waiting for TP data'; return; }
  const n = tp.products.length, rowH = (h - m.t - m.b) / Math.max(1, n), pw = w - m.l - m.r, sel = productIndex(state.product);
  for (let p = 0; p < n; p++) {
    const mean = tp.products[p].mean || [];
    let lo = Infinity, hi = -Infinity;
    for (const v of mean) if (fin(v)) { lo = Math.min(lo, v); hi = Math.max(hi, v); }
    const range = hi - lo || 1, y = m.t + p * rowH;
    ctx.fillStyle = p === sel ? 'rgba(255,255,255,.14)' : 'rgba(255,255,255,.035)';
    ctx.fillRect(m.l, y, pw, rowH);
    const bw = Math.ceil(pw / mean.length) + 1;
    for (let i = 0; i < mean.length; i++) {
      if (!fin(mean[i])) continue;
      ctx.fillStyle = colorForZ((mean[i] - lo) / range);
      ctx.fillRect(m.l + i / mean.length * pw, y, bw, Math.max(1, rowH - 1));
    }
    if (rowH >= 8) {
      ctx.fillStyle = p === sel ? '#fff' : '#b9c8d8'; ctx.font = '10px system-ui'; ctx.textAlign = 'right';
      ctx.fillText(list[p]?.short_label || list[p]?.product_id || String(p), m.l - 5, y + Math.min(rowH - 2, Math.max(8, rowH / 2 + 4)));
    }
  }
  const el = tpElapsed();
  drawAxes(ctx, m, w, h, `elapsed time from first record [${fmtTime(el.t0)} – ${fmtTime(el.t1)}]`, scaleName(), null);
  drawTimeTicks(ctx, m, w, h, el.t0, el.t1);
  $('tpMonitorCaption').textContent = `${viewName()} | ${tp.bins} bins of ${fmt(tp.bin_sec, 2)} s | ${scaleName()} | per-row color scale`;
}
function drawModeBar() {
  const canvas = $('obsmodeBar'); const {ctx, w, h} = fitCanvas(canvas, 52); clearCanvas(ctx, w, h);
  const tp = state.tp; const m = {...TP_TIME_MARGIN, t: 8, b: 26};
  if (!tp || !tp.bins) return;
  const cols = tp.obsmode.length, pw = w - m.l - m.r, bw = Math.ceil(pw / cols) + 1;
  for (let i = 0; i < cols; i++) {
    const mode = tp.obsmode[i]; if (!mode) continue;
    ctx.fillStyle = MODE_COLOR[mode] || MODE_COLOR.OTHER;
    ctx.fillRect(m.l + i / cols * pw, m.t, bw, 14);
  }
  ctx.strokeStyle = 'rgba(255,255,255,.22)'; ctx.strokeRect(m.l, m.t, pw, 14);
  ctx.fillStyle = '#b9c8d8'; ctx.font = '10px system-ui'; ctx.textAlign = 'right'; ctx.fillText('OBSMODE', m.l - 5, m.t + 11);
  const el = tpElapsed(); drawTimeTicks(ctx, m, w, h, el.t0, el.t1);
}
function formatRange(cfg, kind) {
  const basis = cfg?.[`${kind}_range_basis`] || cfg?.range_basis;
  if (basis === 'channel') return 'channel default';
  if (basis !== 'velocity') return '--';
  const effective = cfg[`${kind}_effective_ranges_kms`];
  const ranges = effective || cfg[`${kind}_ranges_kms`] || [];
  return ranges.length
    ? ranges.map((r) => r.map((v) => fmt(v, 2)).join(':')).join(', ')
      + (effective ? ' km/s' : ' km/s requested')
    : '--';
}
function drawSelectedTP() {
  const canvas = $('selectedTP'); const {ctx, w, h} = fitCanvas(canvas, 165); clearCanvas(ctx, w, h);
  const tp = state.tp; const m = {...TP_TIME_MARGIN, t: 14, b: 43};
  const sel = productIndex(state.product);
  const series = tp?.products?.[sel];
  if (!series) { $('tpMetrics').innerHTML = ''; return; }
  let lo = Infinity, hi = -Infinity;
  for (let i = 0; i < series.mean.length; i++) if (fin(series.mean[i])) { lo = Math.min(lo, series.min[i]); hi = Math.max(hi, series.max[i]); }
  const axis = niceAxis(lo, hi, {targetTicks: 5});
  const pw = w - m.l - m.r, ph = h - m.t - m.b, n = series.mean.length;
  const yOf = (v) => m.t + ph - (v - axis.min) / (axis.max - axis.min) * ph;
  ctx.strokeStyle = 'rgba(255,255,255,.30)'; ctx.lineWidth = 1;
  for (let i = 0; i < n; i++) {
    if (!fin(series.mean[i])) continue;
    const x = m.l + (i + 0.5) / n * pw;
    ctx.beginPath(); ctx.moveTo(x, yOf(series.min[i])); ctx.lineTo(x, yOf(series.max[i])); ctx.stroke();
  }
  ctx.strokeStyle = '#72b7ff'; ctx.lineWidth = 1.8; ctx.beginPath();
  let started = false;
  for (let i = 0; i < n; i++) {
    if (!fin(series.mean[i])) { started = false; continue; }
    const x = m.l + (i + 0.5) / n * pw, y = yOf(series.mean[i]);
    if (!started) { ctx.moveTo(x, y); started = true; } else ctx.lineTo(x, y);
  }
  ctx.stroke();
  drawAxes(ctx, m, w, h, 'elapsed time', 'selected TP', axis);
  const el = tpElapsed(); drawTimeTicks(ctx, m, w, h, el.t0, el.t1);
  const st = productStatus(state.product), cfg = productConfig(state.product);
  const tpRange = formatRange(cfg, 'tp');
  $('tpMetrics').innerHTML = [
    metricHtml('Latest raw TP', fmt(st?.latest_tp_raw, 1), st ? `obsmode ${st.latest_obsmode}` : ''),
    metricHtml('Visible bins', String(n), `${fmt(tp.bin_sec, 2)} s/bin`),
    metricHtml('TP range', tpRange, cfg ? `${(cfg.tp_channel_ranges || []).map((r) => r.join(':')).join(', ')} saved ch` : ''),
    metricHtml('Records', String(st?.n_records ?? '--'), 'complete records read'),
  ].join('');
}
function drawLinePlot(canvas, series, opts = {}) {
  const {ctx, w, h} = fitCanvas(canvas, opts.height || 220); clearCanvas(ctx, w, h);
  const m = {l: 80, r: 16, t: 20, b: 47}, pw = w - m.l - m.r, ph = h - m.t - m.b;
  const axisX = opts.axis || [];
  let ymin = Infinity, ymax = -Infinity;
  for (const s of series) if (s.data) for (const v of s.data) if (fin(v)) { ymin = Math.min(ymin, v); ymax = Math.max(ymax, v); }
  if (!fin(ymin)) { ymin = -1; ymax = 1; }
  const axis = niceAxis(ymin, ymax, {targetTicks: 6, includeZero: !!opts.includeZero});
  let xmin = Infinity, xmax = -Infinity;
  for (const v of axisX) if (fin(v)) { xmin = Math.min(xmin, v); xmax = Math.max(xmax, v); }
  if (!fin(xmin) || xmin === xmax) { xmin = 0; xmax = 1; }
  const xOf = (v) => m.l + (v - xmin) / (xmax - xmin) * pw;
  if (opts.shades && axisX.length) {
    ctx.fillStyle = 'rgba(150,180,255,.16)';
    for (const [a, b] of opts.shades) {
      const xa = xOf(axisX[clamp(a, 0, axisX.length - 1)]), xb = xOf(axisX[clamp(b, 0, axisX.length - 1)]);
      ctx.fillRect(Math.min(xa, xb), m.t, Math.abs(xb - xa) || 1, ph);
    }
  }
  drawAxes(ctx, m, w, h, opts.xlabel || 'velocity [km/s]', opts.ylabel || 'value', axis, {zeroLine: !!opts.includeZero});
  const xticks = niceAxis(xmin, xmax, {targetTicks: 7});
  ctx.fillStyle = '#c7d8e8'; ctx.font = '10px system-ui'; ctx.textAlign = 'center';
  for (const v of xticks.ticks) { if (v < xmin || v > xmax) continue; ctx.fillText(formatTick(v, xticks.step), xOf(v), h - m.b + 16); }
  for (const s of series) {
    if (!s.data) continue;
    ctx.strokeStyle = s.color; ctx.lineWidth = s.width || 1.5; ctx.beginPath();
    let started = false;
    for (let i = 0; i < s.data.length && i < axisX.length; i++) {
      if (!fin(s.data[i]) || !fin(axisX[i])) { started = false; continue; }
      const x = xOf(axisX[i]), y = m.t + ph - (s.data[i] - axis.min) / (axis.max - axis.min) * ph;
      if (!started) { ctx.moveTo(x, y); started = true; } else ctx.lineTo(x, y);
    }
    ctx.stroke();
  }
  if (opts.emptyText && !series.some((s) => s.data)) {
    ctx.fillStyle = '#9dadbd'; ctx.font = '12px system-ui'; ctx.textAlign = 'center'; ctx.fillText(opts.emptyText, m.l + pw / 2, m.t + ph / 2);
  }
}
function previewShades(product, cfg, axisLen) {
  if (!product || !cfg || !axisLen || !product.saved_nchan) return [];
  const scale = axisLen / product.saved_nchan;
  return (cfg.rms_channel_ranges || []).map(([a, b]) => [Math.floor(a * scale), Math.max(Math.floor(a * scale) + 1, Math.ceil(b * scale) - 1)]);
}
function drawSpectra() {
  const p = selectedProduct(), entry = p ? spectrumEntry(p.product_id) : null, cfg = p ? productConfig(p.product_id) : null;
  const frame = p?.velocity_frame ? ` ${p.velocity_frame}` : '';
  const xlabel = p && !p.has_velocity ? 'saved channel' : `velocity${frame} [km/s]`;
  drawLinePlot($('rawSpectra'), [
    {data: entry?.hot, color: MODE_COLOR.HOT, width: 1.3},
    {data: entry?.off, color: MODE_COLOR.OFF, width: 1.3},
    {data: entry?.on, color: MODE_COLOR.ON, width: 1.3},
  ], {axis: entry?.axis, xlabel, ylabel: 'raw power', height: 205, emptyText: 'no completed HOT/OFF/ON yet'});
  drawLinePlot($('calSpectra'), [
    {data: entry?.cur, color: 'rgba(117,183,255,.85)', width: 1.1},
    {data: entry?.mean, color: '#f6cf4a', width: 2.0},
  ], {axis: entry?.axis, xlabel, ylabel: 'Ta* [K] (rough)', includeZero: true, height: 330, shades: previewShades(p, cfg, entry?.axis?.length), emptyText: 'no calibrated unit yet (needs HOT, OFF and one completed ON unit)'});
  const meta = entry?.meta || {};
  $('rawCaption').textContent = p ? `${p.product_id} | HOT/OFF/ON = orange/blue/green` : '--';
  $('calCaption').textContent = meta.current_unit_kind ? `${meta.current_unit_kind === 'integration_window' ? 'integration window' : 'completed ON block'} | ${meta.n_completed_spectra ?? 0} completed units` : '--';
  const unitLen = fin(meta.current_unit_stop_unix) && fin(meta.current_unit_start_unix) ? meta.current_unit_stop_unix - meta.current_unit_start_unix : NaN;
  $('calMetrics').innerHTML = [
    metricHtml('Current RMS', `${fmt(meta.current_rms_K, 3)} K`, 'latest unit, RMS windows'),
    metricHtml('All-average RMS', `${fmt(meta.running_mean_rms_K, 3)} K`, `${meta.n_completed_spectra ?? 0} units`),
    metricHtml('Latest unit', fin(unitLen) ? `${unitLen.toFixed(1)} s` : '--', `${meta.current_unit_records ?? 0} records`),
    metricHtml('T_hot', cfg ? `${fmt(cfg.t_hot_k, 1)} K` : '--', 'record.toml [quicklook]'),
  ].join('');
}
function drawThumbCanvas(canvas, cur, mean) {
  const {ctx, w, h} = fitCanvas(canvas, 84); clearCanvas(ctx, w, h);
  ctx.strokeStyle = '#253446'; ctx.strokeRect(0, 0, w, h);
  let lo = Infinity, hi = -Infinity;
  for (const s of [cur, mean]) if (s) for (const v of s) if (fin(v)) { lo = Math.min(lo, v); hi = Math.max(hi, v); }
  if (!fin(lo)) { ctx.fillStyle = '#9dadbd'; ctx.font = '10px system-ui'; ctx.textAlign = 'center'; ctx.fillText('no spectrum yet', w / 2, h / 2); return; }
  const axis = niceAxis(lo, hi, {targetTicks: 4, includeZero: true});
  const yOf = (v) => h - (v - axis.min) / (axis.max - axis.min) * h;
  ctx.strokeStyle = 'rgba(255,255,255,.32)'; ctx.beginPath(); ctx.moveTo(0, yOf(0)); ctx.lineTo(w, yOf(0)); ctx.stroke();
  const line = (data, color, width) => {
    if (!data) return; ctx.strokeStyle = color; ctx.lineWidth = width; ctx.beginPath(); let s = false;
    for (let i = 0; i < data.length; i++) { if (!fin(data[i])) { s = false; continue; } const x = i / (data.length - 1) * w; if (!s) { ctx.moveTo(x, yOf(data[i])); s = true; } else ctx.lineTo(x, yOf(data[i])); }
    ctx.stroke();
  };
  line(cur, 'rgba(117,183,255,.78)', 1.0);
  line(mean, '#f6cf4a', 1.8);
}
function drawThumbs() {
  const grid = $('thumbGrid'); const list = products();
  if (grid.childElementCount !== list.length || grid.dataset.session !== state.session) {
    grid.innerHTML = ''; grid.dataset.session = state.session || '';
    for (const p of list) {
      const div = document.createElement('div'); div.className = 'thumb'; div.dataset.product = p.product_id;
      div.innerHTML = `<div class="thumb-title"><span title="${escapeHtml(p.product_id)}">${escapeHtml(p.short_label || p.product_id)}</span><span>${escapeHtml(p.line_name || '')}</span></div><canvas></canvas>`;
      div.addEventListener('pointerdown', (ev) => { ev.preventDefault(); selectProduct(p.product_id); });
      grid.appendChild(div);
    }
  }
  for (const div of grid.children) {
    const e = spectrumEntry(div.dataset.product);
    div.classList.toggle('selected', div.dataset.product === state.product);
    drawThumbCanvas(div.querySelector('canvas'), e?.cur, e?.mean);
  }
  $('thumbCaption').textContent = `${list.length} products | blue = current, yellow = running mean`;
}
function drawStatusTable() {
  const body = $('statusTable').querySelector('tbody');
  const rows = state.apiState?.product_status?.products || [];
  const byId = Object.fromEntries(products().map((p) => [p.product_id, p]));
  body.innerHTML = rows.map((r) => {
    const p = byId[r.product_id] || {};
    return `<tr data-product="${escapeHtml(r.product_id)}" class="${r.product_id === state.product ? 'selected' : ''}">
      <td title="${escapeHtml(r.product_id)}">${escapeHtml(p.short_label || r.product_id)}</td>
      <td>${escapeHtml(p.line_name || '')} / b${escapeHtml(p.board_id ?? '')}</td>
      <td>${fmt(r.latest_tp_raw, 1)}</td>
      <td>${fmt(r.current_rms_K, 3)} / ${fmt(r.running_mean_rms_K, 3)}</td>
      <td>${r.n_completed_spectra ?? 0}</td>
      <td class="status-${escapeHtml(r.status)}">${escapeHtml(r.status)}</td>
      <td class="reason-cell" title="${escapeHtml(r.reason)}">${escapeHtml(r.reason)}</td></tr>`;
  }).join('');
  for (const tr of body.querySelectorAll('tr')) tr.addEventListener('pointerdown', (ev) => { ev.preventDefault(); selectProduct(tr.dataset.product); });
  const counts = rows.reduce((a, r) => { a[r.status] = (a[r.status] || 0) + 1; return a; }, {});
  $('statusCount').textContent = `${rows.length} products | ` + Object.entries(counts).map(([k, v]) => `${k} ${v}`).join(', ');
}
function drawSource() {
  const s = state.apiState || {}, src = s.data_source || {}, prod = s.producer_status || {};
  const cells = [
    ['Data source', src.data_source_mode === 'rsync_mirror' ? 'rsync mirror (analysis PC)' : 'direct local'],
    ['Sync state', `${src.sync_state || '--'}${fin(src.sync_lag_sec) ? ` (lag ${src.sync_lag_sec.toFixed(1)} s)` : ''}`],
    ['Last rsync', fin(src.last_sync_end_unix) ? `${(s.server_time_unix - src.last_sync_end_unix).toFixed(1)} s ago, exit ${src.last_sync_exit_code}` : 'n/a'],
    ['Producer', `${prod.producer_state || '--'}${prod.last_error ? ' — ' + prod.last_error : ''}`],
    ['Producer lag', fin(prod.producer_lag_sec) ? `${prod.producer_lag_sec.toFixed(1)} s` : '--'],
    ['Backlog records', String(prod.backlog_records ?? '--')],
    ['Records read', String(prod.records_processed ?? '--')],
    ['Closed TP chunks', String(prod.n_chunks ?? '--')],
    ['Record dir', s.manifest?.record_dir || '--'],
    ['Setup id', s.manifest?.setup_id || '--'],
  ];
  $('sourceGrid').innerHTML = cells.map(([k, v]) => `<div class="mode-cell"><span>${escapeHtml(k)}</span><b>${escapeHtml(v)}</b></div>`).join('');
  $('sourceCaption').textContent = src.last_error ? `rsync: ${src.last_error}` : (s.flags?.length ? `flags: ${s.flags.join(', ')}` : 'no flags');
}
function scaleName() { return {raw: 'Raw TP', log: 'log10 Raw TP', modeNorm: 'OBSMODE-normalized TP'}[state.tpScale]; }
function viewName() { return $('tpView').selectedOptions[0]?.textContent || state.tpView; }
function renderSummary() {
  const s = state.apiState || {}, src = s.data_source || {}, prod = s.producer_status || {}, p = selectedProduct(), st = p ? productStatus(p.product_id) : null, cfg = p ? productConfig(p.product_id) : null;
  $('sessionText').textContent = s.manifest?.record_name || s.session_id || 'no session';
  $('obsTypeText').textContent = s.manifest?.observation_type || '--';
  const latest = prod.latest_record_time_unix, first = state.tp?.t_first_unix;
  $('dataTimeText').textContent = fin(latest) && fin(first) ? `${fmtTime(latest - first)} (${new Date(latest * 1000).toLocaleTimeString()})` : '--';
  const sync = $('syncText'); sync.textContent = `${src.sync_state || '--'}${fin(src.sync_lag_sec) && src.data_source_mode === 'rsync_mirror' ? ` / lag ${src.sync_lag_sec.toFixed(1)} s` : ''}`;
  sync.className = `sync-${src.sync_state || 'starting'}`;
  $('modeText').textContent = st?.latest_obsmode || '--';
  $('productText').textContent = p ? `${p.product_id} | ${p.line_name || ''} | ${p.frontend || ''} b${p.board_id}` : '--';
  $('producerText').textContent = `${prod.producer_state || '--'} / backlog ${prod.backlog_records ?? '--'}`;
  $('axisText').textContent = p ? `${p.saved_nchan} ch → ${p.preview_points} pts${p.has_velocity ? '' : ' (channel)'}` : '--';
  $('rmsText').textContent = formatRange(cfg, 'rms');
  const banner = $('banner'), flags = s.flags || [];
  const msgs = [];
  if (!s.session_id) msgs.push('No quicklook session found in the data root yet.');
  if (flags.includes('done')) msgs.push('This session is finished (done.flag). The display shows the final state.');
  if (src.sync_state === 'stale' || src.sync_state === 'disconnected') msgs.push(`Data source is ${src.sync_state}: plots show the last available data, not the current observation.`);
  banner.textContent = msgs.join(' '); banner.classList.toggle('show', msgs.length > 0);
}
function renderAll() {
  renderSummary(); drawTPHeatmap(); drawModeBar(); drawSelectedTP(); drawSpectra(); drawThumbs(); drawStatusTable(); drawSource();
}

// --------------------------------------------------------------- data flow
function syncSelectors() {
  const list = products();
  if (!list.find((p) => p.product_id === state.product)) state.product = list[0]?.product_id || null;
  const ps = $('productSelect');
  const html = list.map((p) => `<option value="${escapeHtml(p.product_id)}">${escapeHtml(p.short_label || p.product_id)} — ${escapeHtml(p.line_name || '')} — ${p.saved_nchan} ch</option>`).join('');
  if (ps.dataset.html !== html) { ps.innerHTML = html; ps.dataset.html = html; }
  if (state.product) ps.value = state.product;
}
async function refreshSessions() {
  const data = await getJson('api/sessions');
  const sel = $('sessionSelect');
  const html = data.sessions.map((s) => `<option value="${escapeHtml(s.session_id)}">${escapeHtml(s.record_name || s.session_id)} ${s.flags.includes('done') ? '(done)' : ''}</option>`).join('');
  if (sel.dataset.html !== html) { sel.innerHTML = html; sel.dataset.html = html; }
  if (state.follow || !state.session) state.session = data.current_session_id || data.sessions[0]?.session_id || null;
  if (state.session) sel.value = state.session;
}
async function refresh() {
  if (state.busy) return;
  state.busy = true;
  try {
    await refreshSessions();
    state.apiState = await getJson('api/state', {session: state.session});
    if (!state.session) state.session = state.apiState.session_id;
    syncSelectors();
    state.tp = await getJson('api/tp', {session: state.session, view: state.tpView, scale: state.tpScale, bins: TP_BINS});
    const stamp = `${state.session}|${state.product}|${state.apiState.product_status?.updated_unix}`;
    if (stamp !== state.spectraStamp) {
      state.spectra = await getJson('api/spectra', {session: state.session, product: state.product});
      state.spectraStamp = stamp;
    }
    renderAll();
  } catch (err) {
    const banner = $('banner'); banner.textContent = `Viewer cannot read the quicklook service: ${err.message}`; banner.classList.add('show');
  } finally {
    state.busy = false;
  }
}
function schedule() {
  if (state.timer) clearInterval(state.timer);
  state.timer = setInterval(refresh, state.refreshSec * 1000);
}
function selectProduct(id) {
  state.product = id; $('productSelect').value = id; updateUrl();
  state.spectraStamp = null; refresh();
}
function updateUrl() {
  const u = new URL(location.href);
  for (const [k, v] of Object.entries({session: state.follow ? '' : state.session, product: state.product, scale: state.tpScale, view: state.tpView, refresh: state.refreshSec})) {
    if (v) u.searchParams.set(k, v); else u.searchParams.delete(k);
  }
  history.replaceState(null, '', u);
}
function readUrl() {
  const u = new URL(location.href);
  if (u.searchParams.get('session')) { state.session = u.searchParams.get('session'); state.follow = false; }
  if (u.searchParams.get('product')) state.product = u.searchParams.get('product');
  if (u.searchParams.get('scale')) state.tpScale = u.searchParams.get('scale');
  if (u.searchParams.get('view')) state.tpView = u.searchParams.get('view');
  if (u.searchParams.get('refresh')) state.refreshSec = parseFloat(u.searchParams.get('refresh')) || 2;
  $('followLatest').checked = state.follow; $('tpScale').value = state.tpScale; $('tpView').value = state.tpView; $('refreshSec').value = String(state.refreshSec);
}
function setupControls() {
  $('sessionSelect').addEventListener('change', (e) => { state.session = e.target.value; state.follow = false; $('followLatest').checked = false; state.spectraStamp = null; updateUrl(); refresh(); });
  $('followLatest').addEventListener('change', (e) => { state.follow = e.target.checked; updateUrl(); refresh(); });
  $('productSelect').addEventListener('change', (e) => selectProduct(e.target.value));
  $('tpScale').addEventListener('change', (e) => { state.tpScale = e.target.value; updateUrl(); refresh(); });
  $('tpView').addEventListener('change', (e) => { state.tpView = e.target.value; updateUrl(); refresh(); });
  $('refreshSec').addEventListener('change', (e) => { state.refreshSec = parseFloat(e.target.value) || 2; updateUrl(); schedule(); });
  window.addEventListener('resize', () => renderAll());
}

readUrl();
setupControls();
refresh();
schedule();
