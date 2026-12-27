const PLOT = {w: 620, h: 600, left: 74, right: 600, top: 16, bottom: 542};  // square inner plot area (526 x 526) => 1:1 scale
const layoutStorageKey = 'necst-progress-card-layout-v55';
const oldLayoutStorageKeys = ['necst-progress-card-layout-v54', 'necst-progress-card-layout-v53', 'necst-progress-card-layout-v52', 'necst-progress-card-layout-v51', 'necst-progress-card-layout-v50', 'necst-progress-card-layout-v49', 'necst-progress-card-layout-v48', 'necst-progress-card-layout-v47', 'necst-progress-card-layout-v46', 'necst-progress-card-layout-v45', 'necst-progress-card-layout-v44', 'necst-progress-card-layout-v43', 'necst-progress-card-layout-v42'];
const defaultCardLayout = [
  // Three visual columns on the 12-column grid:
  //   left   (5 cols): Plan view, Geometry
  //   middle (4 cols): Live position, Activity, System trace
  //   right  (3 cols): Spectrometer, Command queue, Environment
  // The row spans of each column add up to the same total so that the bottom
  // row (Recent events, Files) starts below all three columns.
  {id:'planview', col:5, row:38},
  {id:'position', col:4, row:23},
  {id:'spectrometer', col:3, row:21},
  {id:'activity', col:4, row:13},
  {id:'queue', col:3, row:18},
  {id:'geometry', col:5, row:14},
  {id:'trace', col:4, row:16},
  {id:'environment', col:3, row:13},
  {id:'events', col:8, row:17},
  {id:'files', col:4, row:9}
];
const defaultLayoutCards = defaultCardLayout.map(x => x.id);
let layoutUnlocked = false;
let dragCardId = null;
let activeResize = null;
const defaultGridRowPx = 4.0;
const minGridRowPx = 2.0;
const maxGridRowPx = 16.0;
const gridRowStepPx = 0.5;
const defaultCardFontScale = 1.0;
const minCardFontScale = 0.70;
const maxCardFontScale = 1.40;
const cardFontScaleStep = 0.05;
const planPlotScaleStorageKey = 'necst-progress-plan-plot-scale-v2';
const defaultPlanPlotScale = 1.0;
const minPlanPlotScale = 0.65;
const maxPlanPlotScale = 1.35;
const planPlotScaleStep = 0.08;
const supportsCssZoom = (() => { try { return !!(window.CSS && CSS.supports && CSS.supports('zoom', '1')); } catch (_) { return false; } })();
const isSafariBrowser = (() => {
  const ua = String(navigator.userAgent || '');
  const vendor = String(navigator.vendor || '');
  return /Safari/i.test(ua) && /Apple/i.test(vendor) && !/(Chrome|Chromium|CriOS|FxiOS|Edg|OPR|Android)/i.test(ua);
})();
const safariCardFontModes = [
  {label:'Dense', scale:0.78, visual:0.86, className:'safari-density-dense', plotPx:10.5},
  {label:'Compact', scale:0.90, visual:0.94, className:'safari-density-compact', plotPx:11.2},
  {label:'Normal', scale:1.00, visual:1.00, className:'safari-density-normal', plotPx:12.0},
  {label:'Large', scale:1.16, visual:1.12, className:'safari-density-large', plotPx:13.2},
  {label:'XL', scale:1.32, visual:1.24, className:'safari-density-xlarge', plotPx:13.2}
];
const safariDensityClasses = safariCardFontModes.map(m => m.className);
const narrowLayoutThresholdPx = 1100;
function clampNumber(x, lo, hi) {
  const n = Number(x);
  if (!Number.isFinite(n)) return lo;
  return Math.max(lo, Math.min(hi, n));
}
function safariFontModeForScale(scale) {
  const value = clampNumber(scale, minCardFontScale, maxCardFontScale);
  let best = safariCardFontModes[0];
  let bestDiff = Infinity;
  for (const mode of safariCardFontModes) {
    const diff = Math.abs(value - mode.scale);
    if (diff < bestDiff) { best = mode; bestDiff = diff; }
  }
  return best;
}
function safariNextFontScale(current, direction) {
  const mode = safariFontModeForScale(current);
  const index = safariCardFontModes.findIndex(m => m.label === mode.label);
  const nextIndex = clampNumber(index + direction, 0, safariCardFontModes.length - 1);
  return safariCardFontModes[nextIndex].scale;
}
function cardFontReadout(scale) {
  return isSafariBrowser ? safariFontModeForScale(scale).label : `${Math.round(clampNumber(scale, minCardFontScale, maxCardFontScale) * 100)}%`;
}
function applyGridRowHeight(rowPx) {
  const px = clampNumber(rowPx, minGridRowPx, maxGridRowPx);
  document.documentElement.style.setProperty('--grid-row-h', `${px}px`);
  return px;
}
function viewportWidthForLayout() {
  const visual = window.visualViewport && Number.isFinite(window.visualViewport.width) ? window.visualViewport.width : Infinity;
  const inner = Number.isFinite(window.innerWidth) ? window.innerWidth : Infinity;
  const client = document.documentElement && Number.isFinite(document.documentElement.clientWidth) ? document.documentElement.clientWidth : Infinity;
  return Math.min(visual, inner, client);
}
function updateNarrowLayoutClass() {
  const width = viewportWidthForLayout();
  document.body.classList.toggle('narrow-layout', width <= narrowLayoutThresholdPx);
}
function gridColumnCount() {
  const grid = document.querySelector('.grid');
  if (!grid) return 12;
  const text = getComputedStyle(grid).gridTemplateColumns || '';
  const count = text.trim().split(/\s+/).filter(Boolean).length;
  return Math.max(1, count || 12);
}
function validLayoutOrder(order) {
  if (!Array.isArray(order) || order.length !== defaultLayoutCards.length) return null;
  const seen = new Set(order);
  if (seen.size !== defaultLayoutCards.length) return null;
  for (const id of defaultLayoutCards) if (!seen.has(id)) return null;
  return order.slice();
}
function defaultLayoutState() {
  const sizes = {};
  const fontScales = {};
  for (const spec of defaultCardLayout) {
    sizes[spec.id] = {col: spec.col, row: spec.row};
    fontScales[spec.id] = defaultCardFontScale;
  }
  return {order: defaultLayoutCards.slice(), sizes, rowPx: defaultGridRowPx, fontScales};
}
function normalizeLayoutState(raw) {
  const def = defaultLayoutState();
  if (Array.isArray(raw)) {
    const order = validLayoutOrder(raw);
    return order ? {order, sizes: def.sizes, rowPx: def.rowPx, fontScales: def.fontScales} : def;
  }
  if (!raw || typeof raw !== 'object') return def;
  const order = validLayoutOrder(raw.order) || def.order;
  const sizes = {};
  for (const spec of defaultCardLayout) {
    const src = raw.sizes && typeof raw.sizes === 'object' ? raw.sizes[spec.id] : null;
    sizes[spec.id] = {
      col: clampNumber(src?.col ?? spec.col, 1, 12),
      row: clampNumber(src?.row ?? Math.round((src?.minHeight ?? spec.row * 22) / 22) ?? spec.row, 3, 60)
    };
  }
  const fontScales = {};
  for (const spec of defaultCardLayout) {
    const rawFonts = raw.fontScales && typeof raw.fontScales === 'object' ? raw.fontScales : {};
    fontScales[spec.id] = clampNumber(rawFonts[spec.id] ?? def.fontScales[spec.id], minCardFontScale, maxCardFontScale);
  }
  const rowPx = clampNumber(raw.rowPx ?? raw.gridRowPx ?? def.rowPx, minGridRowPx, maxGridRowPx);
  return {order, sizes, rowPx, fontScales};
}
function readLayoutState() {
  try {
    const raw = JSON.parse(localStorage.getItem(layoutStorageKey) || 'null');
    if (raw) return normalizeLayoutState(raw);
  } catch (_) {}
  return migrateOldLayoutState() || defaultLayoutState();
}
// The card set and grid row unit changed in v55, so old order/sizes cannot be
// reused as-is.  Keep what still applies (per-card A-/A+ font scale) and tell
// the operator once that the arrangement was reset.
function migrateOldLayoutState() {
  let old = null, oldKey = null;
  try {
    for (const key of oldLayoutStorageKeys) {
      const raw = JSON.parse(localStorage.getItem(key) || 'null');
      if (raw) { old = raw; oldKey = key; break; }
    }
  } catch (_) { return null; }
  if (!old) return null;
  const state = defaultLayoutState();
  const oldFonts = (old && typeof old === 'object' && old.fontScales && typeof old.fontScales === 'object') ? old.fontScales : {};
  for (const id of defaultLayoutCards) {
    if (oldFonts[id] !== undefined) state.fontScales[id] = clampNumber(oldFonts[id], minCardFontScale, maxCardFontScale);
  }
  writeLayoutState(state);
  showLayoutMigrationNotice(oldKey);
  return normalizeLayoutState(state);
}
function showLayoutMigrationNotice(oldKey) {
  const show = () => {
    const anchor = document.getElementById('message');
    if (!anchor || document.getElementById('layoutMigrationNotice')) return;
    const note = document.createElement('div');
    note.id = 'layoutMigrationNotice';
    note.className = 'notice';
    note.title = `previous layout key: ${oldKey}`;
    note.textContent = 'The card layout was reset for the new design (card order and sizes); per-card font sizes were kept. Use Layout ▾ to rearrange. ';
    const close = document.createElement('button');
    close.type = 'button';
    close.textContent = 'Dismiss';
    close.addEventListener('click', () => note.remove());
    note.appendChild(close);
    anchor.parentNode.insertBefore(note, anchor);
  };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', show);
  else show();
}
function writeLayoutState(state) {
  const valid = normalizeLayoutState(state);
  try { localStorage.setItem(layoutStorageKey, JSON.stringify(valid)); } catch (_) {}
}
function setCardDraggable(card, enabled) {
  card.draggable = !!enabled;
  card.setAttribute('aria-grabbed', enabled ? 'false' : 'false');
}
function ensureCardContentWrapper(card) {
  if (!card) return null;
  const existing = directChildByClass(card, 'card-content');
  if (existing) return existing;
  const wrapper = document.createElement('div');
  wrapper.className = 'card-content';
  const children = Array.from(card.childNodes);
  for (const child of children) {
    if (child.nodeType === 1 && child.hasAttribute && child.hasAttribute('slot')) continue;  // wa-card header / header-actions slots
    if (child.nodeType === 1 && child.classList && (child.classList.contains('card-font-tools') || child.classList.contains('resize-grip'))) continue;
    wrapper.appendChild(child);
  }
  card.insertBefore(wrapper, card.firstChild);
  return wrapper;
}
function applyCardVisualScale(card, fontScale) {
  if (!card) return;
  const requestedScale = clampNumber(fontScale, minCardFontScale, maxCardFontScale);
  const content = ensureCardContentWrapper(card);
  card.classList.remove(...safariDensityClasses);
  card.dataset.fontScale = String(requestedScale);
  card.style.setProperty('--card-font-scale', String(requestedScale));
  card.style.setProperty('--card-font-size', '14px');
  card.style.setProperty('--card-plot-font-size', '12px');
  card.style.fontSize = '14px';
  if (!content) return;
  content.style.transformOrigin = 'top left';
  if (isSafariBrowser) {
    // Safari showed non-linear behavior with continuous font-size/zoom scaling
    // (for example, 70% becoming much smaller while nearby values barely changed).
    // Keep Chrome/Firefox unchanged, but use discrete density modes and transform
    // scaling only for Safari so the effect is visible and stable.
    const mode = safariFontModeForScale(requestedScale);
    card.classList.add(mode.className);
    card.dataset.fontMode = mode.label;
    card.style.setProperty('--card-plot-font-size', `${mode.plotPx}px`);
    content.style.setProperty('--card-visual-scale', String(mode.visual));
    content.style.zoom = '';
    content.style.transform = mode.visual === 1 ? '' : `scale(${mode.visual})`;
    content.style.width = mode.visual === 1 ? '' : `${(100 / Math.max(0.01, mode.visual)).toFixed(3)}%`;
    return;
  }
  delete card.dataset.fontMode;
  content.style.setProperty('--card-visual-scale', String(requestedScale));
  if (supportsCssZoom) {
    content.style.zoom = String(requestedScale);
    content.style.transform = '';
    content.style.width = '';
  } else {
    content.style.zoom = '';
    content.style.transform = `scale(${requestedScale})`;
    content.style.width = `${(100 / Math.max(0.01, requestedScale)).toFixed(3)}%`;
  }
}
function applyLayoutState(state) {
  const valid = normalizeLayoutState(state);
  applyGridRowHeight(valid.rowPx);
  updateNarrowLayoutClass();
  const maxCols = gridColumnCount();
  valid.order.forEach((cardId, index) => {
    const el = document.querySelector(`[data-card-id="${cardId}"]`);
    if (!el) return;
    ensureCardContentWrapper(el);
    const size = valid.sizes[cardId] || {col: 3, row: 8};
    const storedCol = clampNumber(size.col, 1, 12);
    const col = clampNumber(storedCol, 1, Math.max(1, maxCols));
    const row = clampNumber(size.row ?? 8, 3, 60);
    el.style.order = String(index);
    el.style.gridColumn = `span ${col}`;
    el.style.gridRow = `span ${row}`;
    el.dataset.layoutCol = String(storedCol);
    el.dataset.layoutRow = String(row);
    const fontScale = clampNumber(valid.fontScales?.[cardId] ?? defaultCardFontScale, minCardFontScale, maxCardFontScale);
    applyCardVisualScale(el, fontScale);
    const fontReadout = directChildByClass(el, 'card-font-tools')?.querySelector('.card-font-reset');
    if (fontReadout) fontReadout.textContent = cardFontReadout(fontScale);
    el.style.minHeight = '';
    delete el.dataset.layoutMinHeight;
  });
  schedulePlanPlotResize();
}
function currentLayoutState() {
  const def = defaultLayoutState();
  const cards = Array.from(document.querySelectorAll('.card[data-card-id]'));
  cards.sort((a, b) => Number(a.style.order || 0) - Number(b.style.order || 0));
  const order = validLayoutOrder(cards.map(c => c.dataset.cardId)) || readLayoutState().order || def.order;
  const sizes = {};
  const fontScales = {};
  for (const spec of defaultCardLayout) {
    const card = document.querySelector(`[data-card-id="${spec.id}"]`);
    sizes[spec.id] = {
      col: clampNumber(card?.dataset.layoutCol ?? spec.col, 1, 12),
      row: clampNumber(card?.dataset.layoutRow ?? spec.row ?? 8, 3, 60)
    };
    fontScales[spec.id] = clampNumber(card?.dataset.fontScale ?? def.fontScales[spec.id], minCardFontScale, maxCardFontScale);
  }
  const cssRow = parseFloat(getComputedStyle(document.documentElement).getPropertyValue('--grid-row-h'));
  const rowPx = clampNumber(cssRow || def.rowPx, minGridRowPx, maxGridRowPx);
  return {order, sizes, rowPx, fontScales};
}
function moveCardInOrder(order, fromId, toId) {
  const next = order.slice();
  const from = next.indexOf(fromId);
  const to = next.indexOf(toId);
  if (from < 0 || to < 0 || from === to) return next;
  const [item] = next.splice(from, 1);
  next.splice(to, 0, item);
  return next;
}
function saveAndApplyLayout(state) {
  const next = normalizeLayoutState(state);
  applyLayoutState(next);
  writeLayoutState(next);
}
function setLayoutUnlocked(enabled) {
  layoutUnlocked = !!enabled;
  document.body.classList.toggle('layout-unlocked', layoutUnlocked);
  for (const card of document.querySelectorAll('.card[data-card-id]')) setCardDraggable(card, layoutUnlocked);
  const btn = document.getElementById('layoutToggle');
  if (btn) btn.textContent = layoutUnlocked ? 'Layout: unlocked' : 'Layout: locked';
}
function directChildByClass(parent, className) {
  if (!parent || !parent.children) return null;
  for (const child of parent.children) {
    if (child.classList && child.classList.contains(className)) return child;
  }
  return null;
}
function ensureResizeGrip(card) {
  if (directChildByClass(card, 'resize-grip')) return;
  const grip = document.createElement('div');
  grip.className = 'resize-grip';
  grip.title = 'Drag to resize this card in grid columns/rows; Reset layout restores defaults';
  grip.addEventListener('pointerdown', (event) => {
    if (!layoutUnlocked) return;
    event.preventDefault();
    event.stopPropagation();
    const id = card.dataset.cardId;
    const state = currentLayoutState();
    const size = state.sizes[id] || {col: 3, row: 8};
    const grid = document.querySelector('.grid');
    const gridRect = grid ? grid.getBoundingClientRect() : {width: 1200};
    const style = grid ? getComputedStyle(grid) : null;
    const colWidth = Math.max(24, gridRect.width / Math.max(1, gridColumnCount()));
    const rowHeight = style ? parseFloat(style.gridAutoRows) || 18 : 18;
    const rowGap = style ? parseFloat(style.rowGap) || 0 : 0;
    const rowPitch = Math.max(8, rowHeight + rowGap);
    activeResize = {
      id,
      startX: event.clientX,
      startY: event.clientY,
      startCol: clampNumber(size.col, 1, 12),
      startRow: clampNumber(size.row ?? 8, 3, 60),
      colWidth,
      rowPitch,
      state
    };
    card.classList.add('resizing');
    try { card.setPointerCapture(event.pointerId); } catch (_) {}
  });
  card.addEventListener('pointermove', (event) => {
    if (!activeResize || activeResize.id !== card.dataset.cardId) return;
    event.preventDefault();
    const maxCols = gridColumnCount();
    const dx = event.clientX - activeResize.startX;
    const dy = event.clientY - activeResize.startY;
    const nextCol = clampNumber(activeResize.startCol + Math.round(dx / activeResize.colWidth), 1, Math.max(1, maxCols));
    const nextRow = clampNumber(activeResize.startRow + Math.round(dy / activeResize.rowPitch), 3, 60);
    const st = activeResize.state;
    st.sizes[activeResize.id] = {col: nextCol, row: nextRow};
    applyLayoutState(st);
  });
  const finish = () => {
    if (!activeResize || activeResize.id !== card.dataset.cardId) return;
    card.classList.remove('resizing');
    writeLayoutState(currentLayoutState());
    activeResize = null;
  };
  card.addEventListener('pointerup', finish);
  card.addEventListener('pointercancel', finish);
  grip.addEventListener('dragstart', (event) => event.preventDefault());
  card.appendChild(grip);
}
function setCardFontScale(card, scale) {
  if (!card || !card.dataset.cardId) return;
  const state = currentLayoutState();
  const id = card.dataset.cardId;
  state.fontScales[id] = clampNumber(scale, minCardFontScale, maxCardFontScale);
  saveAndApplyLayout(state);
}
function ensureCardFontControls(card) {
  if (directChildByClass(card, 'card-font-tools')) return;
  const tools = document.createElement('div');
  tools.className = 'card-font-tools';
  tools.title = 'Per-card visual text scale. Values are saved in this browser; Reset layout restores defaults.';
  const dec = document.createElement('button');
  dec.type = 'button';
  dec.className = 'card-font-btn';
  dec.textContent = 'A−';
  dec.title = 'Make this card font smaller';
  const reset = document.createElement('button');
  reset.type = 'button';
  reset.className = 'card-font-reset';
  reset.textContent = '100%';
  reset.title = 'Reset this card font size';
  const inc = document.createElement('button');
  inc.type = 'button';
  inc.className = 'card-font-btn';
  inc.textContent = 'A+';
  inc.title = 'Make this card font larger';
  const stopBubble = (event) => { event.stopPropagation(); };
  const stopDrag = (event) => { event.preventDefault(); event.stopPropagation(); };
  const handleClick = (event) => { event.preventDefault(); event.stopPropagation(); };
  for (const el of [dec, reset, inc, tools]) {
    el.draggable = false;
    el.addEventListener('pointerdown', stopBubble);
    el.addEventListener('mousedown', stopBubble);
    el.addEventListener('touchstart', stopBubble, {passive:true});
    el.addEventListener('dragstart', stopDrag);
  }
  dec.addEventListener('click', (event) => { handleClick(event); const cur = clampNumber(card.dataset.fontScale ?? defaultCardFontScale, minCardFontScale, maxCardFontScale); setCardFontScale(card, isSafariBrowser ? safariNextFontScale(cur, -1) : cur - cardFontScaleStep); });
  reset.addEventListener('click', (event) => { handleClick(event); setCardFontScale(card, defaultCardFontScale); });
  inc.addEventListener('click', (event) => { handleClick(event); const cur = clampNumber(card.dataset.fontScale ?? defaultCardFontScale, minCardFontScale, maxCardFontScale); setCardFontScale(card, isSafariBrowser ? safariNextFontScale(cur, +1) : cur + cardFontScaleStep); });
  tools.append(dec, reset, inc);
  card.appendChild(tools);
}
function readPlanPlotScale() {
  try {
    const text = localStorage.getItem(planPlotScaleStorageKey);
    // localStorage.getItem() returns null when the key is absent.
    // Number(null) is 0 in JavaScript, which was accidentally clamped to
    // minPlanPlotScale (=65%) and made first-time Plan View too small.
    if (text !== null && String(text).trim() !== '') {
      const raw = Number(text);
      if (Number.isFinite(raw)) return clampNumber(raw, minPlanPlotScale, maxPlanPlotScale);
    }
  } catch (_) {}
  return defaultPlanPlotScale;
}
function resizePlanPlotToCard() {
  const plot = document.getElementById('plotview');
  const svg = plot ? plot.querySelector('svg') : null;
  if (!plot || !svg) return;
  const width = Math.max(1, plot.clientWidth || plot.getBoundingClientRect().width || 1);
  const height = Math.max(1, plot.clientHeight || plot.getBoundingClientRect().height || 1);
  const fit = Math.min(width / PLOT.w, height / PLOT.h);
  if (!Number.isFinite(fit) || fit <= 0) return;
  const scale = readPlanPlotScale();
  const renderW = Math.max(1, PLOT.w * fit * scale);
  const renderH = Math.max(1, PLOT.h * fit * scale);
  plot.style.setProperty('--plan-plot-render-w', `${renderW.toFixed(1)}px`);
  plot.style.setProperty('--plan-plot-render-h', `${renderH.toFixed(1)}px`);
}
function schedulePlanPlotResize() {
  if (typeof window === 'undefined') return;
  window.requestAnimationFrame(() => resizePlanPlotToCard());
}
function applyPlanPlotScale(scale) {
  const value = clampNumber(scale, minPlanPlotScale, maxPlanPlotScale);
  const readout = document.getElementById('plotScaleReadout');
  if (readout) readout.textContent = `${Math.round(value * 100)}%`;
  schedulePlanPlotResize();
  return value;
}
function setPlanPlotScale(scale, persist=true) {
  const value = applyPlanPlotScale(scale);
  if (persist) {
    try { localStorage.setItem(planPlotScaleStorageKey, String(value)); } catch (_) {}
  }
}
function initPlanPlotControls() {
  applyPlanPlotScale(readPlanPlotScale());
  const minus = document.getElementById('plotScaleMinus');
  const plus = document.getElementById('plotScalePlus');
  const reset = document.getElementById('plotScaleReset');
  const stopBubble = (event) => { event.stopPropagation(); };
  const stopDrag = (event) => { event.preventDefault(); event.stopPropagation(); };
  const handleClick = (event) => { event.preventDefault(); event.stopPropagation(); };
  for (const el of [minus, plus, reset]) {
    if (!el) continue;
    el.draggable = false;
    el.addEventListener('pointerdown', stopBubble);
    el.addEventListener('mousedown', stopBubble);
    el.addEventListener('touchstart', stopBubble, {passive:true});
    el.addEventListener('dragstart', stopDrag);
  }
  if (minus) minus.addEventListener('click', (event) => { handleClick(event); setPlanPlotScale(readPlanPlotScale() - planPlotScaleStep); });
  if (plus) plus.addEventListener('click', (event) => { handleClick(event); setPlanPlotScale(readPlanPlotScale() + planPlotScaleStep); });
  if (reset) reset.addEventListener('click', (event) => { handleClick(event); setPlanPlotScale(defaultPlanPlotScale); });
  const plot = document.getElementById('plotview');
  if (plot && typeof ResizeObserver !== 'undefined') {
    const observer = new ResizeObserver(() => schedulePlanPlotResize());
    observer.observe(plot);
    const card = document.querySelector('[data-card-id="planview"]');
    if (card) observer.observe(card);
  }
}
function initLayoutEditor() {
  document.body.classList.toggle('safari-browser', isSafariBrowser);
  applyLayoutState(readLayoutState());
  const toggle = document.getElementById('layoutToggle');
  const reset = document.getElementById('layoutReset');
  const rowMinus = document.getElementById('layoutRowMinus');
  const rowPlus = document.getElementById('layoutRowPlus');
  if (toggle) toggle.addEventListener('click', () => setLayoutUnlocked(!layoutUnlocked));
  if (rowMinus) rowMinus.addEventListener('click', () => {
    const st = currentLayoutState();
    st.rowPx = clampNumber(st.rowPx - gridRowStepPx, minGridRowPx, maxGridRowPx);
    saveAndApplyLayout(st);
  });
  if (rowPlus) rowPlus.addEventListener('click', () => {
    const st = currentLayoutState();
    st.rowPx = clampNumber(st.rowPx + gridRowStepPx, minGridRowPx, maxGridRowPx);
    saveAndApplyLayout(st);
  });
  if (reset) reset.addEventListener('click', () => {
    try { localStorage.removeItem(layoutStorageKey); for (const key of oldLayoutStorageKeys) localStorage.removeItem(key); localStorage.removeItem(planPlotScaleStorageKey); localStorage.removeItem('necst-progress-plan-plot-scale-v1'); } catch (_) {}
    applyLayoutState(defaultLayoutState());
    setPlanPlotScale(defaultPlanPlotScale);
    setLayoutUnlocked(false);
  });
  for (const card of document.querySelectorAll('.card[data-card-id]')) {
    ensureCardContentWrapper(card);
    ensureCardFontControls(card);
    ensureResizeGrip(card);
    setCardDraggable(card, false);
    card.addEventListener('dragstart', (event) => {
      if (!layoutUnlocked || activeResize) { event.preventDefault(); return; }
      dragCardId = card.dataset.cardId;
      card.classList.add('dragging');
      try { event.dataTransfer.setData('text/plain', dragCardId); event.dataTransfer.effectAllowed = 'move'; } catch (_) {}
    });
    card.addEventListener('dragend', () => {
      card.classList.remove('dragging');
      for (const c of document.querySelectorAll('.card.drag-over')) c.classList.remove('drag-over');
      dragCardId = null;
    });
    card.addEventListener('dragover', (event) => {
      if (!layoutUnlocked || !dragCardId || dragCardId === card.dataset.cardId) return;
      event.preventDefault();
      try { event.dataTransfer.dropEffect = 'move'; } catch (_) {}
      card.classList.add('drag-over');
    });
    card.addEventListener('dragleave', () => card.classList.remove('drag-over'));
    card.addEventListener('drop', (event) => {
      if (!layoutUnlocked || !dragCardId) return;
      event.preventDefault();
      card.classList.remove('drag-over');
      const fromId = dragCardId;
      const toId = card.dataset.cardId;
      if (!fromId || !toId || fromId === toId) return;
      const state = currentLayoutState();
      state.order = moveCardInOrder(state.order, fromId, toId);
      saveAndApplyLayout(state);
    });
  }
  const onViewportResize = () => { applyLayoutState(readLayoutState()); schedulePlanPlotResize(); };
  window.addEventListener('resize', onViewportResize);
  if (window.visualViewport) window.visualViewport.addEventListener('resize', onViewportResize);
}


function esc(v) { return String(v ?? '-').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])); }
function isTimeLike(label, key) {
  const s = `${label || ''} ${key || ''}`.toLowerCase();
  return s.includes('[s]') || s.includes('_sec') || s.includes('elapsed') || s.includes('remaining') || s.includes('age');
}
function val(v, label='', key='') {
  if (v === null || v === undefined || v === '') return '-';
  if (typeof v === 'number') {
    if (!Number.isFinite(v)) return '-';
    if (Number.isInteger(v)) return String(v);
    return isTimeLike(label, key) ? v.toFixed(1) : v.toFixed(3);
  }
  if (Array.isArray(v)) return '(' + v.map(x => typeof x === 'number' && Number.isFinite(x) ? x.toFixed(3) : String(x)).join(', ') + ')';
  if (typeof v === 'object') return JSON.stringify(v);
  return String(v);
}
function shortRecordName(v, maxLen=26) {
  let s = String(v ?? '-');
  for (const p of ['necst_otf_', 'necst_rsky_', 'necst_skydip_', 'necst_allan_', 'necst_']) {
    if (s.startsWith(p) && s.length > maxLen) { s = s.slice(p.length); break; }
  }
  if (s.length <= maxLen) return s;
  const head = Math.max(5, Math.floor((maxLen-1)/2));
  const tail = Math.max(5, maxLen-head-1);
  return s.slice(0, head) + '…' + s.slice(-tail);
}
function compactMethod(v, maxLen=28) {
  let s = String(v ?? '-');
  if (!s || s === '-') return '-';
  const map = {
    elapsed_plan_fraction_sanity: 'sanity',
    event_history_inter_item_gap: 'gap',
    event_history_item_key: 'item',
    event_history: 'hist',
    planned_duration: 'planned time',
    scan_block: 'block'
  };
  s = s.split('+').map(p => map[p.trim()] || p.trim()).join('+');
  if (s.length <= maxLen) return s;
  return s.slice(0, Math.max(8, maxLen - 1)) + '…';
}

function degToArcsec(v) {
  const n = Number(v);
  return Number.isFinite(n) ? n * 3600.0 : null;
}
function arcsecText(v, digits=1) {
  const n = Number(v);
  return Number.isFinite(n) ? `${n.toFixed(digits)} arcsec` : '-';
}
function utcText(unixSec) {
  const n = Number(unixSec);
  return Number.isFinite(n) ? new Date(n*1000).toISOString().replace('T',' ').replace(/\.\d+Z$/,' UTC') : '-';
}
function timeSyncUtcRow(snapshot, utcUnix, serverTimeUnix=null) {
  const base = utcText(utcUnix);
  const ts = snapshot?.time_sync;
  if (!ts || ts.enabled !== true) return ['UTC', base, ''];
  const status = String(ts.status || '').toLowerCase();
  const label = status === 'ok' ? 'sync' : (status === 'bad' || status === 'warn' ? 'nosync' : 'unknown');
  const role = label === 'sync' ? 'ok' : (label === 'nosync' ? 'critical' : 'warning');
  const checkedAge = ageSinceUnix(ts.checked_at_unix, serverTimeUnix);
  const ageTextValue = Number.isFinite(checkedAge) ? ` / checked ${secText(checkedAge)} ago` : '';
  const summary = String(ts.summary || `time sync: ${label}`) + ageTextValue;
  return ['UTC', `${base}  ${label}`, role, summary];
}
function lstDisplayText(snapshot) {
  const text = snapshot?.display?.lst_hms;
  return isBlank(text) ? '-' : String(text);
}
function nestedGet(obj, paths) {
  for (const path of paths) {
    let cur = obj;
    let ok = true;
    for (const key of path) {
      if (!cur || typeof cur !== 'object' || !(key in cur)) { ok = false; break; }
      cur = cur[key];
    }
    if (ok && cur !== undefined && cur !== null && cur !== '') return cur;
  }
  return undefined;
}
function pad2(n) { return String(Math.trunc(Math.abs(n))).padStart(2, '0'); }
function raHmsText(raDeg) {
  let ra = Number(raDeg);
  if (!Number.isFinite(ra)) return '-';
  ra = ((ra % 360) + 360) % 360;
  const total = ra / 15.0 * 3600.0;
  let h = Math.floor(total / 3600.0);
  let m = Math.floor((total - h*3600.0) / 60.0);
  let sec = total - h*3600.0 - m*60.0;
  sec = Math.round(sec * 10) / 10;
  if (sec >= 60.0) { sec -= 60.0; m += 1; }
  if (m >= 60) { m -= 60; h = (h + 1) % 24; }
  return `${String(h).padStart(2,'0')}:${String(m).padStart(2,'0')}:${sec.toFixed(1).padStart(4,'0')}`;
}
function decDmsText(decDeg) {
  const dec = Number(decDeg);
  if (!Number.isFinite(dec)) return '-';
  const sign = dec < 0 ? '-' : '+';
  const a = Math.abs(dec);
  let d = Math.floor(a);
  let m = Math.floor((a - d) * 60.0);
  let sec = Math.round((a - d - m/60.0) * 3600.0);
  if (sec >= 60) { sec -= 60; m += 1; }
  if (m >= 60) { m -= 60; d += 1; }
  return `${sign}${String(d).padStart(2,'0')}:${String(m).padStart(2,'0')}:${String(sec).padStart(2,'0')}`;
}
function frameLooksRadec(frame) {
  const f = String(frame || '').toLowerCase();
  return f.includes('j2000') || f.includes('radec') || f.includes('ra/dec') || f.includes('icrs') || f.includes('fk5');
}
function frameLooksGalactic(frame) {
  const f = String(frame || '').toLowerCase();
  return f.includes('gal') || f === 'lb' || f.includes('l,b');
}
function radecText(pair, frame='J2000') {
  if (!Array.isArray(pair) || pair.length < 2) return '-';
  const a = Number(pair[0]), b = Number(pair[1]);
  if (!Number.isFinite(a) || !Number.isFinite(b)) return '-';
  return `${raHmsText(a)}, ${decDmsText(b)}`;
}
function galText(pair, frame='galactic') {
  if (!Array.isArray(pair) || pair.length < 2) return '-';
  const a = Number(pair[0]), b = Number(pair[1]);
  if (!Number.isFinite(a) || !Number.isFinite(b)) return '-';
  return `${a.toFixed(4)}°, ${b.toFixed(4)}°`;
}
function displayCoordPair(snapshot, key) {
  const value = snapshot?.display?.[key];
  return pair(value);
}
function targetSkyPair(snapshot) {
  const g = snapshot?.geometry || {};
  return pair(g.target) ? {coord:g.target, frame:coordFrame(g.target, g.frame || '')}
    : pair(g.reference) ? {coord:g.reference, frame:coordFrame(g.reference, g.frame || '')}
    : null;
}
function targetRaDecPair(snapshot) {
  const derived = displayCoordPair(snapshot, 'target_radec_j2000');
  if (derived) return derived;
  const t = targetSkyPair(snapshot); if (!t) return null;
  if (frameLooksRadec(t.frame)) return pair(t.coord);
  return null;
}
function targetGalPair(snapshot) {
  const derived = displayCoordPair(snapshot, 'target_galactic_lb');
  if (derived) return derived;
  const t = targetSkyPair(snapshot); if (!t) return null;
  if (frameLooksGalactic(t.frame)) return pair(t.coord);
  return null;
}
function coordPairText(pair, frame='', unit='deg') {
  if (!Array.isArray(pair) || pair.length < 2) return '-';
  const a = Number(pair[0]), b = Number(pair[1]);
  if (!Number.isFinite(a) || !Number.isFinite(b)) return '-';
  const suffix = frame ? ` ${frame}` : '';
  if (String(unit || '').toLowerCase().includes('arcsec')) return `(${a.toFixed(1)}, ${b.toFixed(1)}) arcsec${suffix}`;
  if (frameLooksRadec(frame)) return radecText([a, b], frame || 'J2000');
  if (frameLooksGalactic(frame)) return galText([a, b], frame || 'galactic');
  return `(${a.toFixed(5)}, ${b.toFixed(5)}) deg${suffix}`;
}
function kv(id, obj, keys) {
  const el = document.getElementById(id); el.innerHTML = '';
  for (const [label, key] of keys) {
    const raw = typeof key === 'function' ? key(obj) : obj?.[key];
    const keyName = typeof key === 'string' ? key : '';
    el.insertAdjacentHTML('beforeend', `<div class="k">${esc(label)}</div><div class="v" title="${esc(raw ?? '-')}">${esc(val(raw, label, keyName))}</div>`);
  }
}
function stateClass(s) { return ['running','finished','error','aborted','cleanup'].includes(String(s||'').toLowerCase()) ? String(s).toLowerCase() : ''; }
function pct(plan) {
  // Observations with known duration provide the percentage of time.
  if (Number.isFinite(plan?.percent)) return Math.max(0, Math.min(100, plan.percent));
  if (Number.isInteger(plan?.index0) && Number.isInteger(plan?.total) && plan.total > 0) {
    const end = Number.isInteger(plan?.index0_end) && plan.index0_end >= plan.index0 ? plan.index0_end : plan.index0;
    return Math.max(0, Math.min(100, 100*(end+1)/plan.total));
  }
  return 0;
}
function pair(v) { if (!Array.isArray(v) || v.length < 2) return null; const x=Number(v[0]), y=Number(v[1]); return Number.isFinite(x)&&Number.isFinite(y) ? [x,y] : null; }
function coordFrame(v, fallback='') { return Array.isArray(v) && v.length >= 3 && v[2] !== undefined && v[2] !== null ? String(v[2]) : fallback; }
function coordText(v, unit='deg', digits=3) {
  const p = pair(v); if (!p) return usableText(v) || '-';
  const frame = coordFrame(v);
  const u = unit || 'deg';
  if (u !== 'arcsec' && frameLooksRadec(frame)) return radecText(p, frame || 'J2000');
  if (u !== 'arcsec' && frameLooksGalactic(frame)) return galText(p, frame || 'galactic');
  const scale = u === 'arcsec' ? 3600 : 1;
  const suffix = u === 'arcsec' ? 'arcsec' : 'deg';
  const d = u === 'arcsec' ? 1 : digits;
  return `(${(p[0]*scale).toFixed(d)}, ${(p[1]*scale).toFixed(d)}) ${suffix}${frame ? ' ' + frame : ''}`;
}
function offsetArcsecText(v, label='') {
  const p = pair(v); if (!p) return '-';
  const frame = coordFrame(v);
  const prefix = label ? label + ' ' : '';
  return `${prefix}(${(p[0]*3600).toFixed(1)}, ${(p[1]*3600).toFixed(1)}) arcsec${frame ? ' ' + frame : ''}`;
}
function azElText(lon, lat, frame='altaz') {
  const x=Number(lon), y=Number(lat); if (!Number.isFinite(x) || !Number.isFinite(y)) return '-';
  const f=String(frame || '').toLowerCase();
  if (f === 'altaz' || f === 'alt-az' || f === 'azel') return `Az ${x.toFixed(4)}°, El ${y.toFixed(4)}°`;
  return `${String(frame || 'coord')} lon ${x.toFixed(4)}°, lat ${y.toFixed(4)}°`;
}
function azUnwrapBadgeHtml(a) {
  if (!a || !a.az_unwrap_enabled) return '';
  const b = Number(a.az_unwrap_branch);
  const raw = Number(a.az_unwrap_raw_az_deg);
  const state = String(a.az_unwrap_state || '');
  const role = !a.az_unwrap_valid ? 'warning' : (b !== 0 ? 'important' : 'muted');
  const main = Number.isFinite(b) ? `unwrap ${b > 0 ? '+' : ''}${b}` : 'unwrap ?';
  const variant = role === 'warning' ? 'warning' : (role === 'important' ? 'brand' : 'neutral');
  const rawBadge = Number.isFinite(raw) && b !== 0 ? `<wa-badge class="nowrap" variant="neutral" appearance="filled-outlined">raw ${raw.toFixed(3)}°</wa-badge>` : '';
  const stateBadge = state && state !== 'ok' ? `<wa-badge class="nowrap" variant="warning" appearance="filled-outlined">${esc(state)}</wa-badge>` : '';
  return `<div class="unwrap-badges"><wa-badge class="nowrap" variant="${variant}" appearance="filled-outlined">${esc(main)}</wa-badge>${rawBadge}${stateBadge}</div>`;
}
function usableText(v) { const t = val(v); return (!t || t === '-' || t === 'None' || t === 'null' || t === 'unknown') ? '' : t; }
function inferTargetFromName(text) {
  const raw = usableText(text);
  if (!raw) return '';
  const toks = raw.split(/[_-]+/).filter(Boolean);
  const skip = new Set(['necst','otf','grid','psw','sky','skydip','rsky','hot','off','on']);
  const kept = toks.filter(t => !skip.has(t.toLowerCase()) && !/^20\d{6}$/.test(t) && !/^\d{4,6}$/.test(t));
  return kept.length ? kept.slice(-3).join('_') : '';
}
function displayTarget(snapshot) {
  const g = snapshot?.geometry || {}; const obs = snapshot?.observation || {};
  return usableText(g.target_name) || usableText(obs.target) || inferTargetFromName(obs.record_name) || inferTargetFromName(obs.obs_file) || '-';
}

function isBlank(v) {
  if (v === null || v === undefined || v === '') return true;
  const s = val(v);
  return !s || s === '-' || s === 'None' || s === 'null' || s === 'unknown';
}
function kvSmart(id, rows) {
  const el = document.getElementById(id); el.innerHTML = '';
  for (const row of rows || []) {
    const label = Array.isArray(row) ? row[0] : '-';
    const raw = Array.isArray(row) ? row[1] : row;
    const role = Array.isArray(row) ? (row[2] || '') : '';
    const title = Array.isArray(row) && row.length >= 4 ? row[3] : raw;
    if (role === 'html') {
      el.insertAdjacentHTML('beforeend', `<div class="k">${esc(label)}</div><div class="v" title="${esc(title ?? raw ?? '-')}">${raw ?? '-'}</div>`);
      continue;
    }
    const cls = role ? ` ${role}-pos` : '';
    el.insertAdjacentHTML('beforeend', `<div class="k">${esc(label)}</div><div class="v${cls}" title="${esc(title ?? raw ?? '-')}">${esc(raw ?? '-')}</div>`);
  }
}
function geometryRows(snapshot) {
  const g = snapshot?.geometry || {};
  const obsType = String(snapshot?.observation?.type || '').toLowerCase();
  const mode = String(snapshot?.plan?.mode || g.mode || '').toUpperCase();
  const rows = [];
  rows.push(['kind', g.kind], ['frame', g.frame], ['target name', g.target_name || displayTarget(snapshot)]);
  const off = actualOffsetArcsecFromGeometry(g);
  const offFrame = g.offset_frame || g.frame || '';
  if (off) {
    rows.push([g.cos_correction ? 'map offset actual' : 'map offset', coordPairText(off, offFrame, 'arcsec')]);
    if (g.cos_correction) rows.push(['offset note', 'x is dLon*cos(lat); raw command dLon is not shown here']);
  }
  const geomFrame = g.frame || '';
  const geomUnit = g.unit || 'deg';
  if (g.target !== undefined) {
    const frame = coordFrame(g.target, g.target_frame || geomFrame);
    const unit = g.target_unit || geomUnit;
    const baseLabel = mode === 'OFF' || mode === 'SKY' ? 'OFF/SKY target' : (obsType.includes('grid') ? 'absolute target' : 'target/ON');
    rows.push([baseLabel, coordPairText(pair(g.target), frame, unit)]);
  }
  if (g.reference !== undefined) {
    const frame = coordFrame(g.reference, g.reference_frame || geomFrame);
    const unit = g.reference_unit || geomUnit;
    const baseLabel = mode === 'ON' ? 'ON/ref.' : 'reference';
    rows.push([baseLabel, coordPairText(pair(g.reference), frame, unit)]);
  }
  if (g.start !== undefined || g.stop !== undefined) {
    const sf = coordFrame(g.start, g.start_frame || geomFrame);
    const stf = coordFrame(g.stop, g.stop_frame || geomFrame);
    rows.push(['scan start', coordPairText(pair(g.start), sf, g.start_unit || geomUnit)], ['scan stop', coordPairText(pair(g.stop), stf, g.stop_unit || geomUnit)]);
  }
  if (g.cos_correction !== undefined) rows.push(['cos correction', g.cos_correction]);
  return rows.filter(r => r[1] !== undefined && r[1] !== null && r[1] !== '');
}
function liveCoordPair(snapshot, frameName) {
  const a = snapshot?.antenna || {};
  const f = String(frameName || '').toLowerCase();
  const candidates = [
    [`encoder_${f}_lon_deg`, `encoder_${f}_lat_deg`],
    [`command_${f}_lon_deg`, `command_${f}_lat_deg`],
    [`${f}_lon_deg`, `${f}_lat_deg`],
    [`${f}_l_deg`, `${f}_b_deg`],
    [`encoder_${f}_l_deg`, `encoder_${f}_b_deg`],
    [`command_${f}_l_deg`, `command_${f}_b_deg`]
  ];
  for (const [kx, ky] of candidates) {
    const x = Number(a[kx]); const y = Number(a[ky]);
    if (Number.isFinite(x) && Number.isFinite(y)) return [x, y];
  }
  return null;
}
function offsetReferenceLatitudeDeg(g, mapCtx=null) {
  const candidates = [g?.reference, g?.target, mapCtx?.center];
  for (const c of candidates) {
    const p = pair(c);
    if (p && Number.isFinite(p[1])) return p[1];
  }
  return null;
}
function actualOffsetArcsecFromGeometry(g, mapCtx=null) {
  const off = pair(g?.offset);
  if (!off) return null;
  const unit = String(g?.offset_unit || g?.unit || 'deg').toLowerCase();
  const scale = unit.includes('arcsec') ? 1.0 : 3600.0;
  let x = off[0] * scale;
  let y = off[1] * scale;
  // In NECST grid/pointing specs with cos_correction=true, offset[0] is the
  // longitude-like command delta.  Display the observer-facing tangent-plane X
  // offset, dLon*cos(lat), so a requested -600 arcsec appears as -600 arcsec.
  if (g?.cos_correction) {
    const lat = offsetReferenceLatitudeDeg(g, mapCtx);
    if (Number.isFinite(lat)) x *= Math.cos(lat * Math.PI / 180.0);
  }
  return [x, y];
}
function plannedOffsetFromGeometry(snapshot) {
  const g = snapshot?.geometry || {};
  return actualOffsetArcsecFromGeometry(g);
}
function angularDeltaDegJS(a, b) {
  let d = Number(a) - Number(b);
  if (!Number.isFinite(d)) return NaN;
  d = ((d + 180.0) % 360.0 + 360.0) % 360.0 - 180.0;
  return d;
}
function skyOffsetArcsecFromCenter(target, center) {
  const t = pair(target), c = pair(center);
  if (!t || !c) return null;
  const dx = angularDeltaDegJS(t[0], c[0]) * Math.cos(c[1] * Math.PI / 180.0) * 3600.0;
  const dy = (t[1] - c[1]) * 3600.0;
  return [dx, dy];
}
function sameSkyFrame(a, b) {
  const fa = String(coordFrame(a) || '').toLowerCase();
  const fb = String(coordFrame(b) || '').toLowerCase();
  return !fa || !fb || fa === fb || (frameLooksRadec(fa) && frameLooksRadec(fb)) || (frameLooksGalactic(fa) && frameLooksGalactic(fb));
}
function firstNumeric(obj, paths) {
  const v = nestedGet(obj, paths);
  const n = Number(v);
  return Number.isFinite(n) ? n : null;
}
function temperatureCFromAny(value, options={}) {
  if (value === null || value === undefined || value === '') return null;
  const n = Number(value);
  if (!Number.isFinite(n)) return null;
  const keyHint = String(options.keyHint || '').toLowerCase();
  const kelvin = options.unit === 'K' || /_k$|temperature_k|in_temperature_k/.test(keyHint);
  // A WeatherMsg field that was never filled often arrives as 0.0.
  // For Kelvin fields, <=100 K is not a plausible ambient value and is
  // treated as missing rather than displayed as -273.1 C or 0.0 C.
  if (kelvin) return n > 100 ? n - 273.15 : null;
  if (options.missingZero && Math.abs(n) < 1e-12) return null;
  // Backward-compatible heuristic for legacy snapshots without explicit units.
  if (n > 170) return n - 273.15;
  return n;
}
function firstPresent(obj, keys) {
  if (!obj || typeof obj !== 'object') return {value: null, key: ''};
  for (const key of keys) {
    if (obj[key] !== undefined && obj[key] !== null && obj[key] !== '') return {value: obj[key], key};
  }
  return {value: null, key: ''};
}
function temperatureCFromKeys(obj, keys, options={}) {
  const got = firstPresent(obj, keys);
  return temperatureCFromAny(got.value, {...options, keyHint: got.key});
}
function humidityPercentFromAny(value) {
  if (value === null || value === undefined || value === '') return null;
  const n = Number(value);
  if (!Number.isFinite(n)) return null;
  // NECST WeatherMsg humidity is defined as a 0--1 fraction.  Some older
  // snapshots used *_percent names while still carrying the same fraction.
  if (n >= 0 && n <= 1.000001) return n * 100.0;
  return n;
}
function weatherRowsForKey(snapshot, key, label) {
  const w = snapshot?.weather || {};
  const base = w[key] || {};
  const rows = [];
  const prefix = label === 'out' ? 'out' : label;
  const temp = temperatureCFromKeys(base, ['temperature_c','temperature_degC','temperature_k','temperature']);
  const hum = humidityPercentFromAny(base.humidity ?? base.relative_humidity ?? base.humidity_percent ?? base.relative_humidity_percent);
  const pres = Number(base.pressure_hpa ?? base.pressure_mbar ?? base.pressure);
  const wind = Number(base.wind_speed_mps ?? base.wind_speed);
  const wdir = Number(base.wind_direction_deg ?? base.wind_direction);
  if (temp !== null) rows.push([`${prefix} temp.`, `${temp.toFixed(1)} °C`, '']);
  if (hum !== null) rows.push([`${prefix} humid.`, `${hum.toFixed(0)} %`, '']);
  if (Number.isFinite(pres)) rows.push([`${prefix} press.`, `${pres.toFixed(1)} hPa`, '']);
  // If a site has no wind sensor, WeatherMsg defaults commonly appear as 0/0.
  // Show that as missing rather than as a real direction.  Real non-zero wind
  // still displays normally.
  if (Number.isFinite(wind) && Math.abs(wind) > 1e-12) {
    rows.push([`${prefix} wind`, Number.isFinite(wdir) ? `${wind.toFixed(1)} m/s @ ${wdir.toFixed(0)}°` : `${wind.toFixed(1)} m/s`, '']);
  } else if (Number.isFinite(wind) || Number.isFinite(wdir)) {
    rows.push([`${prefix} wind`, '-', 'muted']);
  }
  return rows;
}
function optionalWeatherRows(snapshot) {
  const rows = [];
  rows.push(...weatherRowsForKey(snapshot, 'out', 'out'));
  rows.push(...weatherRowsForKey(snapshot, 'in', 'in'));
  if (rows.length) return rows;
  const env = snapshot || {};
  const tempRaw = firstNumeric(env, [['weather','temperature_c'], ['weather','temperature_degC'], ['weather','temperature_k'], ['weather','temperature'], ['environment','temperature_c'], ['environment','temperature_degC'], ['site','temperature_c']]);
  const temp = temperatureCFromAny(tempRaw);
  const inTempRaw = firstNumeric(env, [['weather','in_temperature_c'], ['weather','in_temperature_degC'], ['weather','in_temperature_k'], ['weather','in_temperature'], ['environment','in_temperature_c'], ['environment','in_temperature_degC'], ['site','in_temperature_c']]);
  const inTemp = temperatureCFromAny(inTempRaw, {missingZero: true});
  const hum = humidityPercentFromAny(firstNumeric(env, [['weather','humidity'], ['weather','relative_humidity'], ['weather','humidity_percent'], ['weather','relative_humidity_percent'], ['environment','humidity'], ['environment','relative_humidity'], ['environment','humidity_percent'], ['environment','relative_humidity_percent'], ['site','humidity'], ['site','humidity_percent']]));
  const pres = firstNumeric(env, [['weather','pressure_hpa'], ['weather','pressure_mbar'], ['environment','pressure_hpa'], ['environment','pressure_mbar'], ['site','pressure_hpa']]);
  if (temp !== null) rows.push(['out temp.', `${temp.toFixed(1)} °C`, '']);
  if (inTemp !== null) rows.push(['in temp.', `${inTemp.toFixed(1)} °C`, 'important']);
  if (hum !== null) rows.push(['out humid.', `${hum.toFixed(0)} %`, '']);
  if (pres !== null) rows.push(['out press.', `${pres.toFixed(1)} hPa`, '']);
  return rows;
}
function isOtfScanBlock(snapshot) {
  const obsType = String(snapshot?.observation?.type || '').toLowerCase();
  const act = snapshot?.activity || {};
  const plan = snapshot?.plan || {};
  const geom = snapshot?.geometry || {};
  const drive = String(act.drive_kind || plan.drive_kind || '').toLowerCase();
  const kind = String(geom.kind || '').toLowerCase();
  return obsType === 'otf' && (drive === 'scan_block' || kind === 'scan_block');
}
function trackingExpected(snapshot) {
  const act = snapshot?.activity || {};
  if (act.live_motion_active === false) return false;
  const stage = String(act.motion_stage || act.control_section_kind || '').toLowerCase();
  const phase = String(act.phase || snapshot?.plan?.mode || '').toUpperCase();
  if (phase !== 'ON') return false;
  // In scan_block OTF, progress.integration() intentionally spans the whole
  // block so that data/metadata bookkeeping stays active from initial standby
  // through final sections.  Therefore data_state=integrating is not a promise
  // that the antenna is already on a science line.  The official tracking check
  // is meaningful for the observer warning only during the actual line section.
  if (isOtfScanBlock(snapshot)) return stage === 'line';
  const dataState = String(act.data_state || '').toLowerCase();
  return stage === 'tracking' || stage === 'line' || stage === 'scanning' || dataState === 'integrating';
}
function trackingProblem(snapshot) {
  const a = snapshot?.antenna || {};
  if (!trackingExpected(snapshot)) return null;
  if (!a.tracking_status_available) return 'Tracking status is unavailable while ON line/tracking is expected.';
  if (!a.tracking_ok) {
    const err = degToArcsec(a.tracking_error_deg);
    const age = Number(a.tracking_status_age_sec);
    const errText = Number.isFinite(err) ? `${err.toFixed(1)} arcsec` : 'unknown error';
    const ageText = Number.isFinite(age) ? `, age ${age.toFixed(1)} s` : '';
    return `Tracking is NOT OK during ON ${String(snapshot?.activity?.motion_stage || 'tracking')}: ${errText}${ageText}.`;
  }
  return null;
}
function officialTrackingRows(a, snapshot=null) {
  const expected = trackingExpected(snapshot);
  if (!a || !a.tracking_status_available) {
    return [
      ['Tracking status', expected ? 'unavailable while required' : 'unavailable', expected ? 'warning' : 'muted'],
      ['Tracking error', '-', expected ? 'warning' : 'muted']
    ];
  }
  const err = degToArcsec(a.tracking_error_deg);
  const age = Number(a.tracking_status_age_sec);
  const ok = !!a.tracking_ok;
  const ageText = Number.isFinite(age) ? `, age ${age.toFixed(1)} s` : '';
  const warn = trackingProblem(snapshot);
  if (ok) {
    return [
      ['Tracking status', `OK${ageText}`, 'ok'],
      ['Tracking error', arcsecText(err), 'ok']
    ];
  }
  if (!expected) {
    return [
      ['Tracking status', `not OK${ageText} (not required now)`, 'muted'],
      ['Tracking error', arcsecText(err), 'muted']
    ];
  }
  const rows = [
    ['Tracking status', `not OK${ageText}`, 'warning'],
    ['Tracking error', arcsecText(err), 'warning']
  ];
  if (warn) rows.push(['Tracking warning', warn, 'warning']);
  return rows;
}
function secText(v) {
  const n = Number(v);
  return Number.isFinite(n) ? `${n.toFixed(1)} s` : '-';
}
function ageSinceUnix(unix, serverTimeUnix=null) {
  const t = Number(unix);
  const now = Number(serverTimeUnix);
  if (!Number.isFinite(t) || !Number.isFinite(now)) return null;
  return Math.max(0, now - t);
}
function ageRole(age, warn=2.5, critical=8.0) {
  const n = Number(age);
  if (!Number.isFinite(n)) return 'muted';
  if (n >= critical) return 'critical';
  if (n >= warn) return 'warning';
  return 'ok';
}
function boolText(v, yes='yes', no='no') { return v ? yes : no; }
function shortUidText(v) {
  const s = usableText(v);
  if (!s) return '-';
  return s.length > 30 ? `${s.slice(0, 13)}…${s.slice(-12)}` : s;
}
function fractionPercentText(v) {
  const n = Number(v);
  return Number.isFinite(n) ? `${(100.0 * Math.max(0, Math.min(1, n))).toFixed(1)} %` : '-';
}
function signedArcsecText(deg) {
  const n = Number(deg);
  if (!Number.isFinite(n)) return '-';
  const a = n * 3600.0;
  return `${a >= 0 ? '+' : ''}${a.toFixed(1)} arcsec`;
}
function roleFromBoolOk(ok, available=true) {
  if (!available) return 'muted';
  return ok ? 'ok' : 'warning';
}
function commandQueueRows(snapshot, serverTimeUnix=null) {
  const q = snapshot?.antenna_command_queue || {};
  if (!q || !Object.keys(q).length) return [['status', 'not reported', 'muted'], ['source', 'AntennaCommandQueueStatus unavailable', 'muted']];
  const active = !!q.active;
  const gap = Number(q.publish_gap_sec);
  const tail = Number(q.tail_lead_sec);
  const head = Number(q.head_lead_sec);
  const qlen = Number(q.queue_length);
  const statusRole = q.guard_latched ? 'warning' : (active ? 'ok' : 'muted');
  const gapRole = Number.isFinite(gap) ? ageRole(gap, 1.5, 5.0) : 'muted';
  const leadText = `${secText(head)} / ${secText(tail)}`;
  const leadRole = active && Number.isFinite(tail) && tail < 0.2 ? 'warning' : (active ? 'ok' : 'muted');
  const age = ageSinceUnix(q.publish_time_unix, serverTimeUnix);
  const rows = [
    ['status', active ? 'active' : 'inactive', statusRole],
    ['queue length', Number.isFinite(qlen) ? String(qlen) : '-', active && qlen <= 0 ? 'warning' : ''],
    ['head/tail lead', leadText, leadRole],
    ['publish gap', secText(gap), gapRole],
    ['buffer config', `offset ${secText(q.command_offset_sec)}, max ${secText(q.max_buffer_sec)}`, ''],
    ['generator', q.generator_exhausted ? 'exhausted' : 'running/available', q.generator_exhausted ? 'muted' : 'ok'],
    ['guard', q.guard_latched ? 'latched' : 'clear', q.guard_latched ? 'warning' : 'ok'],
    ['status age', secText(age), ageRole(age, 3.0, 10.0)]
  ];
  if (!isBlank(q.mode)) rows.splice(1, 0, ['mode', q.mode, '']);
  if (!isBlank(q.reason)) rows.push(['reason', q.reason, q.guard_latched ? 'warning' : 'muted']);
  return rows;
}

function shortPathText(v, maxLen=38) {
  const s = String(v ?? '');
  if (!s) return '-';
  if (s.length <= maxLen) return s;
  const parts = s.split('/').filter(Boolean);
  if (parts.length >= 2) {
    const tail = parts.slice(-2).join('/');
    if (tail.length <= maxLen - 2) return '…/' + tail;
  }
  const head = Math.max(6, Math.floor((maxLen - 1) / 3));
  const tail = Math.max(10, maxLen - head - 1);
  return s.slice(0, head) + '…' + s.slice(-tail);
}
function compactSpectrometerTime(v) {
  const s = String(v ?? '');
  if (!s) return '-';
  const m = s.match(/T(\d\d:\d\d:\d\d)(.*)$/);
  if (m) return `${m[1]}${m[2] || ''}`;
  return s.length > 20 ? shortPathText(s, 24) : s;
}

function spectrometerIrigbRow(sp) {
  const raw = String(sp?.latest_time_spectrometer ?? '').trim();
  if (!raw) return ['IRIG-B', 'NO TIMESTAMP', 'critical'];
  return raw.endsWith('GPS') ? ['IRIG-B', 'GPS OK', 'ok'] : ['IRIG-B', 'NO GPS', 'critical'];
}
function chopperRow(snapshot, serverTimeUnix=null) {
  const ch = snapshot?.chopper || {};
  if (!ch || !Object.keys(ch).length) return ['chopper', 'not reported', 'muted'];
  const stateRaw = String(ch.state ?? '').trim().toLowerCase();
  const state = stateRaw || (ch.insert === true ? 'in' : (ch.insert === false ? 'out' : 'unknown'));
  const pos = Number(ch.position);
  const age = ageSinceUnix(ch.time_unix, serverTimeUnix);
  const text = `${state.toUpperCase()}${Number.isFinite(pos) ? ` / pos ${pos}` : ''}${Number.isFinite(age) ? ` / ${secText(age)}` : ''}`;
  return ['chopper', text, state === 'unknown' ? 'warning' : 'important'];
}

function spectrometerRows(snapshot, serverTimeUnix=null) {
  const sp = snapshot?.spectrometer || {};
  if (!sp || !Object.keys(sp).length) {
    return [['status', 'not reported', 'muted'], ['source', 'SpectrometerStatus unavailable', 'muted']];
  }
  const valid = !!sp.valid;
  const acquiring = !!sp.acquiring;
  const recording = !!sp.recorder_active;
  const saving = !!sp.saving_enabled;
  const dumpAge = Number(sp.last_dump_age_sec);
  const pubAge = ageSinceUnix(sp.publish_time_unix, serverTimeUnix);
  const missing = Number(sp.missing_board_count);
  const dumpRole = Number.isFinite(dumpAge) ? ageRole(dumpAge, 1.5, 5.0) : 'muted';
  const rows = [
    ['dump', acquiring ? `recent (${secText(dumpAge)})` : `idle/stale (${secText(dumpAge)})`, valid && acquiring ? dumpRole : (valid ? 'warning' : 'muted')],
    ['rec/save', `${recording ? 'active' : 'off'} / ${saving ? 'allowed' : 'blocked'}`, recording && saving ? 'ok' : (valid ? 'warning' : 'muted')],
    ['streams', `${val(sp.n_streams)} str / ${val(sp.n_boards)} boards`, ''],
    ['missing', Number.isFinite(missing) ? String(missing) : '-', Number.isFinite(missing) && missing > 0 ? 'warning' : 'ok'],
    ['meta', [sp.metadata_position, sp.metadata_id].filter(x => !isBlank(x)).join(' / ') || '-', 'important'],
    ['line', isBlank(sp.line_index) || Number(sp.line_index) < 0 ? '-' : String(sp.line_index), ''],
    ['ch', `TP ${val(sp.tp_range_start)}:${val(sp.tp_range_stop)}; q ${val(sp.qlook_ch_start)}:${val(sp.qlook_ch_stop)}`, ''],
    ['age', secText(pubAge), ageRole(pubAge, 3.0, 10.0)]
  ];
  rows.splice(2, 0, spectrometerIrigbRow(sp));
  if (!isBlank(sp.latest_time_spectrometer)) rows.splice(3, 0, ['clock', compactSpectrometerTime(sp.latest_time_spectrometer), 'muted']);
  if (!isBlank(sp.warning)) rows.push(['warning', sp.warning, 'warning']);
  return rows;
}
function systemTraceRows(snapshot, serverTimeUnix=null) {
  const a = snapshot?.activity || {};
  const ant = snapshot?.antenna || {};
  const q = snapshot?.antenna_command_queue || {};
  const sp = snapshot?.spectrometer || {};
  const sectionAge = ageSinceUnix(a.control_section_publish_time_unix, serverTimeUnix);
  const pointingAge = ageSinceUnix(ant.tracking_status_time_unix, serverTimeUnix);
  const queueAge = ageSinceUnix(q.publish_time_unix, serverTimeUnix);
  const specAge = ageSinceUnix(sp.publish_time_unix, serverTimeUnix);
  const frac = a.control_section_fraction;
  const liveMode = snapshot?.live?.spin_mode || 'file-only/no-ros';
  const liveRole = snapshot?.live?.spin_mode === 'background-executor' ? 'ok' : 'warn';
  const sectionBasis = a.control_status_basis || 'fallback/unknown';
  const sectionFresh = a.control_section_fresh === false ? 'stale' : 'fresh/unknown';
  const sectionFreshRole = a.control_section_fresh === false ? 'warn' : 'ok';
  const sectionId = shortUidText(a.control_section_uid);
  const planSeq = `plan ${val(a.control_section_plan_index)} / seq ${val(a.control_section_sequence_index)}`;
  const durationText = a.control_section_duration_sec !== undefined ? secText(a.control_section_duration_sec) : '-';
  const progressText = fractionPercentText(frac);
  const pointingSource = ant.pointing_basis || (ant.tracking_status_available ? 'legacy tracking' : 'none');
  const ageText = `sec ${secText(sectionAge)} / point ${secText(pointingAge)} / queue ${secText(queueAge)} / spec ${secText(specAge)}`;
  const ages = [sectionAge, pointingAge, queueAge, specAge].filter(x => Number.isFinite(Number(x))).map(Number);
  const maxAge = ages.length ? Math.max(...ages) : null;
  return [
    ['ROS/cache', liveMode, liveRole],
    ['section', `${sectionBasis}; ${sectionFresh}`, sectionFreshRole],
    ['sec id', sectionId, 'muted'],
    ['sec index', planSeq, 'muted'],
    ['dur/prog', `${durationText} / ${progressText}`, Number.isFinite(Number(frac)) ? 'important' : 'muted'],
    ['ages', ageText, ageRole(maxAge, 2.0, 5.0)],
    ['pointing', pointingSource, ant.tracking_status_available ? 'ok' : 'muted']
  ];
}
function positionRows(snapshot, psummary=null, serverTimeUnix=null) {
  const a = snapshot?.antenna || {}; const g = snapshot?.geometry || {};
  const frame = g.offset_frame || g.frame || '';
  const off = plannedOffsetFromGeometry(snapshot);
  const phase = String(snapshot?.activity?.phase || snapshot?.plan?.mode || '').toUpperCase();
  const isCal = phase && phase !== 'ON';
  const utcUnix = Number(snapshot?.time?.updated_at_unix ?? serverTimeUnix);
  const radec = targetRaDecPair(snapshot);
  const gal = targetGalPair(snapshot);
  const rows = [
    ['Encoder Az/El', azElText(a.encoder_lon_deg, a.encoder_lat_deg, a.encoder_frame), 'important'],
    ...(a.az_unwrap_enabled ? [['Az unwrap', azUnwrapBadgeHtml(a), 'html']] : []),
    ['Command Az/El', a.command_valid === true ? azElText(a.command_lon_deg, a.command_lat_deg, a.command_frame) : '-', a.command_valid === true ? '' : 'muted'],
    ...officialTrackingRows(a, snapshot),
    [isCal ? 'calibration now' : (g.cos_correction ? 'map offset actual' : 'map offset'), isCal ? phase : (off ? coordPairText(off, frame, 'arcsec') : '-'), 'important'],
    ['progress item', psummary?.progress || '-', 'important'],
    timeSyncUtcRow(snapshot, utcUnix, serverTimeUnix),
    ['LST', lstDisplayText(snapshot), ''],
    ['Target RA, Dec', radec ? radecText(radec, 'J2000') : '-', ''],
    ['Target L, B', gal ? galText(gal, 'galactic') : '-', '']
  ];
  return rows;
}
function activityRows(snapshot, serverTimeUnix=null) {
  const a = snapshot?.activity || {};
  const d = snapshot?.data || {};
  const g = snapshot?.geometry || {};
  const liveIdle = a.live_motion_active === false;
  const rows = [
    ['phase', liveIdle ? 'IDLE' : a.phase],
    ['drive', liveIdle ? 'idle' : a.drive_kind],
    ['motion', liveIdle ? 'idle' : (a.motion_stage || a.control_section_kind)],
    ['data', a.data_state]
  ];
  if (snapshot?.chopper && Object.keys(snapshot.chopper).length) rows.push(chopperRow(snapshot, serverTimeUnix));
  if (!isBlank(a.control_id)) rows.push(['control id', a.control_id]);
  if (!isBlank(g.current_line_index0) && !isBlank(g.line_total)) rows.push(['control line', `${Number(g.current_line_index0)+1}/${g.line_total}`]);
  if (!isBlank(a.location_context)) rows.push(['location', a.location_context]);
  if (!isBlank(a.description)) rows.push(['description', a.description]);
  const hasExpected = !isBlank(d.expected_metadata_position) || !isBlank(d.expected_metadata_id) || !isBlank(d.expected_metadata_line_index);
  if (hasExpected) {
    if (!isBlank(d.expected_metadata_position)) rows.push(['expected metadata', d.expected_metadata_position, 'important']);
    if (!isBlank(d.expected_metadata_id)) rows.push(['expected id', d.expected_metadata_id]);
    if (!isBlank(d.expected_metadata_line_index)) rows.push(['expected line', d.expected_metadata_line_index]);
  }
  return rows.filter(r => !isBlank(r[1]));
}
function weatherTemperatureRow(base, label) {
  const temp = temperatureCFromKeys(base || {}, ['temperature_c','temperature_degC','temperature_k','temperature'], {missingZero: label === 'in'});
  return temp !== null ? [[`${label} temp.`, `${temp.toFixed(1)} °C`, label === 'in' ? 'important' : '']] : [];
}
function environmentRows(snapshot) {
  const rows = [];
  const w = snapshot?.weather || {};
  rows.push(...weatherRowsForKey(snapshot, 'out', 'out'));
  let inRows = weatherTemperatureRow(w.in || {}, 'in');
  if (!inRows.length) {
    inRows = weatherTemperatureRow({
      temperature_c: w.out?.in_temperature_c ?? w.out?.in_temperature_degC,
      temperature_k: w.out?.in_temperature_k ?? w.out?.in_temperature,
    }, 'in');
  }
  if (inRows.length) rows.push(...inRows);
  else if (rows.length || w.out || w.in) rows.push(['in temp.', '-', 'muted']);
  if (!rows.length) {
    rows.push(...optionalWeatherRows(snapshot));
  }
  if (!rows.length) rows.push(['status', 'weather not reported']);
  return rows;
}
function geomOf(item) { return item && typeof item.geometry === 'object' && item.geometry ? item.geometry : {}; }
function geomContext(g) {
  const out = {};
  for (const key of ['target_name','target','reference','offset','offset_unit','offset_frame','mode','frame','unit','cos_correction']) if (g && g[key] !== undefined) out[key] = g[key];
  return out;
}
function flattenItems(plan) {
  const raw = Array.isArray(plan?.items) ? plan.items : [];
  const out = [];
  for (const item of raw) {
    if (!item || typeof item !== 'object') continue;
    out.push(item);
    const g = geomOf(item);
    if ((g.kind === 'scan_block' || g.kind === 'scan_block_line') && Array.isArray(g.lines)) {
      for (const line of g.lines) {
        if (!line || typeof line !== 'object') continue;
        const child = {...item, geometry: {...geomContext(g), ...line, kind: line.kind || 'scan_block_line', frame: line.frame || g.frame, unit: line.unit || g.unit}, _parent_item_uid: item.item_uid};
        child.item_uid = `${item.item_uid || 'scan_block'}:line:${line.line_index0 ?? out.length}`;
        if (child.index0 === undefined && item.index0 !== undefined) child.index0 = item.index0;
        out.push(child);
      }
    }
  }
  return out;
}
function idxRange(obj) {
  const p = obj || {};
  const s = Number(p.index0); if (!Number.isFinite(s)) return null;
  const e0 = p.index0_end === undefined || p.index0_end === null ? s : Number(p.index0_end);
  const e = Number.isFinite(e0) ? e0 : s;
  return [Math.min(s,e), Math.max(s,e)];
}
function inRange(item, r) { const ir = idxRange(item); return ir && r && ir[0] <= r[1] && ir[1] >= r[0]; }
function doneRanges(events) { return (events||[]).filter(e=>e.event==='plan_item_finished').map(idxRange).filter(Boolean); }
function intOrNull(v) {
  if (v === undefined || v === null || v === '') return null;
  const n = Number(v);
  return Number.isFinite(n) ? Math.trunc(n) : null;
}
function liveScanLineState(snapshot) {
  const a = snapshot?.activity || {};
  const g = snapshot?.geometry || {};
  const basis = String(a.control_status_basis || '').toLowerCase();
  const active = a.control_section_active === true;
  const fresh = a.control_section_fresh !== false;
  const authoritative = active && fresh && !['', 'idle', 'future-buffered', 'no-current-section'].includes(basis);
  let sectionLine = intOrNull(a.control_section_line_index);
  if (sectionLine === null && authoritative) sectionLine = intOrNull(g.current_line_index0);
  let progressLine = intOrNull(g.progress_line_index0);
  if (progressLine === null && !authoritative) progressLine = intOrNull(g.current_line_index0);
  const kind = String(a.control_section_kind || a.motion_stage || '').toLowerCase();
  const science = a.control_section_science_line === true;
  const lineActive = science || kind === 'line' || kind === 'scanning';
  return {authoritative, basis, kind, hasLine: sectionLine !== null && sectionLine >= 0, lineIndex: sectionLine, progressLineIndex: progressLine, lineActive};
}

function statusFor(item, snapshot, events) {
  const cur = snapshot?.plan?.item_uid; const parent = item._parent_item_uid; const uid = item.item_uid; const cr = idxRange(snapshot?.plan);
  const lifecycle = String(snapshot?.lifecycle?.state || '').toLowerCase();
  const finalState = ['finished','error','aborted'].includes(lifecycle);
  const liveLine = Number(snapshot?.geometry?.current_line_index0);
  const itemLine = Number(item?.geometry?.line_index0 ?? item?.line_index0);
  for (const ev of events || []) if (ev.event === 'plan_item_finished' && (ev.item_uid === uid || ev.item_uid === parent)) return 'done';
  for (const r of doneRanges(events)) if (inRange(item, r)) return 'done';
  const inActiveBlock = !finalState && cur && parent === cur && Number.isFinite(liveLine) && Number.isFinite(itemLine);
  if (inActiveBlock) {
    const state = liveScanLineState(snapshot);
    if (state.authoritative) {
      if (state.hasLine) {
        if (itemLine < state.lineIndex) return 'done';
        if (itemLine === state.lineIndex) return 'current';
        return 'pending';
      }
      if (state.progressLineIndex !== null) {
        if (itemLine < state.progressLineIndex) return 'done';
        return 'pending';
      }
      return 'pending';
    }
    if (itemLine < liveLine) return 'done';
    if (itemLine === liveLine) return 'current';
    return 'pending';
  }
  if (!finalState && ((cur && (uid === cur || parent === cur)) || inRange(item, cr))) return 'current';
  return 'pending';
}
function sx(x, bounds) { return PLOT.left + (x-bounds.xmin) * (PLOT.right-PLOT.left) / Math.max(1e-9, bounds.xmax-bounds.xmin); }
function sy(y, bounds) { return PLOT.bottom - (y-bounds.ymin) * (PLOT.bottom-PLOT.top) / Math.max(1e-9, bounds.ymax-bounds.ymin); }
const PLOT_COLORS = {done:'#5fd48a', current:'#f5b83d', pending:'#6b7380', encoder:'#6db3ff'};
function colorFor(status) { return status === 'done' ? PLOT_COLORS.done : status === 'current' ? PLOT_COLORS.current : PLOT_COLORS.pending; }
// Side information about the last rendered Plan View (sub-title and the rows under the plot).
let planViewMeta = {sub: '', rows: []};
// Recent encoder positions on the current scan line (data coordinates of the map frame).
const encoderTrail = {key: null, pts: []};
function renderPlanView(snapshot, plan, events, serverTimeUnix=null) {
  const items = flattenItems(plan);
  const kinds = new Set(items.map(it=>geomOf(it).kind));
  const obsType = String(snapshot?.observation?.type || '').toLowerCase();
  const plot = document.getElementById('plotview');
  if (!plot) return;
  planViewMeta = {sub: '', rows: []};
  if (obsType === 'allan') {
    plot.innerHTML = renderTimelineSvg(snapshot, items, events);
    schedulePlanPlotResize();
    return;
  }
  if (kinds.has('skydip_elevation') || obsType.includes('sky')) {
    plot.innerHTML = renderSkydipSvg(snapshot, items, events);
    schedulePlanPlotResize();
    return;
  }
  if ([...kinds].some(k => ['scan_line','scan_block_line','point','grid_point'].includes(k))) {
    plot.innerHTML = renderMapSvg(snapshot, items, events, serverTimeUnix);
    schedulePlanPlotResize();
    return;
  }
  planViewMeta = {sub: 'no plottable geometry', rows: []};
  plot.innerHTML = '<div>No plottable geometry yet.</div>';
  plot.style.removeProperty('--plan-plot-render-w');
  plot.style.removeProperty('--plan-plot-render-h');
}
function itemMode(item) { return String(item?.mode || geomOf(item).mode || '').toUpperCase(); }
function pointKind(item) {
  const mode = itemMode(item);
  const role = String(item?.role || '').toLowerCase();
  if (mode && mode !== 'ON') return mode;
  if (role === 'calibration') return 'CAL';
  return mode || 'POINT';
}
function clipPoint(p, b) {
  const x = Math.max(b.xmin, Math.min(b.xmax, p[0]));
  const y = Math.max(b.ymin, Math.min(b.ymax, p[1]));
  return {p:[x,y], clipped: Math.abs(x-p[0])>1e-9 || Math.abs(y-p[1])>1e-9};
}
function equalAspectBounds(xmin, xmax, ymin, ymax) {
  const innerAspect = (PLOT.right - PLOT.left) / Math.max(1e-9, (PLOT.bottom - PLOT.top));
  let cx = (xmin + xmax) / 2, cy = (ymin + ymax) / 2;
  let w = Math.max(1e-6, xmax - xmin), h = Math.max(1e-6, ymax - ymin);
  const dataAspect = w / h;
  if (dataAspect > innerAspect) h = w / innerAspect;
  else w = h * innerAspect;
  return {xmin: cx - w/2, xmax: cx + w/2, ymin: cy - h/2, ymax: cy + h/2};
}
function paddedBounds(scalePts, fallbackPts) {
  const pts = scalePts.length ? scalePts : fallbackPts;
  let xmin=Math.min(...pts.map(p=>p[0])), xmax=Math.max(...pts.map(p=>p[0])), ymin=Math.min(...pts.map(p=>p[1])), ymax=Math.max(...pts.map(p=>p[1]));
  const data = {dataXmin:xmin, dataXmax:xmax, dataYmin:ymin, dataYmax:ymax};
  const unitSpan = Math.max(Math.abs(xmax-xmin), Math.abs(ymax-ymin));
  const minPad = unitSpan <= 1e-9 ? 0.05 : 0.0;
  const dx=Math.max(minPad, 1e-6, (xmax-xmin)*0.08), dy=Math.max(minPad, 1e-6, (ymax-ymin)*0.08);
  return {...equalAspectBounds(xmin-dx, xmax+dx, ymin-dy, ymax+dy), ...data};
}
function projectFraction(a, b, p) {
  if (!a || !b || !p) return null;
  const vx = b[0] - a[0], vy = b[1] - a[1];
  const den = vx*vx + vy*vy;
  if (den <= 1e-18) return null;
  const t = ((p[0] - a[0]) * vx + (p[1] - a[1]) * vy) / den;
  return Math.max(0, Math.min(1, t));
}
function antennaPoint(snapshot, prefix, requiredFrame) {
  const a = snapshot?.antenna || {};
  if (prefix === 'command' && a.command_valid !== true) return null;
  const x = Number(a[`${prefix}_lon_deg`]);
  const y = Number(a[`${prefix}_lat_deg`]);
  const frame = String(a[`${prefix}_frame`] || '').toLowerCase();
  if (!Number.isFinite(x) || !Number.isFinite(y)) return null;
  if (requiredFrame && frame && frame !== String(requiredFrame).toLowerCase()) return null;
  return [x, y];
}
function pointDisplayLabel(row) {
  const raw = String(row.pointLabel || row.mode || '').toUpperCase();
  const repeat = Number(row.visitTotal || 1) > 1 ? `×${row.visitTotal}` : '';
  if (raw === 'ON' || raw === 'POINT') {
    if (row.status === 'current') return repeat ? `ON now ${repeat}` : 'ON now';
    return '';  // Avoid clutter: grid maps can have many ON points.
  }
  if (!raw || raw === '-') return '';
  if (raw === 'HOT') return '';
  if (row.status === 'current') return `${raw} now${repeat}`;
  return `${raw}${repeat}`;
}
function renderPoint(row, b) {
  const clipped = clipPoint(row.a, b);
  const x = sx(clipped.p[0], b), y = sy(clipped.p[1], b);
  const r = row.status === 'current' ? 6 : 4;
  const label = pointDisplayLabel(row);
  const shape = row.mode === 'ON' || row.mode === 'POINT'
    ? `<circle cx="${x}" cy="${y}" r="${r}" fill="${colorFor(row.status)}" stroke="${row.status==='current'?'var(--bg)':'none'}" stroke-width="2"/>`
    : `<path d="M ${x} ${y-r-2} L ${x+r+2} ${y} L ${x} ${y+r+2} L ${x-r-2} ${y} Z" fill="${colorFor(row.status)}" stroke="var(--bg)" stroke-width="1.5"/>`;
  const suffix = clipped.clipped ? ' (outside)' : '';
  const text = label ? `<text x="${Math.min(PLOT.w-135, x+7)}" y="${Math.max(16, y-6)}" font-size="13" font-weight="700">${esc(label + suffix)}</text>` : '';
  return shape + text;
}

function mapCenterContext(items, obsType) {
  if (!(obsType.includes('grid') || obsType.includes('psw'))) return null;
  for (const item of items || []) {
    const g = geomOf(item); const mode = itemMode(item);
    if (String(mode || '').toUpperCase() === 'ON') {
      const center = pair(g.reference) ? g.reference : (pair(g.target) ? g.target : null);
      if (center) return {center, frame:coordFrame(center, g.frame || '')};
    }
  }
  return null;
}
function pointPlotCoordinate(g, mode, obsType, kind, mapCtx=null) {
  const upper = String(mode || '').toUpperCase();
  const offsetMap = obsType.includes('grid') || obsType.includes('psw');
  if (offsetMap && upper === 'HOT') {
    // HOT is taken at the calibration load / OFF-position sequence, but it is
    // not a sky map position needed by observers.  Do not draw it in Plan View.
    return {xy: null, source: 'hidden_hot'};
  }
  if (offsetMap && (upper === 'ON' || kind === 'grid_point')) {
    const off = actualOffsetArcsecFromGeometry(g, mapCtx);
    if (off) return {xy: off, source: 'offset_arcsec'};
  }
  if (offsetMap && upper !== 'ON' && upper !== '') {
    // Absolute OFF/SKY positions are not reference bases.  Convert target minus
    // ON center into the same map-offset plane when both coordinates are in the
    // same sky frame.  This makes a far OFF appear at the proper clipped edge
    // instead of incorrectly at (0,0).
    if (mapCtx?.center && pair(g.target) && sameSkyFrame(g.target, mapCtx.center)) {
      const offAbs = skyOffsetArcsecFromCenter(g.target, mapCtx.center);
      if (offAbs) return {xy: offAbs, source: 'absolute_target_offset_arcsec'};
    }
    if (pair(g.offset)) {
      const off = actualOffsetArcsecFromGeometry(g, mapCtx);
      if (off) return {xy: off, source: 'offset_arcsec'};
    }
    return {xy: [1.0e9, 0.0], source: 'external_reference'};
  }
  const target = pair(g.target);
  if (target) return {xy: target, source: 'target'};
  const ref = pair(g.reference);
  if (ref) return {xy: ref, source: 'reference'};
  const off = pair(g.offset);
  if (off) return {xy: off, source: 'offset'};
  return {xy: null, source: ''};
}
function collectMapRows(snapshot, items, events) {
  const rows=[]; const allPts=[]; const boundsPts=[];
  const obsType = String(snapshot?.observation?.type || '').toLowerCase();
  const mapCtx = mapCenterContext(items, obsType);
  for (const item of items) {
    const g = geomOf(item); const k=g.kind; const mode = itemMode(item);
    const status = statusFor(item,snapshot,events);
    if (k === 'scan_line' || k === 'scan_block_line') {
      const a=pair(g.start), b=pair(g.stop);
      if (a&&b) {
        rows.push({item,a,b,status,mode:mode || 'ON',kind:k,lineIndex:g.line_index0,frame:g.frame,unit:g.unit,coordSource:'line'});
        allPts.push(a,b);
        if ((mode || 'ON') === 'ON') boundsPts.push(a,b);
      }
    }
    if (k === 'point' || k === 'grid_point') {
      const plotted = pointPlotCoordinate(g, mode, obsType, k, mapCtx);
      const xy = plotted.xy;
      if (xy) {
        const pointLabel = pointKind(item);
        rows.push({item,a:xy,b:null,status,mode:mode || pointLabel,kind:k,pointLabel,frame:g.frame,unit:g.unit,coordSource:plotted.source});
        allPts.push(xy);
        if ((mode || '').toUpperCase() === 'ON' || k === 'grid_point') boundsPts.push(xy);
      }
    }
  }
  return {rows, allPts, boundsPts};
}
function lineRowsFrom(rows) {
  let lineRows = rows.filter(r => r.b && (r.mode === 'ON' || r.mode === ''));
  if (!lineRows.length) lineRows = rows.filter(r => r.b);
  lineRows.sort((a,b)=>(Number(a.lineIndex ?? 0)-Number(b.lineIndex ?? 0)));
  return lineRows;
}
function lineSummary(rows) {
  const lineRows = lineRowsFrom(rows);
  const currentRow = lineRows.find(r => r.status === 'current') || null;
  const currentNo = currentRow ? lineRows.indexOf(currentRow) + 1 : null;
  return {lineRows, currentRow, currentNo, done: lineRows.filter(r=>r.status==='done').length, current: lineRows.filter(r=>r.status==='current').length, remaining: lineRows.filter(r=>r.status==='pending').length, total: lineRows.length};
}
function pointCounts(rows) {
  return {done: rows.filter(r=>r.status==='done').length, current: rows.filter(r=>r.status==='current').length, remaining: rows.filter(r=>r.status==='pending').length, total: rows.length, currentNo: rows.findIndex(r=>r.status==='current') + 1};
}
function pointKey(row) {
  const x = Number(row.a?.[0]), y = Number(row.a?.[1]);
  const mode = String(row.mode || row.pointLabel || '').toUpperCase();
  const src = row.coordSource || '';
  return `${mode}|${src}|${Number.isFinite(x)?x.toFixed(8):'x'}|${Number.isFinite(y)?y.toFixed(8):'y'}`;
}
function aggregatePointRows(pointRows) {
  const groups = new Map();
  for (const row of pointRows) {
    const key = pointKey(row);
    if (!groups.has(key)) groups.set(key, {...row, visitTotal:0, visitDone:0, visitCurrent:0, visitPending:0});
    const g = groups.get(key);
    g.visitTotal += 1;
    if (row.status === 'current') g.visitCurrent += 1;
    else if (row.status === 'done') g.visitDone += 1;
    else g.visitPending += 1;
    // Aggregate color policy for repeated visits at one physical position:
    // orange=current now; green=visited at least once; gray=not yet visited.
    if (g.visitCurrent > 0) g.status = 'current';
    else if (g.visitDone > 0) g.status = 'done';
    else g.status = 'pending';
  }
  return Array.from(groups.values());
}
function uniquePointCount(pointRows) { return aggregatePointRows(pointRows).length; }
function visitPassText(counts, uniqueCount) {
  if (!uniqueCount || uniqueCount <= 0 || counts.total <= uniqueCount) return '';
  const passes = counts.total / uniqueCount;
  const currentOrdinal = Math.max(1, counts.done + Math.max(1, counts.current));
  const currentPass = Math.min(Math.ceil(currentOrdinal / uniqueCount), Math.ceil(passes));
  const passText = Number.isInteger(passes) ? String(passes) : passes.toFixed(1);
  return `; map points=${uniqueCount}; pass≈${currentPass}/${passText}`;
}
function rowsForDrawing(rows) {
  const lineRows = rows.filter(r => r.b);
  const pointRows = rows.filter(r => !r.b);
  return lineRows.concat(aggregatePointRows(pointRows));
}
function gridSequencePath(pointRows, b) {
  const on = pointRows.filter(r => String(r.mode || r.pointLabel || '').toUpperCase()==='ON' || r.kind === 'grid_point');
  if (on.length < 2) return '';
  const pts = on.map(r => `${sx(r.a[0],b)},${sy(r.a[1],b)}`).join(' ');
  return `<polyline points="${pts}" fill="none" stroke="var(--muted)" stroke-width="1.3" opacity="0.45" stroke-dasharray="4 3"/>`;
}
function pointSequencePath(pointRows, b) {
  // Visiting order for plain point-by-point plans (e.g. optical pointing).
  // Kept subtle: the traveled (done) part is a muted green tying it to the
  // "done" dot color; the remaining part is faint neutral. Both are solid
  // (no dash), so neither is mistaken for axisDecorations' dashed "3 3"
  // zero-reference line even where the color is similar.
  if (pointRows.length < 2) return '';
  let out = '';
  for (let i = 0; i < pointRows.length - 1; i++) {
    const p1 = pointRows[i], p2 = pointRows[i + 1];
    const x1 = sx(p1.a[0], b), y1 = sy(p1.a[1], b);
    const x2 = sx(p2.a[0], b), y2 = sy(p2.a[1], b);
    const traveled = p1.status === 'done' && p2.status !== 'pending';
    const stroke = traveled ? PLOT_COLORS.done : 'var(--muted)';
    const opacity = traveled ? 0.45 : 0.25;
    out += `<line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" stroke="${stroke}" stroke-width="1.2" opacity="${opacity}"/>`;
  }
  return out;
}
function scheduleStep(plan) {
  if (Number.isInteger(plan?.index0) && Number.isInteger(plan?.total) && plan.total > 0) {
    const end = Number.isInteger(plan?.index0_end) && plan.index0_end >= plan.index0 ? plan.index0_end : plan.index0;
    return end > plan.index0 ? `${plan.index0+1}-${end+1}/${plan.total}` : `${plan.index0+1}/${plan.total}`;
  }
  return '-';
}
function observerPlanSummary(snapshot, plan, events) {
  const obsType = String(snapshot?.observation?.type || '').toLowerCase();
  const rows = collectMapRows(snapshot, flattenItems(plan), events).rows;
  const ls = lineSummary(rows);
  const p = snapshot?.plan || {};
  const geom = snapshot?.geometry || {};
  const pointRows = rows.filter(r => !r.b);
  const onPointRows = pointRows.filter(r => String(r.mode || r.pointLabel || '').toUpperCase() === 'ON' || r.kind === 'grid_point');
  const currentMode = p.mode ?? snapshot?.activity?.phase ?? '-';
  let progress = `step ${scheduleStep(p)}`;
  let basis = 'schedule item';
  let current = currentMode;
  let completed = '-';
  let remaining = '-';
  let total = '-';
  if (ls.total) {
    progress = `OTF line ${ls.currentNo ?? '-'}/${ls.total}`;
    basis = 'ON scan line'; completed = ls.done; remaining = ls.remaining; total = ls.total; current = 'scan line';
  } else if (obsType === 'allan') {
    const c = pointCounts(flattenItems(plan).map(item => ({status: statusFor(item, snapshot, events)})));
    const text = integrationText(snapshot);
    progress = `Allan ${scheduleStep(p)}${text ? ` ${text}` : ''}`;
    completed = c.done; remaining = c.remaining; total = c.total;
  } else if (obsType.includes('sky')) {
    const sky = skydipRowsFrom(snapshot, flattenItems(plan), events);
    const c = pointCounts(sky);
    let skyNo = c.currentNo;
    if (!skyNo && Number.isInteger(p.index0)) skyNo = p.index0 + 1;
    progress = `Skydip step ${skyNo || '-'}/${c.total || '-'}`;
    basis = 'elevation step'; completed = c.done; remaining = c.remaining; total = c.total; current = 'elevation';
  } else if (obsType.includes('grid')) {
    const c = pointCounts(onPointRows.length ? onPointRows : pointRows);
    progress = `Grid ON ${c.currentNo || c.done}/${c.total || '-'}`;
    basis = 'ON grid point'; completed = c.done; remaining = c.remaining; total = c.total; current = currentMode;
  } else if (obsType.includes('psw')) {
    const c = pointCounts(onPointRows.length ? onPointRows : pointRows);
    progress = `PSW ON ${c.currentNo || c.done}/${c.total || '-'}`;
    basis = 'ON target visit'; completed = c.done; remaining = c.remaining; total = c.total; current = currentMode;
  }
  return {progress, basis, current, completed, remaining, total, schedule_step: scheduleStep(p), mode: p.mode ?? '-', role: p.role ?? '-', target: displayTarget(snapshot), label: p.label ?? '-'};
}
function projectionOnLine(a, b, p, bounds) {
  if (!a || !b || !p) return null;
  const vx = b[0] - a[0], vy = b[1] - a[1];
  const den = vx*vx + vy*vy;
  if (den <= 1e-18) return null;
  const t = ((p[0] - a[0]) * vx + (p[1] - a[1]) * vy) / den;
  const cx = a[0] + t*vx, cy = a[1] + t*vy;
  const dist = Math.hypot(p[0]-cx, p[1]-cy);
  const lineLen = Math.sqrt(den);
  const mapScale = Math.max(Math.abs(bounds.xmax-bounds.xmin), Math.abs(bounds.ymax-bounds.ymin), 1e-9);
  const reliable = t >= -0.08 && t <= 1.08 && dist <= Math.max(0.18*lineLen, 0.025*mapScale);
  return {t: Math.max(0, Math.min(1, t)), rawT: t, dist, reliable};
}
function pointInsideBounds(p, bounds, margin=0.02) {
  if (!p) return false;
  const dx = (bounds.xmax-bounds.xmin)*margin, dy = (bounds.ymax-bounds.ymin)*margin;
  return p[0] >= bounds.xmin-dx && p[0] <= bounds.xmax+dx && p[1] >= bounds.ymin-dy && p[1] <= bounds.ymax+dy;
}
function median(xs) {
  const a = xs.filter(x=>Number.isFinite(x) && x > 0).sort((a,b)=>a-b);
  if (!a.length) return null;
  const m = Math.floor(a.length/2);
  return a.length % 2 ? a[m] : 0.5*(a[m-1]+a[m]);
}
const lineMotionClock = {key:null, start:null, source:null};
function lineMotionKey(snapshot, row) {
  const rec = snapshot?.observation?.record_name || '';
  const uid = snapshot?.plan?.item_uid || row?.item?.item_uid || '';
  const line = snapshot?.geometry?.current_line_index0 ?? row?.lineIndex ?? '';
  const id = snapshot?.data?.expected_metadata_id ?? snapshot?.plan?.obs_id ?? '';
  const sectionUid = snapshot?.activity?.control_section_uid || '';
  const ctrl = snapshot?.live?.control || {};
  const ctrlId = ctrl.id || snapshot?.activity?.control_id || '';
  return `${rec}|${uid}|${line}|${id}|${ctrlId}|${sectionUid}`;
}
function isActualLineMotion(snapshot) {
  if (snapshot?.activity?.live_motion_active !== true) return false;
  // Test/debug invariant: motion_stage=line means the line/scanning section is active.
  const drive = String(snapshot?.activity?.drive_kind || snapshot?.plan?.drive_kind || '').toLowerCase();
  const stage = String(snapshot?.activity?.motion_stage || '').toLowerCase();
  if (!(drive.includes('scan') || drive.includes('block'))) return false;
  // In scan_block mode the dashboard used to start line progress during
  // standby/accelerate/decelerate because integration can already be active.
  // Only the explicit line section should advance the marker on the map.
  return stage === 'line' || stage === 'scanning';
}
function currentLineIndex(snapshot, row) {
  const line = Number(snapshot?.geometry?.current_line_index0 ?? row?.lineIndex);
  return Number.isFinite(line) ? line : null;
}
function lineExpectedDurationSec(row) {
  if (!row?.a || !row?.b) return null;
  const speed = Number(row?.item?.geometry?.speed_deg_per_sec ?? row?.speed_deg_per_sec);
  if (!Number.isFinite(speed) || speed <= 0) return null;
  const length = Math.hypot(row.b[0]-row.a[0], row.b[1]-row.a[1]);
  if (!Number.isFinite(length) || length <= 0) return null;
  return length / speed;
}
function controlLineStartedAt(snapshot, row) {
  const ctrl = snapshot?.live?.control || {};
  const ctrlStage = String(ctrl.section_kind || snapshot?.activity?.control_section_kind || snapshot?.activity?.motion_stage || '').toLowerCase();
  if (!(ctrlStage === 'line' || ctrlStage === 'scanning')) return null;
  const wantedLine = currentLineIndex(snapshot, row);
  const ctrlLine = Number(ctrl.line_index ?? snapshot?.geometry?.current_line_index0);
  if (wantedLine !== null && Number.isFinite(ctrlLine) && ctrlLine !== wantedLine) return null;
  const t = Number(ctrl.time_unix);
  return Number.isFinite(t) ? t : null;
}
function lastMatchedLineDriveStartedAt(events, snapshot, row) {
  let t = null;
  const wantedLine = currentLineIndex(snapshot, row);
  const scanBlock = isOtfScanBlock(snapshot);
  for (const ev of events || []) {
    if (!ev || ev.event !== 'drive_started') continue;
    const drive = String(ev.drive_kind || '').toLowerCase();
    const stage = String(ev.motion_stage || '').toLowerCase();
    if (!(drive.includes('scan') || drive.includes('block'))) continue;
    if (!(stage === 'line' || stage === 'scanning')) continue;
    const evLine = Number(ev.line_index ?? ev.line_index0 ?? ev.current_line_index0);
    // A scan_block line event without a line index is ambiguous.  Reusing it
    // for a later line makes the browser timer jump to 98% at line start.
    if (scanBlock && wantedLine !== null) {
      if (!Number.isFinite(evLine) || evLine !== wantedLine) continue;
    }
    const et = Number(ev.time_unix);
    if (Number.isFinite(et)) t = et;
  }
  return t;
}
function currentLineMotionProgress(snapshot, row, serverTimeUnix, events=null) {
  if (!row) return null;
  const stage = String(snapshot?.activity?.motion_stage || '-');
  const now = Number.isFinite(serverTimeUnix) ? serverTimeUnix : Date.now()/1000;
  const key = lineMotionKey(snapshot, row);
  if (!isActualLineMotion(snapshot)) {
    if (lineMotionClock.key !== key) { lineMotionClock.key = key; lineMotionClock.start = null; lineMotionClock.source = null; }
    return {fraction:null, waiting:true, stage, label:`line not started (${stage})`};
  }
  const statusFraction = Number(snapshot?.activity?.control_section_fraction);
  const statusSource = snapshot?.activity?.control_status_basis || 'section-status';
  if (Number.isFinite(statusFraction)) {
    const fraction = Math.max(0, Math.min(1, statusFraction));
    return {fraction, rawFraction:statusFraction, waiting:false, stage, source:statusSource, label:`Command ${(100*fraction).toFixed(0)}%`};
  }
  const controlStart = controlLineStartedAt(snapshot, row);
  const eventStart = controlStart ?? lastMatchedLineDriveStartedAt(events, snapshot, row);
  const startSource = controlStart !== null ? 'control-status-fallback' : (eventStart !== null ? 'matched-event-fallback' : 'browser-observed-fallback');
  if (lineMotionClock.key !== key || lineMotionClock.start === null) {
    lineMotionClock.key = key;
    lineMotionClock.start = eventStart ?? now;
    lineMotionClock.source = startSource;
  } else if (eventStart !== null && Math.abs(lineMotionClock.start - eventStart) > 0.2) {
    lineMotionClock.start = eventStart;
    lineMotionClock.source = startSource;
  }
  const duration = lineExpectedDurationSec(row);
  if (!duration) return {fraction:null, waiting:false, stage, label:'line section active; duration unknown'};
  const raw = (now - lineMotionClock.start) / duration;
  const fraction = Math.max(0, Math.min(0.98, raw));
  return {fraction, rawFraction:raw, waiting:false, stage, duration, source:lineMotionClock.source, label:`Line ${(100*fraction).toFixed(0)}% (fallback)`};
}
function pointAtFraction(a, b, t) { return [a[0] + (b[0]-a[0])*t, a[1] + (b[1]-a[1])*t]; }
function renderNowMarker(row, p, b, label) {
  if (!row || !p) return '';
  const x=sx(p[0],b), y=sy(p[1],b);
  const lx = Math.min(PLOT.right-110, x+9);
  return `<g><circle cx="${x}" cy="${y}" r="6" fill="${PLOT_COLORS.current}" stroke="var(--bg)" stroke-width="2"/><circle cx="${x}" cy="${y}" r="2" fill="var(--bg)"/><text x="${lx}" y="${Math.max(PLOT.top+14, y-10)}" font-size="13" font-weight="700" style="fill:${PLOT_COLORS.current}">${esc(label)}</text></g>`;
}
function mapAxisLabels(rows) {
  const offsetBasis = rows.some(r => r.coordSource === 'offset_arcsec' || (r.coordSource === 'offset' && (String(r.mode || '').toUpperCase() === 'ON' || r.kind === 'grid_point')));
  if (offsetBasis) {
    const r = rows.find(x=>x.coordSource === 'offset_arcsec' || x.coordSource === 'offset') || rows[0] || {};
    const frame = r.frame || 'map';
    if (frameLooksRadec(frame)) return {x:'ΔRA cos δ [arcsec]', y:'ΔDec [arcsec]', unit:'arcsec', frame, offsets:true};
    if (frameLooksGalactic(frame)) return {x:'Δl cos b [arcsec]', y:'Δb [arcsec]', unit:'arcsec', frame, offsets:true};
    return {x:`map offset x [arcsec] (${frame})`, y:`map offset y [arcsec] (${frame})`, unit:'arcsec', frame, offsets:true};
  }
  const r = rows.find(x=>x.frame) || rows[0] || {};
  const frame = r.frame || 'map'; const unit = r.unit || 'deg';
  if (frameLooksRadec(frame)) return {x:`RA [${unit}]`, y:`Dec [${unit}]`, unit, frame};
  if (frameLooksGalactic(frame)) return {x:`Galactic l [${unit}]`, y:`Galactic b [${unit}]`, unit, frame};
  return {x:`${frame} x [${unit}]`, y:`${frame} y [${unit}]`, unit, frame};
}
function fmtAxisNumber(v, axes, digits=null) {
  if (!Number.isFinite(v)) return '-';
  if (axes?.unit === 'arcsec') {
    const t = v.toFixed(0);
    return v > 0.5 ? '+' + t : (Math.abs(v) < 0.5 ? '0' : t.replace('-', '−'));
  }
  return v.toFixed(digits === null ? 3 : digits).replace('-', '−');
}
function niceTicks(lo, hi, target=6) {
  const span = hi - lo;
  if (!(span > 0) || !Number.isFinite(span)) return {ticks: [], step: 1};
  const raw = span / target;
  const pow = Math.pow(10, Math.floor(Math.log10(raw)));
  const m = raw / pow;
  const step = (m < 1.5 ? 1 : m < 3.5 ? 2 : m < 7.5 ? 5 : 10) * pow;
  const ticks = [];
  for (let v = Math.ceil(lo / step - 1e-9) * step; v <= hi + step * 1e-9; v += step) ticks.push(Math.abs(v) < step * 1e-9 ? 0 : v);
  return {ticks, step};
}
function tickDigits(step) { return Math.max(0, Math.min(6, -Math.floor(Math.log10(step) + 1e-9))); }
function axisDecorations(b, axes) {
  let out = '';
  const xt = niceTicks(b.xmin, b.xmax), yt = niceTicks(b.ymin, b.ymax);
  const xd = tickDigits(xt.step), yd = tickDigits(yt.step);
  for (const v of xt.ticks) {
    const x = sx(v, b);
    out += `<line x1="${x}" y1="${PLOT.top}" x2="${x}" y2="${PLOT.bottom}" stroke="var(--muted)" opacity="${v === 0 ? 0.30 : 0.14}"${v === 0 ? ' stroke-dasharray="3 3"' : ''}/>`;
    out += `<text class="plot-note" text-anchor="middle" x="${x}" y="${PLOT.bottom+18}">${esc(fmtAxisNumber(v, axes, xd))}</text>`;
  }
  for (const v of yt.ticks) {
    const y = sy(v, b);
    out += `<line x1="${PLOT.left}" y1="${y}" x2="${PLOT.right}" y2="${y}" stroke="var(--muted)" opacity="${v === 0 ? 0.30 : 0.14}"${v === 0 ? ' stroke-dasharray="3 3"' : ''}/>`;
    out += `<text class="plot-note" text-anchor="end" x="${PLOT.left-8}" y="${y+4}">${esc(fmtAxisNumber(v, axes, yd))}</text>`;
  }
  return out;
}
function arrowHead(x1, y1, x2, y2, color, size=7, opacity=0.95) {
  const dx = x2 - x1, dy = y2 - y1, len = Math.hypot(dx, dy);
  if (!(len > 1e-6)) return '';
  const ux = dx / len, uy = dy / len;
  const bx = x2 - ux * size, by = y2 - uy * size;
  return `<polygon points="${x2},${y2} ${bx - uy * size * 0.55},${by + ux * size * 0.55} ${bx + uy * size * 0.55},${by - ux * size * 0.55}" fill="${color}" opacity="${opacity}"/>`;
}
function medianOf(xs) {
  const a = xs.filter(Number.isFinite).sort((p, q) => p - q);
  if (!a.length) return null;
  const m = Math.floor(a.length / 2);
  return a.length % 2 ? a[m] : 0.5 * (a[m - 1] + a[m]);
}
function scanSummaryRows(ls, axes) {
  const rows = [];
  const lr = ls.lineRows || [];
  if (!lr.length) return rows;
  const ref = ls.currentRow || lr[0];
  const digits = axes?.unit === 'arcsec' ? 0 : 3;
  const f = (p) => `(${fmtAxisNumber(p[0], axes, digits)}, ${fmtAxisNumber(p[1], axes, digits)})`;
  let zig = '';
  if (lr.length >= 3) {
    const d = lr.slice(0, 4).map(r => Math.sign(r.b[0] - r.a[0]) || Math.sign(r.b[1] - r.a[1]));
    let alt = true;
    for (let i = 1; i < d.length; i++) if (!(d[i] !== 0 && d[i] === -d[i - 1])) alt = false;
    zig = alt ? ' · boustrophedon' : ' · one-way';
  }
  rows.push(['Scan', `${f(ref.a)} → ${f(ref.b)} ${axes?.unit || ''}${zig}`.trim()]);
  let spacing = null;
  if (lr.length >= 2) {
    const horizontal = Math.abs(ref.b[0] - ref.a[0]) >= Math.abs(ref.b[1] - ref.a[1]);
    const k = horizontal ? 1 : 0;
    spacing = medianOf(lr.slice(1).map((r, i) => Math.abs(r.a[k] - lr[i].a[k])).filter(x => x > 1e-12));
  }
  rows.push(['Lines', `${lr.length} planned${spacing ? ` · ${axes?.unit === 'arcsec' ? spacing.toFixed(1) : spacing.toPrecision(3)} ${axes?.unit || ''} spacing` : ''}`]);
  return rows;
}
function renderMapSvg(snapshot, items, events, serverTimeUnix=null) {
  const collected = collectMapRows(snapshot, items, events);
  const rows = collected.rows; const allPts = collected.allPts; const boundsPts = collected.boundsPts;
  if (!allPts.length) return '<div>No numeric geometry. This is normal for target-name-only observations.</div>';
  const obsType = String(snapshot?.observation?.type || '').toLowerCase();
  let b=paddedBounds(boundsPts, allPts);
  const ls = lineSummary(rows);
  const currentRow = ls.currentRow;
  const rowFrame = currentRow?.frame || rows.find(r=>r.frame)?.frame || '';
  const cmd = antennaPoint(snapshot, 'command', rowFrame);
  const enc = antennaPoint(snapshot, 'encoder', rowFrame);
  const tel = enc || cmd;
  const proj = currentRow && tel ? projectionOnLine(currentRow.a, currentRow.b, tel, b) : null;
  const telescopeCanOverlay = Boolean(proj?.reliable && pointInsideBounds(tel, b, 0.03));
  const lineProgress = currentRow ? currentLineMotionProgress(snapshot, currentRow, serverTimeUnix, events) : null;
  let nowPoint = null, nowLabel = '';
  if (currentRow && telescopeCanOverlay) {
    nowPoint = tel; nowLabel = `Telescope ${(100*proj.t).toFixed(0)}%`;
  } else if (currentRow && lineProgress && Number.isFinite(lineProgress.fraction)) {
    nowPoint = pointAtFraction(currentRow.a, currentRow.b, lineProgress.fraction);
    nowLabel = lineProgress.label;
  }
  const axes = mapAxisLabels(rows);
  const pointRows = rows.filter(r=>!r.b);
  const onRows = pointRows.filter(r=>String(r.mode || r.pointLabel || '').toUpperCase()==='ON' || r.kind === 'grid_point');
  const drawRows = rowsForDrawing(rows).sort((a,b)=>({pending:0,done:1,current:2}[a.status]-{pending:0,done:1,current:2}[b.status]));
  const sequencePath = obsType.includes('grid')
    ? gridSequencePath(onRows, b)
    : (obsType.includes('opticalpointing') && !ls.total && pointRows.length >= 2
      ? pointSequencePath(pointRows, b)
      : '');
  // Direction arrow heads: every line when there are few, otherwise a thinned subset (+ the current line).
  const lineCount = drawRows.filter(r => r.b).length;
  const arrowEvery = Math.max(1, Math.ceil(lineCount / 30));
  const lineOrder = new Map(lineRowsFrom(rows).map((r, i) => [r, i]));
  const lineEls = drawRows.map(r => {
    if (!r.b) return renderPoint(r,b);
    const x1=sx(r.a[0],b), y1=sy(r.a[1],b), x2=sx(r.b[0],b), y2=sy(r.b[1],b);
    const color = colorFor(r.status);
    const showArrow = r.status === 'current' || ((lineOrder.get(r) ?? 0) % arrowEvery === 0);
    const head = showArrow ? arrowHead(x1, y1, x2, y2, color, r.status === 'current' ? 10 : 7, r.status==='pending'?0.7:0.95) : '';
    return `<line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" stroke="${color}" stroke-width="${r.status==='current'?3.5:2}" opacity="${r.status==='pending'?0.7:0.95}"/>${head}`;
  }).join('');
  // Encoder trace: recent encoder positions on the current line (only when the
  // encoder frame matches the map frame, i.e. when the telescope marker is drawn).
  let trailEls = '';
  if (currentRow && telescopeCanOverlay && enc) {
    const trailKey = lineMotionKey(snapshot, currentRow);
    if (encoderTrail.key !== trailKey) { encoderTrail.key = trailKey; encoderTrail.pts = []; }
    const last = encoderTrail.pts[encoderTrail.pts.length - 1];
    if (!last || Math.hypot(last[0]-enc[0], last[1]-enc[1]) > 1e-9) encoderTrail.pts.push([enc[0], enc[1]]);
    if (encoderTrail.pts.length > 400) encoderTrail.pts.splice(0, encoderTrail.pts.length - 400);
  } else if (!currentRow) {
    encoderTrail.key = null; encoderTrail.pts = [];
  }
  if (currentRow && encoderTrail.pts.length >= 2 && encoderTrail.key === lineMotionKey(snapshot, currentRow)) {
    trailEls = `<polyline points="${encoderTrail.pts.map(p => `${sx(p[0],b).toFixed(1)},${sy(p[1],b).toFixed(1)}`).join(' ')}" fill="none" stroke="${PLOT_COLORS.encoder}" stroke-width="1.6" stroke-linejoin="round" opacity="0.95"/>`;
  }
  const liveEls = nowPoint ? renderNowMarker(currentRow, nowPoint, b, nowLabel) : '';
  let countText = '', note = '';
  if (ls.total) {
    countText = `OTF ${ls.done}/${ls.total} done, cur ${ls.current}, rem ${ls.remaining}`;
    if (nowPoint && telescopeCanOverlay) note = 'marker: live antenna on current line';
    else if (nowPoint) {
      // Backward-compatible test/debug marker: Line marker uses ${lineProgress?.source || 'browser'} line timer.
      const src = String(lineProgress?.source || 'browser');
      if (src === 'current-time' || src === 'section-status') note = `marker: section status (${src})`;
      else note = `marker: ${src} timer`;
    }
    else if (lineProgress?.waiting) note = `marker waits: ${lineProgress.stage}`;
    else {
      const state = liveScanLineState(snapshot);
      if (state.authoritative && !state.lineActive) note = `no marker: ${state.kind || state.basis}`;
      else note = 'no reliable line marker';
    }
  } else if (obsType.includes('grid')) {
    const basisRows = onRows.length ? onRows : pointRows;
    const c = pointCounts(basisRows); const u = uniquePointCount(basisRows);
    countText = `Grid ON ${c.done}/${c.total} done, cur ${c.current}, rem ${c.remaining}${visitPassText(c,u)}`;
    note = 'ON-basis; dashed line = planned ON order';
  } else if (obsType.includes('psw')) {
    const basisRows = onRows.length ? onRows : pointRows;
    const c = pointCounts(basisRows); const u = uniquePointCount(basisRows);
    countText = `PSW ON ${c.done}/${c.total} done, cur ${c.current}, rem ${c.remaining}${visitPassText(c,u)}`;
    note = 'ON-basis; OFF/HOT/SKY are labels';
  } else {
    const c = pointCounts(pointRows);
    countText = `Point ${c.done}/${c.total} done, cur ${c.current}, rem ${c.remaining}`;
    note = 'orange=current; HOT hidden';
  }
  const metaRows = [];
  metaRows.push(...scanSummaryRows(ls, axes));
  metaRows.push(['Progress', countText]);
  if (note) metaRows.push(['Marker', note]);
  // Equal pixel scale is a true 1:1 on the sky only for offsets (ΔRA cos δ).
  // Absolute RA/l degrees are not scaled by cos δ / cos b, so say so.
  const absoluteLon = !axes.offsets && (frameLooksRadec(axes.frame || '') || frameLooksGalactic(axes.frame || ''));
  const scaleNote = axes.offsets ? '1:1' : (absoluteLon ? `equal deg scale (no cos ${frameLooksGalactic(axes.frame || '') ? 'b' : 'δ'})` : 'equal scale');
  planViewMeta = {sub: `${axes.offsets ? (axes.frame + ' offsets') : (axes.frame || 'map')} · ${scaleNote}`, rows: metaRows};
  return `<svg width="${PLOT.w}" height="${PLOT.h}" viewBox="0 0 ${PLOT.w} ${PLOT.h}" role="img" aria-label="Plan view" preserveAspectRatio="xMidYMid meet"><rect x="${PLOT.left}" y="${PLOT.top}" width="${PLOT.right-PLOT.left}" height="${PLOT.bottom-PLOT.top}" fill="none" stroke="var(--necst-border)"/>${axisDecorations(b, axes)}<text class="axis-label" text-anchor="middle" x="${(PLOT.left+PLOT.right)/2}" y="${PLOT.bottom+42}">${esc(axes.x)}</text><text class="axis-label" text-anchor="middle" transform="translate(16 ${(PLOT.top+PLOT.bottom)/2}) rotate(-90)">${esc(axes.y)}</text>${sequencePath}${lineEls}${trailEls}${liveEls}</svg>`;
}
function skydipRowsFrom(snapshot, items, events) {
  const rows=[];
  for (let i=0; i<items.length; i++) {
    const g=geomOf(items[i]);
    let el = Number(g.el_deg ?? g.target_el_deg ?? g.elevation_deg);
    const t=pair(g.target);
    if (!Number.isFinite(el) && t) el=t[1];
    if (Number.isFinite(el)) rows.push({x:i+1,y:el,status:statusFor(items[i],snapshot,events), label:itemMode(items[i]) || String(items[i]?.mode || '')});
  }
  return rows;
}
function mmss(sec) {
  const n = Math.max(0, Math.round(Number(sec) || 0));
  return `${Math.floor(n / 60)}:${String(n % 60).padStart(2, '0')}`;
}
function integrationText(snapshot) {
  const a = snapshot?.activity || {};
  const done = a.integration_elapsed_sec, total = a.integ_time_sec;
  if (a.data_state !== 'integrating' || !Number.isFinite(done) || !Number.isFinite(total)) return '';
  return `${mmss(done)} / ${mmss(total)}`;
}
function renderTimelineSvg(snapshot, items, events) {
  // One row per plan item; the bar shows how much of its integration is done.
  if (!items.length) return '<div>No plan yet.</div>';
  const act = snapshot?.activity || {};
  const x0 = 24, width = PLOT.w - 48, rowH = 86;
  const rows = items.map((item, i) => {
    const status = statusFor(item, snapshot, events);
    const total = Number(item.integration_sec) || 0;
    const integrating = status === 'current' && act.data_state === 'integrating';
    const doneSec = status === 'done' ? total : (integrating ? Math.min(total, Number(act.integration_elapsed_sec) || 0) : 0);
    const frac = total > 0 ? doneSec / total : 0;
    const y = 30 + i * rowH;
    const state = status === 'done' ? 'done' : (integrating ? `${mmss(doneSec)} / ${mmss(total)}` : (status === 'current' ? 'preparing' : mmss(total)));
    const role = item.role === 'main' ? 'continuous' : 'calibration';
    return `<text x="${x0}" y="${y}" font-size="17" font-weight="700">${esc(itemMode(item))} <tspan font-size="13" font-weight="400" fill="var(--muted)">${esc(role)}</tspan></text>`
      + `<text x="${x0 + width}" y="${y}" font-size="15" text-anchor="end" style="fill:${status === 'pending' ? 'var(--muted)' : colorFor(status)}">${esc(state)}</text>`
      + `<rect x="${x0}" y="${y + 12}" width="${width}" height="16" rx="4" fill="var(--necst-border)"/>`
      + `<rect x="${x0}" y="${y + 12}" width="${width * frac}" height="16" rx="4" fill="${colorFor(status)}"/>`;
  }).join('');
  const g = geomOf(items[0]);
  const height = 30 + items.length * rowH;
  planViewMeta = {sub: 'measurement steps', rows: [
    ['Direction', `Az ${Number(g.az_deg).toFixed(3)}°, El ${Number(g.el_deg).toFixed(3)}° (fixed)`],
  ]};
  return `<svg width="${PLOT.w}" height="${height}" viewBox="0 0 ${PLOT.w} ${height}" role="img" aria-label="Measurement steps" preserveAspectRatio="xMidYMin meet">${rows}</svg>`;
}
function renderSkydipSvg(snapshot, items, events) {
  const rows=skydipRowsFrom(snapshot, items, events);
  if (!rows.length) return '<div>No skydip elevation geometry. Skydip plot needs elevation values in plan geometry.</div>';
  const ymin0=Math.min(...rows.map(r=>r.y)), ymax0=Math.max(...rows.map(r=>r.y));
  const xmin=1, xmax=Math.max(1, rows.length);
  const span=Math.max(1e-6, Math.abs(ymax0-ymin0));
  const ymin=ymin0 - Math.max(2, 0.08*span), ymax=ymax0 + Math.max(2, 0.08*span);
  const b={xmin:xmin-0.5, xmax:xmax+0.5, ymin, ymax};
  const poly = rows.map(r=>`${sx(r.x,b)},${sy(r.y,b)}`).join(' ');
  let grid = '';
  const ticks = 5;
  for (let i=0; i<ticks; i++) {
    const yv = ymin0 + (ymax0-ymin0) * (ticks===1 ? 0 : i/(ticks-1));
    const yy = sy(yv,b);
    grid += `<line x1="${PLOT.left}" y1="${yy}" x2="${PLOT.right}" y2="${yy}" stroke="var(--muted)" opacity="0.22" stroke-dasharray="3 4"/>`;
    grid += `<text class="plot-note" text-anchor="end" x="${PLOT.left-9}" y="${yy+4}">${esc(yv.toFixed(1))}</text>`;
  }
  const pts = rows.map(r=>{
    const x=sx(r.x,b), y=sy(r.y,b);
    const mode=String(r.label || '').toUpperCase();
    const label = mode === 'HOT' ? 'HOT/load' : (r.status==='current' ? `${mode || 'SKY'} now` : '');
    const text = label ? `<text x="${Math.min(PLOT.w-125, x+8)}" y="${Math.max(18, y-10)}" font-size="13" font-weight="700">${esc(label)}</text>` : '';
    return `<circle cx="${x}" cy="${y}" r="${r.status==='current'?6:4}" fill="${colorFor(r.status)}" stroke="${r.status==='current'?'var(--bg)':'none'}" stroke-width="2"/>${text}`;
  }).join('');
  const c = pointCounts(rows);
  const cur = rows.find(r=>r.status==='current');
  const curText = cur ? `Current elevation ${cur.y.toFixed(1)} deg at step ${cur.x}/${rows.length}` : `Elevation sequence ${rows.length} steps`;
  planViewMeta = {sub: 'elevation vs sequence step', rows: [['Progress', `Skydip ${c.done}/${c.total} done, cur ${c.current}, rem ${c.remaining}: ${curText}`], ['Note', 'HOT/load labelled when present']]};
  return `<svg width="${PLOT.w}" height="${PLOT.h}" viewBox="0 0 ${PLOT.w} ${PLOT.h}" role="img" aria-label="Skydip plan view" preserveAspectRatio="xMidYMid meet"><rect x="${PLOT.left}" y="${PLOT.top}" width="${PLOT.right-PLOT.left}" height="${PLOT.bottom-PLOT.top}" fill="none" stroke="var(--necst-border)"/>${grid}<polyline points="${poly}" fill="none" stroke="#9467bd" stroke-width="2"/>${pts}<text class="axis-label" text-anchor="middle" x="${(PLOT.left+PLOT.right)/2}" y="${PLOT.bottom+42}">sequence step [#]</text><text class="axis-label" text-anchor="middle" transform="translate(16 ${(PLOT.top+PLOT.bottom)/2}) rotate(-90)">elevation [deg]</text></svg>`;
}
// ---------------------------------------------------------------------------
// Page chrome: header clocks, data freshness, alerts, per-card status badges.
// Derived from the shared progress snapshot.
// ---------------------------------------------------------------------------
const STALE_AFTER_SEC = 2.0;
const ALERT_WATCH_TEXT = 'Watching: snapshot age > 2 s · tracking while required · phase/chopper mismatch · missing spectrometer streams · queue guard · time sync';
const serverClock = {baseUnix: null, fetchedAtMs: 0};
const sustainedSince = {};
function sustained(key, cond, sec) {
  const now = Date.now();
  if (!cond) { delete sustainedSince[key]; return false; }
  if (!(key in sustainedSince)) sustainedSince[key] = now;
  return (now - sustainedSince[key]) / 1000 >= sec;
}
function finiteUnix(v) {
  if (v === null || v === undefined || v === '') return null;
  const n = Number(v);
  return Number.isFinite(n) && n > 0 ? n : null;
}
function hmsText(sec) {
  const n = Number(sec);
  if (!Number.isFinite(n) || n < 0) return '-';
  const t = Math.round(n);
  const h = Math.floor(t / 3600), m = Math.floor((t % 3600) / 60), s = t % 60;
  return `${String(h).padStart(2, '0')}:${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
}
function localTimeText(unix) {
  const t = finiteUnix(unix);
  return t === null ? '-' : new Date(t * 1000).toLocaleTimeString([], {hour12: false});
}
function setBadge(id, variant, text) {
  const el = document.getElementById(id);
  if (!el) return;
  if (el.getAttribute('variant') !== variant) el.setAttribute('variant', variant);
  if (el.textContent !== text) el.textContent = text;
  el.hidden = !text;
}
function setCardAlert(cardId, level) {
  const card = document.querySelector(`[data-card-id="${cardId}"]`);
  if (!card) return;
  card.classList.toggle('necst-card--danger', level === 'danger');
  card.classList.toggle('necst-card--warning', level === 'warning');
}
function dataFreshness(snap, serverTimeUnix, finalState, lifeState) {
  // Age of the newest live feed in the snapshot.  The encoder is included
  // because it publishes continuously while ROS is alive; section, queue and
  // tracking topics can be quiet between scan lines, so on their own they
  // would raise false "stale" alarms.
  const a = snap?.activity || {}, ant = snap?.antenna || {}, q = snap?.antenna_command_queue || {}, sp = snap?.spectrometer || {};
  const now = finiteUnix(serverTimeUnix);
  const pool = [a.control_section_publish_time_unix, ant.tracking_status_time_unix, q.publish_time_unix, sp.publish_time_unix, ant.encoder_time_unix, ant.command_time_unix].map(finiteUnix).filter(x => x !== null);
  const updated = finiteUnix(snap?.time?.updated_at_unix);
  if (now === null) return {mode: 'unknown', age: null, stale: false};
  if (finalState) return {mode: 'final', age: updated === null ? null : Math.max(0, now - updated), stale: false};
  if (pool.length) {
    const age = Math.max(0, now - Math.max(...pool));
    // Only a running observation needs a continuous feed; when idle or
    // starting, an old value is shown as old but is not raised as an alarm.
    const running = String(lifeState || '').toLowerCase() === 'running';
    return {mode: 'live', age, stale: running && age > STALE_AFTER_SEC, old: age > STALE_AFTER_SEC, updated};
  }
  // File-only snapshot (no live ROS feeds): it is written on events, not on a
  // heartbeat, so a long age is normal and is not treated as an alert.
  return {mode: 'file', age: updated === null ? null : Math.max(0, now - updated), stale: false, updated};
}
function chopperState(snap) {
  const ch = snap?.chopper || {};
  if (!ch || !Object.keys(ch).length) return '';
  const raw = String(ch.state ?? '').trim().toLowerCase();
  if (raw === 'in' || raw === 'out') return raw;
  if (ch.insert === true) return 'in';
  if (ch.insert === false) return 'out';
  return '';
}
function chopperMismatch(snap) {
  // HOT needs the load inserted (IN); ON / OFF / SKY need it removed (OUT).
  const a = snap?.activity || {};
  if (a.live_motion_active === false) return null;
  const phase = String(a.phase || '').toUpperCase();
  const state = chopperState(snap);
  if (!state) return null;
  const expected = phase === 'HOT' ? 'in' : (['ON', 'OFF', 'SKY'].includes(phase) ? 'out' : '');
  if (!expected || state === expected) return null;
  return {phase, state: state.toUpperCase(), expected: expected.toUpperCase()};
}
function metadataMismatch(snap) {
  const a = snap?.activity || {}, d = snap?.data || {}, sp = snap?.spectrometer || {};
  if (a.live_motion_active === false) return null;
  if (String(a.data_state || '').toLowerCase() !== 'integrating') return null;
  if (isBlank(d.expected_metadata_position) || isBlank(sp.metadata_position)) return null;
  const want = String(d.expected_metadata_position).toUpperCase(), got = String(sp.metadata_position).toUpperCase();
  return want === got ? null : {expected: want, actual: got};
}
function trackingAlertText(snap) {
  const a = snap?.antenna || {};
  if (!a.tracking_status_available) return 'Tracking status unavailable while required';
  const err = degToArcsec(a.tracking_error_deg), thr = degToArcsec(a.tracking_threshold_deg);
  const errText = Number.isFinite(err) ? `${err.toFixed(1)}″` : 'unknown error';
  return `Tracking not OK while required (${errText}${Number.isFinite(thr) ? ` > ${thr.toFixed(0)}″` : ''})`;
}
function computeAlerts(snap, fresh, finalState) {
  const alerts = [];
  const a = snap?.antenna || {}, q = snap?.antenna_command_queue || {}, sp = snap?.spectrometer || {}, ts = snap?.time_sync || {};
  if (fresh.stale) alerts.push({id: 'stale', level: 'danger', text: `Snapshot stale ${fresh.age.toFixed(1)} s — values may be old`, cards: []});
  if (!finalState && trackingProblem(snap)) alerts.push({id: 'tracking', level: 'danger', text: trackingAlertText(snap), cards: ['position']});
  const cm = chopperMismatch(snap);
  if (sustained('chopper', !!cm, 3.0) && cm) alerts.push({id: 'chopper', level: 'danger', text: `Chopper ${cm.state} during ${cm.phase} (expected ${cm.expected})`, cards: ['spectrometer', 'activity']});
  const mm = metadataMismatch(snap);
  if (sustained('metadata', !!mm, 3.0) && mm) alerts.push({id: 'metadata', level: 'danger', text: `Spectrometer metadata ${mm.actual} ≠ expected ${mm.expected}`, cards: ['spectrometer']});
  const missing = Number(sp.missing_board_count);
  if (Number.isFinite(missing) && missing > 0) alerts.push({id: 'missing', level: 'warning', text: `Spectrometer: ${missing} board${missing === 1 ? '' : 's'} missing`, cards: ['spectrometer']});
  if (q.guard_latched) alerts.push({id: 'guard', level: 'warning', text: `Queue guard latched${isBlank(q.reason) ? '' : ` (${q.reason})`}`, cards: ['queue']});
  if (ts.enabled === true && ['bad', 'warn'].includes(String(ts.status || '').toLowerCase())) alerts.push({id: 'timesync', level: 'warning', text: `Time sync ${String(ts.status).toLowerCase() === 'bad' ? 'NG' : 'warning'}: ${ts.summary || 'check NTP'}`, cards: ['environment']});
  return alerts;
}
function renderAlerts(alerts) {
  const box = document.getElementById('alerts');
  const title = document.getElementById('alertTitle');
  const list = document.getElementById('alertList');
  const level = alerts.some(x => x.level === 'danger') ? 'danger' : (alerts.length ? 'warning' : 'success');
  if (box.getAttribute('variant') !== level) box.setAttribute('variant', level);
  const header = document.getElementById('progressHeader');
  if (header) header.dataset.accent = level === 'success' ? 'neutral' : level;
  title.textContent = alerts.length ? `${alerts.length} alert${alerts.length === 1 ? '' : 's'}` : 'No alerts';
  list.innerHTML = alerts.length ? alerts.map(x => `<span class="lv-${x.level}">${esc(x.text)}</span>`).join('') : esc(ALERT_WATCH_TEXT);
  const byCard = {};
  for (const al of alerts) for (const id of al.cards || []) byCard[id] = (byCard[id] === 'danger' || al.level === 'danger') ? 'danger' : 'warning';
  for (const id of ['position', 'spectrometer', 'activity', 'queue', 'trace', 'environment', 'planview', 'geometry']) setCardAlert(id, byCard[id] || '');
}
function renderFreshness(fresh, finalState, lifeState) {
  if (fresh.mode === 'live') {
    setBadge('freshBadge', fresh.stale ? 'danger' : (fresh.old ? 'neutral' : 'success'), `${fresh.stale ? 'Stale' : (fresh.old ? 'Last data' : 'Live')} · ${fresh.age.toFixed(1)} s`);
  } else if (fresh.mode === 'final') {
    setBadge('freshBadge', 'neutral', String(lifeState || 'finished'));
  } else if (fresh.mode === 'file') {
    setBadge('freshBadge', 'neutral', fresh.age === null ? 'Snapshot' : `Snapshot · ${fresh.age.toFixed(0)} s ago`);
  } else {
    setBadge('freshBadge', 'neutral', 'No data');
  }
}
function renderTimeSource(snap) {
  const el = document.getElementById('timeSrc');
  if (!el) return;
  const sp = snap?.spectrometer || {};
  const ts = snap?.time_sync || {};
  let text = 'GPS · IRIG-B', cls = '';
  if (!sp || !Object.keys(sp).length) { text = 'GPS · IRIG-B n/a'; }
  else {
    const row = spectrometerIrigbRow(sp);
    if (row[2] === 'critical') { text = `${row[1]} · IRIG-B`; cls = 'critical'; }
  }
  let title = 'Time source reported by the spectrometer (IRIG-B)';
  if (ts.enabled === true) {
    const st = String(ts.status || '').toLowerCase();
    if (st !== 'ok') { text += ` · NTP ${st === 'bad' ? 'NG' : (st || '?')}`; if (!cls) cls = 'warning'; }
    if (ts.summary) title += ` / ${ts.summary}`;
  }
  el.textContent = text;
  el.title = title;
  el.className = 'timesrc' + (cls ? ' ' + cls : '');
}
function tickClock() {
  const el = document.getElementById('clockUtc');
  if (!el || serverClock.baseUnix === null) return;
  const now = serverClock.baseUnix + (Date.now() - serverClock.fetchedAtMs) / 1000;
  el.textContent = new Date(now * 1000).toISOString().substring(11, 19);
}
function ntpRow(snap) {
  const ts = snap?.time_sync || {};
  if (ts.enabled !== true) return null;
  const st = String(ts.status || '').toLowerCase();
  const maxMs = (ts.max_offset_ms === null || ts.max_offset_ms === undefined || ts.max_offset_ms === '') ? NaN : Number(ts.max_offset_ms);
  const maxText = Number.isFinite(maxMs) ? ` · max ${Math.round(Math.abs(maxMs) * 1000)} µs` : '';
  const counts = Number.isFinite(Number(ts.ok_count)) && Number.isFinite(Number(ts.host_count)) ? `${ts.ok_count} / ${ts.host_count} OK` : (st || 'unknown');
  return ['NTP', counts + maxText, st === 'ok' ? '' : (st === 'bad' ? 'warning' : (st === 'warn' ? 'warning' : 'muted')), ts.summary || ''];
}
function renderPositionBig(snap) {
  const a = snap?.antenna || {};
  const frame = String(a.encoder_frame || 'altaz').toLowerCase();
  const isAzEl = ['altaz', 'alt-az', 'azel'].includes(frame);
  const lon = Number(a.encoder_lon_deg), lat = Number(a.encoder_lat_deg);
  const cmdOk = a.command_valid === true && Number.isFinite(Number(a.command_lon_deg)) && Number.isFinite(Number(a.command_lat_deg));
  const num = (v, d=3) => Number.isFinite(v) ? `${v.toFixed(d)}°` : '-';
  const el = document.getElementById('positionBig');
  const sub = document.getElementById('positionSub');
  if (sub) sub.textContent = isAzEl ? 'AltAz' : String(a.encoder_frame || '');
  el.innerHTML = `<div><div class="a-label">${isAzEl ? 'Azimuth' : 'Longitude'}</div><div class="a-big" title="${esc(Number.isFinite(lon) ? lon.toFixed(5) : '-')}">${esc(num(lon))}</div><div class="a-cmd">cmd ${cmdOk ? esc(num(Number(a.command_lon_deg))) : '-'}</div></div><div><div class="a-label">${isAzEl ? 'Elevation' : 'Latitude'}</div><div class="a-big" title="${esc(Number.isFinite(lat) ? lat.toFixed(5) : '-')}">${esc(num(lat))}</div><div class="a-cmd">cmd ${cmdOk ? esc(num(Number(a.command_lat_deg))) : '-'}</div></div>`;
}
function renderPositionBadge(snap) {
  const a = snap?.antenna || {};
  const expected = trackingExpected(snap);
  if (!a.tracking_status_available) setBadge('positionBadge', expected ? 'danger' : 'neutral', expected ? 'No tracking status' : 'Tracking n/a');
  else if (a.tracking_ok) setBadge('positionBadge', 'success', '● Tracking');
  else if (expected) setBadge('positionBadge', 'danger', '● Tracking NG');
  else setBadge('positionBadge', 'neutral', 'Not tracking');
}
function renderHero(snap, psummary, s, fresh, lifeState, finalState) {
  const obs = snap?.observation || {}, timing = snap?.time || {}, act = snap?.activity || {}, plan = snap?.plan || {};
  document.getElementById('heroTarget').textContent = displayTarget(snap);
  setBadge('heroType', 'brand', usableText(obs.type) || '');
  const st = String(lifeState || '').toLowerCase();
  setBadge('heroState', st === 'running' ? 'success' : (st === 'finished' ? 'brand' : (st === 'error' || st === 'aborted' ? 'danger' : (st === 'cleanup' ? 'warning' : 'neutral'))), st ? `● ${st.charAt(0).toUpperCase()}${st.slice(1)}` : '');
  const roleLabel = [usableText(psummary.role), usableText(psummary.label) || usableText(psummary.progress)].filter(Boolean).join(' · ');
  kvSmart('heroKv', [['Obs file', usableText(obs.obs_file) || '-'], ['Record', shortRecordName(obs.record_name, 40)], ['Role · label', roleLabel || '-']]);
  // tiles
  const basis = String(psummary.basis || '');
  const linesLabel = basis.includes('scan line') ? 'Scan lines' : (basis.includes('elevation') ? 'Elevation steps' : (basis.includes('grid') ? 'Grid ON points' : (basis.includes('target visit') ? 'ON visits' : 'Schedule steps')));
  const doneN = Number(psummary.completed), totN = Number(psummary.total), remN = Number(psummary.remaining);
  document.getElementById('tileLinesLabel').textContent = linesLabel;
  document.getElementById('tileLinesValue').textContent = (Number.isFinite(doneN) && Number.isFinite(totN) && totN > 0) ? `${doneN} / ${totN}` : (psummary.schedule_step || '-');
  document.getElementById('tileLinesSub').textContent = Number.isFinite(remN) ? `${remN} remaining` : (basis || '-');
  const integrated = String(obs.type || '').toLowerCase() === 'allan' ? integrationText(snap) : '';
  if (integrated) {
    document.getElementById('tileLinesLabel').textContent = 'Integrated';
    document.getElementById('tileLinesValue').textContent = mmss(act.integration_elapsed_sec);
    document.getElementById('tileLinesSub').textContent = `of ${mmss(act.integ_time_sec)} · step ${psummary.schedule_step}`;
  }
  document.getElementById('tileElapsedValue').textContent = hmsText(timing.elapsed_sec);
  const elapsedSub = document.getElementById('tileElapsedSub');
  const frozen = fresh.stale && !finalState;
  elapsedSub.textContent = frozen ? `frozen at ${localTimeText(fresh.updated ?? timing.updated_at_unix)}` : 'since start';
  elapsedSub.className = 't-sub' + (frozen ? ' warning' : '');
  document.getElementById('tileElapsed').className = 'tile' + (frozen ? ' warning' : '');
  const rem = Number(timing.estimated_remaining_sec);
  document.getElementById('tileRemainingValue').textContent = Number.isFinite(rem) ? `≈ ${hmsText(rem)}` : '-';
  const etaBits = [compactMethod(timing.remaining_method), usableText(timing.remaining_confidence) ? `conf. ${timing.remaining_confidence}` : '', Number(timing.remaining_sample_count) > 0 ? `${timing.remaining_sample_count} samples` : ''].filter(x => x && x !== '-');
  document.getElementById('tileRemainingSub').textContent = etaBits.join(' · ') || '-';
  const liveIdle = act.live_motion_active === false;
  // The antenna is meant to stand still during Allan variance measurement.
  const phase = String(integrated ? plan.mode : liveIdle ? 'IDLE' : (act.phase || plan.mode || '-')).toUpperCase();
  const phaseEl = document.getElementById('tilePhaseValue');
  phaseEl.textContent = phase;
  phaseEl.className = 't-value ' + (phase === 'ON' ? 'ok' : (phase === 'IDLE' || phase === '-' ? '' : 'brand'));
  const bad = chopperMismatch(snap) || metadataMismatch(snap);
  const invalid = bad && (sustainedSince.chopper !== undefined || sustainedSince.metadata !== undefined) && ((Date.now() - Math.min(sustainedSince.chopper ?? Infinity, sustainedSince.metadata ?? Infinity)) / 1000 >= 3.0);
  const stage = integrated ? '' : usableText(act.control_section_label) || usableText(act.motion_stage) || '';
  const phaseSub = document.getElementById('tilePhaseSub');
  phaseSub.textContent = invalid ? `${stage ? stage + ' · ' : ''}data may be invalid` : ([stage, usableText(act.data_state).replace(/_/g, ' ')].filter(Boolean).join(' · ') || '-');
  phaseSub.className = 't-sub' + (invalid ? ' danger' : '');
  document.getElementById('tilePhase').className = 'tile' + (invalid ? ' danger' : '');
  const p = pct(plan);
  document.getElementById('heroPct').textContent = `${p.toFixed(0)} %`;
  const bar = document.getElementById('bar');
  bar.value = Number(p.toFixed(1));
}
function eventRoleClass(name) {
  const n = String(name || '').toLowerCase();
  if (/error|abort|fail|emergency|stop/.test(n)) return 'ev-danger';
  if (/guard|warn|stale|timeout|mismatch/.test(n)) return 'ev-warning';
  return '';
}
function initChrome() {
  const consoleLink = document.getElementById('navConsole');
  if (consoleLink) {
    let url = '';
    try {
      const q = new URLSearchParams(window.location.search).get('console');
      if (q) { url = q; localStorage.setItem('necst-progress-console-url', q); }
      else url = localStorage.getItem('necst-progress-console-url') || '';
    } catch (_) {}
    consoleLink.href = url || `${window.location.protocol}//${window.location.hostname}:8092/`;
    consoleLink.title = 'Operator console (set with ?console=URL; default port 8092)';
  }
  const menu = document.getElementById('layoutMenu');
  if (menu) menu.addEventListener('wa-select', (event) => {
    const id = event.detail?.item?.id;
    if (id === 'layoutRowMinus' || id === 'layoutRowPlus') event.preventDefault();  // keep the menu open while tuning rows
  });
  const drawer = document.getElementById('terminalDrawer');
  const open = document.getElementById('terminalOpen');
  if (open && drawer) {
    const stopBubble = (event) => { event.stopPropagation(); };
    open.addEventListener('pointerdown', stopBubble);
    open.addEventListener('mousedown', stopBubble);
    open.addEventListener('click', () => { drawer.open = true; });
  }
  setInterval(tickClock, 500);
}

function waVariantForRole(role) { return role === 'warning' || role === 'critical' ? (role === 'critical' ? 'danger' : 'warning') : (role === 'important' ? 'brand' : 'neutral'); }
// A disconnected WebSocket must not leave an apparently live display.
let lastFrame = Date.now();
function renderProgress(s) {
  try {
    const fetchedAtMs = Date.now();
    lastFrame = fetchedAtMs;
    if (s.dashboard_error) throw new Error(s.dashboard_error);
    if (!s.server_time_unix) return;
    const site = s.site || {};
    const siteText = [`site: ${site.observatory || site.telescope || 'unknown'}`, site.observatory && site.telescope && site.observatory !== site.telescope ? `telescope: ${site.telescope}` : ''].filter(Boolean).join('  ·  ');
    const siteEl = document.getElementById('siteLabel');
    if (siteEl && siteEl.textContent !== siteText) siteEl.textContent = siteText;
    const snap = s.snapshot || {};
    const obs = snap.observation || {};
    const life = snap.lifecycle || {};
    const plan = snap.plan || {};
    const activity = snap.activity || {};
    const timing = snap.time || {};
    const finalState = ['finished','error','aborted'].includes(String(life.state || '').toLowerCase());
    if (Number.isFinite(Number(s.server_time_unix))) { serverClock.baseUnix = Number(s.server_time_unix); serverClock.fetchedAtMs = fetchedAtMs; tickClock(); }
    let msg = s.ok ? '' : '<span class="err">Progress snapshot has errors or is missing.</span>';
    if (snap?.display?.idle_live_telemetry) {
      msg += '<div class="notice"><span class="muted">No active observation.</span> Showing live antenna telemetry from ROS.</div>';
    } else if (finalState) {
      const updated = typeof timing.updated_at_unix === 'number' ? new Date(timing.updated_at_unix*1000).toLocaleTimeString() : '-';
      msg += `<div class="notice"><span class="important">This observation is ${esc(life.state)}.</span> Last update: ${esc(updated)}. Waiting for the next observation snapshot.</div>`;
    }
    // Do not show tracking as a full-width banner.  Tracking is an observing
    // position detail; it is shown in the Live Position card and the alert bar.
    document.getElementById('message').innerHTML = msg;
    const fresh = dataFreshness(snap, s.server_time_unix, finalState, life.state);
    kv('observation', {...obs, state: life.state, record_label: shortRecordName(obs.record_name), target_label: displayTarget(snap), elapsed_sec: timing.elapsed_sec, remaining_sec: timing.estimated_remaining_sec, remaining_method_label: compactMethod(timing.remaining_method), remaining_confidence: timing.remaining_confidence, remaining_samples: timing.remaining_sample_count}, [['state','state'], ['type','type'], ['record','record_label'], ['obsfile','obs_file'], ['target','target_label'], ['elapsed','elapsed_sec'], ['remaining≈','remaining_sec'], ['ETA source','remaining_method_label'], ['ETA conf.','remaining_confidence'], ['ETA samples','remaining_samples']]);
    document.querySelector('#observation div:nth-child(2)').innerHTML = `<span class="status ${stateClass(life.state)}">${esc(life.state ?? '-')}</span>`;
    const statusEvents = s.status_events || s.events || [];
    const psummary = observerPlanSummary(snap, s.plan || {}, statusEvents);
    kv('plan', psummary, [['progress','progress'], ['basis','basis'], ['current','current'], ['completed','completed'], ['remaining','remaining'], ['total','total'], ['mode','mode'], ['role (plan)','role'], ['target','target'], ['label','label']]);
    renderPlanView(snap, s.plan || {}, statusEvents, s.server_time_unix);
    const planSub = document.getElementById('planviewSub');
    if (planSub) planSub.textContent = planViewMeta.sub || 'equal scale';
    kvSmart('planinfo', planViewMeta.rows);

    // Live position: big Az/El, then the remaining rows.  Tracking problems are red.
    renderPositionBig(snap);
    const posRows = positionRows(snap, psummary, s.server_time_unix)
      .filter(r => r[0] !== 'Encoder Az/El' && r[0] !== 'Command Az/El')
      .map(r => (String(r[0]).startsWith('Tracking') && r[2] === 'warning') ? [r[0], r[1], 'critical', ...(r.length >= 4 ? [r[3]] : [])] : r);
    const liveMode = snap?.live?.spin_mode || 'file-only/no-ros';
    const encAge = Number(snap?.antenna?.encoder_age_sec);
    const srcText = `${liveMode === 'background-executor' ? 'ROS live' : liveMode}${Number.isFinite(encAge) ? ` · ${encAge.toFixed(2)} s` : ''}${fresh.stale ? ` · last ${fresh.age.toFixed(1)} s ago` : ''}`;
    posRows.push(['Source', srcText, fresh.stale ? 'warning' : (liveMode === 'background-executor' ? '' : 'muted')]);
    kvSmart('position', posRows);
    renderPositionBadge(snap);

    // Activity (chopper is shown with the spectrometer).
    const actRows = activityRows(snap, s.server_time_unix);
    kvSmart('activity', actRows.filter(r => r[0] !== 'chopper'));
    const phaseText = String(activity.live_motion_active === false ? 'IDLE' : (activity.phase || plan.mode || '-')).toUpperCase();
    setBadge('activityBadge', phaseText === 'IDLE' || phaseText === '-' ? 'neutral' : 'brand', phaseText === '-' ? '' : `● ${phaseText}`);

    kvSmart('geometry', geometryRows(snap));

    const qRows = commandQueueRows(snap, s.server_time_unix);
    kvSmart('queue', qRows);
    const q = snap?.antenna_command_queue || {};
    if (!q || !Object.keys(q).length) setBadge('queueBadge', 'neutral', 'Not reported');
    else if (q.guard_latched) setBadge('queueBadge', 'warning', '● Guard latched');
    else if (q.active) setBadge('queueBadge', 'success', '● OK');
    else setBadge('queueBadge', 'neutral', 'Inactive');

    const spRows = spectrometerRows(snap, s.server_time_unix);
    const cm = chopperMismatch(snap);
    if (snap?.chopper && Object.keys(snap.chopper).length) {
      const cr = chopperRow(snap, s.server_time_unix);
      if (cm && sustained('chopper', true, 3.0)) { cr[1] = `${cr[1]} · expected ${cm.expected} during ${cm.phase}`; cr[2] = 'critical'; }
      const warnAt = spRows.findIndex(r => r[0] === 'warning');
      spRows.splice(warnAt >= 0 ? warnAt : spRows.length, 0, cr);
    }
    kvSmart('spectrometer', spRows);
    const sp = snap?.spectrometer || {};
    const missingBoards = Number(sp.missing_board_count);
    if (!sp || !Object.keys(sp).length) setBadge('spectrometerBadge', 'neutral', 'Not reported');
    else if (cm && sustained('chopper', true, 3.0)) setBadge('spectrometerBadge', 'danger', '● Chopper mismatch');
    else if (metadataMismatch(snap) && sustained('metadata', true, 3.0)) setBadge('spectrometerBadge', 'danger', '● Phase mismatch');
    else if (Number.isFinite(missingBoards) && missingBoards > 0) setBadge('spectrometerBadge', 'warning', `● ${missingBoards} missing`);
    else if (sp.recorder_active && sp.saving_enabled) setBadge('spectrometerBadge', 'success', '● Recording');
    else setBadge('spectrometerBadge', 'neutral', sp.acquiring ? 'Acquiring' : 'Idle');

    kvSmart('trace', systemTraceRows(snap, s.server_time_unix));
    const envRows = environmentRows(snap).filter(r => !(/wind$/.test(String(r[0])) && String(r[1]) === '-'));
    const ntp = ntpRow(snap);
    if (ntp) envRows.push(ntp);
    kvSmart('environment', envRows);
    kv('paths', {snapshot: shortPathText(s.paths?.snapshot, 46), events: shortPathText(s.paths?.events, 46), plan: shortPathText(s.paths?.plan, 46)}, [['snapshot','snapshot'], ['events','events'], ['plan','plan']]);
    for (const el of document.querySelectorAll('#paths .v')) { const k = el.previousElementSibling?.textContent; el.title = s.paths?.[k] ?? el.title; }

    const rows = (s.events || []).slice(-10).reverse().map(ev => {
      const t = typeof ev.time_unix === 'number' ? new Date(ev.time_unix*1000).toLocaleTimeString([], {hour12: false}) : String(ev.seq ?? '');
      const name = String(ev.event ?? '').replace('integration_', 'int_').replace('plan_item_', 'item_');
      const detail = [ev.phase, ev.id ?? ev.obs_id, ev.line_index ?? ev.line_index0].filter(x => x !== undefined && x !== null && x !== '').join('/');
      return `<tr><td title="${esc(ev.seq ?? '')}">${esc(t)}</td><td class="${eventRoleClass(ev.event)}" title="${esc(ev.event ?? '')}">${esc(name)}</td><td>${esc(detail)}</td></tr>`;
    }).join('');
    document.getElementById('events').innerHTML = `<table><thead><tr><th>time</th><th>event</th><th>detail</th></tr></thead><tbody>${rows || '<tr><td colspan="3">-</td></tr>'}</tbody></table>`;
    document.getElementById('terminal').textContent = s.rendered || '';

    renderHero(snap, psummary, s, fresh, life.state, finalState);
    const lst = lstDisplayText(snap);
    document.getElementById('clockLst').textContent = lst === '-' ? '--:--:--' : lst;
    renderTimeSource(snap);
    renderFreshness(fresh, finalState, life.state);
    renderAlerts(computeAlerts(snap, fresh, finalState));
  } catch (err) {
    document.getElementById('message').innerHTML = `<span class="err">${esc(err)}</span>`;
    setBadge('freshBadge', 'danger', 'Offline');
    const box = document.getElementById('alerts');
    box.setAttribute('variant', 'danger');
    document.getElementById('alertTitle').textContent = '1 alert';
    document.getElementById('alertList').innerHTML = `<span class="lv-danger">Cannot read progress — values on this page are old (${esc(err)})</span>`;
  }
}

// Panel owns one model per browser. The template keeps the cards in light
// DOM for Web Awesome, the layout editor and Plan view's ResizeObserver.
export function render({ model }) {
  initLayoutEditor();
  initPlanPlotControls();
  initChrome();
  const paint = () => renderProgress(model.snapshot);
  model.on('snapshot', paint);
  paint();

  const refreshMs = model.refresh_ms;
  const frameTimeout = Math.max(3000, 4 * refreshMs);
  const watchdog = setInterval(() => {
    if (Date.now() - lastFrame > frameTimeout) {
      renderProgress({dashboard_error: 'No dashboard updates'});
    }
  }, refreshMs);
  model.on('remove', () => clearInterval(watchdog));

  const footer = document.createElement('span');
  footer.textContent = `NECST observation progress · auto refresh ${refreshMs} ms · read-only`;
  return footer;
}
