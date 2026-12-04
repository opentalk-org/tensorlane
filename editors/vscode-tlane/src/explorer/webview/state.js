const vscode = acquireVsCodeApi();

const AUDIO_RE = /\.(wav|mp3|flac|ogg|m4a)(?:\?.*)?$/i;
const IMAGE_RE = /\.(png|jpg|jpeg|webp)(?:\?.*)?$/i;

const metaInfo = document.getElementById("metaInfo");
const versionSelect = document.getElementById("versionSelect");
const runTargetBtn = document.getElementById("runTargetBtn");
const dryRunBtn = document.getElementById("dryRunBtn");
const refreshBtn = document.getElementById("refreshBtn");
const modeWhereBtn = document.getElementById("modeWhereBtn");
const modeSqlBtn = document.getElementById("modeSqlBtn");
const queryInput = document.getElementById("queryInput");
const historySelect = document.getElementById("historySelect");
const colsBtn = document.getElementById("colsBtn");
const colsPopover = document.getElementById("colsPopover");
const exportBtn = document.getElementById("exportBtn");
const exportPopover = document.getElementById("exportPopover");
const exportCsvBtn = document.getElementById("exportCsvBtn");
const exportJsonlBtn = document.getElementById("exportJsonlBtn");
const banner = document.getElementById("banner");
const gridWrap = document.getElementById("gridWrap");
const pagerInfo = document.getElementById("pagerInfo");
const pageSizeSelect = document.getElementById("pageSizeSelect");
const prevPageBtn = document.getElementById("prevPageBtn");
const nextPageBtn = document.getElementById("nextPageBtn");
const drawer = document.getElementById("drawer");
const drawerRowLabel = document.getElementById("drawerRowLabel");
const drawerContent = document.getElementById("drawerContent");
const drawerCloseBtn = document.getElementById("drawerCloseBtn");
const lightbox = document.getElementById("lightbox");
const lightboxImg = document.getElementById("lightboxImg");
const lightboxCaption = document.getElementById("lightboxCaption");

let mode = "where"; // "where" | "sql"
let pageSize = 50;
let offset = 0;
let totalRows = null;
let sortCol = null;
let sortDir = "ASC";
let selectedVersion = "";
let allColumns = Array.isArray(INIT.initialColumns) ? [...INIT.initialColumns] : [];
let hiddenColumns = new Set();
let currentRows = [];
let mediaUris = {};
let queryHistory = Array.isArray(INIT.history) ? [...INIT.history] : [];
let selectedRowIdx = -1;
let activeTab = "fields";
let traceCache = new Map();
let errorsCache = new Map();
let activeAudioEl = null;
let activeAudioBtn = null;

function escHtml(s) {
  return String(s == null ? "" : s)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function visibleColumns() {
  return allColumns.filter((c) => !hiddenColumns.has(c));
}

function renderHistory() {
  historySelect.innerHTML = '<option value="">History…</option>';
  for (const q of queryHistory) {
    const opt = document.createElement("option");
    opt.value = q;
    opt.textContent = q.length > 42 ? q.slice(0, 42) + "…" : q;
    historySelect.appendChild(opt);
  }
}

function renderColsPopover() {
  colsPopover.innerHTML = "";
  const actions = document.createElement("div");
  actions.className = "popover-actions";
  const showAll = document.createElement("button");
  showAll.className = "popover-link";
  showAll.textContent = "Show all";
  showAll.onclick = () => {
    hiddenColumns.clear();
    renderColsPopover();
    renderGrid();
  };
  const hideSys = document.createElement("button");
  hideSys.className = "popover-link";
  hideSys.textContent = "Hide _sys";
  hideSys.onclick = () => {
    for (const c of allColumns) {
      if (c.startsWith("_")) hiddenColumns.add(c);
    }
    renderColsPopover();
    renderGrid();
  };
  actions.appendChild(showAll);
  actions.appendChild(hideSys);
  colsPopover.appendChild(actions);

  for (const col of allColumns) {
    const lbl = document.createElement("label");
    lbl.className = "col-check";
    const cb = document.createElement("input");
    cb.type = "checkbox";
    cb.checked = !hiddenColumns.has(col);
    cb.onchange = () => {
      if (cb.checked) hiddenColumns.delete(col);
      else hiddenColumns.add(col);
      renderGrid();
    };
    lbl.appendChild(cb);
    lbl.appendChild(document.createTextNode(col));
    colsPopover.appendChild(lbl);
  }
}

function setMode(nextMode) {
  mode = nextMode;
  modeWhereBtn.classList.toggle("active", mode === "where");
  modeSqlBtn.classList.toggle("active", mode === "sql");
  queryInput.placeholder =
    mode === "where"
      ? "Filter rows (e.g. score > 0.8) — Enter to run"
      : "SELECT * FROM " + INIT.tableName + " LIMIT 100 — Enter to run";
}

// Multimodal helpers
function getBlobPath(val) {
  if (typeof val === "string") return val.trim();
  if (val && typeof val === "object" && !Array.isArray(val) && typeof val.path === "string") {
    return val.path.trim();
  }
  return null;
}

function getTensorNumbers(val) {
  if (Array.isArray(val) && val.length >= 8 && val.every((x) => typeof x === "number" && Number.isFinite(x))) {
    return { nums: val, shape: [val.length] };
  }
  if (
    val &&
    typeof val === "object" &&
    !Array.isArray(val) &&
    Array.isArray(val.data) &&
    val.data.length >= 8 &&
    val.data.every((x) => typeof x === "number" && Number.isFinite(x))
  ) {
    return { nums: val.data, shape: Array.isArray(val.shape) ? val.shape : [val.data.length] };
  }
  return null;
}

function buildSparklineSvg(nums) {
  const W = 64;
  const H = 18;
  const step = Math.max(1, Math.floor(nums.length / 32));
  const sampled = [];
  for (let i = 0; i < nums.length; i += step) sampled.push(nums[i]);
  let min = Infinity;
  let max = -Infinity;
  for (const n of sampled) {
    if (n < min) min = n;
    if (n > max) max = n;
  }
  const span = max - min || 1;
  const pts = sampled
    .map((n, i) => {
      const x = sampled.length > 1 ? (i / (sampled.length - 1)) * (W - 2) + 1 : W / 2;
      const y = H - 2 - ((n - min) / span) * (H - 4);
      return x.toFixed(1) + "," + y.toFixed(1);
    })
    .join(" ");
  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  svg.setAttribute("class", "sparkline");
  svg.setAttribute("width", String(W));
  svg.setAttribute("height", String(H));
  svg.setAttribute("viewBox", "0 0 " + W + " " + H);
  const poly = document.createElementNS("http://www.w3.org/2000/svg", "polyline");
  poly.setAttribute("fill", "none");
  poly.setAttribute("stroke", "var(--vscode-textLink-foreground, #58a6ff)");
  poly.setAttribute("stroke-width", "1.3");
  poly.setAttribute("points", pts);
  svg.appendChild(poly);
  return svg;
}

function fmtNumShort(n) {
  if (Math.abs(n) >= 1000 || (n !== 0 && Math.abs(n) < 0.01)) return n.toExponential(1);
  return Number(n.toFixed(2)).toString();
}

function baseName(p) {
  const clean = p.split("?")[0];
  const parts = clean.split(/[\\/]/);
  return parts[parts.length - 1] || clean;
}
