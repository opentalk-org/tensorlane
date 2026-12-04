// -------------------------------------------------------------------------
// Theme & ComfyUI / metrics-viewer Palette + Persistence Meta + Shared State
// -------------------------------------------------------------------------
const PALETTE = {
  canvas: "#141518",
  gridDot: "rgba(185, 190, 196, 0.14)",
  gridMajor: "rgba(185, 190, 196, 0.055)",
  nodeBg: "#1e2026",
  nodeBgCollapsed: "#1e2026",
  nodeBorder: "#2f353c",
  nodeBorderHover: "#5b6470",
  nodeBorderSelected: "#609efa",
  opBarBg: "#17191f",
  opBarBorder: "rgba(255, 255, 255, 0.05)",
  fg: "#e5e8ec",
  fgSecondary: "#b9bec4",
  fgMuted: "#999fa7",
  fgDisabled: "#646971",
  socketHole: "#141518",
  backEdge: "#f59e0b",
};

const KIND_HEADERS = {
  editable: { bg: "#1f5f4a", accent: "#34d399", label: "root" },
  table: { bg: "#1e4b7a", accent: "#60a5fa", label: "table" },
  op: { bg: "#3b2f7a", accent: "#818cf8", label: "ƒ op" },
  view: { bg: "#7a4f12", accent: "#f59e0b", label: "view" },
  value: { bg: "#4e337a", accent: "#a78bfa", label: "value" },
  actor: { bg: "#7a284b", accent: "#fb7185", label: "actor" },
};

const STATUS_COLORS = {
  cached: "#3fb950",
  stale: "#d29922",
  new: "#58a6ff",
  error: "#f85149",
  unknown: "#646971",
};

const TYPE_COLORS = {
  str: "#4ade80",
  num: "#38bdf8",
  blob: "#fb923c",
  tensor: "#c084fc",
  json: "#facc15",
  table: "#60a5fa",
  default: "#94a3b8",
};

function persistenceMeta(tier) {
  if (tier === "*=") {
    return {
      icon: "●",
      label: "SAVED+CACHE",
      shortLabel: "SAVED+",
      sigil: "*=",
      color: "#34d399",
      bg: "rgba(52, 211, 153, 0.16)",
      border: "#34d399",
      borderWidth: 2,
      dashed: false,
      opacity: 1.0,
    };
  }
  if (tier === "$=") {
    return {
      icon: "●",
      label: "SAVED",
      shortLabel: "SAVED",
      sigil: "$=",
      color: "#60a5fa",
      bg: "rgba(96, 165, 250, 0.16)",
      border: "#60a5fa",
      borderWidth: 1.5,
      dashed: false,
      opacity: 1.0,
    };
  }
  if (tier === "~=") {
    return {
      icon: "◐",
      label: "CACHED",
      shortLabel: "CACHED",
      sigil: "~=",
      color: "#c084fc",
      bg: "rgba(192, 132, 252, 0.15)",
      border: "#c084fc",
      borderWidth: 1.2,
      dashed: false,
      opacity: 0.96,
    };
  }
  return {
    icon: "○",
    label: "EPHEMERAL",
    shortLabel: "EPHEM",
    sigil: "=",
    color: "#94a3b8",
    bg: "rgba(148, 163, 184, 0.12)",
    border: "rgba(148, 163, 184, 0.65)",
    borderWidth: 1.2,
    dashed: true,
    opacity: 0.8,
  };
}

const FONT_SANS = getComputedStyle(document.documentElement).getPropertyValue("--font-sans").trim() || "sans-serif";
const FONT_MONO = getComputedStyle(document.documentElement).getPropertyValue("--font-mono").trim() || "monospace";

// Geometry constants
const HEADER_H = 30;
const OP_BAR_H = 24;
const SOCKET_ROW_H = 20;
const PAD_TOP = 8;
const PAD_BOT = 10;
const MORE_FOOTER_H = 22;
const NODE_RADIUS = 8;
const SOCKET_R = 4.6;
const MAX_VISIBLE_COLS = 64;
const DEFAULT_NODE_W = 272;

// Table container & LOD constants
const CONTAINER_HEADER_H = 34;
const CONTAINER_PAD = 18;
const COLLAPSED_CONTAINER_W = 260;
const COLLAPSED_CONTAINER_H = 58;
const INNER_COL_GAP = 84;
const INNER_ROW_GAP = 32;
const OUTER_COL_GAP = 108;
const OUTER_ROW_GAP = 42;
const LOD_MACRO_SCALE = 0.52;

// DOM references
const canvas = document.getElementById("dagCanvas");
const ctx = canvas.getContext("2d");
const minimapCanvas = document.getElementById("minimapCanvas");
const mctx = minimapCanvas.getContext("2d");
const minimapWrap = document.getElementById("minimapWrap");
const emptyOverlay = document.getElementById("emptyOverlay");
const searchInput = document.getElementById("searchInput");
const zoomResetBtn = document.getElementById("zoomResetBtn");
const toggleTablesBtn = document.getElementById("toggleTablesBtn");
const hudCounts = document.getElementById("hudCounts");
const countsDiv = document.getElementById("countsDiv");
const nodeCountBadge = document.getElementById("nodeCountBadge");
const tooltipEl = document.getElementById("tooltip");
const ctxMenuEl = document.getElementById("ctxMenu");
const ctxHeaderEl = document.getElementById("ctxHeader");
const ctxCollapseLabel = document.getElementById("ctxCollapseLabel");

let viewW = window.innerWidth;
let viewH = window.innerHeight;
let dpr = Math.max(1, window.devicePixelRatio || 1);

// Camera transform: screen = world * scale + (tx, ty)
let tx = 40;
let ty = 40;
let scale = 1;

// Persistent UI state across plan refreshes
const collapsedNodes = new Set();
const collapsedContainers = new Set();
const expandedColsNodes = new Set();
const userPositions = new Map(); // id -> { x, y }

// Live graph structures
let nodes = [];
let edges = [];
let groups = [];
let nodeMap = new Map();
let containerById = new Map();
let nodeToContainer = new Map();
let incomingByNode = new Map();
let outgoingByNode = new Map();

// Interaction state
let hoveredNodeId = null;
let hoveredChevronId = null;
let hoveredMoreId = null;
let hoveredContainerId = null;
let hoveredContainerChevId = null;
let selectedNodeId = null;
let searchQuery = "";
let searchMatches = new Set();
let contextTargetId = null;
let contextTargetContainerId = null;

let pointerMode = "none"; // "none" | "pan" | "dragNode" | "dragContainer" | "minimap"
let dragNodeId = null;
let dragContainerId = null;
let dragStartScreenX = 0;
let dragStartScreenY = 0;
let dragStartWorldX = 0;
let dragStartWorldY = 0;
let dragContainerMemberStarts = new Map();
let dragMoved = false;
let panStartTx = 0;
let panStartTy = 0;
let lastClickTime = 0;
let lastClickNodeId = null;

// Minimap cached transform
let mmTransform = { minX: 0, minY: 0, s: 1, ox: 0, oy: 0 };

// Dirty-flag rAF scheduler (zero idle CPU)
let dirty = false;
let rafId = 0;
function scheduleRender() {
  if (dirty) return;
  dirty = true;
  rafId = requestAnimationFrame(() => {
    dirty = false;
    rafId = 0;
    renderFrame();
  });
}
