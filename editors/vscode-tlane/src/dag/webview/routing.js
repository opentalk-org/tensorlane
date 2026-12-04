// -------------------------------------------------------------------------
// ELK Orthogonal Polyline + Dynamic Fallback Wire Routing
// -------------------------------------------------------------------------
function pointInBox(x, y, b) {
  return x >= b.x && x <= b.x + b.w && y >= b.y && y <= b.y + b.h;
}

function segmentIntersectsBox(x1, y1, x2, y2, b) {
  let t0 = 0;
  let t1 = 1;
  const dx = x2 - x1;
  const dy = y2 - y1;
  const checks = [
    [-dx, x1 - b.x],
    [dx, b.x + b.w - x1],
    [-dy, y1 - b.y],
    [dy, b.y + b.h - y1],
  ];
  for (let i = 0; i < 4; i++) {
    const p = checks[i][0];
    const q = checks[i][1];
    if (Math.abs(p) < 1e-6) {
      if (q < 0) return false;
    } else {
      const r = q / p;
      if (p < 0) {
        if (r > t1) return false;
        if (r > t0) t0 = r;
      } else {
        if (r < t0) return false;
        if (r < t1) t1 = r;
      }
    }
  }
  return t0 <= t1;
}

function bezierHitsBox(sx, sy, txp, typ, b) {
  if (segmentIntersectsBox(sx, sy, txp, typ, b)) return true;
  const dx = Math.max(48, Math.min(220, Math.abs(txp - sx) * 0.48));
  const c1x = sx + dx;
  const c2x = txp - dx;
  for (let i = 1; i <= 7; i++) {
    const t = i / 8;
    const mt = 1 - t;
    const x = mt * mt * mt * sx + 3 * mt * mt * t * c1x + 3 * mt * t * t * c2x + t * t * t * txp;
    const y = mt * mt * mt * sy + 3 * mt * mt * t * sy + 3 * mt * t * t * typ + t * t * t * typ;
    if (pointInBox(x, y, b)) return true;
  }
  return false;
}

function canUseElkRoute(e) {
  if (!e.routePoints || e.routePoints.length < 2) return false;
  if (userPositions.has(e.from) || userPositions.has(e.to)) return false;
  if (collapsedNodes.has(e.from) || collapsedNodes.has(e.to)) return false;
  return true;
}

function findClearGutterLane(sx, sy, txp, typ, spanObs) {
  const padY = 9;
  const intervals = spanObs
    .map((o) => [o.y - padY, o.y + o.h + padY])
    .sort((a, b) => a[0] - b[0]);

  const merged = [];
  for (const iv of intervals) {
    if (!merged.length || iv[0] > merged[merged.length - 1][1]) {
      merged.push([iv[0], iv[1]]);
    } else {
      merged[merged.length - 1][1] = Math.max(merged[merged.length - 1][1], iv[1]);
    }
  }

  const cands = [
    {
      y: merged[0][0] - 14,
      kind: "top",
      minY: -Infinity,
      maxY: merged[0][0] - 5,
      laneKey: "top:" + Math.round((merged[0][0] - 14) / 16),
    },
  ];

  for (let i = 0; i < merged.length - 1; i++) {
    const gapTop = merged[i][1];
    const gapBot = merged[i + 1][0];
    if (gapBot - gapTop >= 8) {
      const mid = (gapTop + gapBot) / 2;
      cands.push({
        y: mid,
        kind: "gap",
        minY: gapTop + 3,
        maxY: gapBot - 3,
        laneKey: "gap:" + Math.round(mid / 16),
      });
    }
  }

  const botY = merged[merged.length - 1][1] + 14;
  cands.push({
    y: botY,
    kind: "bot",
    minY: merged[merged.length - 1][1] + 5,
    maxY: Infinity,
    laneKey: "bot:" + Math.round(botY / 16),
  });

  let best = cands[0];
  let bestCost = Infinity;
  for (const c of cands) {
    const cost = Math.abs(c.y - sy) + Math.abs(c.y - typ);
    if (cost < bestCost) {
      bestCost = cost;
      best = c;
    }
  }
  return best;
}

function computeRouteBBox(route) {
  if (route.points && route.points.length > 0) {
    let minX = Infinity;
    let minY = Infinity;
    let maxX = -Infinity;
    let maxY = -Infinity;
    for (let i = 0; i < route.points.length; i++) {
      const p = route.points[i];
      if (p.x < minX) minX = p.x;
      if (p.y < minY) minY = p.y;
      if (p.x > maxX) maxX = p.x;
      if (p.y > maxY) maxY = p.y;
    }
    return { minX: minX - 8, minY: minY - 8, maxX: maxX + 8, maxY: maxY + 8 };
  }
  const pt = route.pt;
  const isBack = route.kind === "back" || pt.tx < pt.sx - 12;
  const archPad = isBack ? Math.max(66, Math.min(140, Math.abs(pt.sx - pt.tx) * 0.25)) : 12;
  const spanPad = isBack ? Math.max(90, Math.abs(pt.sx - pt.tx) * 0.45) : 12;
  return {
    minX: Math.min(pt.sx, pt.tx) - spanPad,
    minY: Math.min(pt.sy, pt.ty) - archPad,
    maxX: Math.max(pt.sx, pt.tx) + spanPad,
    maxY: Math.max(pt.sy, pt.ty) + 12,
  };
}

function getEdgeRoutes() {
  if (!cachedEdgeRoutes) {
    cachedEdgeRoutes = computeAllEdgeRoutes(edges);
  }
  return cachedEdgeRoutes;
}

function computeAllEdgeRoutes(visibleEdges) {
  const routes = new Map();
  const laneBuckets = new Map();

  for (const e of visibleEdges) {
    const pt = findEdgeEndpoints(e);
    if (!pt) continue;

    // Fast path: exact ELK orthogonal route when neither endpoint was manually dragged/collapsed
    if (canUseElkRoute(e)) {
      routes.set(e, { kind: "elk", pt, points: e.routePoints });
      continue;
    }

    // Dynamic fallback routing for manually dragged / collapsed nodes
    const minX = Math.min(pt.sx, pt.tx);
    const maxX = Math.max(pt.sx, pt.tx);
    const padX = 7;
    const padY = 8;
    const spanObs = [];
    let hitsAny = false;

    for (const n of nodes) {
      if (n.id === e.from || n.id === e.to) continue;
      if (n.x + n.w + padX < minX + 2 || n.x - padX > maxX - 2) continue;
      spanObs.push(n);
      const inflated = { x: n.x - padX, y: n.y - padY, w: n.w + padX * 2, h: n.h + padY * 2 };
      if (!hitsAny && bezierHitsBox(pt.sx, pt.sy, pt.tx, pt.ty, inflated)) hitsAny = true;
    }

    const isBack = Boolean(e.isBackEdge || pt.tx < pt.sx - 12);
    if (!hitsAny && !isBack) {
      routes.set(e, { kind: "bezier", pt });
      continue;
    }
    if (!spanObs.length) {
      routes.set(e, { kind: "back", pt });
      continue;
    }

    const lane = findClearGutterLane(pt.sx, pt.sy, pt.tx, pt.ty, spanObs);
    const entry = { edge: e, pt, lane, spanObs };
    if (!laneBuckets.has(lane.laneKey)) laneBuckets.set(lane.laneKey, []);
    laneBuckets.get(lane.laneKey).push(entry);
  }

  for (const bucket of laneBuckets.values()) {
    bucket.sort((a, b) => a.pt.sy - b.pt.sy);
    const count = bucket.length;
    for (let i = 0; i < count; i++) {
      const { edge, pt, lane, spanObs } = bucket[i];
      const centeredIdx = i - (count - 1) / 2;
      let gutterY = lane.y + centeredIdx * 7;
      if (lane.kind === "top") gutterY = lane.y - i * 7;
      else if (lane.kind === "bot") gutterY = lane.y + i * 7;
      else gutterY = Math.max(lane.minY, Math.min(lane.maxY, gutterY));

      const leftObs = spanObs.reduce((m, o) => Math.min(m, o.x), Infinity);
      const rightObs = spanObs.reduce((m, o) => Math.max(m, o.x + o.w), -Infinity);

      let stubOutX;
      let stubInX;
      if (pt.tx >= pt.sx - 12) {
        const maxSafeOut = Number.isFinite(leftObs) ? leftObs - 14 : pt.sx + 24;
        const minSafeIn = Number.isFinite(rightObs) ? rightObs + 14 : pt.tx - 24;
        stubOutX = Math.max(pt.sx + 10, Math.min(pt.sx + 24 + (i % 4) * 6, maxSafeOut));
        stubInX = Math.min(pt.tx - 10, Math.max(pt.tx - 24 - (i % 4) * 6, minSafeIn));
        if (stubOutX > stubInX) {
          const mid = (pt.sx + pt.tx) / 2;
          stubOutX = mid;
          stubInX = mid;
        }
      } else {
        stubOutX = pt.sx + 24 + (i % 4) * 6;
        stubInX = pt.tx - 24 - (i % 4) * 6;
      }

      routes.set(edge, {
        kind: "routed",
        pt,
        points: [
          { x: pt.sx, y: pt.sy },
          { x: stubOutX, y: pt.sy },
          { x: stubOutX, y: gutterY },
          { x: stubInX, y: gutterY },
          { x: stubInX, y: pt.ty },
          { x: pt.tx, y: pt.ty },
        ],
      });
    }
  }

  for (const route of routes.values()) {
    route.bbox = computeRouteBBox(route);
  }

  return routes;
}

/** Draw orthogonal polyline with smooth quadratic corner fillets (exact metrics-viewer style). */
function traceRoundedPolyline(points, radius) {
  if (!points || points.length < 2) return;
  ctx.beginPath();
  ctx.moveTo(points[0].x, points[0].y);
  for (let i = 1; i < points.length - 1; i++) {
    const before = points[i - 1];
    const point = points[i];
    const after = points[i + 1];
    const a = Math.hypot(point.x - before.x, point.y - before.y);
    const b = Math.hypot(after.x - point.x, after.y - point.y);
    if (a < 0.5 || b < 0.5) continue;
    const r = Math.min(radius, a / 2, b / 2);
    const x1 = point.x + ((before.x - point.x) / a) * r;
    const y1 = point.y + ((before.y - point.y) / a) * r;
    const x2 = point.x + ((after.x - point.x) / b) * r;
    const y2 = point.y + ((after.y - point.y) / b) * r;
    ctx.lineTo(x1, y1);
    ctx.quadraticCurveTo(point.x, point.y, x2, y2);
  }
  const last = points[points.length - 1];
  ctx.lineTo(last.x, last.y);
}

function traceEdgeRoute(route) {
  const pt = route.pt;
  if (route.kind === "elk" && route.points) {
    traceRoundedPolyline(route.points, 8);
    return;
  }
  if (route.kind === "routed" && route.points) {
    traceRoundedPolyline(route.points, 12);
    return;
  }
  ctx.beginPath();
  ctx.moveTo(pt.sx, pt.sy);
  if (route.kind === "back" || pt.tx < pt.sx - 12) {
    const span = Math.max(90, Math.abs(pt.sx - pt.tx) * 0.45);
    const archY = Math.min(pt.sy, pt.ty) - Math.max(58, Math.min(130, Math.abs(pt.sx - pt.tx) * 0.22));
    ctx.bezierCurveTo(pt.sx + span, archY, pt.tx - span, archY, pt.tx, pt.ty);
  } else {
    const dx = Math.max(48, Math.min(220, Math.abs(pt.tx - pt.sx) * 0.48));
    ctx.bezierCurveTo(pt.sx + dx, pt.sy, pt.tx - dx, pt.ty, pt.tx, pt.ty);
  }
}
