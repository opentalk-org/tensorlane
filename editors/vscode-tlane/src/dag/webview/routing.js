// -------------------------------------------------------------------------
// Obstacle-Free Smooth Wire Routing (Zero Node-Overlap Bezier & Gutter Lanes)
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

function collectObstaclesForEdge(e) {
  const srcCid = nodeToContainer.get(e.from) || null;
  const dstCid = nodeToContainer.get(e.to) || null;
  const isInternal = Boolean(srcCid && srcCid === dstCid);
  const obs = [];

  if (isInternal) {
    const g = containerById.get(srcCid);
    if (g && g.memberIds) {
      for (const mid of g.memberIds) {
        if (mid === e.from || mid === e.to) continue;
        const m = nodeMap.get(mid);
        if (m) obs.push({ x: m.x, y: m.y, w: m.w, h: m.h });
      }
    }
    return { obs, container: g || null };
  }

  for (const g of containerById.values()) {
    if (!g.visible || g.id === srcCid || g.id === dstCid) continue;
    obs.push({ x: g.x, y: g.y, w: g.w, h: g.h });
  }
  for (const n of nodes) {
    if (nodeToContainer.has(n.id)) continue;
    if (n.id === e.from || n.id === e.to) continue;
    obs.push({ x: n.x, y: n.y, w: n.w, h: n.h });
  }
  return { obs, container: null };
}

function findClearGutterLane(sx, sy, txp, typ, spanObs, container) {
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

  const cands = [];
  const topY = merged[0][0] - 14;
  cands.push({
    y: topY,
    kind: "top",
    minY: -Infinity,
    maxY: merged[0][0] - 5,
    laneKey: "top:" + Math.round(topY / 16),
  });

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
    let cost = Math.abs(c.y - sy) + Math.abs(c.y - typ);
    if (container) {
      const cTop = container.y + CONTAINER_HEADER_H + 6;
      const cBot = container.y + container.h - 6;
      if (c.y < cTop || c.y > cBot) cost += 120;
    }
    if (cost < bestCost) {
      bestCost = cost;
      best = c;
    }
  }
  return best;
}

function computeAllEdgeRoutes(visibleEdges) {
  const routes = new Map();
  const routedEntries = [];
  const laneBuckets = new Map();

  for (const e of visibleEdges) {
    const pt = findEdgeEndpoints(e);
    if (!pt) continue;

    const { obs, container } = collectObstaclesForEdge(e);
    const minX = Math.min(pt.sx, pt.tx);
    const maxX = Math.max(pt.sx, pt.tx);
    const padX = 7;
    const padY = 8;

    const spanObs = [];
    let hitsAny = false;
    for (const o of obs) {
      if (o.x + o.w + padX < minX + 2 || o.x - padX > maxX - 2) continue;
      spanObs.push(o);
      const inflated = {
        x: o.x - padX,
        y: o.y - padY,
        w: o.w + padX * 2,
        h: o.h + padY * 2,
      };
      if (!hitsAny && bezierHitsBox(pt.sx, pt.sy, pt.tx, pt.ty, inflated)) {
        hitsAny = true;
      }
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

    const lane = findClearGutterLane(pt.sx, pt.sy, pt.tx, pt.ty, spanObs, container);
    const entry = { edge: e, pt, lane, spanObs };
    routedEntries.push(entry);
    if (!laneBuckets.has(lane.laneKey)) laneBuckets.set(lane.laneKey, []);
    laneBuckets.get(lane.laneKey).push(entry);
  }

  // Assign clean per-wire lane stagger (7px tracks) and stub offsets
  for (const bucket of laneBuckets.values()) {
    bucket.sort((a, b) => a.pt.sy - b.pt.sy);
    const count = bucket.length;
    for (let i = 0; i < count; i++) {
      const entry = bucket[i];
      const { pt, lane, spanObs } = entry;
      const centeredIdx = i - (count - 1) / 2;
      let gutterY = lane.y + centeredIdx * 7;
      if (lane.kind === "top") gutterY = lane.y - i * 7;
      else if (lane.kind === "bot") gutterY = lane.y + i * 7;
      else gutterY = Math.max(lane.minY, Math.min(lane.maxY, gutterY));

      const leftMostObsX = spanObs.reduce((m, o) => Math.min(m, o.x), Infinity);
      const rightMostObsX = spanObs.reduce((m, o) => Math.max(m, o.x + o.w), -Infinity);

      let stubOutX;
      let stubInX;
      if (pt.tx >= pt.sx - 12) {
        const maxSafeOut = Number.isFinite(leftMostObsX) ? leftMostObsX - 14 : pt.sx + 24;
        const minSafeIn = Number.isFinite(rightMostObsX) ? rightMostObsX + 14 : pt.tx - 24;
        const baseOut = Math.min(pt.sx + 24 + (i % 4) * 6, maxSafeOut);
        const baseIn = Math.max(pt.tx - 24 - (i % 4) * 6, minSafeIn);
        stubOutX = Math.max(pt.sx + 10, baseOut);
        stubInX = Math.min(pt.tx - 10, baseIn);
        if (stubOutX > stubInX) {
          const mid = (pt.sx + pt.tx) / 2;
          stubOutX = mid;
          stubInX = mid;
        }
      } else {
        stubOutX = pt.sx + 24 + (i % 4) * 6;
        stubInX = pt.tx - 24 - (i % 4) * 6;
      }

      const points = [
        { x: pt.sx, y: pt.sy },
        { x: stubOutX, y: pt.sy },
        { x: stubOutX, y: gutterY },
        { x: stubInX, y: gutterY },
        { x: stubInX, y: pt.ty },
        { x: pt.tx, y: pt.ty },
      ];
      routes.set(entry.edge, { kind: "routed", pt, points });
    }
  }

  return routes;
}

function traceRoundedPolyline(points, radius) {
  if (!points || points.length < 2) return;
  ctx.beginPath();
  ctx.moveTo(points[0].x, points[0].y);
  for (let i = 1; i < points.length - 1; i++) {
    const prev = points[i - 1];
    const curr = points[i];
    const next = points[i + 1];
    const d1 = Math.hypot(curr.x - prev.x, curr.y - prev.y);
    const d2 = Math.hypot(next.x - curr.x, next.y - curr.y);
    const r = Math.min(radius, d1 / 2, d2 / 2);
    if (r < 0.5) ctx.lineTo(curr.x, curr.y);
    else ctx.arcTo(curr.x, curr.y, next.x, next.y, r);
  }
  const last = points[points.length - 1];
  ctx.lineTo(last.x, last.y);
}

function traceEdgeRoute(route) {
  const pt = route.pt;
  if (route.kind === "routed" && route.points) {
    traceRoundedPolyline(route.points, 15);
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
