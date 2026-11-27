// Bounding boxes, hit testing and moving objects.
import { board } from './board.js';
import { ctx, fontOf, ui } from './state.js';
import { clone, round } from './util.js';

export function bbox(o) {
  switch (o.type) {
    case 'stroke': {
      let x1 = Infinity, y1 = Infinity, x2 = -Infinity, y2 = -Infinity;
      for (const [x, y] of o.points) {
        x1 = Math.min(x1, x); y1 = Math.min(y1, y);
        x2 = Math.max(x2, x); y2 = Math.max(y2, y);
      }
      const p = o.width / 2;
      return { x: x1 - p, y: y1 - p, w: x2 - x1 + 2 * p, h: y2 - y1 + 2 * p };
    }
    case 'rect': case 'ellipse':
      return { x: Math.min(o.x, o.x + o.w), y: Math.min(o.y, o.y + o.h), w: Math.abs(o.w), h: Math.abs(o.h) };
    case 'line': case 'arrow':
      return { x: Math.min(o.x1, o.x2), y: Math.min(o.y1, o.y2), w: Math.abs(o.x2 - o.x1), h: Math.abs(o.y2 - o.y1) };
    case 'text':
      ctx.font = fontOf(o);
      return { x: o.x, y: o.y, w: ctx.measureText(o.text).width, h: o.size * 1.25 };
  }
  return { x: 0, y: 0, w: 0, h: 0 };
}

function distToSegment(px, py, x1, y1, x2, y2) {
  const dx = x2 - x1, dy = y2 - y1;
  const len2 = dx * dx + dy * dy;
  let t = len2 ? ((px - x1) * dx + (py - y1) * dy) / len2 : 0;
  t = Math.max(0, Math.min(1, t));
  return Math.hypot(px - (x1 + t * dx), py - (y1 + t * dy));
}

function hitTest(o, x, y, tol) {
  switch (o.type) {
    case 'stroke': {
      const r = o.width / 2 + tol;
      const pts = o.points;
      if (pts.length === 1) return Math.hypot(x - pts[0][0], y - pts[0][1]) <= r;
      for (let i = 1; i < pts.length; i++) {
        if (distToSegment(x, y, pts[i - 1][0], pts[i - 1][1], pts[i][0], pts[i][1]) <= r) return true;
      }
      return false;
    }
    case 'line': case 'arrow':
      return distToSegment(x, y, o.x1, o.y1, o.x2, o.y2) <= o.width / 2 + tol;
    case 'rect': {
      const b = bbox(o);
      const inOuter = x >= b.x - tol && x <= b.x + b.w + tol && y >= b.y - tol && y <= b.y + b.h + tol;
      if (!inOuter) return false;
      if (o.fill) return true;
      // an unfilled rectangle is only hit on its outline
      const m = tol + o.width / 2;
      return !(x > b.x + m && x < b.x + b.w - m && y > b.y + m && y < b.y + b.h - m);
    }
    case 'ellipse': {
      const b = bbox(o);
      const rx = b.w / 2, ry = b.h / 2;
      if (rx < 1 || ry < 1) return false;
      const d = Math.sqrt(((x - b.x - rx) / rx) ** 2 + ((y - b.y - ry) / ry) ** 2);
      if (o.fill) return d <= 1 + tol / Math.min(rx, ry);
      return Math.abs(d - 1) * Math.min(rx, ry) <= tol + o.width / 2;
    }
    case 'text': {
      const b = bbox(o);
      return x >= b.x - tol && x <= b.x + b.w + tol && y >= b.y - tol && y <= b.y + b.h + tol;
    }
  }
  return false;
}

/** The object on top at a point, or null. */
export function topmostAt(x, y, tol) {
  const list = Array.from(board.objects.values());
  for (let i = list.length - 1; i >= 0; i--) {
    try {
      if (!ui.hiddenIds.has(list[i].id) && hitTest(list[i], x, y, tol)) return list[i];
    } catch (e) { /* an object we cannot make sense of is never hit */ }
  }
  return null;
}

export function translated(o, dx, dy) {
  const c = clone(o);
  switch (c.type) {
    case 'stroke':
      c.points = c.points.map(([x, y]) => [round(x + dx), round(y + dy)]);
      break;
    case 'rect': case 'ellipse': case 'text':
      c.x = round(c.x + dx); c.y = round(c.y + dy);
      break;
    case 'line': case 'arrow':
      c.x1 = round(c.x1 + dx); c.y1 = round(c.y1 + dy);
      c.x2 = round(c.x2 + dx); c.y2 = round(c.y2 + dy);
      break;
  }
  return c;
}
