// Everything that paints on the canvas.
import { board } from './board.js';
import { bbox } from './geometry.js';
import { canvas, ctx, fontOf, ui } from './state.js';

let scheduled = false;

export function requestRender() {
  if (!scheduled) { scheduled = true; requestAnimationFrame(render); }
}

export function resizeCanvas() {
  const dpr = window.devicePixelRatio || 1;
  canvas.width = Math.round(canvas.clientWidth * dpr);
  canvas.height = Math.round(canvas.clientHeight * dpr);
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  requestRender();
}

function drawObject(o) {
  ctx.save();
  ctx.strokeStyle = o.color;
  ctx.fillStyle = o.color;
  ctx.lineWidth = o.width || 1;
  ctx.lineCap = 'round';
  ctx.lineJoin = 'round';
  switch (o.type) {
    case 'stroke': {
      const pts = o.points;
      ctx.beginPath();
      if (pts.length === 1) {
        ctx.arc(pts[0][0], pts[0][1], o.width / 2, 0, Math.PI * 2);
        ctx.fill();
      } else {
        ctx.moveTo(pts[0][0], pts[0][1]);
        for (let i = 1; i < pts.length; i++) ctx.lineTo(pts[i][0], pts[i][1]);
        ctx.stroke();
      }
      break;
    }
    case 'rect':
      if (o.fill) { ctx.globalAlpha = 0.25; ctx.fillRect(o.x, o.y, o.w, o.h); ctx.globalAlpha = 1; }
      ctx.strokeRect(o.x, o.y, o.w, o.h);
      break;
    case 'ellipse':
      ctx.beginPath();
      ctx.ellipse(o.x + o.w / 2, o.y + o.h / 2, Math.abs(o.w / 2), Math.abs(o.h / 2), 0, 0, Math.PI * 2);
      if (o.fill) { ctx.globalAlpha = 0.25; ctx.fill(); ctx.globalAlpha = 1; }
      ctx.stroke();
      break;
    case 'line': case 'arrow':
      ctx.beginPath(); ctx.moveTo(o.x1, o.y1); ctx.lineTo(o.x2, o.y2); ctx.stroke();
      if (o.type === 'arrow') {
        const angle = Math.atan2(o.y2 - o.y1, o.x2 - o.x1);
        const head = 10 + o.width * 2;
        ctx.beginPath();
        ctx.moveTo(o.x2, o.y2);
        ctx.lineTo(o.x2 - head * Math.cos(angle - Math.PI / 7), o.y2 - head * Math.sin(angle - Math.PI / 7));
        ctx.lineTo(o.x2 - head * Math.cos(angle + Math.PI / 7), o.y2 - head * Math.sin(angle + Math.PI / 7));
        ctx.closePath(); ctx.fill();
      }
      break;
    case 'text':
      ctx.font = fontOf(o);
      ctx.textBaseline = 'top';
      ctx.fillText(o.text, o.x, o.y);
      break;
  }
  ctx.restore();
}

// one object we cannot draw must not take the rest of the board with it
function drawSafely(o) {
  try { drawObject(o); } catch (e) { ctx.restore(); }
}

function drawGrid(w, h) {
  ctx.save();
  ctx.fillStyle = '#e5e7eb';
  for (let x = 0; x < w; x += 24) for (let y = 0; y < h; y += 24) ctx.fillRect(x, y, 1.5, 1.5);
  ctx.restore();
}

function drawCursors() {
  const now = Date.now();
  for (const [userId, c] of ui.remoteCursors) {
    if (now - c.ts > 5000) { ui.remoteCursors.delete(userId); continue; }
    ctx.save();
    ctx.fillStyle = c.color;
    ctx.beginPath();
    ctx.moveTo(c.x, c.y); ctx.lineTo(c.x + 4, c.y + 14); ctx.lineTo(c.x + 10, c.y + 9);
    ctx.closePath(); ctx.fill();
    ctx.font = '12px system-ui, sans-serif';
    const label = c.name || 'user';
    ctx.fillRect(c.x + 10, c.y + 12, ctx.measureText(label).width + 8, 16);
    ctx.fillStyle = '#fff'; ctx.textBaseline = 'top';
    ctx.fillText(label, c.x + 14, c.y + 14);
    ctx.restore();
  }
}

function render() {
  scheduled = false;
  const w = canvas.clientWidth, h = canvas.clientHeight;
  ctx.clearRect(0, 0, w, h);
  drawGrid(w, h);

  const it = ui.interaction;
  const dragging = it && it.kind === 'move' ? it : null;
  for (const o of board.objects.values()) {
    if (ui.hiddenIds.has(o.id)) continue;
    drawSafely(dragging && dragging.id === o.id ? dragging.preview : o);
  }
  if (it && it.kind === 'draw') drawSafely(it.preview);

  const selected = ui.selectedId &&
    (dragging && dragging.id === ui.selectedId ? dragging.preview : board.objects.get(ui.selectedId));
  if (selected) {
    try {
      const b = bbox(selected);
      ctx.save();
      ctx.strokeStyle = '#4f46e5'; ctx.lineWidth = 1; ctx.setLineDash([5, 4]);
      ctx.strokeRect(b.x - 5, b.y - 5, b.w + 10, b.h + 10);
      ctx.restore();
    } catch (e) { /* see drawSafely */ }
  }
  drawCursors();
}
