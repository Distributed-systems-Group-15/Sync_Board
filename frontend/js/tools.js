// Mouse, keyboard and toolbar: turns what the user does into board operations.
import { addObject, board, clearBoard, deleteObjects, redo, undo, updateObject } from './board.js';
import { send } from './connection.js';
import { topmostAt, translated } from './geometry.js';
import { requestRender } from './render.js';
import { canvas, fontOf, ui } from './state.js';
import { $, clone, round } from './util.js';

const textInput = $('textInput');
let editingText = null;       // {x, y, original} while the text box is open
let lastCursorSent = 0;

const style = () => ({
  color: $('color').value,
  width: parseInt($('width').value, 10),
  size: parseInt($('fontSize').value, 10),
  bold: $('bold').checked,
  fill: $('fill').checked,
});

function pointerPos(e) {
  const r = canvas.getBoundingClientRect();
  return { x: round(e.clientX - r.left), y: round(e.clientY - r.top) };
}

canvas.addEventListener('pointerdown', (e) => {
  if (e.button !== 0) return;
  const p = pointerPos(e);
  const s = style();
  canvas.setPointerCapture(e.pointerId);
  commitTextInput();

  switch (ui.tool) {
    case 'select': {
      const hit = topmostAt(p.x, p.y, 4);
      ui.selectedId = hit ? hit.id : null;
      if (hit) ui.interaction = { kind: 'move', id: hit.id, start: p, original: clone(hit), preview: hit, moved: false };
      syncStyleControls();
      break;
    }
    case 'pen':
      ui.interaction = { kind: 'draw', preview: { type: 'stroke', points: [[p.x, p.y]], color: s.color, width: s.width } };
      break;
    case 'rect': case 'ellipse':
      ui.interaction = { kind: 'draw', start: p, preview: { type: ui.tool, x: p.x, y: p.y, w: 0, h: 0, color: s.color, width: s.width, fill: s.fill } };
      break;
    case 'line': case 'arrow':
      ui.interaction = { kind: 'draw', preview: { type: ui.tool, x1: p.x, y1: p.y, x2: p.x, y2: p.y, color: s.color, width: s.width } };
      break;
    case 'eraser':
      ui.interaction = { kind: 'erase', erased: new Map() };
      eraseAt(p);
      break;
    case 'text':
      openTextInput(p.x, p.y, null);
      break;
  }
  requestRender();
});

canvas.addEventListener('pointermove', (e) => {
  const p = pointerPos(e);
  const now = performance.now();
  if (now - lastCursorSent > 60) { lastCursorSent = now; send({ t: 'cursor', x: p.x, y: p.y }); }
  const it = ui.interaction;
  if (!it) return;

  if (it.kind === 'move') {
    const dx = p.x - it.start.x, dy = p.y - it.start.y;
    it.moved = it.moved || Math.abs(dx) + Math.abs(dy) > 2;
    it.preview = translated(it.original, dx, dy);
  } else if (it.kind === 'erase') {
    eraseAt(p);
  } else if (it.kind === 'draw') {
    const o = it.preview;
    if (o.type === 'stroke') {
      const last = o.points[o.points.length - 1];
      if (Math.hypot(p.x - last[0], p.y - last[1]) >= 1.5 && o.points.length < 5000) o.points.push([p.x, p.y]);
    } else if (o.type === 'rect' || o.type === 'ellipse') {
      o.w = p.x - it.start.x; o.h = p.y - it.start.y;
      if (e.shiftKey) {     // shift keeps it square
        const m = Math.max(Math.abs(o.w), Math.abs(o.h));
        o.w = Math.sign(o.w || 1) * m; o.h = Math.sign(o.h || 1) * m;
      }
    } else {
      o.x2 = p.x; o.y2 = p.y;
    }
  }
  requestRender();
});

function finishPointer() {
  const it = ui.interaction;
  ui.interaction = null;
  if (!it) return;
  if (it.kind === 'move' && it.moved) {
    updateObject(it.original, it.preview);
  } else if (it.kind === 'erase') {
    for (const id of it.erased.keys()) ui.hiddenIds.delete(id);
    deleteObjects(Array.from(it.erased.values()));
  } else if (it.kind === 'draw') {
    const o = it.preview;
    if (o.type === 'rect' || o.type === 'ellipse') {
      if (o.w < 0) { o.x = round(o.x + o.w); o.w = -o.w; }
      if (o.h < 0) { o.y = round(o.y + o.h); o.h = -o.h; }
      o.w = round(o.w); o.h = round(o.h);
      if (o.w < 3 && o.h < 3) { requestRender(); return; }     // a click, not a shape
    }
    if ((o.type === 'line' || o.type === 'arrow') && Math.hypot(o.x2 - o.x1, o.y2 - o.y1) < 3) { requestRender(); return; }
    addObject(o);
  }
  requestRender();
}
canvas.addEventListener('pointerup', finishPointer);
canvas.addEventListener('pointercancel', finishPointer);

canvas.addEventListener('dblclick', (e) => {
  const p = pointerPos(e);
  const hit = topmostAt(p.x, p.y, 4);
  if (hit && hit.type === 'text') openTextInput(hit.x, hit.y, hit);
});

function eraseAt(p) {
  const hit = topmostAt(p.x, p.y, parseInt($('width').value, 10) + 6);
  if (hit) { ui.interaction.erased.set(hit.id, clone(hit)); ui.hiddenIds.add(hit.id); }
}

function openTextInput(x, y, original) {
  const s = style();
  editingText = { x, y, original };
  textInput.style.display = 'block';
  textInput.style.left = x + 'px';
  textInput.style.top = y + 'px';
  textInput.style.font = fontOf(original || s);
  textInput.style.color = original ? original.color : s.color;
  textInput.value = original ? original.text : '';
  if (original) ui.hiddenIds.add(original.id);
  setTimeout(() => textInput.focus(), 0);
  requestRender();
}

function commitTextInput() {
  if (!editingText) return;
  const { x, y, original } = editingText;
  const text = textInput.value.trim().slice(0, 2000);
  editingText = null;
  textInput.style.display = 'none';
  if (original) {
    ui.hiddenIds.delete(original.id);
    if (text && text !== original.text) updateObject(original, Object.assign(clone(original), { text }));
    else if (!text) deleteObjects([original]);
  } else if (text) {
    const s = style();
    addObject({ type: 'text', x, y, text, color: s.color, size: s.size, bold: s.bold });
  }
  requestRender();
}

function cancelTextInput() {
  if (editingText && editingText.original) ui.hiddenIds.delete(editingText.original.id);
  editingText = null;
  textInput.style.display = 'none';
  requestRender();
}

textInput.addEventListener('keydown', (e) => {
  if (e.key === 'Enter') { e.preventDefault(); commitTextInput(); }
  if (e.key === 'Escape') { e.preventDefault(); cancelTextInput(); }
  e.stopPropagation();
});
textInput.addEventListener('blur', commitTextInput);

export function setTool(name) {
  ui.tool = name;
  commitTextInput();
  if (name !== 'select') ui.selectedId = null;
  document.querySelectorAll('#tools button').forEach((b) => b.classList.toggle('active', b.dataset.tool === name));
  canvas.className = 'tool-' + name;
  requestRender();
}
document.querySelectorAll('#tools button').forEach((b) => b.addEventListener('click', () => setTool(b.dataset.tool)));

// changing colour, width or font while something is selected restyles it
function restyleSelected() {
  const o = ui.selectedId && board.objects.get(ui.selectedId);
  if (!o) return;
  const s = style();
  const after = clone(o);
  after.color = s.color;
  if (o.type === 'text') { after.size = s.size; after.bold = s.bold; } else after.width = s.width;
  if (o.type === 'rect' || o.type === 'ellipse') after.fill = s.fill;
  if (JSON.stringify(after) !== JSON.stringify(o)) updateObject(o, after);
}

function syncStyleControls() {
  const o = ui.selectedId && board.objects.get(ui.selectedId);
  if (!o) return;
  $('color').value = o.color;
  if (o.width) $('width').value = String(o.width);
  if (o.type === 'text') { $('fontSize').value = String(o.size); $('bold').checked = !!o.bold; }
  if (o.type === 'rect' || o.type === 'ellipse') $('fill').checked = !!o.fill;
}
['color', 'width', 'fontSize', 'bold', 'fill'].forEach((id) => $(id).addEventListener('change', restyleSelected));

function deleteSelected() {
  const o = ui.selectedId && board.objects.get(ui.selectedId);
  if (o) { deleteObjects([o]); ui.selectedId = null; }
}

$('undo').addEventListener('click', undo);
$('redo').addEventListener('click', redo);
$('delete').addEventListener('click', deleteSelected);
$('clear').addEventListener('click', () => {
  if (!board.objects.size || !confirm('Clear the whole board for everyone?')) return;
  clearBoard();
  ui.selectedId = null;
});

const SHORTCUTS = { v: 'select', p: 'pen', e: 'eraser', r: 'rect', o: 'ellipse', l: 'line', a: 'arrow', t: 'text' };

document.addEventListener('keydown', (e) => {
  if (e.target && (e.target.tagName === 'INPUT' || e.target.tagName === 'SELECT')) return;
  const mod = e.ctrlKey || e.metaKey;
  const key = e.key.toLowerCase();
  if (mod && key === 'z') { e.preventDefault(); if (e.shiftKey) redo(); else undo(); return; }
  if (mod && key === 'y') { e.preventDefault(); redo(); return; }
  if (e.key === 'Delete' || e.key === 'Backspace') { deleteSelected(); return; }
  if (e.key === 'Escape') { ui.selectedId = null; requestRender(); return; }
  if (!mod && SHORTCUTS[key]) setTool(SHORTCUTS[key]);
});
