/*
 * SynBoard browser client.
 *
 * The browser is a thin client: the authoritative board state lives in the server
 * cluster (replicated with Raft). The client
 *   - receives a snapshot of the board ("welcome") from the node it connects to,
 *   - sends every change as an operation ("op") with a unique op_id,
 *   - applies its own operations optimistically, then applies every committed
 *     operation ("applied") in the global log order chosen by the leader,
 *   - fails over to another node automatically if its node dies, re-sending any
 *     operations that were not yet acknowledged (the cluster de-duplicates them).
 *
 * Undo/redo is per user: undoing sends the inverse operation as a new operation.
 */
(() => {
  'use strict';

  // ------------------------------------------------------------------ identity
  const params = new URLSearchParams(location.search);
  const boardId = (params.get('board') || 'main').slice(0, 64);
  const PALETTE = ['#e11d48', '#2563eb', '#16a34a', '#d97706', '#7c3aed', '#0891b2', '#db2777', '#65a30d'];

  function loadUser() {
    let user = null;
    try { user = JSON.parse(localStorage.getItem('synboard.user')); } catch (e) { /* ignore */ }
    if (!user || !user.id) {
      const n = Math.floor(Math.random() * 1000);
      user = { id: uid(), name: 'User-' + n, color: PALETTE[n % PALETTE.length] };
    }
    return user;
  }
  function saveUser() {
    try { localStorage.setItem('synboard.user', JSON.stringify(me)); } catch (e) { /* ignore */ }
  }
  function uid() {
    return (crypto.randomUUID ? crypto.randomUUID() :
      Date.now().toString(36) + Math.random().toString(36).slice(2)).replace(/-/g, '').slice(0, 20);
  }
  const me = loadUser();
  saveUser();

  // ------------------------------------------------------------------ DOM
  const $ = (id) => document.getElementById(id);
  const canvas = $('board');
  const ctx = canvas.getContext('2d');
  const textInput = $('textInput');
  const banner = $('banner');

  // ------------------------------------------------------------------ state
  const objects = new Map();          // object id -> object (Map order = z-order)
  const pendingOps = new Map();       // op_id -> command not yet acknowledged
  const remoteCursors = new Map();    // user id -> {x, y, name, color, ts}
  const undoStack = [];
  const redoStack = [];
  let tool = 'pen';
  let selectedId = null;
  let interaction = null;             // current drag / drawing in progress
  let hiddenIds = new Set();          // objects being erased (hidden until committed)
  let ws = null;
  let nodeUrls = [];
  let nodeIndex = 0;
  let connectedNode = null;
  let lastCursorSent = 0;
  let needsRender = true;

  // ------------------------------------------------------------------ connection & failover
  async function loadCluster(base) {
    try {
      const res = await fetch(base + '/api/cluster', { cache: 'no-store' });
      const info = await res.json();
      updateNodeList(info);
    } catch (e) { /* node unreachable; keep the old list */ }
  }

  function updateNodeList(info) {
    if (!info || !info.nodes || !info.nodes.length) return;
    const urls = info.nodes.map((n) => n.url);
    const current = nodeUrls[nodeIndex % Math.max(nodeUrls.length, 1)];
    nodeUrls = urls;
    const idx = urls.indexOf(current);
    if (idx >= 0) nodeIndex = idx;
  }

  function currentBase() {
    return nodeUrls.length ? nodeUrls[nodeIndex % nodeUrls.length] : location.origin;
  }

  function connect() {
    const base = currentBase();
    const socket = new WebSocket(base.replace(/^http/, 'ws') + '/ws');
    ws = socket;
    let opened = false;
    setConnState('connecting to ' + base.replace(/^https?:\/\//, '') + '…', 'state-warn');

    const timeout = setTimeout(() => { if (!opened) socket.close(); }, 3000);

    socket.onopen = () => {
      opened = true;
      clearTimeout(timeout);
      socket.send(JSON.stringify({ t: 'hello', board: boardId, user: me.id, name: me.name, color: me.color }));
    };
    socket.onmessage = (event) => handleServerMessage(JSON.parse(event.data));
    socket.onclose = () => {
      clearTimeout(timeout);
      if (ws !== socket) return;
      ws = null;
      connectedNode = null;
      setConnState('disconnected - failing over', 'state-bad');
      showBanner('Lost connection to node - trying the next node…');
      nodeIndex = (nodeIndex + 1) % Math.max(nodeUrls.length, 1);   // fail over to the next node
      setTimeout(connect, opened ? 200 : 800);
    };
  }

  function send(message) {
    if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(message));
  }

  function handleServerMessage(msg) {
    switch (msg.t) {
      case 'welcome': {
        connectedNode = msg.node;
        updateNodeList(msg.cluster);
        objects.clear();
        for (const obj of msg.objects) objects.set(obj.id, obj);
        // Re-send (and re-apply locally) everything that was not acknowledged yet.
        for (const command of pendingOps.values()) {
          applyOp(command);
          send({ t: 'op', op: command });
        }
        if (selectedId && !objects.has(selectedId)) selectedId = null;
        setConnState('connected', 'state-ok');
        $('connNode').textContent = msg.node;
        $('connApplied').textContent = '#' + msg.index;
        hideBanner();
        requestRender();
        break;
      }
      case 'applied':
        applyOp(msg.op);
        $('connApplied').textContent = '#' + msg.index;
        requestRender();
        break;
      case 'ack':
        pendingOps.delete(msg.op_id);
        if (msg.latency_ms != null) $('connLatency').textContent = msg.latency_ms + ' ms (last op)';
        $('connPending').textContent = pendingOps.size;
        break;
      case 'nack':
        pendingOps.delete(msg.op_id);
        $('connPending').textContent = pendingOps.size;
        showBanner('Operation rejected: ' + msg.reason, 3000);
        break;
      case 'status':
        renderStatus(msg);
        break;
      case 'presence':
        renderUsers(msg.users);
        break;
      case 'cursor':
        if (msg.user !== me.id) {
          remoteCursors.set(msg.user, { x: msg.x, y: msg.y, name: msg.name, color: msg.color, ts: Date.now() });
          requestRender();
        }
        break;
      case 'cluster':
        updateNodeList(msg.cluster);
        break;
    }
  }

  // ------------------------------------------------------------------ operations (mirror of state_machine.py)
  function applyOp(op) {
    switch (op.kind) {
      case 'add': objects.set(op.object.id, op.object); break;
      case 'update': if (objects.has(op.object.id)) objects.set(op.object.id, op.object); break;
      case 'delete': for (const id of op.ids) objects.delete(id); break;
      case 'clear': objects.clear(); break;
      case 'batch': for (const sub of op.ops) applyOp(sub); break;
    }
  }

  function submit(op) {
    const command = Object.assign({ op_id: uid() }, op);
    applyOp(command);                         // optimistic local apply
    pendingOps.set(command.op_id, command);
    $('connPending').textContent = pendingOps.size;
    send({ t: 'op', op: command });
    requestRender();
  }

  /** Perform a user action and remember how to undo it. */
  function perform(doOp, undoOp) {
    submit(doOp);
    undoStack.push({ doOp, undoOp });
    if (undoStack.length > 200) undoStack.shift();
    redoStack.length = 0;
  }
  function undo() {
    const entry = undoStack.pop();
    if (!entry) return;
    submit(entry.undoOp);
    redoStack.push(entry);
  }
  function redo() {
    const entry = redoStack.pop();
    if (!entry) return;
    submit(entry.doOp);
    undoStack.push(entry);
  }

  const clone = (o) => JSON.parse(JSON.stringify(o));
  const round = (v) => Math.round(v * 10) / 10;

  function addObject(obj) {
    obj.id = uid();
    obj.author = me.id;
    perform({ kind: 'add', object: obj }, { kind: 'delete', ids: [obj.id] });
  }
  function updateObject(before, after) {
    perform({ kind: 'update', object: after }, { kind: 'update', object: before });
  }
  function deleteObjects(objs) {
    if (!objs.length) return;
    perform({ kind: 'delete', ids: objs.map((o) => o.id) },
            { kind: 'batch', ops: objs.map((o) => ({ kind: 'add', object: clone(o) })) });
  }

  // ------------------------------------------------------------------ geometry
  function bbox(o) {
    switch (o.type) {
      case 'stroke': {
        let x1 = Infinity, y1 = Infinity, x2 = -Infinity, y2 = -Infinity;
        for (const [x, y] of o.points) { x1 = Math.min(x1, x); y1 = Math.min(y1, y); x2 = Math.max(x2, x); y2 = Math.max(y2, y); }
        const p = o.width / 2;
        return { x: x1 - p, y: y1 - p, w: x2 - x1 + 2 * p, h: y2 - y1 + 2 * p };
      }
      case 'rect': case 'ellipse':
        return { x: Math.min(o.x, o.x + o.w), y: Math.min(o.y, o.y + o.h), w: Math.abs(o.w), h: Math.abs(o.h) };
      case 'line': case 'arrow':
        return { x: Math.min(o.x1, o.x2), y: Math.min(o.y1, o.y2), w: Math.abs(o.x2 - o.x1), h: Math.abs(o.y2 - o.y1) };
      case 'text': {
        ctx.font = fontOf(o);
        return { x: o.x, y: o.y, w: ctx.measureText(o.text).width, h: o.size * 1.25 };
      }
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
        const m = tol + o.width / 2;
        const inInner = x > b.x + m && x < b.x + b.w - m && y > b.y + m && y < b.y + b.h - m;
        return !inInner;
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

  function topmostAt(x, y, tol) {
    const list = Array.from(objects.values());
    for (let i = list.length - 1; i >= 0; i--) {
      if (!hiddenIds.has(list[i].id) && hitTest(list[i], x, y, tol)) return list[i];
    }
    return null;
  }

  function translated(o, dx, dy) {
    const c = clone(o);
    switch (c.type) {
      case 'stroke': c.points = c.points.map(([x, y]) => [round(x + dx), round(y + dy)]); break;
      case 'rect': case 'ellipse': case 'text': c.x = round(c.x + dx); c.y = round(c.y + dy); break;
      case 'line': case 'arrow': c.x1 += dx; c.y1 += dy; c.x2 += dx; c.y2 += dy;
        c.x1 = round(c.x1); c.y1 = round(c.y1); c.x2 = round(c.x2); c.y2 = round(c.y2); break;
    }
    return c;
  }

  // ------------------------------------------------------------------ rendering
  function fontOf(o) { return (o.bold ? 'bold ' : '') + o.size + 'px system-ui, -apple-system, sans-serif'; }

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
        if (pts.length === 1) {
          ctx.beginPath(); ctx.arc(pts[0][0], pts[0][1], o.width / 2, 0, Math.PI * 2); ctx.fill();
        } else {
          ctx.beginPath(); ctx.moveTo(pts[0][0], pts[0][1]);
          for (let i = 1; i < pts.length; i++) ctx.lineTo(pts[i][0], pts[i][1]);
          ctx.stroke();
        }
        break;
      }
      case 'rect':
        if (o.fill) { ctx.globalAlpha = 0.25; ctx.fillRect(o.x, o.y, o.w, o.h); ctx.globalAlpha = 1; }
        ctx.strokeRect(o.x, o.y, o.w, o.h);
        break;
      case 'ellipse': {
        ctx.beginPath();
        ctx.ellipse(o.x + o.w / 2, o.y + o.h / 2, Math.abs(o.w / 2), Math.abs(o.h / 2), 0, 0, Math.PI * 2);
        if (o.fill) { ctx.globalAlpha = 0.25; ctx.fill(); ctx.globalAlpha = 1; }
        ctx.stroke();
        break;
      }
      case 'line': case 'arrow': {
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
      }
      case 'text':
        ctx.font = fontOf(o);
        ctx.textBaseline = 'top';
        ctx.fillText(o.text, o.x, o.y);
        break;
    }
    ctx.restore();
  }

  function render() {
    needsRender = false;
    const w = canvas.clientWidth, h = canvas.clientHeight;
    ctx.clearRect(0, 0, w, h);
    drawGrid(w, h);

    const dragging = interaction && interaction.kind === 'move' ? interaction : null;
    for (const o of objects.values()) {
      if (hiddenIds.has(o.id)) continue;
      drawObject(dragging && dragging.id === o.id ? dragging.preview : o);
    }
    if (interaction && interaction.preview && interaction.kind === 'draw') drawObject(interaction.preview);

    const sel = selectedId && (dragging && dragging.id === selectedId ? dragging.preview : objects.get(selectedId));
    if (sel) {
      const b = bbox(sel);
      ctx.save();
      ctx.strokeStyle = '#4f46e5'; ctx.lineWidth = 1; ctx.setLineDash([5, 4]);
      ctx.strokeRect(b.x - 5, b.y - 5, b.w + 10, b.h + 10);
      ctx.restore();
    }
    drawCursors();
  }

  function drawGrid(w, h) {
    ctx.save();
    ctx.fillStyle = '#e5e7eb';
    for (let x = 0; x < w; x += 24) for (let y = 0; y < h; y += 24) ctx.fillRect(x, y, 1.5, 1.5);
    ctx.restore();
  }

  function drawCursors() {
    const now = Date.now();
    for (const [userId, c] of remoteCursors) {
      if (now - c.ts > 5000) { remoteCursors.delete(userId); continue; }
      ctx.save();
      ctx.fillStyle = c.color;
      ctx.beginPath(); ctx.moveTo(c.x, c.y); ctx.lineTo(c.x + 4, c.y + 14); ctx.lineTo(c.x + 10, c.y + 9); ctx.closePath(); ctx.fill();
      ctx.font = '12px system-ui, sans-serif';
      const label = c.name || 'user';
      const tw = ctx.measureText(label).width;
      ctx.fillRect(c.x + 10, c.y + 12, tw + 8, 16);
      ctx.fillStyle = '#fff'; ctx.textBaseline = 'top';
      ctx.fillText(label, c.x + 14, c.y + 14);
      ctx.restore();
    }
  }

  function requestRender() {
    if (!needsRender) { needsRender = true; requestAnimationFrame(render); }
  }

  function resizeCanvas() {
    const dpr = window.devicePixelRatio || 1;
    canvas.width = Math.round(canvas.clientWidth * dpr);
    canvas.height = Math.round(canvas.clientHeight * dpr);
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    needsRender = false; requestRender();
  }

  // ------------------------------------------------------------------ input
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

    switch (tool) {
      case 'select': {
        const hit = topmostAt(p.x, p.y, 4);
        selectedId = hit ? hit.id : null;
        if (hit) interaction = { kind: 'move', id: hit.id, start: p, original: clone(hit), preview: hit, moved: false };
        syncStyleControls();
        break;
      }
      case 'pen':
        interaction = { kind: 'draw', preview: { type: 'stroke', points: [[p.x, p.y]], color: s.color, width: s.width } };
        break;
      case 'rect': case 'ellipse':
        interaction = { kind: 'draw', start: p, preview: { type: tool, x: p.x, y: p.y, w: 0, h: 0, color: s.color, width: s.width, fill: s.fill } };
        break;
      case 'line': case 'arrow':
        interaction = { kind: 'draw', preview: { type: tool, x1: p.x, y1: p.y, x2: p.x, y2: p.y, color: s.color, width: s.width } };
        break;
      case 'eraser':
        interaction = { kind: 'erase', erased: new Map() };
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
    if (!interaction) return;

    if (interaction.kind === 'move') {
      const dx = p.x - interaction.start.x, dy = p.y - interaction.start.y;
      interaction.moved = interaction.moved || Math.abs(dx) + Math.abs(dy) > 2;
      interaction.preview = translated(interaction.original, dx, dy);
    } else if (interaction.kind === 'erase') {
      eraseAt(p);
    } else if (interaction.kind === 'draw') {
      const o = interaction.preview;
      if (o.type === 'stroke') {
        const last = o.points[o.points.length - 1];
        if (Math.hypot(p.x - last[0], p.y - last[1]) >= 1.5 && o.points.length < 5000) o.points.push([p.x, p.y]);
      } else if (o.type === 'rect' || o.type === 'ellipse') {
        o.w = p.x - interaction.start.x; o.h = p.y - interaction.start.y;
        if (e.shiftKey) { const m = Math.max(Math.abs(o.w), Math.abs(o.h)); o.w = Math.sign(o.w || 1) * m; o.h = Math.sign(o.h || 1) * m; }
      } else {
        o.x2 = p.x; o.y2 = p.y;
      }
    }
    requestRender();
  });

  const finishPointer = () => {
    const it = interaction;
    interaction = null;
    if (!it) return;
    if (it.kind === 'move' && it.moved) {
      updateObject(it.original, it.preview);
    } else if (it.kind === 'erase') {
      hiddenIds = new Set();
      deleteObjects(Array.from(it.erased.values()));
    } else if (it.kind === 'draw') {
      const o = it.preview;
      if (o.type === 'rect' || o.type === 'ellipse') {
        // normalise to positive width/height
        if (o.w < 0) { o.x += o.w; o.w = -o.w; }
        if (o.h < 0) { o.y += o.h; o.h = -o.h; }
        if (o.w < 3 && o.h < 3) { requestRender(); return; }
      }
      if ((o.type === 'line' || o.type === 'arrow') && Math.hypot(o.x2 - o.x1, o.y2 - o.y1) < 3) { requestRender(); return; }
      addObject(o);
    }
    requestRender();
  };
  canvas.addEventListener('pointerup', finishPointer);
  canvas.addEventListener('pointercancel', finishPointer);

  canvas.addEventListener('dblclick', (e) => {
    const p = pointerPos(e);
    const hit = topmostAt(p.x, p.y, 4);
    if (hit && hit.type === 'text') openTextInput(hit.x, hit.y, hit);
  });

  function eraseAt(p) {
    const tol = parseInt($('width').value, 10) + 6;
    const hit = topmostAt(p.x, p.y, tol);
    if (hit) { interaction.erased.set(hit.id, clone(hit)); hiddenIds.add(hit.id); }
  }

  // ---- text input overlay
  let editingText = null;   // {x, y, original}
  function openTextInput(x, y, original) {
    const s = style();
    editingText = { x, y, original };
    textInput.style.display = 'block';
    textInput.style.left = x + 'px';
    textInput.style.top = y + 'px';
    const size = original ? original.size : s.size;
    textInput.style.font = fontOf({ size, bold: original ? original.bold : s.bold });
    textInput.style.color = original ? original.color : s.color;
    textInput.value = original ? original.text : '';
    if (original) hiddenIds.add(original.id);
    setTimeout(() => textInput.focus(), 0);
    requestRender();
  }
  function commitTextInput() {
    if (!editingText) return;
    const { x, y, original } = editingText;
    const text = textInput.value.trim();
    editingText = null;
    textInput.style.display = 'none';
    if (original) {
      hiddenIds.delete(original.id);
      if (text && text !== original.text) updateObject(original, Object.assign(clone(original), { text }));
      else if (!text) deleteObjects([original]);
    } else if (text) {
      const s = style();
      addObject({ type: 'text', x, y, text, color: s.color, size: s.size, bold: s.bold });
    }
    requestRender();
  }
  function cancelTextInput() {
    if (editingText && editingText.original) hiddenIds.delete(editingText.original.id);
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

  // ---- toolbar
  function setTool(name) {
    tool = name;
    commitTextInput();
    if (name !== 'select') selectedId = null;
    document.querySelectorAll('#tools button').forEach((b) => b.classList.toggle('active', b.dataset.tool === name));
    canvas.className = 'tool-' + name;
    requestRender();
  }
  document.querySelectorAll('#tools button').forEach((b) => b.addEventListener('click', () => setTool(b.dataset.tool)));

  /** When an object is selected, changing colour / width / font restyles it. */
  function restyleSelected() {
    const o = selectedId && objects.get(selectedId);
    if (!o) return;
    const s = style();
    const after = clone(o);
    after.color = s.color;
    if (o.type === 'text') { after.size = s.size; after.bold = s.bold; }
    else after.width = s.width;
    if (o.type === 'rect' || o.type === 'ellipse') after.fill = s.fill;
    if (JSON.stringify(after) !== JSON.stringify(o)) updateObject(o, after);
  }
  function syncStyleControls() {
    const o = selectedId && objects.get(selectedId);
    if (!o) return;
    $('color').value = o.color;
    if (o.width) $('width').value = String(o.width);
    if (o.type === 'text') { $('fontSize').value = String(o.size); $('bold').checked = !!o.bold; }
    if (o.type === 'rect' || o.type === 'ellipse') $('fill').checked = !!o.fill;
  }
  ['color', 'width', 'fontSize', 'bold', 'fill'].forEach((id) => $(id).addEventListener('change', restyleSelected));

  function deleteSelected() {
    const o = selectedId && objects.get(selectedId);
    if (o) { deleteObjects([o]); selectedId = null; }
  }
  $('undo').addEventListener('click', undo);
  $('redo').addEventListener('click', redo);
  $('delete').addEventListener('click', deleteSelected);
  $('clear').addEventListener('click', () => {
    if (!objects.size || !confirm('Clear the whole board for everyone?')) return;
    const all = Array.from(objects.values()).map(clone);
    perform({ kind: 'clear' }, { kind: 'batch', ops: all.map((o) => ({ kind: 'add', object: o })) });
    selectedId = null;
  });

  document.addEventListener('keydown', (e) => {
    if (e.target && (e.target.tagName === 'INPUT' || e.target.tagName === 'SELECT')) return;
    const mod = e.ctrlKey || e.metaKey;
    if (mod && e.key.toLowerCase() === 'z') { e.preventDefault(); e.shiftKey ? redo() : undo(); return; }
    if (mod && e.key.toLowerCase() === 'y') { e.preventDefault(); redo(); return; }
    if (e.key === 'Delete' || e.key === 'Backspace') { deleteSelected(); return; }
    if (e.key === 'Escape') { selectedId = null; requestRender(); return; }
    const shortcuts = { v: 'select', p: 'pen', e: 'eraser', r: 'rect', o: 'ellipse', l: 'line', a: 'arrow', t: 'text' };
    if (!mod && shortcuts[e.key.toLowerCase()]) setTool(shortcuts[e.key.toLowerCase()]);
  });

  // ------------------------------------------------------------------ sidebar
  function setConnState(text, cls) {
    const el = $('connState');
    el.textContent = text;
    el.className = cls || '';
  }

  function renderStatus(s) {
    $('connNode').textContent = s.node;
    const role = $('connRole');
    role.textContent = s.role;
    role.className = s.role === 'leader' ? 'role-leader' : '';
    $('connLeader').textContent = s.leader || '(election in progress)';
    $('connTerm').textContent = s.term;
    $('connApplied').textContent = '#' + s.last_applied + ' (commit #' + s.commit_index + ')';
    $('connDigest').textContent = s.digest;
    $('connMembers').textContent = (s.members || []).join(', ');
    $('connAlive').textContent = [s.node].concat(s.alive_peers || []).sort().join(', ');
    if (s.avg_latency_ms != null) $('connLatency').textContent = s.avg_latency_ms + ' ms (avg)';
  }

  function renderUsers(users) {
    const ul = $('users');
    ul.innerHTML = '';
    const seen = new Set();
    for (const u of users) {
      if (seen.has(u.user)) continue;
      seen.add(u.user);
      const li = document.createElement('li');
      const dot = document.createElement('span');
      dot.className = 'dot'; dot.style.background = u.color;
      const name = document.createElement('span');
      name.textContent = u.name + (u.user === me.id ? ' (you)' : '');
      const node = document.createElement('span');
      node.className = 'node'; node.textContent = 'via ' + u.node;
      li.append(dot, name, node);
      ul.appendChild(li);
    }
    $('userCount').textContent = '(' + seen.size + ')';
  }

  let bannerTimer = null;
  function showBanner(text, ms) {
    banner.textContent = text;
    banner.classList.remove('hidden');
    clearTimeout(bannerTimer);
    if (ms) bannerTimer = setTimeout(hideBanner, ms);
  }
  function hideBanner() { banner.classList.add('hidden'); }

  $('myName').value = me.name;
  $('myColor').style.background = me.color;
  $('boardName').textContent = boardId;
  $('myName').addEventListener('change', () => {
    me.name = $('myName').value.trim().slice(0, 40) || me.name;
    saveUser();
    send({ t: 'hello', board: boardId, user: me.id, name: me.name, color: me.color });
  });

  // ------------------------------------------------------------------ start
  window.addEventListener('resize', resizeCanvas);
  setInterval(() => { if (remoteCursors.size) requestRender(); }, 1000);
  resizeCanvas();
  setTool('pen');
  loadCluster(location.origin).then(() => {
    const own = nodeUrls.indexOf(location.origin);
    if (own >= 0) nodeIndex = own;
    connect();
  });
})();
