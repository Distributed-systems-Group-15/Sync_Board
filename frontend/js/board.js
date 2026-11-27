// The board as this browser sees it.
//
// `confirmed` is what the cluster has committed. `pending` holds our own
// operations that are not acknowledged yet. What gets drawn (`objects`) is
// the confirmed board with the pending operations applied on top, so a
// rejected operation simply disappears and a reconnect cannot leave
// leftovers behind.
import { me } from './state.js';
import { clone, uid } from './util.js';

const MAX_BATCH = 500;                  // the server takes at most 1000 operations per batch
const MAX_OP_CHARS = 4 * 1024 * 1024;   // and messages up to 8 MB

export const board = {
  objects: new Map(),     // object id -> object, in drawing order
  pending: new Map(),     // op_id -> command
  onChange: () => {},     // called whenever `objects` may have changed
  onPending: () => {},    // called when the number of pending operations changes
  send: () => {},         // set by main.js: sends a message to the node
  tooLarge: () => {},     // called when an operation cannot be sent
};

let confirmed = new Map();
const undoStack = [];
const redoStack = [];

// same rules as synboard/board/state_machine.py
function applyOp(objects, op) {
  switch (op.kind) {
    case 'add': objects.set(op.object.id, op.object); break;
    case 'update': if (objects.has(op.object.id)) objects.set(op.object.id, op.object); break;
    case 'delete': for (const id of op.ids) objects.delete(id); break;
    case 'clear': objects.clear(); break;
    case 'batch': for (const sub of op.ops) applyOp(objects, sub); break;
  }
}

function rebuild() {
  if (board.pending.size === 0) {
    board.objects = confirmed;
  } else {
    board.objects = new Map(confirmed);
    for (const command of board.pending.values()) applyOp(board.objects, command);
  }
  board.onChange();
}

/** A fresh snapshot from a node. Unacknowledged operations are sent again. */
export function loadSnapshot(objects) {
  confirmed = new Map(objects.map((o) => [o.id, o]));
  for (const command of board.pending.values()) board.send({ t: 'op', op: command });
  rebuild();
}

/** A committed operation, ours or somebody else's, in log order. */
export function applyCommitted(op) {
  applyOp(confirmed, op);
  if (board.pending.delete(op.op_id)) board.onPending();
  rebuild();
}

/** The node answered an operation: `accepted` is false for a nack. */
export function settle(opId, accepted) {
  if (!board.pending.delete(opId)) return;
  board.onPending();
  if (!accepted) rebuild();     // takes the rejected change off the screen again
}

function submit(op) {
  const command = Object.assign({ op_id: uid() }, op);
  if (JSON.stringify(command).length > MAX_OP_CHARS) {
    // it would be refused on every reconnect, for ever
    board.tooLarge();
    return;
  }
  board.pending.set(command.op_id, command);
  board.onPending();
  board.send({ t: 'op', op: command });
  rebuild();
}

/** Does something and remembers how to take it back. Both sides are lists of operations. */
function perform(doOps, undoOps) {
  doOps.forEach(submit);
  undoStack.push({ doOps, undoOps });
  if (undoStack.length > 200) undoStack.shift();
  redoStack.length = 0;
}

export function undo() {
  const entry = undoStack.pop();
  if (!entry) return;
  entry.undoOps.forEach(submit);
  redoStack.push(entry);
}

export function redo() {
  const entry = redoStack.pop();
  if (!entry) return;
  entry.doOps.forEach(submit);
  undoStack.push(entry);
}

// re-adding many objects is split up so that every batch stays below the server's limits
function addAll(objs) {
  const ops = [];
  for (let i = 0; i < objs.length; i += MAX_BATCH) {
    ops.push({ kind: 'batch', ops: objs.slice(i, i + MAX_BATCH).map((o) => ({ kind: 'add', object: clone(o) })) });
  }
  return ops;
}

export function addObject(obj) {
  obj.id = uid();
  obj.author = me.id;
  perform([{ kind: 'add', object: obj }], [{ kind: 'delete', ids: [obj.id] }]);
}

export function updateObject(before, after) {
  perform([{ kind: 'update', object: after }], [{ kind: 'update', object: before }]);
}

export function deleteObjects(objs) {
  if (!objs.length) return;
  perform([{ kind: 'delete', ids: objs.map((o) => o.id) }], addAll(objs));
}

export function clearBoard() {
  perform([{ kind: 'clear' }], addAll(Array.from(board.objects.values())));
}
