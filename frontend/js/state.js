// State shared by the drawing code: who we are, the canvas, and what the mouse is doing.
import { $, uid } from './util.js';

const PALETTE = ['#e11d48', '#2563eb', '#16a34a', '#d97706', '#7c3aed', '#0891b2', '#db2777', '#65a30d'];

function loadUser() {
  let user = null;
  try { user = JSON.parse(localStorage.getItem('synboard.user')); } catch (e) { /* no storage */ }
  if (!user || !user.id) {
    const n = Math.floor(Math.random() * 1000);
    user = { id: uid(), name: 'User-' + n, color: PALETTE[n % PALETTE.length] };
  }
  return user;
}

export function saveUser() {
  try { localStorage.setItem('synboard.user', JSON.stringify(me)); } catch (e) { /* no storage */ }
}

export const me = loadUser();
saveUser();

export const boardId = (new URLSearchParams(location.search).get('board') || 'main').slice(0, 64);

export const canvas = $('board');
export const ctx = canvas.getContext('2d');

export const ui = {
  tool: 'pen',
  selectedId: null,
  interaction: null,          // the drag or stroke in progress
  hiddenIds: new Set(),       // objects not drawn right now (being erased or edited)
  remoteCursors: new Map(),   // user id -> {x, y, name, color, ts}
};

export function fontOf(o) {
  return (o.bold ? 'bold ' : '') + o.size + 'px system-ui, -apple-system, sans-serif';
}
