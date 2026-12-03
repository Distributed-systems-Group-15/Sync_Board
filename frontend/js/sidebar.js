// The panel on the right: connection details, who is online, and the banner.
import { me } from './state.js';
import { $ } from './util.js';

const banner = $('banner');
let bannerTimer = null;

export function showBanner(text, ms) {
  banner.textContent = text;
  banner.classList.remove('hidden');
  clearTimeout(bannerTimer);
  if (ms) bannerTimer = setTimeout(hideBanner, ms);
}

export function hideBanner() { banner.classList.add('hidden'); }

export function setConnState(text, cls) {
  const el = $('connState');
  el.textContent = text;
  el.className = cls || '';
}

export function setPending(count) { $('connPending').textContent = count; }

export function showWelcome(msg) {
  $('connNode').textContent = msg.node;
  $('connApplied').textContent = '#' + msg.index;
}

export function showApplied(index) { $('connApplied').textContent = '#' + index; }

export function showLatency(ms) { $('connLatency').textContent = ms + ' ms (last op)'; }

export function renderStatus(s) {
  $('connNode').textContent = s.node;
  const role = $('connRole');
  role.textContent = s.member === false ? 'not a member' : s.role;
  role.className = s.role === 'leader' ? 'role-leader' : '';
  $('connLeader').textContent = s.leader || '(election in progress)';
  $('connTerm').textContent = s.term;
  $('connApplied').textContent = '#' + s.last_applied + ' (commit #' + s.commit_index + ')';
  $('connDigest').textContent = s.digest;
  $('connMembers').textContent = (s.members || []).join(', ');
  $('connAlive').textContent = [s.node].concat(s.alive_peers || []).sort().join(', ');
  if (s.avg_latency_ms != null) $('connLatency').textContent = s.avg_latency_ms + ' ms (avg)';
}

export function renderUsers(users) {
  const list = $('users');
  list.innerHTML = '';
  const seen = new Set();
  for (const u of users) {
    if (seen.has(u.user)) continue;     // the same person in two tabs is listed once
    seen.add(u.user);
    const item = document.createElement('li');
    const dot = document.createElement('span');
    dot.className = 'dot';
    dot.style.background = u.color;
    const name = document.createElement('span');
    name.textContent = u.name + (u.user === me.id ? ' (you)' : '');
    const node = document.createElement('span');
    node.className = 'node';
    node.textContent = 'via ' + u.node;
    item.append(dot, name, node);
    list.appendChild(item);
  }
  $('userCount').textContent = '(' + seen.size + ')';
}
