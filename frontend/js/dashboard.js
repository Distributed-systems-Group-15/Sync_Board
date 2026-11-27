// Cluster dashboard: asks every node for /api/status once a second and draws a card per node.

const known = new Map();    // node id -> url; never forgotten, so dead nodes stay visible

const $ = (id) => document.getElementById(id);

async function fetchJson(url, ms) {
  const abort = new AbortController();
  const timer = setTimeout(() => abort.abort(), ms || 900);
  try {
    const res = await fetch(url, { signal: abort.signal, cache: 'no-store' });
    return await res.json();
  } finally {
    clearTimeout(timer);
  }
}

async function refreshMembers() {
  for (const base of [location.origin].concat(Array.from(known.values()))) {
    try {
      const info = await fetchJson(base + '/api/cluster');
      info.nodes.forEach((n) => known.set(n.id, n.url));
      return;
    } catch (e) { /* try the next node */ }
  }
}

async function poll() {
  await refreshMembers();
  const nodes = Array.from(known.entries()).sort();
  render(await Promise.all(nodes.map(async ([id, url]) => {
    try { return { id, url, s: await fetchJson(url + '/api/status') }; } catch (e) { return { id, url, s: null }; }
  })));
}

function el(tag, text, className) {
  const node = document.createElement(tag);
  if (text != null) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function show(value) { return value == null ? '-' : String(value); }

function row(list, label, value) {
  list.append(el('dt', label), el('dd', show(value)));
}

function links(peers) {
  // "ok" = we can connect to it, the seconds = when we last heard from it
  return Object.entries(peers || {}).map(([peer, p]) =>
    peer + (p.connected ? ' ok' : ' UNREACHABLE') +
    (p.last_heard_s == null ? ', never heard' : ', heard ' + p.last_heard_s + 's ago')).join('; ') || '-';
}

function card(r, leader) {
  const s = r.s;
  const div = el('div');
  if (!s) {
    div.className = 'card down';
    const title = el('h2', r.id + ' ');
    title.append(el('span', 'down', 'badge down'));
    div.append(title, el('div', r.url, 'muted'), el('div', 'Not responding.'));
    return div;
  }

  const removed = s.member === false;
  div.className = 'card' + (s.role === 'leader' ? ' leader' : '') + (removed ? ' down' : '');
  const title = el('h2', s.node + ' ');
  title.append(el('span', removed ? 'not a member' : s.role, 'badge ' + (removed ? 'down' : s.role)));
  const link = el('a', r.url);
  link.href = r.url + '/';
  link.target = '_blank';
  const address = el('div', null, 'muted small');
  address.append(link);

  const m = s.metrics || {};
  const list = el('dl', null, 'kv');
  list.style.marginTop = '8px';
  row(list, 'Term', s.term);
  row(list, 'Leader', s.leader);
  row(list, 'Voted for', s.voted_for);
  row(list, 'Log', s.log_length + ' entries');
  row(list, 'Commit', '#' + s.commit_index);
  row(list, 'Applied', '#' + s.last_applied);
  row(list, 'Digest', s.digest);
  list.lastChild.className = 'mono';
  row(list, 'Members', (s.members || []).join(', '));
  row(list, 'Alive peers', (s.alive_peers || []).join(', '));
  row(list, 'Links', links(s.peers));
  row(list, 'Browsers', s.clients);
  row(list, 'Objects', Object.entries(s.boards || {}).map(([b, n]) => b + ': ' + n).join(', ') || 0);
  row(list, 'Latency', 'p50 ' + show(m.ack_latency_ms_p50) + ' / p95 ' + show(m.ack_latency_ms_p95) + ' ms');
  row(list, 'Throughput', show(m.throughput_ops_per_s_10s) + ' ops/s (10 s)');
  if (s.replication) {
    row(list, 'Followers', Object.entries(s.replication).map(([p, v]) => p + ': match ' + v.match).join(', '));
  }
  if (s.storage_error) {
    row(list, 'Disk', s.storage_error);
    list.lastChild.className = 'state-bad';
  }
  row(list, 'Uptime', s.uptime_s + ' s');
  div.append(title, address, list);

  if (leader && s.role !== 'leader' && (leader.s.members || []).includes(s.node)) {
    const button = el('button', 'Remove from cluster', 'danger');
    button.onclick = async () => {
      if (!confirm('Ask leader ' + leader.id + ' to remove ' + s.node + '?')) return;
      const res = await fetch(leader.url + '/api/cluster/remove?node=' + encodeURIComponent(s.node), { method: 'POST' });
      alert(JSON.stringify(await res.json()));
    };
    const actions = el('div', null, 'actions');
    actions.append(button);
    div.append(actions);
  }
  return div;
}

function render(results) {
  const up = results.filter((r) => r.s);
  // two nodes can both say "leader" for a moment after a partition: the higher term is the real one
  const leader = up.filter((r) => r.s.role === 'leader').sort((a, b) => b.s.term - a.s.term)[0];
  const members = leader ? leader.s.members : (up[0] ? up[0].s.members : []);
  $('sMembers').textContent = members.length + ' (' + members.join(', ') + ')';
  $('sUp').textContent = up.length + ' / ' + results.length;
  $('sLeader').textContent = leader ? leader.id : 'none (election)';
  $('sTerm').textContent = up.length ? Math.max(...up.map((r) => r.s.term)) : '-';
  $('sQuorum').textContent = leader ? leader.s.quorum : '-';

  // replicas that applied the same index must have the same digest
  const digests = new Map();
  up.filter((r) => r.s.member !== false).forEach((r) => {
    if (!digests.has(r.s.last_applied)) digests.set(r.s.last_applied, new Set());
    digests.get(r.s.last_applied).add(r.s.digest);
  });
  const diverged = Array.from(digests.values()).some((set) => set.size > 1);
  const identical = digests.size === 1;
  const consistency = $('sConsistent');
  consistency.textContent = diverged ? 'DIVERGED!' : (identical ? 'identical ✓' : 'converging…');
  consistency.className = diverged ? 'state-bad' : (identical ? 'consistent' : 'inconsistent');

  const cards = $('cards');
  cards.replaceChildren(...results.map((r) => card(r, leader)));
}

poll();
setInterval(poll, 1000);
