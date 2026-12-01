const ROLE_COLOR = {
  follower: "#666666",
  candidate: "#d68833",
  leader: "#44aa44",
  down: "#30363d",
};

const TERM_PALETTE = [
  "#1f4e79",
  "#3b5998",
  "#2d6a4f",
  "#6d597a",
  "#b5651d",
  "#7f4f24",
  "#2a6f97",
  "#8c2f39",
];

const state = {
  nodes: [],
  leader: -1,
  partitions: [],
  events: [],
  timeline: [], // [{ term, leader }]
  filter: "all",
  lastSeq: 0,
  heartbeats: {},
  truncating: {}, // nodeId -> Entry[]
  fresh: {},      // `${nodeId}:${index}` -> true
};

const svgEl = document.getElementById("cluster-svg");
const wsStatusEl = document.getElementById("ws-status");
const leaderEl = document.getElementById("summary-leader");
const termEl = document.getElementById("summary-term");
const partitionsEl = document.getElementById("summary-partitions");
const nodeControlsEl = document.getElementById("node-controls");
const timelineStripEl = document.getElementById("timeline-strip");
const logLanesEl = document.getElementById("log-lanes");
const kvGridEl = document.getElementById("kv-grid");
const kvStatusEl = document.getElementById("kv-status");
const eventListEl = document.getElementById("event-list");
const cmdFeedbackEl = document.getElementById("cmd-feedback");
const cmdTargetEl = document.getElementById("cmd-target");
const cmdInputEl = document.getElementById("cmd-input");
const partitionInputEl = document.getElementById("partition-input");

function recordTermTimeline(term, leader) {
  if (!term || term <= 0) return;
  const last = state.timeline[state.timeline.length - 1];
  if (last && last.term === term) {
    if (leader >= 0) last.leader = leader;
    return;
  }
  if (last && term < last.term) return;
  state.timeline.push({ term, leader: leader ?? -1 });
  if (state.timeline.length > 24) state.timeline.shift();
}

function seedFromSnapshot(snap) {
  state.nodes = (snap.nodes || []).map((n) => ({
    ...n,
    log: Array.isArray(n.log) ? n.log : [],
    kv: n.kv || {},
  }));
  state.leader = snap.leader ?? -1;
  state.partitions = snap.partitions || [];

  const maxTerm = state.nodes.reduce((m, n) => Math.max(m, n.term || 0), 0);
  if (maxTerm > 0) recordTermTimeline(maxTerm, state.leader);

  populateTargetSelect();
  renderAll();
}

function populateTargetSelect() {
  const prev = cmdTargetEl.value;
  cmdTargetEl.innerHTML = `<option value="">Auto (Leader)</option>`;
  state.nodes.forEach((n) => {
    const opt = document.createElement("option");
    opt.value = String(n.id);
    opt.textContent = `Node ${n.id}${n.role === "leader" && !n.down ? " ★" : ""}`;
    cmdTargetEl.appendChild(opt);
  });
  cmdTargetEl.value = prev;
}

async function fetchSnapshot() {
  const res = await fetch("/api/state");
  if (!res.ok) throw new Error(`state fetch failed: ${res.status}`);
  const snap = await res.json();
  seedFromSnapshot(snap);
}

function getNode(id) {
  return state.nodes.find((n) => n.id === id);
}

function reduceEvent(ev) {
  const evType = ev.type;
  const evTerm = ev.term || 0;
  const evNode = ev.node;
  const node = getNode(evNode);

  switch (evType) {
    case "state_change":
      if (node && ev.detail) {
        node.role = ev.detail.to || node.role;
        node.term = evTerm;
      }
      recordTermTimeline(evTerm, -1);
      break;

    case "election_start":
      if (node) {
        node.role = "candidate";
        node.term = evTerm;
      }
      recordTermTimeline(evTerm, -1);
      spawnPulse(evNode);
      break;

    case "leader_elected":
      state.leader = evNode;
      if (node) {
        node.role = "leader";
        node.term = evTerm;
      }
      recordTermTimeline(evTerm, evNode);
      populateTargetSelect();
      break;

    case "vote_request":
      spawnArrow(ev.from, ev.to, "rpc-vote");
      return recordEvent(ev);

    case "vote_response":
      spawnArrow(ev.from, ev.to, ev.detail?.granted ? "rpc-vote-ok" : "rpc-vote-no");
      return recordEvent(ev);

    case "heartbeat": {
      const key = `${ev.from}->${ev.to}`;
      const now = performance.now();
      // Rate-limit heartbeat pulses in the reducer so the browser stays at 60fps.
      if (!state.heartbeats[key] || now - state.heartbeats[key] > 160) {
        state.heartbeats[key] = now;
        spawnArrow(ev.from, ev.to, "rpc-hb");
      }
      return;
    }

    case "append_entries":
      spawnArrow(ev.from, ev.to, "rpc-append");
      return recordEvent(ev);

    case "append_response":
      spawnArrow(ev.from, ev.to, ev.detail?.success ? "rpc-ok" : "rpc-fail");
      return recordEvent(ev);

    case "log_append":
      if (node) {
        const truncFrom = ev.detail?.truncated_from;
        if (truncFrom && truncFrom > 0) {
          const doomed = node.log.filter((e) => e.index >= truncFrom);
          if (doomed.length > 0) {
            state.truncating[node.id] = doomed;
            setTimeout(() => {
              delete state.truncating[node.id];
              renderLogs();
            }, 380);
          }
          node.log = node.log.filter((e) => e.index < truncFrom);
        }
        const idx = ev.index;
        const entry = { index: idx, term: evTerm, command: ev.command || "" };
        const existingPos = node.log.findIndex((e) => e.index === idx);
        if (existingPos >= 0) {
          node.log[existingPos] = entry;
        } else {
          node.log.push(entry);
        }
        const freshKey = `${node.id}:${idx}`;
        state.fresh[freshKey] = true;
        setTimeout(() => delete state.fresh[freshKey], 380);
      }
      break;

    case "commit":
      if (node && ev.index > node.commit_index) {
        node.commit_index = ev.index;
      }
      break;

    case "applied":
      if (node) {
        node.last_applied = ev.index;
        if (ev.detail && ev.detail.key) {
          if (ev.detail.deleted) {
            delete node.kv[ev.detail.key];
          } else {
            node.kv[ev.detail.key] = ev.detail.value;
          }
        }
      }
      break;

    case "node_down":
      if (node) {
        node.down = true;
        node.paused = false;
        node.role = "down";
      }
      if (state.leader === evNode) state.leader = -1;
      populateTargetSelect();
      break;

    case "node_up":
      if (node) {
        node.down = false;
        node.paused = false;
        node.role = "follower";
        node.term = evTerm;
        // Volatile state resets to 0 on restart until leader commits replay (§4.3).
        node.commit_index = 0;
        node.last_applied = 0;
        node.kv = {};
      }
      populateTargetSelect();
      break;

    case "partition_change":
      if (ev.detail?.groups) {
        state.partitions = ev.detail.groups;
      }
      break;
  }

  recordEvent(ev);
  renderAll();
}

function recordEvent(ev) {
  state.events.push(ev);
  if (state.events.length > 200) {
    state.events.shift();
  }
  renderEvents();
}

function nodePosition(idx, total) {
  const cx = 270;
  const cy = 180;
  const r = 122;
  const angle = -Math.PI / 2 + (idx * 2 * Math.PI) / Math.max(total, 1);
  return {
    x: cx + r * Math.cos(angle),
    y: cy + r * Math.sin(angle),
  };
}

function samePartition(a, b) {
  if (!state.partitions || state.partitions.length <= 1) return true;
  return state.partitions.some((g) => g.includes(a) && g.includes(b));
}

function spawnPulse(nodeId) {
  const idx = state.nodes.findIndex((n) => n.id === nodeId);
  if (idx < 0) return;
  const pos = nodePosition(idx, state.nodes.length);
  const layer = svgEl.querySelector("#arrow-layer");
  if (!layer) return;

  const ring = document.createElementNS("http://www.w3.org/2000/svg", "circle");
  ring.setAttribute("cx", pos.x);
  ring.setAttribute("cy", pos.y);
  ring.setAttribute("r", 28);
  ring.setAttribute("class", "node-pulse");
  layer.appendChild(ring);
  setTimeout(() => ring.remove(), 520);
}

function spawnArrow(fromId, toId, cls) {
  const n = state.nodes.length;
  if (fromId === undefined || toId === undefined || n === 0) return;
  const a = nodePosition(fromId, n);
  const b = nodePosition(toId, n);
  const dx = b.x - a.x;
  const dy = b.y - a.y;
  const len = Math.hypot(dx, dy) || 1;
  const ux = dx / len;
  const uy = dy / len;

  // Offset perpendicular to chord so request and response arrows never overlap.
  const nx = -uy * 7;
  const ny = ux * 7;
  const pad = 34;

  const x1 = a.x + ux * pad + nx;
  const y1 = a.y + uy * pad + ny;
  const x2 = b.x - ux * pad + nx;
  const y2 = b.y - uy * pad + ny;

  const line = document.createElementNS("http://www.w3.org/2000/svg", "line");
  line.setAttribute("x1", x1);
  line.setAttribute("y1", y1);
  line.setAttribute("x2", x2);
  line.setAttribute("y2", y2);
  line.setAttribute("class", `rpc-arrow ${cls}`);
  line.setAttribute("marker-end", "url(#arrow-head)");

  const layer = svgEl.querySelector("#arrow-layer");
  if (!layer) return;
  layer.appendChild(line);
  setTimeout(() => line.remove(), 600);
}

function renderGraph() {
  const nodes = state.nodes;
  const total = nodes.length;

  if (!svgEl.dataset.init) {
    svgEl.dataset.init = "1";
    svgEl.innerHTML = `
      <defs>
        <marker id="arrow-head" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="5" markerHeight="5" orient="auto-start-reverse">
          <path d="M 0 1 L 10 5 L 0 9 z" fill="context-stroke"></path>
        </marker>
      </defs>
      <g id="links-layer"></g>
      <g id="arrow-layer"></g>
      <g id="nodes-layer"></g>
    `;
  }

  const linksLayer = svgEl.querySelector("#links-layer");
  const nodesLayer = svgEl.querySelector("#nodes-layer");
  linksLayer.innerHTML = "";
  nodesLayer.innerHTML = "";

  for (let i = 0; i < total; i++) {
    for (let j = i + 1; j < total; j++) {
      const p1 = nodePosition(i, total);
      const p2 = nodePosition(j, total);
      const line = document.createElementNS("http://www.w3.org/2000/svg", "line");
      line.setAttribute("x1", p1.x);
      line.setAttribute("y1", p1.y);
      line.setAttribute("x2", p2.x);
      line.setAttribute("y2", p2.y);
      line.setAttribute("class", samePartition(nodes[i].id, nodes[j].id) ? "link-line" : "link-partitioned");
      linksLayer.appendChild(line);
    }
  }

  nodes.forEach((n, idx) => {
    const pos = nodePosition(idx, total);
    const g = document.createElementNS("http://www.w3.org/2000/svg", "g");

    const circle = document.createElementNS("http://www.w3.org/2000/svg", "circle");
    circle.setAttribute("cx", pos.x);
    circle.setAttribute("cy", pos.y);
    circle.setAttribute("r", 28);
    circle.setAttribute("class", "node-circle");
    circle.setAttribute("fill", n.down ? ROLE_COLOR.down : ROLE_COLOR[n.role] || ROLE_COLOR.follower);
    circle.setAttribute("opacity", n.down ? "0.4" : n.paused ? "0.65" : "1");
    circle.setAttribute("stroke", n.paused ? "#e3b341" : "#e6edf3");
    circle.setAttribute("stroke-width", n.role === "leader" || n.paused ? "2.5" : "1");
    if (n.paused) {
      circle.setAttribute("stroke-dasharray", "5 3");
    }
    g.appendChild(circle);

    if (n.role === "leader" && !n.down) {
      const crown = document.createElementNS("http://www.w3.org/2000/svg", "text");
      crown.setAttribute("x", pos.x);
      crown.setAttribute("y", pos.y - 34);
      crown.setAttribute("text-anchor", "middle");
      crown.setAttribute("fill", "#e3b341");
      crown.setAttribute("font-size", "15");
      crown.textContent = "♛";
      g.appendChild(crown);
    }

    const idText = document.createElementNS("http://www.w3.org/2000/svg", "text");
    idText.setAttribute("x", pos.x);
    idText.setAttribute("y", pos.y - 2);
    idText.setAttribute("text-anchor", "middle");
    idText.setAttribute("fill", "#fff");
    idText.setAttribute("font-weight", "700");
    idText.setAttribute("font-size", "13");
    idText.textContent = `N${n.id}`;
    g.appendChild(idText);

    const termText = document.createElementNS("http://www.w3.org/2000/svg", "text");
    termText.setAttribute("x", pos.x);
    termText.setAttribute("y", pos.y + 13);
    termText.setAttribute("text-anchor", "middle");
    termText.setAttribute("fill", "#d0d7de");
    termText.setAttribute("font-size", "11");
    termText.textContent = n.down ? "DOWN" : n.paused ? `T${n.term} ⏸` : `T${n.term}`;
    g.appendChild(termText);

    nodesLayer.appendChild(g);
  });
}

function renderSummary() {
  leaderEl.textContent = state.leader >= 0 ? `Node ${state.leader}` : "none";
  const maxTerm = state.nodes.reduce((m, n) => Math.max(m, n.term || 0), 0);
  termEl.textContent = String(maxTerm);
  if (!state.partitions || state.partitions.length <= 1) {
    partitionsEl.textContent = "none (connected)";
  } else {
    partitionsEl.textContent = state.partitions.map((g) => `{${g.join(",")}}`).join(" | ");
  }
}

function renderTimeline() {
  timelineStripEl.innerHTML = "";
  if (state.timeline.length === 0) {
    timelineStripEl.innerHTML = `<span class="lane-empty">Waiting for first election...</span>`;
    return;
  }
  state.timeline.forEach((seg) => {
    const el = document.createElement("div");
    el.className = "tl-seg";
    el.style.background = TERM_PALETTE[seg.term % TERM_PALETTE.length];
    el.textContent = seg.leader >= 0 ? `T${seg.term} · ★N${seg.leader}` : `T${seg.term} · vote`;
    timelineStripEl.appendChild(el);
  });
}

function renderControls() {
  nodeControlsEl.innerHTML = "";
  state.nodes.forEach((n) => {
    const card = document.createElement("div");
    card.className = "node-ctrl-card";
    card.innerHTML = `
      <div class="node-ctrl-top">
        <strong>Node ${n.id}</strong>
        <span>${n.down ? "down" : n.paused ? "paused" : n.role} · T${n.term}</span>
      </div>
      <div class="node-ctrl-btns">
        <button class="btn ${n.down ? "btn-accent" : "btn-danger"}" data-action="${n.down ? "restart" : "kill"}" data-node="${n.id}" type="button">
          ${n.down ? "Restart" : "Kill"}
        </button>
        <button class="btn" data-action="${n.paused ? "unpause" : "pause"}" data-node="${n.id}" type="button" ${n.down ? "disabled" : ""}>
          ${n.paused ? "Resume" : "Pause"}
        </button>
      </div>
    `;
    nodeControlsEl.appendChild(card);
  });
}

function renderLogs() {
  logLanesEl.innerHTML = "";
  const doomedAnimate = [];

  state.nodes.forEach((n) => {
    const lane = document.createElement("div");
    lane.className = "log-lane";

    const label = document.createElement("div");
    label.className = "lane-label";
    label.textContent = `Node ${n.id}${n.role === "leader" && !n.down ? " ★" : ""}`;
    lane.appendChild(label);

    const blocks = document.createElement("div");
    blocks.className = "lane-blocks";
    const doomed = state.truncating[n.id] || [];

    if (n.log.length === 0 && doomed.length === 0) {
      const empty = document.createElement("span");
      empty.className = "lane-empty";
      empty.textContent = n.down ? "(down)" : "(empty)";
      blocks.appendChild(empty);
    }

    n.log.forEach((entry) => {
      const b = document.createElement("div");
      const committed = entry.index <= (n.commit_index || 0);
      const isFresh = state.fresh[`${n.id}:${entry.index}`];
      b.className = `log-block${committed ? " committed" : ""}${isFresh ? " fresh" : ""}`;
      b.style.background = TERM_PALETTE[(entry.term || 0) % TERM_PALETTE.length];
      b.title = `#${entry.index} (Term ${entry.term}): ${entry.command}`;
      b.textContent = `${entry.index}:${entry.command}`;
      blocks.appendChild(b);

      if (entry.index === n.commit_index) {
        const div = document.createElement("div");
        div.className = "commit-divider";
        div.title = `commitIndex = ${n.commit_index}`;
        blocks.appendChild(div);
      }
    });

    // Render truncated suffix blocks in a collapsing animation frame so scaleX(0) is visible.
    doomed.forEach((entry) => {
      const b = document.createElement("div");
      b.className = "log-block truncating-ready";
      b.textContent = `${entry.index}:${entry.command}`;
      blocks.appendChild(b);
      doomedAnimate.push(b);
    });

    lane.appendChild(blocks);
    logLanesEl.appendChild(lane);
  });

  if (doomedAnimate.length > 0) {
    requestAnimationFrame(() => {
      doomedAnimate.forEach((el) => el.classList.add("truncating"));
    });
  }
}

function renderKV() {
  kvGridEl.innerHTML = "";
  const live = state.nodes.filter((n) => !n.down);
  let converged = live.length > 0;
  if (converged) {
    const baseKV = JSON.stringify(sortObj(live[0].kv || {}));
    const baseApplied = live[0].last_applied || 0;
    for (const n of live) {
      if ((n.last_applied || 0) !== (n.commit_index || 0) ||
          (n.last_applied || 0) !== baseApplied ||
          JSON.stringify(sortObj(n.kv || {})) !== baseKV) {
        converged = false;
        break;
      }
    }
  }
  kvStatusEl.textContent = converged ? "CONVERGED" : "SYNCING";
  kvStatusEl.className = `pill ${converged ? "pill-live" : "pill-warn"}`;

  state.nodes.forEach((n) => {
    const card = document.createElement("div");
    card.className = "kv-card";
    const keys = Object.keys(n.kv || {}).sort();
    const rows = keys.length
      ? keys.map((k) => `<tr><td>${escapeHtml(k)}</td><td>${escapeHtml(n.kv[k])}</td></tr>`).join("")
      : `<tr><td colspan="2" style="color:var(--muted)">(empty)</td></tr>`;
    card.innerHTML = `
      <h3>Node ${n.id} · applied=${n.last_applied || 0}</h3>
      <table class="kv-table">${rows}</table>
    `;
    kvGridEl.appendChild(card);
  });
}

function sortObj(obj) {
  return Object.keys(obj).sort().reduce((acc, k) => {
    acc[k] = obj[k];
    return acc;
  }, {});
}

function matchesFilter(ev) {
  if (state.filter === "all") return true;
  if (state.filter === "election") {
    return ["state_change", "election_start", "vote_request", "vote_response", "leader_elected"].includes(ev.type);
  }
  if (state.filter === "replication") {
    return ["append_entries", "append_response", "log_append", "commit", "applied"].includes(ev.type);
  }
  if (state.filter === "fault") {
    return ["node_down", "node_up", "partition_change"].includes(ev.type);
  }
  return true;
}

function renderEvents() {
  const filtered = state.events.filter(matchesFilter);
  eventListEl.innerHTML = filtered
    .slice()
    .reverse()
    .map((ev) => {
      const route = ev.from !== undefined && ev.to !== undefined ? `${ev.from}→${ev.to} ` : "";
      const cmd = ev.command ? ` ${ev.command}` : "";
      const idx = ev.index ? ` #${ev.index}` : "";
      return `<div class="ev-row">
        <span class="ev-seq">#${ev.seq}</span>
        <span class="ev-type">${ev.type}</span>
        <span class="ev-meta">N${ev.node} T${ev.term} ${route}${idx}${escapeHtml(cmd)}</span>
      </div>`;
    })
    .join("");
}

function renderAll() {
  renderSummary();
  renderGraph();
  renderControls();
  renderTimeline();
  renderLogs();
  renderKV();
  renderEvents();
}

function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, (ch) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[ch]));
}

async function postJSON(url, body) {
  const res = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  const data = await res.json();
  return { ok: res.ok, status: res.status, data };
}

function setFeedback(msg, isErr = false) {
  cmdFeedbackEl.textContent = msg;
  cmdFeedbackEl.className = `feedback ${isErr ? "err" : "ok"}`;
}

document.getElementById("cmd-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const command = cmdInputEl.value.trim();
  if (!command) return;
  const payload = { command };
  if (cmdTargetEl.value !== "") {
    payload.node = Number(cmdTargetEl.value);
  }
  const { ok, status, data } = await postJSON("/api/command", payload);
  if (ok) {
    setFeedback(`Appended at index ${data.index} (term ${data.term}, leader ${data.leader})`);
  } else if (status === 409) {
    setFeedback(`409 Redirect: not leader (known leader: ${data.leader >= 0 ? data.leader : "unknown"})`, true);
  } else {
    setFeedback(`Error: ${data.error || status}`, true);
  }
});

nodeControlsEl.addEventListener("click", async (e) => {
  const btn = e.target.closest("button[data-action]");
  if (!btn) return;
  const node = Number(btn.dataset.node);
  const action = btn.dataset.action;
  if (action === "kill") await postJSON("/api/kill", { node });
  if (action === "restart") await postJSON("/api/restart", { node });
  if (action === "pause") await postJSON("/api/pause", { node, paused: true });
  if (action === "unpause") await postJSON("/api/pause", { node, paused: false });
  await fetchSnapshot();
});

function parseGroups(raw) {
  return raw
    .split("|")
    .map((part) => part.split(",").map((s) => Number(s.trim())).filter((n) => !Number.isNaN(n)))
    .filter((g) => g.length > 0);
}

document.getElementById("btn-partition").addEventListener("click", async () => {
  const groups = parseGroups(partitionInputEl.value);
  const { ok, data } = await postJSON("/api/partition", { groups });
  if (!ok) setFeedback(`Partition error: ${data.error}`, true);
  else setFeedback(`Partitioned: ${groups.map((g) => `{${g.join(",")}}`).join(" | ")}`);
});

document.getElementById("btn-isolate-leader").addEventListener("click", async () => {
  if (state.leader < 0) {
    setFeedback("No current leader to isolate", true);
    return;
  }
  const minority = [state.leader];
  const majority = state.nodes.map((n) => n.id).filter((id) => id !== state.leader);
  const groups = [minority, majority];
  partitionInputEl.value = `${minority.join(",")} | ${majority.join(",")}`;
  const { ok, data } = await postJSON("/api/partition", { groups });
  if (!ok) setFeedback(`Isolate error: ${data.error}`, true);
  else setFeedback(`Isolated leader Node ${state.leader} into minority`);
});

async function healAll() {
  const all = state.nodes.map((n) => n.id);
  if (all.length === 0) return;
  const { ok, data } = await postJSON("/api/partition", { groups: [all] });
  if (!ok) setFeedback(`Heal error: ${data.error}`, true);
  else setFeedback("Network healed");
}

document.getElementById("btn-heal").addEventListener("click", healAll);
document.getElementById("btn-heal-top").addEventListener("click", healAll);

document.getElementById("event-filters").addEventListener("click", (e) => {
  const chip = e.target.closest("button[data-filter]");
  if (!chip) return;
  state.filter = chip.dataset.filter;
  document.querySelectorAll("#event-filters .chip").forEach((c) => c.classList.remove("active"));
  chip.classList.add("active");
  renderEvents();
});

function connectWS(backoff = 250) {
  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  const ws = new WebSocket(`${proto}//${location.host}/ws`);

  ws.onopen = async () => {
    wsStatusEl.textContent = "LIVE";
    wsStatusEl.className = "pill pill-live";
    backoff = 250;
    try {
      await fetchSnapshot();
    } catch (err) {
      console.error(err);
    }
  };

  ws.onmessage = async (msg) => {
    const ev = JSON.parse(msg.data);
    if (state.lastSeq > 0 && ev.seq > state.lastSeq + 1) {
      await fetchSnapshot();
    }
    if (ev.seq <= state.lastSeq) return;
    state.lastSeq = ev.seq;
    reduceEvent(ev);
  };

  ws.onclose = () => {
    wsStatusEl.textContent = "RECONNECTING";
    wsStatusEl.className = "pill pill-warn";
    setTimeout(() => connectWS(Math.min(backoff * 2, 4000)), backoff);
  };
}

fetchSnapshot().then(() => connectWS()).catch(console.error);
window.raftLab = { state, fetchSnapshot };
