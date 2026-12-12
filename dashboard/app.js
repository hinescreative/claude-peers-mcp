const FRESH_GREEN_MS = 2 * 60 * 1000;
const FRESH_DEAD_MS = 20 * 60 * 1000;

/** broker peer.machine → Tailscale HostName. Apostrophes both ASCII and curly. */
const MACHINE_TO_HOSTS = {
  mac: ["macbook-air"],
  pc: ["wes"],
  imac: ["theoldone"],
  clarvis: ["clarvis's macbook air"],
  clarsmini: ["clars's mac mini"],
  cortext: ["clippy-wsl"],
  grater: ["cheesegrater"],
};

const FLEET_HOSTS = new Set(Object.values(MACHINE_TO_HOSTS).flat().map(norm));

export function norm(value) {
  return String(value || "")
    .toLowerCase()
    .replace(/[’‘]/g, "'")
    .trim();
}

export function hostsForMachine(machine) {
  return (MACHINE_TO_HOSTS[norm(machine)] || []).map(norm);
}

/**
 * Dynamic Tailscale host matching: matches explicit table OR direct hostname / short DNS label.
 */
export function nodeMatchesMachine(node, machine) {
  const m = norm(machine);
  if (!m) return false;
  const host = norm(node?.hostName);
  const dnsShort = norm(node?.dnsName).split(".")[0] || "";
  if (hostsForMachine(m).includes(host)) return true;
  if (host && host === m) return true;
  if (dnsShort && dnsShort === m) return true;
  return false;
}

const SVG_NS = "http://www.w3.org/2000/svg";

function el(tag, attrs = {}, children = []) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v === null || v === undefined || v === false) continue;
    if (k === "className") node.className = String(v);
    else if (k === "text") node.textContent = String(v);
    else if (k === "dataset" && typeof v === "object") {
      for (const [dk, dv] of Object.entries(v)) {
        if (dv !== undefined && dv !== null) node.dataset[dk] = String(dv);
      }
    } else if (k.startsWith("on") && typeof v === "function") {
      node.addEventListener(k.slice(2).toLowerCase(), v);
    } else {
      node.setAttribute(k, String(v));
    }
  }
  const list = Array.isArray(children) ? children : [children];
  for (const child of list) {
    if (child === null || child === undefined || child === false) continue;
    node.appendChild(typeof child === "string" || typeof child === "number" ? document.createTextNode(String(child)) : child);
  }
  return node;
}

function svgEl(tag, attrs = {}) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v !== null && v !== undefined) node.setAttribute(k, String(v));
  }
  return node;
}

function toMs(ts) {
  if (ts === null || ts === undefined || ts === "") return 0;
  if (typeof ts === "number") return Number.isFinite(ts) ? ts : 0;
  const parsed = Date.parse(String(ts));
  return Number.isFinite(parsed) ? parsed : 0;
}

function fmtAge(ts) {
  const ms = toMs(ts);
  if (!ms) return "—";
  const sec = Math.max(0, Math.floor((Date.now() - ms) / 1000));
  if (sec < 60) return `${sec}s`;
  const min = Math.floor(sec / 60);
  if (min < 60) return `${min}m`;
  const hr = Math.floor(min / 60);
  if (hr < 24) return `${hr}h`;
  return `${Math.floor(hr / 24)}d`;
}

function fmtDuration(ms) {
  if (ms === null || ms === undefined) return "—";
  const sec = Math.max(0, Math.ceil(ms / 1000));
  if (sec < 60) return `${sec}s`;
  const min = Math.floor(sec / 60);
  const rem = sec % 60;
  if (min < 60) return `${min}m ${rem}s`;
  const hr = Math.floor(min / 60);
  return `${hr}h ${min % 60}m`;
}

function fmtClock(ts) {
  const ms = toMs(ts) || Date.now();
  const d = new Date(ms);
  return d.toTimeString().slice(0, 8);
}

function fmtBytes(bytes) {
  if (bytes === null || bytes === undefined) return "—";
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}

function freshness(peer) {
  if (peer.runtime === "hosted") return "green";
  const age = Date.now() - toMs(peer.last_seen);
  if (age <= FRESH_GREEN_MS) return "green";
  if (age <= FRESH_DEAD_MS) return "amber";
  return "dead";
}

function peerLabel(peer) {
  return peer?.nickname || peer?.id?.slice(0, 8) || "unknown";
}

function isPeerActive(peer) {
  return peer.runtime === "hosted" || Date.now() - toMs(peer.last_seen) <= FRESH_DEAD_MS;
}

function msgStatus(m) {
  if (m.status) return m.status;
  if (m.dead_lettered) return "dead_lettered";
  if (m.delivered) return "delivered";
  if (m.claimed_by_lease_hash || m.claim_expires_at) return "claimed";
  return "queued";
}

function isPeerHosted(peer) {
  return peer.runtime === "hosted";
}

if (typeof document !== "undefined") {
  const state = {
    view: "topology",
    filter: "all",
    topoSearch: "",
    commsSearch: "",
    commsUnreadOnly: false,
    kvPrefix: "",
    soundOn: false,
    connMode: "connecting", // live | poll | offline
    health: null,
    brokerHealth: null,
    capabilities: null,
    metrics: null,
    tailnet: null,
    peers: [],
    recentMessages: [],
    recentSupported: true,
    channels: [],
    channelsSupported: true,
    kvEntries: [],
    kvSupported: true,
    dlqMessages: [],
    dlqSupported: true,
    ticker: [],
    selectedPeerId: null,
    selectedMessageId: null,
    selectedThread: null,
    lastSentTotal: null,
    initialArcsReplayed: false,
    history: {
      msgs: [],
      peers: [],
      unread: [],
    },
    cmdkOpen: false,
    cmdkIndex: 0,
    cmdkItems: [],
  };

  let eventSource = null;
  let refreshTimer = null;
  let sseRefreshDebounce = null;
  let audioCtx = null;

  const $ = (id) => document.getElementById(id);

  function playBlip(kind = "msg") {
    if (!state.soundOn) return;
    try {
      const Ctx = window.AudioContext || window.webkitAudioContext;
      if (!Ctx) return;
      if (!audioCtx) audioCtx = new Ctx();
      const osc = audioCtx.createOscillator();
      const gain = audioCtx.createGain();
      osc.type = kind === "warn" ? "triangle" : "sine";
      osc.frequency.value = kind === "warn" ? 420 : kind === "kv" ? 660 : 540;
      gain.gain.value = 0.03;
      osc.connect(gain);
      gain.connect(audioCtx.destination);
      osc.start();
      gain.gain.exponentialRampToValueAtTime(0.0001, audioCtx.currentTime + 0.14);
      osc.stop(audioCtx.currentTime + 0.15);
    } catch {
      // AudioContext may be blocked before user gesture.
    }
  }

  function toast(message, level = "ok") {
    const stack = $("toasts");
    if (!stack) return;
    const node = el("div", { className: `toast ${level === "error" ? "error" : level === "warn" ? "warn" : ""}`, text: message });
    stack.appendChild(node);
    setTimeout(() => node.remove(), 3800);
  }

  async function apiGet(path) {
    const res = await fetch(path, { headers: { Accept: "application/json" } });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
    return data;
  }

  async function apiPost(path, body) {
    const res = await fetch(path, {
      method: "POST",
      headers: { "Content-Type": "application/json", Accept: "application/json" },
      body: JSON.stringify(body),
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) {
      const err = new Error(data.error || (data.conflict ? `Conflict (${data.conflict})` : `HTTP ${res.status}`));
      err.status = res.status;
      err.data = data;
      throw err;
    }
    return data;
  }

  function setConnMode(mode) {
    state.connMode = mode;
    const pill = $("conn-pill");
    const beacon = $("brand-beacon");
    const tickerMode = $("ticker-mode");
    if (pill) {
      pill.className = `conn-pill ${mode === "live" ? "live" : mode === "poll" ? "poll" : "offline"}`;
      pill.textContent = mode === "live" ? "LIVE SSE" : mode === "poll" ? "POLL 5s" : "OFFLINE";
    }
    if (beacon) {
      beacon.className = `beacon ${mode === "poll" ? "poll" : mode === "offline" ? "offline" : ""}`;
    }
    if (tickerMode) {
      tickerMode.textContent = mode === "live" ? "SSE LIVE" : "POLL FALLBACK";
    }
  }

  let report;
  function renderReceipts() {
    const list = $("receipt-list"), health = $("receipt-health"), note = $("receipt-note");
    if (!report) {
      health.textContent = "Unavailable";
      note.textContent = "No fresh observer data. Native T3 messaging is independent.";
      list.replaceChildren();
      return;
    }
    const stale = report.hosts.filter(h => !h.seen || Date.now() - h.seen > 60000);
    const ready=report.hosts.filter(h=>h.recovery && !stale.includes(h)).length;
    health.textContent = (report.hosts.length - stale.length) + "/" + report.hosts.length + " readers · " + ready + " recovery queues";
    const filter = $("receipt-filter").value, term = norm($("receipt-search").value);
    const rows = report.receipts.filter(r =>
      (filter === "all" || filter === r.state ||
        (filter === "attention" && r.intent==="requested" && (["failed","timed_out"].includes(r.state) ||
          (r.state==="available" && !r.attempted && !r.offered && r.freshSource)))) &&
      [r.host, r.toHost, r.source, r.target, r.id, r.run].some(v => norm(v).includes(term)));
    note.textContent = (stale.length ? "Stale readers · " + stale.map(h=>h.host).join(", ") + ". " : "") +
      rows.length + " shown · Up to 24 hours. Available means an answer exists. A read attempt alone can’t prove it reached the sender." +
      (report.hosts.some(h=>h.skew) ? " Clock skew detected." : "");
    const labels = {
      received:["Verified read","lime"], available:["Available","cyan"], failed:["Failed","crimson"],
      timed_out:["Wait timed out","amber"], unconfirmed:["Unconfirmed","amber"],
      running:["In progress","cyan"], sent:["Sent","cyan"], waiting:["Waiting","cyan"],
    };
    function link(host, env, thread, action) {
      const short = thread.replace(/^mcp:(launch:)?/, "").slice(0,8);
      return el("a", {href:"t3-thread://v2/" + encodeURIComponent(env) + "/" + encodeURIComponent(thread).replace(/%3A/g,":"),
        title:thread, text:(host || "unknown") + " / " + short, "aria-label":action+" "+thread});
    }
    if (list.contains(document.activeElement)) return;
    list.replaceChildren(...rows.map(r => {
      const [label,color] = labels[r.state] || labels.unconfirmed;
      const details = [r.delivery,r.status, r.intent==="requested" ? r.waits + (r.waits === 1 ? " wait" : " waits") : "reply intent unknown"];
      if(r.offered)details.push("offered in inbox");
      if(r.attempted && r.state!=="received")details.push("read attempted");
      if(!r.freshSource)details.push("sender offline or stale");
      if (r.timeout) details.push("timeout recorded");
      return el("div", {className:"receipt-row"}, [
        el("strong",{className:"accent-"+color, text:label}),
        el("div", {className:"receipt-route"}, [
          link(r.host,r.from,r.source,"Open requester"), " → ", link(r.toHost,r.env,r.target,"Open target"),
          el("small",{text:details.join(" · ")}),
        ]),
        el("div", {}, [el("time", {title:new Date(r.at).toLocaleString(),text:fmtAge(r.at)+" ago"}),
          el("small",{text:r.id, title:r.run})]),
      ]);
    }));
    if (!rows.length) list.append(el("div",{className:"empty-state",text:"No matching activity."}));
  }

  async function refreshReceipts() {
    if (state.view !== "receipts") return;
    report = await apiGet("/api/t3-receipts").catch(()=>null);
    renderReceipts();
  }

  function switchView(view) {
    state.view = view;
    if (view === "receipts") void refreshReceipts();
    document.querySelectorAll(".tab").forEach((btn) => {
      const active = btn.dataset.view === view;
      btn.classList.toggle("active", active);
      btn.setAttribute("aria-selected", active ? "true" : "false");
      if (active && btn.parentNode.scrollWidth > btn.parentNode.clientWidth) {
        btn.parentNode.scrollLeft = btn.offsetLeft - btn.parentNode.offsetLeft;
      }
    });
    document.querySelectorAll(".view").forEach((sec) => {
      sec.classList.toggle("active", sec.dataset.view === view);
    });
    if (view === "ops") renderSparklines();
  }

  function findPeerByIdOrNick(ref) {
    if (!ref) return null;
    return state.peers.find((p) => p.id === ref || p.nickname === ref) || null;
  }

  function formatEventSummary(evt) {
    const d = evt.data || {};
    switch (evt.type) {
      case "peer.registered":
        return `${d.nickname || d.id} joined (${d.runtime || "peer"}@${d.machine || "?"})`;
      case "peer.unregistered":
        return `${d.id} left the fleet`;
      case "peer.state":
        return d.blocked_on ? `${d.id} BLOCKED: ${d.blocked_on}` : `${d.id} unblocked`;
      case "peer.updated":
        return `${d.id} updated ${d.field || "metadata"}`;
      case "message.sent":
        return `${d.from || d.from_id} → ${d.to || d.to_id}: ${d.preview || ""}`;
      case "message.broadcast":
        return `${d.from || d.from_id} broadcast [${d.scope || "fleet"}] to ${d.sent_count ?? d.delivered ?? 0} peers: ${d.preview || ""}`;
      case "message.acked":
        return `${d.id || d.peer_id} acked ${d.acked_ids?.length ?? d.acked ?? 0} msg(s)`;
      case "message.replayed":
        return `DLQ replayed ${d.replayed_ids?.length ?? d.replayed ?? 0} msg(s)`;
      case "channel.subscribed":
        return `${d.id || d.peer_id} subscribed #${d.channel}`;
      case "channel.unsubscribed":
        return `${d.id || d.peer_id} left #${d.channel}`;
      case "channel.published":
        return `${d.from || d.from_id} → #${d.channel} (${d.sent_count ?? d.delivered ?? 0} subs): ${d.preview || ""}`;
      case "kv.set":
        return `KV ${d.key} v${d.version ?? "?"} by ${d.owner_id || "?"}${d.expires_at ? " [TTL]" : ""}`;
      case "kv.deleted":
        return `KV deleted ${d.key} by ${d.owner_id || "?"}`;
      default:
        return `${evt.type} ${JSON.stringify(d).slice(0, 90)}`;
    }
  }

  function eventTagClass(type) {
    if (type.startsWith("channel.")) return "tag-cyan";
    if (type.startsWith("kv.")) return "tag-lime";
    if (type === "peer.state") return "tag-amber";
    if (type === "message.broadcast") return "tag-violet";
    if (type === "message.replayed") return "tag-crimson";
    return "";
  }

  function pushTickerEvent(evt) {
    state.ticker.unshift(evt);
    if (state.ticker.length > 60) state.ticker.length = 60;
    renderTicker();
  }

  function renderTicker() {
    const list = $("ticker-list");
    if (!list) return;
    if (state.ticker.length === 0) {
      list.replaceChildren(el("div", { className: "empty-state", text: "Waiting for live fleet events..." }));
      return;
    }
    const rows = state.ticker.map((evt) => {
      const row = el(
        "div",
        {
          className: "ticker-row",
          onClick: () => {
            const d = evt.data || {};
            if (d.message_id) {
              switchView("comms");
              loadThread(d.message_id);
              return;
            }
            const peerRef = d.to_id || d.from_id || d.peer_id || d.id;
            const peer = findPeerByIdOrNick(peerRef);
            if (peer) openInspector(peer.id);
          },
        },
        [
          el("span", { className: "ticker-ts", text: fmtClock(evt.ts) }),
          el("span", { className: `tag ${eventTagClass(evt.type)}`, text: evt.type }),
          el("span", { className: "ticker-text", text: formatEventSummary(evt) }),
        ],
      );
      return row;
    });
    list.replaceChildren(...rows);
  }

  /* ANIMATED SVG TRAFFIC ARCS */
  function centerInStage(node, stageRect) {
    const r = node.getBoundingClientRect();
    return {
      x: r.left - stageRect.left + r.width / 2,
      y: r.top - stageRect.top + r.height / 2,
    };
  }

  function findPeerNode(peerRef) {
    if (!peerRef) return null;
    const direct = document.querySelector(`.peer-chip[data-peer-id="${CSS.escape(peerRef)}"]`);
    if (direct) return direct;
    const peer = findPeerByIdOrNick(peerRef);
    if (peer) {
      return (
        document.querySelector(`.peer-chip[data-peer-id="${CSS.escape(peer.id)}"]`) ||
        document.querySelector(`.machine-card[data-machine="${CSS.escape(peer.machine || "unknown")}"]`)
      );
    }
    return null;
  }

  function drawArcSegment(svg, p1, p2, color) {
    const mx = (p1.x + p2.x) / 2;
    const my = Math.min(p1.y, p2.y) - Math.max(36, Math.hypot(p2.x - p1.x, p2.y - p1.y) * 0.16);
    const d = `M ${p1.x.toFixed(1)} ${p1.y.toFixed(1)} Q ${mx.toFixed(1)} ${my.toFixed(1)} ${p2.x.toFixed(1)} ${p2.y.toFixed(1)}`;
    const path = svgEl("path", { d, class: "traffic-arc", stroke: color });
    svg.appendChild(path);

    const len = typeof path.getTotalLength === "function" ? path.getTotalLength() : 200;
    path.style.strokeDasharray = `${len}`;
    path.style.strokeDashoffset = `${len}`;
    path.style.transition = "stroke-dashoffset 0.65s cubic-bezier(0.22, 1, 0.36, 1)";
    requestAnimationFrame(() => {
      path.style.strokeDashoffset = "0";
    });

    const dot = svgEl("circle", { cx: p2.x.toFixed(1), cy: p2.y.toFixed(1), r: "4", fill: color, class: "traffic-dot" });
    svg.appendChild(dot);

    setTimeout(() => {
      path.remove();
      dot.remove();
    }, 2650);
  }

  function flashElement(node) {
    if (!node) return;
    node.classList.add("flash");
    setTimeout(() => node.classList.remove("flash"), 900);
  }

  function fireTrafficArc(fromRef, toRef, color = "#a3e635") {
    if (state.view !== "topology") return;
    const stage = $("constellation-stage");
    const svg = $("traffic-svg");
    const core = $("broker-core-node");
    if (!stage || !svg || !core) return;
    const stageRect = stage.getBoundingClientRect();
    if (stageRect.width < 10 || stageRect.height < 10) return;
    svg.setAttribute("viewBox", `0 0 ${stageRect.width} ${stageRect.height}`);

    const corePt = centerInStage(core, stageRect);
    const fromNode = findPeerNode(fromRef);
    const toNode = findPeerNode(toRef);

    core.classList.add("pulse");
    setTimeout(() => core.classList.remove("pulse"), 600);

    if (fromNode) {
      drawArcSegment(svg, centerInStage(fromNode, stageRect), corePt, color);
      flashElement(fromNode);
    }
    if (toNode) {
      drawArcSegment(svg, corePt, centerInStage(toNode, stageRect), color);
      flashElement(toNode);
    }
  }

  /* RENDERING */
  function renderRibbonAndCore() {
    const activeCount = state.peers.filter(isPeerActive).length;
    const blockedCount = state.peers.filter((p) => Boolean(p.blocked_on)).length;
    const m = state.metrics || {};
    const c = m.counters || {};

    $("stat-peers").textContent = String(state.peers.length);
    $("stat-active").textContent = String(activeCount);
    $("stat-blocked").textContent = String(blockedCount);
    $("blocked-filter-count").textContent = String(blockedCount);
    $("blocked-filter-count").className = `pill-badge ${blockedCount > 0 ? "hot" : ""}`;
    $("tile-blocked").className = `stat-tile ${blockedCount > 0 ? "alert-amber" : ""}`;

    const sentVal = c.sent ?? "—";
    $("stat-sent").textContent = String(sentVal);
    $("stat-unread").textContent = String(m.unread_messages ?? state.brokerHealth?.unread_messages ?? "—");
    const dlqCount = m.dead_letters ?? state.dlqMessages.length;
    $("stat-dlq").textContent = state.dlqSupported || m.dead_letters !== undefined ? String(dlqCount) : "—";
    $("tile-dlq").className = `stat-tile ${Number(dlqCount) > 0 ? "alert-crimson" : ""}`;

    const chanCount = m.channels ?? (state.channelsSupported ? state.channels.length : "—");
    const kvCount = m.kv_keys ?? (state.kvSupported ? state.kvEntries.length : "—");
    $("stat-channels").textContent = String(chanCount);
    $("stat-kv").textContent = String(kvCount);

    const version = m.version || state.brokerHealth?.version || "legacy";
    const brokerUrl = state.health?.broker_url || "broker";
    $("broker-meta").textContent = `${brokerUrl} · v${version}`;
    $("core-version").textContent = `v${version}`;
    const sseSubs = m.sse_subscribers !== undefined ? ` · ${m.sse_subscribers} SSE` : "";
    const up = m.uptime_s !== undefined ? `up ${fmtDuration(m.uptime_s * 1000)}` : "online";
    $("core-detail").textContent = `${up}${sseSubs}`;
  }

  function filteredPeers() {
    const q = state.topoSearch.trim().toLowerCase();
    return state.peers.filter((p) => {
      if (state.filter === "active" && !isPeerActive(p)) return false;
      if (state.filter === "blocked" && !p.blocked_on) return false;
      if (state.filter === "hosted" && !isPeerHosted(p)) return false;
      if (state.filter === "idle" && isPeerActive(p)) return false;
      if (!q) return true;
      const hay = [p.id, p.nickname, p.machine, p.runtime, p.summary, p.cwd, p.git_root, p.blocked_on]
        .filter(Boolean)
        .join(" ")
        .toLowerCase();
      return hay.includes(q);
    });
  }

  function tailnetNodesList() {
    if (!state.tailnet) return [];
    const list = [];
    if (state.tailnet.self) list.push(state.tailnet.self);
    if (Array.isArray(state.tailnet.peers)) list.push(...state.tailnet.peers);
    return list;
  }

  function renderTopology() {
    const grid = $("machine-grid");
    if (!grid) return;
    const peers = filteredPeers();
    if (peers.length === 0) {
      grid.replaceChildren(el("div", { className: "empty-state", text: "No peers match the current filter." }));
      return;
    }

    const byMachine = new Map();
    for (const p of peers) {
      const m = p.machine || "unknown";
      if (!byMachine.has(m)) byMachine.set(m, []);
      byMachine.get(m).push(p);
    }

    const tsNodes = tailnetNodesList();
    const cards = [];

    for (const [machine, list] of [...byMachine.entries()].sort((a, b) => b[1].length - a[1].length || a[0].localeCompare(b[0]))) {
      const tsNode = tsNodes.find((n) => nodeMatchesMachine(n, machine));
      const tsClass = tsNode ? (tsNode.online ? "online" : "offline") : "";
      const activeHere = list.filter(isPeerActive).length;

      list.sort((a, b) => {
        if (Boolean(a.blocked_on) !== Boolean(b.blocked_on)) return a.blocked_on ? -1 : 1;
        return toMs(b.last_seen) - toMs(a.last_seen);
      });

      const chips = list.map((p) => {
        const fresh = freshness(p);
        const badges = [el("span", { className: `tag ${p.runtime === "hosted" ? "tag-cyan" : ""}`, text: p.runtime || "peer" })];
        if (p.blocked_on) badges.unshift(el("span", { className: "tag tag-amber", text: "BLOCKED" }));

        const children = [
          el("div", { className: "peer-row" }, [
            el("div", { className: "peer-ident" }, [
              el("span", { className: `fresh-dot ${fresh}` }),
              el("span", { className: "peer-name", text: peerLabel(p) }),
            ]),
            el("div", { className: "peer-badges" }, badges),
          ]),
        ];

        if (p.blocked_on) {
          children.push(el("div", { className: "peer-blocked-line", text: `⚠ ${p.blocked_on}` }));
        } else if (p.summary) {
          children.push(el("div", { className: "peer-summary", text: p.summary }));
        } else if (p.cwd) {
          children.push(el("div", { className: "peer-summary", text: p.cwd }));
        }

        if (p.context_window && p.context_used !== null && p.context_used !== undefined) {
          const pct = Math.min(100, Math.round((p.context_used / p.context_window) * 100));
          const fillClass = pct >= 88 ? "crit" : pct >= 70 ? "warn" : "";
          const fill = el("div", { className: `ctx-fill ${fillClass}` });
          fill.style.width = `${pct}%`;
          children.push(
            el("div", { className: "ctx-bar-wrap" }, [
              el("div", { className: "ctx-track" }, [fill]),
              el("span", { className: "ctx-pct", text: `${pct}%` }),
            ]),
          );
        }

        return el(
          "button",
          {
            type: "button",
            className: `peer-chip ${p.blocked_on ? "blocked" : ""}`,
            dataset: { peerId: p.id },
            onClick: () => openInspector(p.id),
          },
          children,
        );
      });

      const metaParts = [`${activeHere}/${list.length}`];
      if (tsNode?.tailscaleIP) metaParts.push(tsNode.tailscaleIP);

      cards.push(
        el("article", { className: "machine-card", dataset: { machine } }, [
          el("div", { className: "machine-head" }, [
            el("div", { className: "machine-name" }, [
              el("span", { className: `ts-dot ${tsClass}`, title: tsNode ? (tsNode.online ? "Tailscale online" : "Tailscale offline") : "No tailnet match" }),
              el("span", { text: machine }),
            ]),
            el("div", { className: "machine-meta", text: metaParts.join(" · ") }),
          ]),
          el("div", { className: "peer-list" }, chips),
        ]),
      );
    }

    grid.replaceChildren(...cards);
    $("topo-updated").textContent = `Updated ${fmtClock(Date.now())}`;
  }

  function statusTagClass(status) {
    if (status === "delivered") return "tag-lime";
    if (status === "claimed") return "tag-cyan";
    if (status === "dead_lettered") return "tag-crimson";
    return "tag-amber";
  }

  function renderComms() {
    const list = $("comms-list");
    if (!list) return;
    if (!state.recentSupported) {
      list.replaceChildren(el("div", { className: "empty-state", text: "Connected broker is pre-v0.4 (/recent-messages unavailable)." }));
      return;
    }
    const q = state.commsSearch.trim().toLowerCase();
    const filtered = state.recentMessages.filter((m) => {
      if (!q) return true;
      return [m.from_nickname, m.from_id, m.to_nickname, m.to_id, m.channel, m.text_preview, m.preview, m.kind]
        .filter(Boolean)
        .join(" ")
        .toLowerCase()
        .includes(q);
    });
    if (filtered.length === 0) {
      list.replaceChildren(el("div", { className: "empty-state", text: "No recent messages." }));
      return;
    }

    const rows = filtered.map((m) => {
      const toPeer = findPeerByIdOrNick(m.to_id);
      const routeNodes = [
        el("span", { text: m.from_nickname || m.from_id }),
        el("span", { className: "hint-text", text: "→" }),
        el("span", { text: m.to_nickname || (toPeer ? peerLabel(toPeer) : m.to_id) }),
      ];
      if (m.channel) routeNodes.push(el("span", { className: "tag tag-cyan", text: `#${m.channel}` }));
      if (m.kind && m.kind !== "message" && m.kind !== "notification") {
        routeNodes.push(el("span", { className: "tag tag-violet", text: m.kind }));
      }
      const st = msgStatus(m);

      return el(
        "div",
        {
          className: `msg-row ${state.selectedMessageId === m.id ? "selected" : ""}`,
          onClick: () => loadThread(m.id),
        },
        [
          el("div", { className: "msg-meta" }, [
            el("div", { className: "msg-route" }, routeNodes),
            el("div", { className: "peer-badges" }, [
              el("span", { className: `tag ${statusTagClass(st)}`, text: st }),
              el("span", { className: "hint-text", text: `#${m.id} · ${fmtAge(m.sent_at || m.created_at)}` }),
            ]),
          ]),
          el("div", { className: "msg-preview", text: m.text_preview ?? m.preview ?? "" }),
        ],
      );
    });
    list.replaceChildren(...rows);
  }

  async function loadThread(messageId) {
    state.selectedMessageId = messageId;
    renderComms();
    const body = $("thread-body");
    const form = $("thread-reply-form");
    $("thread-header-title").textContent = `Thread #${messageId}`;
    $("thread-header-meta").textContent = "loading...";
    body.replaceChildren(el("div", { className: "empty-state", text: "Loading thread..." }));
    form.classList.add("hidden");

    try {
      const data = await apiGet(`/api/thread?id=${encodeURIComponent(messageId)}`);
      if (!data.supported || !data.found || !Array.isArray(data.messages)) {
        state.selectedThread = null;
        $("thread-header-meta").textContent = data.supported === false ? "broker pre-v0.4" : "not found";
        body.replaceChildren(el("div", { className: "empty-state", text: "Thread unavailable on this broker." }));
        return;
      }
      state.selectedThread = data;
      $("thread-header-title").textContent = `Thread · root #${data.root_id}`;
      $("thread-header-meta").textContent = `${data.messages.length} message(s)`;

      const bubbles = data.messages.map((msg) => {
        const fromPeer = findPeerByIdOrNick(msg.from_id);
        const toPeer = findPeerByIdOrNick(msg.to_id);
        const st = msgStatus(msg);
        const badges = [el("span", { className: `tag ${statusTagClass(st)}`, text: st })];
        if (msg.channel) badges.push(el("span", { className: "tag tag-cyan", text: `#${msg.channel}` }));
        if (msg.kind && msg.kind !== "message" && msg.kind !== "notification") {
          badges.push(el("span", { className: "tag tag-violet", text: msg.kind }));
        }

        return el("div", { className: `thread-bubble ${msg.id === messageId ? "highlight" : ""}` }, [
          el("div", { className: "msg-meta" }, [
            el("span", { text: `${fromPeer ? peerLabel(fromPeer) : msg.from_id} → ${toPeer ? peerLabel(toPeer) : msg.to_id}` }),
            el("div", { className: "peer-badges" }, [...badges, el("span", { className: "hint-text", text: `#${msg.id} · ${fmtClock(msg.sent_at || msg.created_at)}` })]),
          ]),
          el("div", { className: "thread-bubble-text", text: msg.text }),
        ]);
      });

      body.replaceChildren(...bubbles);
      form.classList.remove("hidden");
    } catch (e) {
      $("thread-header-meta").textContent = "error";
      body.replaceChildren(el("div", { className: "empty-state", text: `Failed to load thread: ${e.message}` }));
    }
  }

  function renderChannels() {
    const list = $("channels-list");
    if (!list) return;
    $("channels-status").textContent = state.channelsSupported ? `${state.channels.length} active` : "pre-v0.5 broker";
    if (!state.channelsSupported) {
      list.replaceChildren(el("div", { className: "empty-state", text: "Upgrade broker to v0.5.0 to enable Topic Pub/Sub Channels." }));
      return;
    }
    if (state.channels.length === 0) {
      list.replaceChildren(el("div", { className: "empty-state", text: "No active channels yet. Peers can call subscribe_channel or publish above." }));
      return;
    }

    const rows = state.channels.map((ch) => {
      const subChips = (ch.subscribers || []).map((s) => {
        const peerId = typeof s === "string" ? s : s.peer_id;
        const matched = findPeerByIdOrNick(peerId);
        const label = typeof s === "object" && s?.nickname ? s.nickname : matched ? peerLabel(matched) : peerId.slice(0, 8);
        return el("button", {
          type: "button",
          className: "sub-chip",
          text: label,
          onClick: () => openInspector(peerId),
        });
      });
      return el("div", { className: "channel-row" }, [
        el("div", { className: "channel-head" }, [
          el("span", {
            className: "channel-name",
            text: `#${ch.channel}`,
            onClick: () => {
              $("pub-channel").value = ch.channel;
              $("pub-text").focus();
            },
          }),
          el("div", { className: "peer-badges" }, [
            el("span", { className: "tag tag-cyan", text: `${ch.subscriber_count} subs` }),
            el("span", { className: "tag", text: `${ch.message_count} msgs` }),
          ]),
        ]),
        subChips.length > 0
          ? el("div", { className: "sub-chips" }, subChips)
          : el("div", { className: "hint-text", text: "No active subscribers" }),
      ]);
    });
    list.replaceChildren(...rows);
  }

  function renderKv() {
    const list = $("kv-list");
    if (!list) return;
    if (!state.kvSupported) {
      list.replaceChildren(el("div", { className: "empty-state", text: "Upgrade broker to v0.5.0 to enable the Fleet Blackboard (KV & Locks)." }));
      return;
    }
    const prefix = state.kvPrefix.trim().toLowerCase();
    const entries = state.kvEntries.filter((e) => !prefix || e.key.toLowerCase().startsWith(prefix) || e.key.toLowerCase().includes(prefix));
    if (entries.length === 0) {
      list.replaceChildren(el("div", { className: "empty-state", text: "Blackboard is empty. Set a key or acquire a TTL lock above." }));
      return;
    }

    const now = Date.now();
    const rows = entries.map((entry) => {
      const expMs = entry.expires_at ? toMs(entry.expires_at) : 0;
      const remMs = expMs ? Math.max(0, expMs - now) : null;
      const ttlTag =
        remMs !== null
          ? el("span", {
              className: `tag ${remMs < 15000 ? "tag-crimson" : "tag-amber"} kv-ttl`,
              dataset: { expiresAt: expMs },
              text: `TTL ${fmtDuration(remMs)}`,
            })
          : el("span", { className: "tag", text: "persistent" });

      return el("div", { className: "kv-row" }, [
        el("div", { className: "kv-head" }, [
          el("span", { className: "kv-key", text: entry.key }),
          el("div", { className: "kv-actions" }, [
            el("span", { className: "tag tag-lime", text: `v${entry.version}` }),
            el("span", { className: "tag", text: entry.owner_id }),
            ttlTag,
            el("button", {
              type: "button",
              className: "btn-tiny btn-danger-outline",
              text: "Delete",
              onClick: async () => {
                try {
                  await apiPost("/api/kv-delete", { key: entry.key, owner_id: entry.owner_id });
                  toast(`Deleted ${entry.key}`);
                  await refreshAll();
                } catch (err) {
                  toast(`Delete failed: ${err.message}`, "error");
                }
              },
            }),
          ]),
        ]),
        el("div", { className: "kv-value", text: entry.value }),
      ]);
    });
    list.replaceChildren(...rows);
  }

  function drawSparkline(container, values, strokeColor) {
    if (!container) return;
    const w = 240;
    const h = 60;
    const svg = svgEl("svg", { viewBox: `0 0 ${w} ${h}`, preserveAspectRatio: "none" });
    const pts = values.length > 1 ? values : [0, values[0] ?? 0];
    const max = Math.max(1, ...pts);
    const step = w / Math.max(1, pts.length - 1);
    const coords = pts.map((v, i) => [i * step, h - 6 - (v / max) * (h - 14)]);
    const lineD = coords.map(([x, y], i) => `${i === 0 ? "M" : "L"} ${x.toFixed(1)} ${y.toFixed(1)}`).join(" ");
    const areaD = `${lineD} L ${w} ${h} L 0 ${h} Z`;

    svg.appendChild(svgEl("path", { d: areaD, fill: strokeColor, "fill-opacity": "0.12" }));
    svg.appendChild(svgEl("path", { d: lineD, fill: "none", stroke: strokeColor, "stroke-width": "2" }));
    const last = coords[coords.length - 1];
    svg.appendChild(svgEl("circle", { cx: last[0].toFixed(1), cy: last[1].toFixed(1), r: "3.2", fill: strokeColor }));
    container.replaceChildren(svg);
  }

  function renderSparklines() {
    const h = state.history;
    const lastMsgs = h.msgs[h.msgs.length - 1] ?? 0;
    const lastPeers = h.peers[h.peers.length - 1] ?? 0;
    const lastUnread = h.unread[h.unread.length - 1] ?? 0;

    $("spark-msgs-val").textContent = String(lastMsgs);
    $("spark-peers-val").textContent = String(lastPeers);
    $("spark-unread-val").textContent = String(lastUnread);

    drawSparkline($("spark-msgs"), h.msgs, "#a3e635");
    drawSparkline($("spark-peers"), h.peers, "#22d3ee");
    drawSparkline($("spark-unread"), h.unread, "#f59e0b");

    const m = state.metrics || {};
    const c = m.counters || {};
    const w = m.wake_stats || {};
    const waiterTotal =
      typeof m.waiters === "number"
        ? m.waiters
        : m.waiters
          ? (m.waiters.message_waiters ?? 0) + (m.waiters.reply_waiters ?? 0)
          : "—";
    $("spark-uptime-val").textContent = m.uptime_s !== undefined ? fmtDuration(m.uptime_s * 1000) : "—";
    const items = [
      ["DB Size", fmtBytes(m.db_size_bytes)],
      ["Waiters", waiterTotal],
      ["SSE Subs", m.sse_subscribers ?? "—"],
      ["Published", c.published ?? "—"],
      ["Broadcasts", c.broadcast ?? "—"],
      ["Wakes OK", w.sent ?? "—"],
      ["No Route", w.no_route ?? "—"],
      ["Wake Fail", w.failed ?? "—"],
    ];
    $("broker-internals").replaceChildren(
      ...items.map(([k, v]) => el("div", { className: "internal-kv" }, [el("span", { text: k }), el("strong", { text: String(v) })])),
    );
  }

  function renderDlq() {
    const list = $("dlq-list");
    if (!list) return;
    if (!state.dlqSupported) {
      list.replaceChildren(el("div", { className: "empty-state", text: "DLQ requires v0.4+ broker & admin privileges." }));
      return;
    }
    if (state.dlqMessages.length === 0) {
      list.replaceChildren(el("div", { className: "empty-state", text: "Dead-letter queue is empty. All deliveries healthy." }));
      return;
    }

    const rows = state.dlqMessages.map((msg) =>
      el("div", { className: "dlq-row" }, [
        el("div", { className: "msg-meta" }, [
          el("span", { text: `#${msg.id} · ${msg.from_id} → ${msg.to_id}` }),
          el("div", { className: "kv-actions" }, [
            el("span", { className: "tag tag-crimson", text: `attempts ${msg.delivery_attempts}` }),
            el("button", {
              type: "button",
              className: "btn-tiny",
              text: "Replay",
              onClick: async () => {
                try {
                  await apiPost("/api/dead-letters", { action: "replay", message_ids: [msg.id] });
                  toast(`Replayed #${msg.id}`);
                  await refreshAll();
                } catch (e) {
                  toast(`Replay failed: ${e.message}`, "error");
                }
              },
            }),
            el("button", {
              type: "button",
              className: "btn-tiny btn-danger-outline",
              text: "Discard",
              onClick: async () => {
                try {
                  await apiPost("/api/dead-letters", { action: "discard", message_ids: [msg.id] });
                  toast(`Discarded #${msg.id}`);
                  await refreshAll();
                } catch (e) {
                  toast(`Discard failed: ${e.message}`, "error");
                }
              },
            }),
          ]),
        ]),
        el("div", { className: "msg-preview", text: msg.text }),
      ]),
    );
    list.replaceChildren(...rows);
  }

  /* SLIDE-OUT PEER INSPECTOR */
  function openInspector(peerId) {
    const peer = state.peers.find((p) => p.id === peerId);
    if (!peer) return;
    state.selectedPeerId = peer.id;
    $("drawer-backdrop").classList.remove("hidden");
    $("inspector").classList.remove("hidden");
    renderInspector(peer);
  }

  function closeInspector() {
    state.selectedPeerId = null;
    $("drawer-backdrop").classList.add("hidden");
    $("inspector").classList.add("hidden");
  }

  function renderInspector(peer) {
    $("insp-dot").className = `fresh-dot ${freshness(peer)}`;
    $("insp-name").textContent = peerLabel(peer);
    $("insp-sub").textContent = `${peer.id} · ${peer.runtime || "peer"}@${peer.machine || "?"} · seen ${fmtAge(peer.last_seen)} ago`;

    const banner = $("insp-blocked-banner");
    if (peer.blocked_on) {
      banner.classList.remove("hidden");
      banner.textContent = `BLOCKED: ${peer.blocked_on}${peer.blocked_since ? ` (for ${fmtAge(peer.blocked_since)})` : ""}`;
    } else {
      banner.classList.add("hidden");
    }

    const fill = $("insp-burn-fill");
    if (peer.context_window && peer.context_used !== null && peer.context_used !== undefined) {
      const pct = Math.min(100, Math.round((peer.context_used / peer.context_window) * 100));
      fill.style.width = `${pct}%`;
      fill.className = `burn-fill ${pct >= 88 ? "crit" : pct >= 70 ? "warn" : ""}`;
      $("insp-burn-label").textContent = `${peer.context_used.toLocaleString()} / ${peer.context_window.toLocaleString()} tokens`;
      $("insp-burn-pct").textContent = `${pct}%`;
    } else {
      fill.style.width = "0%";
      fill.className = "burn-fill";
      $("insp-burn-label").textContent = "No context telemetry reported";
      $("insp-burn-pct").textContent = "—";
    }
    $("insp-burn-note").textContent = peer.context_note || "";

    const metaPairs = [
      ["Peer ID", peer.id],
      ["Machine", peer.machine || "—"],
      ["Runtime", peer.runtime || "—"],
      ["PID / TTY", `${peer.pid ?? "—"} / ${peer.tty || "—"}`],
      ["CWD", peer.cwd || "—"],
      ["Git Root", peer.git_root || "—"],
      ["Version", peer.version || "—"],
      ["Summary", peer.summary || "—"],
    ];
    const metaNodes = [];
    for (const [k, v] of metaPairs) {
      metaNodes.push(el("dt", { text: k }), el("dd", { text: String(v) }));
    }
    $("insp-meta").replaceChildren(...metaNodes);

    $("insp-blocked-input").value = peer.blocked_on || "";
    $("insp-nick-input").value = peer.nickname || "";
    $("insp-summary-input").value = peer.summary || "";
    $("insp-ctx-used").value = peer.context_used ?? "";
    $("insp-ctx-win").value = peer.context_window ?? "";
    $("insp-ctx-note").value = peer.context_note || "";
    $("insp-dm-status").textContent = "";

    const relMsgs = state.recentMessages
      .filter((m) => m.from_id === peer.id || m.to_id === peer.id)
      .slice(0, 12);
    const msgWrap = $("insp-messages");
    if (relMsgs.length === 0) {
      msgWrap.replaceChildren(el("div", { className: "hint-text", text: "No recent messages involving this peer." }));
    } else {
      msgWrap.replaceChildren(
        ...relMsgs.map((m) =>
          el(
            "div",
            {
              className: "msg-row",
              onClick: () => {
                closeInspector();
                switchView("comms");
                loadThread(m.id);
              },
            },
            [
              el("div", { className: "msg-meta" }, [
                el("span", { text: `${m.from_nickname || m.from_id} → ${m.to_nickname || m.to_id}` }),
                el("span", { className: "hint-text", text: fmtAge(m.sent_at || m.created_at) }),
              ]),
              el("div", { className: "msg-preview", text: m.text_preview ?? m.preview ?? "" }),
            ],
          ),
        ),
      );
    }
  }

  /* COMMAND PALETTE (Ctrl+K / /) */
  function buildCmdkItems(query) {
    const q = query.trim().toLowerCase();
    const items = [];
    const actions = [
      { label: "View: Topology Constellation", sub: "Key 1", run: () => switchView("topology") },
      { label: "View: Comms & Threads", sub: "Key 2", run: () => switchView("comms") },
      { label: "View: Channels & Blackboard", sub: "Key 3", run: () => switchView("mesh") },
      { label: "View: Ops & Telemetry", sub: "Key 4", run: () => switchView("ops") },
      { label: "View: T3 Replies", sub: "Key 5", run: () => switchView("receipts") },
      { label: "Filter: Blocked Peers", sub: "Topology", run: () => { switchView("topology"); setTopoFilter("blocked"); } },
      { label: "Action: Refresh Fleet Now", sub: "Key R", run: () => refreshAll() },
    ];
    for (const a of actions) {
      if (!q || a.label.toLowerCase().includes(q)) items.push(a);
    }
    for (const p of state.peers) {
      const label = `Peer: ${peerLabel(p)}`;
      const sub = `${p.runtime || "peer"}@${p.machine || "?"}${p.blocked_on ? " · BLOCKED" : ""}`;
      if (!q || `${label} ${sub} ${p.id} ${p.summary || ""}`.toLowerCase().includes(q)) {
        items.push({ label, sub, run: () => openInspector(p.id) });
      }
    }
    for (const ch of state.channels) {
      const label = `Channel: #${ch.channel}`;
      const sub = `${ch.subscriber_count} subs · ${ch.message_count} msgs`;
      if (!q || label.toLowerCase().includes(q)) {
        items.push({
          label,
          sub,
          run: () => {
            switchView("mesh");
            $("pub-channel").value = ch.channel;
            $("pub-text").focus();
          },
        });
      }
    }
    for (const kv of state.kvEntries) {
      const label = `KV: ${kv.key}`;
      const sub = `v${kv.version} · ${kv.owner_id}`;
      if (!q || `${label} ${kv.value}`.toLowerCase().includes(q)) {
        items.push({
          label,
          sub,
          run: () => {
            switchView("mesh");
            $("kv-prefix-filter").value = kv.key;
            state.kvPrefix = kv.key;
            renderKv();
          },
        });
      }
    }
    return items.slice(0, 24);
  }

  function renderCmdk() {
    const items = buildCmdkItems($("cmdk-input").value);
    state.cmdkItems = items;
    if (state.cmdkIndex >= items.length) state.cmdkIndex = 0;
    const wrap = $("cmdk-results");
    if (items.length === 0) {
      wrap.replaceChildren(el("div", { className: "empty-state", text: "No matching peers, channels, keys, or actions." }));
      return;
    }
    wrap.replaceChildren(
      ...items.map((item, idx) =>
        el(
          "button",
          {
            type: "button",
            className: `cmdk-item ${idx === state.cmdkIndex ? "active" : ""}`,
            onClick: () => {
              closeCmdk();
              item.run();
            },
          },
          [el("span", { text: item.label }), el("span", { className: "cmdk-item-sub", text: item.sub })],
        ),
      ),
    );
  }

  function openCmdk() {
    state.cmdkOpen = true;
    state.cmdkIndex = 0;
    $("cmdk-backdrop").classList.remove("hidden");
    $("cmdk-input").value = "";
    renderCmdk();
    $("cmdk-input").focus();
  }

  function closeCmdk() {
    state.cmdkOpen = false;
    $("cmdk-backdrop").classList.add("hidden");
  }

  function setTopoFilter(filter) {
    state.filter = filter;
    document.querySelectorAll(".filter-pill").forEach((b) => {
      b.classList.toggle("active", b.dataset.filter === filter);
    });
    renderTopology();
  }

  /* DATA REFRESH & SSE STREAM */
  function scheduleDebouncedRefresh() {
    if (sseRefreshDebounce) return;
    sseRefreshDebounce = setTimeout(() => {
      sseRefreshDebounce = null;
      refreshAll();
    }, 350);
  }

  function connectSse() {
    if (typeof EventSource === "undefined") {
      setConnMode("poll");
      return;
    }
    if (eventSource) {
      try {
        eventSource.close();
      } catch {}
    }

    const es = new EventSource("/api/events");
    eventSource = es;

    es.addEventListener("unsupported", () => {
      setConnMode("poll");
      try {
        es.close();
      } catch {}
      eventSource = null;
    });

    es.addEventListener("hello", () => {
      setConnMode("live");
    });

    const eventNames = [
      "peer.registered",
      "peer.unregistered",
      "peer.state",
      "peer.updated",
      "message.sent",
      "message.broadcast",
      "message.acked",
      "message.replayed",
      "channel.subscribed",
      "channel.unsubscribed",
      "channel.published",
      "kv.set",
      "kv.deleted",
    ];

    for (const type of eventNames) {
      es.addEventListener(type, (ev) => {
        setConnMode("live");
        let parsed = null;
        try {
          parsed = JSON.parse(ev.data);
        } catch {
          return;
        }
        pushTickerEvent(parsed);
        const d = parsed.data || {};
        if (type === "message.sent") {
          fireTrafficArc(d.from_id || d.from, d.to_id || d.to, "#a3e635");
          playBlip("msg");
        } else if (type === "message.broadcast") {
          fireTrafficArc(d.from_id || d.from, null, "#a78bfa");
          playBlip("msg");
        } else if (type === "channel.published") {
          fireTrafficArc(d.from_id || d.from, null, "#22d3ee");
          playBlip("msg");
        } else if (type === "peer.state" && d.blocked_on) {
          playBlip("warn");
        } else if (type.startsWith("kv.")) {
          playBlip("kv");
        }
        scheduleDebouncedRefresh();
      });
    }

    es.onerror = () => {
      if (state.connMode === "live") {
        setConnMode("poll");
      }
    };
  }

  async function refreshAll() {
    try {
      const [health, brokerHealth, metrics, peersRes, recentRes, channelsRes, kvRes, dlqRes, tailnetRes] = await Promise.all([
        apiGet("/api/health").catch(() => null),
        apiGet("/api/broker-health").catch(() => null),
        apiGet("/api/metrics").catch(() => null),
        apiGet("/api/peers?scope=fleet"),
        apiGet(`/api/recent-messages?limit=40${state.commsUnreadOnly ? "&unread_only=1" : ""}`).catch(() => ({ supported: false, messages: [] })),
        apiGet("/api/channels").catch(() => ({ supported: false, channels: [] })),
        apiGet("/api/kv-list").catch(() => ({ supported: false, entries: [] })),
        apiGet("/api/dead-letters").catch(() => ({ supported: false, messages: [] })),
        apiGet("/api/tailnet").catch(() => null),
      ]);

      state.health = health;
      state.brokerHealth = brokerHealth;
      state.metrics = metrics;
      state.peers = Array.isArray(peersRes?.peers) ? peersRes.peers : [];
      state.recentSupported = recentRes?.supported !== false;
      state.recentMessages = Array.isArray(recentRes?.messages) ? recentRes.messages : [];
      state.channelsSupported = channelsRes?.supported !== false;
      state.channels = Array.isArray(channelsRes?.channels) ? channelsRes.channels : [];
      state.kvSupported = kvRes?.supported !== false;
      state.kvEntries = Array.isArray(kvRes?.entries) ? kvRes.entries : [];
      state.dlqSupported = dlqRes?.supported !== false;
      state.dlqMessages = Array.isArray(dlqRes?.messages) ? dlqRes.messages : [];
      if (tailnetRes) state.tailnet = tailnetRes;

      if (state.connMode === "offline" || state.connMode === "connecting") {
        setConnMode(eventSource ? "live" : "poll");
      }

      // Record sparkline history
      const totalSent = Number(metrics?.counters?.sent ?? 0);
      const deltaSent = state.lastSentTotal === null ? 0 : Math.max(0, totalSent - state.lastSentTotal);
      state.lastSentTotal = totalSent;
      state.history.msgs.push(deltaSent);
      state.history.peers.push(state.peers.filter(isPeerActive).length);
      state.history.unread.push(Number(metrics?.unread_messages ?? brokerHealth?.unread_messages ?? 0));
      for (const k of ["msgs", "peers", "unread"]) {
        if (state.history[k].length > 36) state.history[k].shift();
      }

      renderRibbonAndCore();
      renderTopology();
      renderComms();
      renderChannels();
      renderKv();
      renderDlq();
      if (state.view === "ops") renderSparklines();

      if (state.selectedPeerId) {
        const updated = state.peers.find((p) => p.id === state.selectedPeerId);
        if (updated) renderInspector(updated);
      }

      if (!state.initialArcsReplayed && state.recentMessages.length > 0 && state.view === "topology") {
        state.initialArcsReplayed = true;
        state.recentMessages.slice(0, 4).forEach((m, i) => {
          setTimeout(() => fireTrafficArc(m.from_id, m.to_id, m.channel ? "#22d3ee" : "#a3e635"), 250 + i * 320);
        });
      }
    } catch (e) {
      setConnMode("offline");
      toast(`Broker unreachable: ${e.message}`, "error");
    }
  }

  /* EVENT WIRING */
  function bindUi() {
    document.querySelectorAll(".tab").forEach((btn) => {
      btn.addEventListener("click", () => switchView(btn.dataset.view));
    });

    document.querySelectorAll(".filter-pill").forEach((btn) => {
      btn.addEventListener("click", () => setTopoFilter(btn.dataset.filter));
    });

    $("topo-search").addEventListener("input", (e) => {
      state.topoSearch = e.target.value;
      renderTopology();
    });

    $("comms-search").addEventListener("input", (e) => {
      state.commsSearch = e.target.value;
      renderComms();
    });

    $("comms-unread-only").addEventListener("change", (e) => {
      state.commsUnreadOnly = e.target.checked;
      refreshAll();
    });

    $("kv-prefix-filter").addEventListener("input", (e) => {
      state.kvPrefix = e.target.value;
      renderKv();
    });

    $("btn-refresh").addEventListener("click", () => refreshAll());
    $("btn-cmdk").addEventListener("click", () => openCmdk());
    $("btn-clear-ticker").addEventListener("click", () => {
      state.ticker = [];
      renderTicker();
    });

    $("btn-sound").addEventListener("click", () => {
      state.soundOn = !state.soundOn;
      $("btn-sound").textContent = state.soundOn ? "SFX: ON" : "SFX: OFF";
      $("btn-sound").setAttribute("aria-pressed", state.soundOn ? "true" : "false");
      if (state.soundOn) playBlip("msg");
    });

    $("drawer-backdrop").addEventListener("click", closeInspector);
    $("insp-close").addEventListener("click", closeInspector);

    $("cmdk-backdrop").addEventListener("click", (e) => {
      if (e.target === $("cmdk-backdrop")) closeCmdk();
    });

    $("cmdk-input").addEventListener("input", () => {
      state.cmdkIndex = 0;
      renderCmdk();
    });

    $("cmdk-input").addEventListener("keydown", (e) => {
      if (e.key === "ArrowDown") {
        e.preventDefault();
        if (state.cmdkItems.length) state.cmdkIndex = (state.cmdkIndex + 1) % state.cmdkItems.length;
        renderCmdk();
      } else if (e.key === "ArrowUp") {
        e.preventDefault();
        if (state.cmdkItems.length) state.cmdkIndex = (state.cmdkIndex - 1 + state.cmdkItems.length) % state.cmdkItems.length;
        renderCmdk();
      } else if (e.key === "Enter") {
        e.preventDefault();
        const item = state.cmdkItems[state.cmdkIndex];
        if (item) {
          closeCmdk();
          item.run();
        }
      } else if (e.key === "Escape") {
        closeCmdk();
      }
    });

    /* Inline Thread Reply */
    $("thread-reply-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      if (!state.selectedThread || !state.selectedThread.messages?.length) return;
      const text = $("thread-reply-input").value.trim();
      if (!text) return;
      const lastMsg = state.selectedThread.messages[state.selectedThread.messages.length - 1];
      const targetId = lastMsg.from_id === "dashboard" ? lastMsg.to_id : lastMsg.from_id;
      try {
        await apiPost("/api/message", { id: targetId, message: text, kind: "reply", reply_to_id: lastMsg.id });
        $("thread-reply-input").value = "";
        toast(`Replied to ${targetId}`);
        await loadThread(lastMsg.id);
        await refreshAll();
      } catch (err) {
        toast(`Reply failed: ${err.message}`, "error");
      }
    });

    /* Channel Publish */
    $("channel-publish-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const channel = $("pub-channel").value.trim().replace(/^#/, "");
      const text = $("pub-text").value.trim();
      if (!channel || !text) return;
      try {
        const res = await apiPost("/api/channel-publish", { channel, text });
        $("pub-text").value = "";
        toast(`Published to #${channel} (${res.sent_count ?? res.delivered ?? 0} delivered)`);
        await refreshAll();
      } catch (err) {
        toast(`Publish failed: ${err.message}`, "error");
      }
    });

    /* Blackboard KV Set */
    $("kv-set-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const key = $("kv-key").value.trim();
      const value = $("kv-val").value;
      const ttlSec = $("kv-ttl").value.trim();
      const ifAbsent = $("kv-if-absent").checked;
      if (!key) return;
      const payload = { key, value, if_absent: ifAbsent };
      if (ttlSec) payload.ttl_ms = Math.round(Number(ttlSec) * 1000);
      try {
        const res = await apiPost("/api/kv-set", payload);
        $("kv-key").value = "";
        $("kv-val").value = "";
        $("kv-ttl").value = "";
        $("kv-if-absent").checked = false;
        toast(`Set ${res.entry?.key || key} (v${res.entry?.version ?? "?"})`);
        await refreshAll();
      } catch (err) {
        toast(err.status === 409 ? `Lock conflict on ${key} (already held)` : `KV set failed: ${err.message}`, err.status === 409 ? "warn" : "error");
      }
    });

    /* Fleet Broadcast */
    $("broadcast-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const text = $("bc-text").value.trim();
      if (!text) return;
      try {
        const res = await apiPost("/api/broadcast", {
          scope: $("bc-scope").value,
          runtime: $("bc-runtime").value.trim() || undefined,
          active_only: $("bc-active-only").checked,
          text,
        });
        $("bc-text").value = "";
        const count = res.sent_count ?? res.delivered ?? 0;
        $("bc-result").textContent = `Delivered to ${count} peer(s)`;
        toast(`Broadcast delivered to ${count} peer(s)`);
        await refreshAll();
      } catch (err) {
        toast(`Broadcast failed: ${err.message}`, "error");
      }
    });

    /* DLQ Replay All */
    $("btn-dlq-replay-all").addEventListener("click", async () => {
      if (!state.dlqMessages.length) return;
      try {
        const res = await apiPost("/api/dead-letters", { action: "replay" });
        toast(`Replayed ${res.replayed ?? 0} dead-letter message(s)`);
        await refreshAll();
      } catch (err) {
        toast(`Replay all failed: ${err.message}`, "error");
      }
    });

    /* Peer Inspector Forms */
    $("insp-dm-text").addEventListener("keydown", (e) => {
      if ((e.ctrlKey || e.metaKey) && e.key === "Enter") {
        e.preventDefault();
        $("insp-dm-form").requestSubmit();
      }
    });

    $("insp-dm-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      if (!state.selectedPeerId) return;
      const message = $("insp-dm-text").value.trim();
      if (!message) return;
      try {
        await apiPost("/api/message", { id: state.selectedPeerId, message });
        $("insp-dm-text").value = "";
        $("insp-dm-status").textContent = "Sent";
        toast("Direct message sent");
        fireTrafficArc(null, state.selectedPeerId, "#a3e635");
        await refreshAll();
      } catch (err) {
        toast(`DM failed: ${err.message}`, "error");
      }
    });

    $("insp-blocked-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      if (!state.selectedPeerId) return;
      const val = $("insp-blocked-input").value.trim();
      try {
        await apiPost("/api/state", { id: state.selectedPeerId, blocked_on: val || null });
        toast(val ? "Peer marked blocked" : "Blocked state cleared");
        await refreshAll();
      } catch (err) {
        toast(`State update failed: ${err.message}`, "error");
      }
    });

    $("insp-blocked-clear").addEventListener("click", async () => {
      if (!state.selectedPeerId) return;
      try {
        await apiPost("/api/state", { id: state.selectedPeerId, blocked_on: null });
        toast("Blocked state cleared");
        await refreshAll();
      } catch (err) {
        toast(`Clear failed: ${err.message}`, "error");
      }
    });

    $("insp-nick-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      if (!state.selectedPeerId) return;
      try {
        await apiPost("/api/nickname", { id: state.selectedPeerId, value: $("insp-nick-input").value.trim() });
        toast("Nickname updated");
        await refreshAll();
      } catch (err) {
        toast(`Rename failed: ${err.message}`, "error");
      }
    });

    $("insp-summary-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      if (!state.selectedPeerId) return;
      try {
        await apiPost("/api/summary", { id: state.selectedPeerId, value: $("insp-summary-input").value.trim() });
        toast("Summary updated");
        await refreshAll();
      } catch (err) {
        toast(`Summary failed: ${err.message}`, "error");
      }
    });

    $("insp-ctx-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      if (!state.selectedPeerId) return;
      const used = $("insp-ctx-used").value.trim();
      const win = $("insp-ctx-win").value.trim();
      try {
        await apiPost("/api/context", {
          id: state.selectedPeerId,
          context_used: used ? Number(used) : null,
          context_window: win ? Number(win) : null,
          context_note: $("insp-ctx-note").value.trim(),
        });
        toast("Context telemetry updated");
        await refreshAll();
      } catch (err) {
        toast(`Context update failed: ${err.message}`, "error");
      }
    });

    /* Global Keyboard Shortcuts */
    document.addEventListener("keydown", (e) => {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        if (state.cmdkOpen) closeCmdk();
        else openCmdk();
        return;
      }
      if (e.key === "Escape") {
        if (state.cmdkOpen) closeCmdk();
        else if (state.selectedPeerId) closeInspector();
        return;
      }
      const tag = document.activeElement?.tagName;
      if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") return;
      if (e.key === "/") {
        e.preventDefault();
        openCmdk();
      } else if (e.key === "1") switchView("topology");
      else if (e.key === "2") switchView("comms");
      else if (e.key === "3") switchView("mesh");
      else if (e.key === "4") switchView("ops");
      else if (e.key === "5") switchView("receipts");
      else if (e.key.toLowerCase() === "r") refreshAll();
    });

    /* Live 1-second TTL ticker for expiring Blackboard locks */
    setInterval(() => {
      const now = Date.now();
      document.querySelectorAll(".kv-ttl[data-expires-at]").forEach((node) => {
        const exp = Number(node.dataset.expiresAt);
        const rem = Math.max(0, exp - now);
        node.textContent = rem > 0 ? `TTL ${fmtDuration(rem)}` : "EXPIRED";
        node.className = `tag ${rem < 15000 ? "tag-crimson" : "tag-amber"} kv-ttl`;
      });
    }, 1000);
  }

  bindUi();
  $("receipt-filter").addEventListener("change",renderReceipts);
  $("receipt-search").addEventListener("input",renderReceipts);
  $("btn-refresh").addEventListener("click",refreshReceipts);
  if (location.hash === "#receipts") switchView("receipts");
  window.addEventListener("hashchange",()=>{ if (location.hash === "#receipts") switchView("receipts"); });
  setInterval(refreshReceipts,15000);
  connectSse();
  refreshAll();
  refreshTimer = setInterval(refreshAll, 5000);
  window.addEventListener("beforeunload", () => {
    if (refreshTimer) clearInterval(refreshTimer);
    if (eventSource) {
      try {
        eventSource.close();
      } catch {}
    }
  });
}
