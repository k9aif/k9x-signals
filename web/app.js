// K9X Signals: shared helpers. Every value from the API is written with textContent, never as HTML.
"use strict";

const K9 = {
  async get(url) {
    const r = await fetch(url, { credentials: "same-origin" });
    if (r.status === 401) { location.href = "/login"; throw new Error("signed out"); }
    if (!r.ok) throw new Error((await r.json().catch(() => ({}))).detail || r.statusText);
    return r.json();
  },
  el(tag, attrs = {}, ...children) {
    const e = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs)) {
      if (k === "class") e.className = v;
      else if (k === "on") for (const [ev, fn] of Object.entries(v)) e.addEventListener(ev, fn);
      else if (v !== undefined && v !== null) e.setAttribute(k, v);
    }
    for (const c of children) e.append(c instanceof Node ? c : document.createTextNode(c ?? ""));
    return e;
  },
  num(n) { return n === null || n === undefined ? "–" : Number(n).toLocaleString(); },
  ms(n) {
    if (n === null || n === undefined) return "–";
    if (n < 1000) return `${n} ms`;
    if (n < 60000) return `${(n / 1000).toFixed(1)} s`;
    if (n < 3600000) return `${(n / 60000).toFixed(1)} min`;
    return `${(n / 3600000).toFixed(1)} h`;
  },
  // Cost by currency ({"USD": 0.0012}); "–" when no model in the catalog has a price.
  cost(by) {
    const parts = Object.entries(by || {}).map(([cur, v]) => `${cur} ${v < 0.01 ? v.toPrecision(2) : v.toFixed(2)}`);
    return parts.length ? parts.join(" + ") : "–";
  },
  // Tokens when the model server reported them; "not reported" when none of the calls had counts.
  tokens(n, reported, calls) {
    if (!reported) return calls ? "not reported" : "–";
    return reported < calls ? `${K9.num(n)} (${reported} of ${calls} calls)` : K9.num(n);
  },
  // The viewer's own time zone, always named (EST, EDT, GMT+5:30 ...).
  when(iso) { return iso ? new Date(iso).toLocaleString([], { dateStyle: "medium", timeStyle: "long" }) : "–"; },
  clock(iso) { return new Date(iso).toLocaleTimeString([], { hour: "numeric", minute: "2-digit", second: "2-digit", fractionalSecondDigits: 3 }); },
  zone(iso) {
    const part = new Intl.DateTimeFormat([], { timeZoneName: "short" }).formatToParts(new Date(iso)).find(p => p.type === "timeZoneName");
    return part ? part.value : "";
  },
  statusLabel: { ok: "completed", failure: "failed", blocked: "blocked", hil: "went to a person" },
  status(s) { return K9.el("span", { class: `status ${s}` }, K9.statusLabel[s] || s); },
  table(head, rows, opts = {}) {
    if (!rows.length) return K9.el("div", { class: "empty" }, opts.empty || "Nothing in this period.");
    const t = K9.el("table");
    t.append(K9.el("tr", {}, ...head.map(h => K9.el("th", { class: h.num ? "num" : "" }, h.label))));
    for (const r of rows) {
      const tr = K9.el("tr", r.onclick ? { class: "click", on: { click: r.onclick } } : {});
      r.cells.forEach((c, i) => tr.append(K9.el("td", { class: [head[i].num ? "num" : "", head[i].mono ? "mono" : ""].join(" ") }, c)));
      t.append(tr);
    }
    return t;
  },
  async header() {
    const me = await K9.get("/api/me");
    document.getElementById("who").textContent = `${me.user} (${me.role})`;
    const h = await fetch("/api/health").then(r => r.json()).catch(() => ({}));
    const f = document.getElementById("footer");
    if (f) f.textContent = `K9X Signals ${h.version || ""} · k9-aif ${h.k9_aif || "?"} · ingest ${
      h.ingest ? (h.ingest.running ? "running" : (h.ingest.enabled ? "not connected" : "off")) : "?"}${
      h.ingest && h.ingest.error ? ` (${h.ingest.error})` : ""}`;
  },
  async signOut() { await fetch("/api/logout", { method: "POST" }); location.href = "/"; },
};
