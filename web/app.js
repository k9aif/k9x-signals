// K9X Signals: shared helpers. Every value from the API is written with textContent, never as HTML.
"use strict";

const K9 = {
  async get(url) {
    const r = await fetch(url, { credentials: "same-origin" });
    if (r.status === 401) { location.href = `/login?next=${encodeURIComponent(location.pathname + location.search)}`; throw new Error("signed out"); }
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
  // Lifecycle start/end pairs become spans (matched by level and name, innermost first); other events are
  // marks inside the span that was open when they happened.
  spans(events) {
    const t0 = Date.parse(events[0].ts), spans = [], open = [], marks = [];
    for (const e of events) {
      const at = Date.parse(e.ts) - t0;
      if (e.type === "Lifecycle" && e.phase === "start") {
        const s = { level: e.level, name: e.name, start: at, end: null, status: "ok", depth: open.length, parent: open[open.length - 1] || null, marks: [], ev: e };
        spans.push(s); open.push(s);
      } else if (e.type === "Lifecycle") {
        for (let i = open.length - 1; i >= 0; i--) {
          if (open[i].level === e.level && open[i].name === e.name) {
            const s = open.splice(i, 1)[0];
            s.end = e.duration_ms !== undefined ? s.start + e.duration_ms : at;
            if (e.phase === "error") {
              s.status = e.kind || "failure"; s.errorType = e.error_type || "";
              s.stoppedBy = e.stopped_by || ""; s.stoppedRule = e.stopped_rule || "";   // k9-aif 1.51.0
            }
            break;
          }
        }
      } else {
        const mark = { at, ev: e };
        if (open.length) open[open.length - 1].marks.push(mark); else marks.push(mark);
      }
    }
    const last = Math.max(1, ...events.map(e => Date.parse(e.ts) - t0), ...spans.map(s => s.end || 0));
    for (const s of spans) if (s.end === null) { s.end = last; s.unfinished = true; }
    return { spans, marks, total: last };
  },
  // "PromptInjectionCheck" -> "prompt injection check"; an acronym (PII) keeps its capitals.
  checkName(name) {
    return String(name).replace(/([a-z0-9])([A-Z])/g, "$1 $2").replace(/([A-Z])([A-Z][a-z])/g, "$1 $2")
      .split(" ").map(w => /^[A-Z0-9]{2,}$/.test(w) ? w : w.toLowerCase()).join(" ");
  },
  isGuardian(e) { return e.type === "LLMCall" && e.router === "GuardianGovernance"; },
  // What a Guardian call looked for: "guardian_pre:process_manipulation" -> "process manipulation".
  guardianCheck(e) {
    const [phase, risk] = String(e.task_type || "").split(":");
    return risk ? risk.replace(/_/g, " ") : phase === "guardian_post" ? "unsafe output" : "unsafe input";
  },
  // What stopped a request, by the name the framework gave it (k9-aif 1.51.0 stopped_by, stopped_rule).
  stopName(by, rule, kind) {
    if (!by) return "";
    const r = rule ? String(rule).replace(/_/g, " ") : "";
    if (/Check$/.test(by)) return `${kind === "hil" ? "Held for a person by" : "Stopped by"} Shield: ${K9.checkName(by)}`;
    if (by === "GraniteGuardian") {
      if (r === "unavailable") return "Stopped: Guardian was not available to check it";
      return `${kind === "hil" ? "Held for a person by" : "Stopped by"} Guardian${r ? ": " + r : ""}`;
    }
    if (by === "VisionGovernance") return "Stopped: the picture could not be read, so it could not be checked";
    if (by === "ToolGate") return `${kind === "hil" ? "A tool call is held for a person" : "A tool call was refused"}${r ? " (rule: " + r + ")" : ""}`;
    return `${kind === "hil" ? "A person must decide" : "Stopped"}: ${by}${r ? ", rule " + r : ""}`;
  },
  // A rules agent's decision (k9-aif 1.51.0 Decision event), in plain words.
  decisionText(e) {
    const what = { allow: "allowed", decline: "declined", hil: "sent to a person", answer: "answered",
                   approved: "approved by a person", rejected: "rejected by a person" }[e.decision] || e.decision || "?";
    return `rules decision: ${what}${e.rule ? ` (rule: ${e.rule})` : " (no rule matched)"}${e.by === "unavailable" ? ", rules engine not available" : ""}`;
  },
  // Refusals with an exception class of their own.
  refusals: {
    ToolCallDenied: "A tool call was refused",
    CredentialUnavailableError: "Stopped: no credential to act for this user",
    ModelIntegrityError: "Stopped: the model is not the approved one",
    NoEligibleModelError: "Stopped: no approved model for this request",
  },
  // Why a step did not complete, in plain words. A stop passes up through every level above it: only the step
  // where it happened gives the reason, the others name that step. Block messages are not stored (they can quote
  // the document), so the reason is what ran last; an exception's class name is shown for failures only.
  howEnded(s, spans) {
    const innerOf = p => spans.filter(c => c.parent === p && c.status === p.status).pop();
    const inner = innerOf(s);
    const last = s.marks.length ? s.marks[s.marks.length - 1] : null;
    const ownBlock = last && last.ev.blocked_by && (!inner || last.at > inner.end);
    if (inner && !ownBlock) {
      let origin = inner;
      for (let next = innerOf(origin); next; next = innerOf(origin)) origin = next;
      return `${{ blocked: "Stopped", hil: "Waiting" }[s.status] || "Failed"} because of ${origin.level} ${origin.name}`;
    }
    if (s.stoppedBy && s.status !== "failure") {
      // Guardian checks several rules at once: name every one it refused here, the named one first
      if (s.stoppedBy === "GraniteGuardian" && s.stoppedRule !== "unavailable") {
        const named = s.stoppedRule ? String(s.stoppedRule).replace(/_/g, " ") : "";
        const refused = s.marks.map(m => m.ev).filter(e => K9.isGuardian(e) && e.verdict === "UNSAFE").map(K9.guardianCheck);
        const all = [...new Set([named, ...refused].filter(Boolean))];
        if (all.length > 1) return `${s.status === "hil" ? "Held for a person by" : "Stopped by"} Guardian: ${all.join(", ")}`;
      }
      return K9.stopName(s.stoppedBy, s.stoppedRule, s.status);
    }
    if (s.status === "hil") return "A person must decide";
    if (s.status !== "blocked") return s.errorType ? `Failed with an error (${s.errorType})` : "Failed with an error";
    if (K9.refusals[s.errorType]) return K9.refusals[s.errorType];
    const e = last ? last.ev : {};
    if (e.type === "ShieldChain" && e.blocked_by) return `Stopped by Shield: ${K9.checkName(e.blocked_by)}`;
    if (K9.isGuardian(e)) {
      const calls = s.marks.map(m => m.ev).filter(K9.isGuardian);
      const refused = [...new Set(calls.filter(c => c.verdict === "UNSAFE").map(K9.guardianCheck))];
      if (refused.length) return `Stopped by Guardian: ${refused.join(", ")}`;
      return calls.some(c => c.verdict === "UNAVAILABLE") ? "Stopped: Guardian was not available to check it" : "Stopped at the Guardian safety check";
    }
    if (e.type === "ImageRead" && e.status === "unavailable") return "Stopped: the picture could not be read, so it could not be checked";
    return "Stopped by governance";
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
      if (r.expand) K9.expandable(tr, r.expand, head.length);
    }
    return t;
  },
  // A click (or Enter, or Space) opens the row's detail directly under it; again closes it.
  expandable(tr, content, columns) {
    let detail = null;
    const toggle = () => {
      if (detail) { detail.remove(); detail = null; }
      else { detail = K9.el("tr", { class: "detail" }, K9.el("td", { colspan: columns }, content())); tr.after(detail); }
      tr.classList.toggle("open", !!detail);
      tr.setAttribute("aria-expanded", String(!!detail));
    };
    tr.classList.add("click", "expand");
    tr.tabIndex = 0;
    tr.setAttribute("aria-expanded", "false");
    tr.addEventListener("click", toggle);
    tr.addEventListener("keydown", ev => { if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); toggle(); } });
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
