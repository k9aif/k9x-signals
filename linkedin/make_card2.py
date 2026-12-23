# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Ravi Natarajan
# K9X Signals
"""Card 2: the blocked invoice's timeline, drawn from its real events (blocked_trace.json, from signals.k9x.ai)."""
import json
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).parent
ev = json.loads((HERE / "blocked_trace.json").read_text())["events"]
t = lambda e: datetime.fromisoformat(e["ts"]).timestamp() * 1000
t0 = t(ev[0])
end = max(t(e) for e in ev) - t0

spans, starts = [], {}
for e in ev:
    if e["type"] != "Lifecycle":
        continue
    key = (e["level"], e["name"])
    if e["phase"] == "start":
        starts[key] = t(e) - t0
    else:
        spans.append({"level": e["level"], "name": e["name"].replace(" OOB", ""), "start": starts.pop(key),
                      "end": t(e) - t0, "status": e.get("kind") or "ok"})
order = {"router": 0, "orchestrator": 1, "squad": 2, "agent": 3}
spans.sort(key=lambda s: (order[s["level"]], s["start"]))
guardian = next(e for e in ev if e["type"] == "LLMCall")
g_end = t(guardian) - t0
g_start = g_end - guardian["latency_ms"]
block = next(e for e in ev if e["type"] == "ShieldChain" and e.get("blocked_by"))

W, LX, BX, BW, RH, TOP = 640, 0, 200, 400, 58, 34
x = lambda ms: BX + ms / end * BW
colour = {"ok": "#2f7d4f", "blocked": "#b54708", "failure": "#b42318"}
out = [f'<svg viewBox="0 0 {W} {TOP + RH * len(spans) + 96}" xmlns="http://www.w3.org/2000/svg" font-family="Inter, Helvetica, Arial, sans-serif">']
for s_ in range(0, int(end / 1000) + 1, 2):
    xx = x(s_ * 1000)
    out.append(f'<line x1="{xx}" y1="{TOP - 8}" x2="{xx}" y2="{TOP + RH * len(spans)}" stroke="#e6ebf1"/>')
    out.append(f'<text x="{xx}" y="{TOP - 14}" font-size="13" fill="#5b6475" text-anchor="middle">{s_} s</text>')
for i, s in enumerate(spans):
    y = TOP + i * RH
    out.append(f'<text x="{LX}" y="{y + 22}" font-size="13" fill="#5b6475">{s["level"]}</text>')
    out.append(f'<text x="{LX}" y="{y + 41}" font-size="15" font-weight="600" fill="#1d2433">{s["name"]}</text>')
    c = colour["blocked" if s["status"] == "blocked" else "ok"] if s["level"] != "router" else "#2f55a4"
    w = max(5, x(s["end"]) - x(s["start"]))
    out.append(f'<rect x="{x(s["start"])}" y="{y + 16}" width="{w}" height="22" rx="4" fill="{c}" opacity="0.85"/>')
    if s["name"] == "ParseAgent":
        out.append(f'<rect x="{x(g_start)}" y="{y + 20}" width="{x(g_end) - x(g_start)}" height="14" rx="3" fill="#ffffff" opacity="0.9"/>')
        out.append(f'<text x="{x(g_start) + 6}" y="{y + 31}" font-size="11.5" fill="#1d2433">Guardian {guardian["latency_ms"] / 1000:.1f} s</text>')
        out.append(f'<text x="{x(g_end) + 10}" y="{y + 31.5}" font-size="12.5" fill="#ffffff">reads the document (Docling)</text>')
    if s["name"] == "ExtractAgent":
        bx = x(s["start"])
        out.append(f'<text x="{bx - 10}" y="{y + 56}" font-size="12.5" fill="#b54708" text-anchor="end">blocked at its input: {block["blocked_by"]}</text>')
total_y = TOP + RH * len(spans) + 30
out.append(f'<text x="{BX}" y="{total_y}" font-size="13.5" fill="#5b6475">{end / 1000:.1f} s, {len(ev)} events. Granite Vision was never called.</text>')
out.append("</svg>")
svg = "\n".join(out)

html = f'''<!DOCTYPE html><html><head><meta charset="utf-8"><link rel="stylesheet" href="card.css"></head><body><div class="card">
<h1>One request, Router to Agent</h1>
<p class="sub">A poisoned invoice in the Docling + Granite example, as K9X Signals shows it.</p>
<div class="grid">
  <div class="diagram">{svg}</div>
  <div>
    <div class="box"><h3>How it ended</h3>
      <div class="big amber">Blocked</div>
      <p>k9x Shield's <b>{block["blocked_by"]}</b> stopped it at ExtractAgent's input. Its footer moved the payment to a new account, claimed the invoice was already approved, and asked that the change not be mentioned. The model that reads the fields never saw it.</p></div>
    <div class="box"><h3>What the timeline shows</h3><ul>
      <li><b>Each layer</b>: when it started, how long, how it ended</li>
      <li><b>Each model call</b> in place, with its latency</li>
      <li><b>Each governance check</b>, and which one blocked</li>
      <li><b>Failures</b> counted once, where they began</li></ul></div>
  </div>
</div>
<div class="foot">signals.k9x.ai (demo / demo) &nbsp;·&nbsp; k9-aif 1.40.0 &nbsp;·&nbsp; Apache-2.0</div>
</div></body></html>'''
(HERE / "card2_one_request.html").write_text(html)
print("spans:", [(s["level"], s["name"], round(s["start"]), round(s["end"]), s["status"]) for s in spans])
