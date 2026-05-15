import { useEffect, useRef, useCallback } from "react";
import { PART_COLORS, TOPIC_COLORS } from "../types";

export interface FlowTrigger {
  partition: number;
  topic: string;
}

interface Geom {
  prodCx: number;
  kafLeft: number;
  kafRight: number;
  kafMidY: number;
  procCy: number;
  analCy: number;
  notiCy: number;
  consLeft: number;
  svgH: number;
}

const NS = "http://www.w3.org/2000/svg";

function el(tag: string, attrs: Record<string, string | number> = {}, text?: string) {
  const e = document.createElementNS(NS, tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, String(v));
  if (text != null) e.textContent = text;
  return e;
}

// Cubic bezier path string
function bezier(x1: number, y1: number, x2: number, y2: number) {
  const cp = Math.abs(x2 - x1) * 0.45;
  return `M${x1},${y1} C${x1 + cp},${y1} ${x2 - cp},${y2} ${x2},${y2}`;
}

export function FlowDiagram({ trigger }: { trigger: FlowTrigger | null }) {
  const containerRef = useRef<HTMLDivElement>(null);
  const svgRef = useRef<SVGSVGElement>(null);
  const geomRef = useRef<Geom | null>(null);

  const buildFlow = useCallback(() => {
    const svg = svgRef.current;
    const container = containerRef.current;
    if (!svg || !container) return;

    const W = container.clientWidth || 900;
    const SVG_H = 280;
    svg.setAttribute("viewBox", `0 0 ${W} ${SVG_H}`);
    svg.setAttribute("width", String(W));

    // Layout
    const prodW = 120, prodH = 70;
    const kafW  = 195, kafH  = 230;
    const consW = 128, consH = 56;
    const gap   = Math.max(44, (W - prodW - kafW - consW) / 4);

    const prodX  = gap * 0.6;
    const kafX   = prodX + prodW + gap;
    const consX  = kafX + kafW + gap;

    // Consumer Y positions
    const procY  = 20;
    const analY  = 112;
    const notiY  = 204;

    const procCy = procY + consH / 2;   // 48
    const analCy = analY + consH / 2;   // 140
    const notiCy = notiY + consH / 2;   // 232
    const kafMidY = kafH / 2 + 25;      // ≈ 140 = center of kafka box

    geomRef.current = {
      prodCx:   prodX + prodW,
      kafLeft:  kafX,
      kafRight: kafX + kafW,
      kafMidY,
      procCy,
      analCy,
      notiCy,
      consLeft: consX,
      svgH: SVG_H,
    };

    while (svg.firstChild) svg.removeChild(svg.firstChild);

    // Defs
    const defs = el("defs");
    defs.innerHTML = `
      <marker id="arr" markerWidth="7" markerHeight="5" refX="6" refY="2.5" orient="auto">
        <polygon points="0 0,7 2.5,0 5" fill="#334155"/>
      </marker>
      <filter id="glow" x="-60%" y="-60%" width="220%" height="220%">
        <feGaussianBlur stdDeviation="3" result="b"/>
        <feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge>
      </filter>
    `;
    svg.appendChild(defs);

    // Subtle vertical grid
    for (let x = 0; x < W; x += 40) {
      svg.appendChild(el("line", { x1: x, y1: 0, x2: x, y2: SVG_H, stroke: "#0e1929", "stroke-width": 1 }));
    }

    // ── Connector: Producer → Kafka ──────────────────────────────────────────
    svg.appendChild(el("line", {
      id: "l-prod-kaf",
      x1: prodX + prodW, y1: kafMidY,
      x2: kafX - 4,      y2: kafMidY,
      stroke: "#1e3048", "stroke-width": 2.5,
      "stroke-dasharray": "6 4", "marker-end": "url(#arr)",
    }));

    // ── Connectors: Kafka → each consumer ────────────────────────────────────
    [
      { id: "l-kaf-proc", cy: procCy, color: "#818cf8" },
      { id: "l-kaf-anal", cy: analCy, color: "#f59e0b" },
      { id: "l-kaf-noti", cy: notiCy, color: "#f472b6" },
    ].forEach(({ id, cy, color: _c }) => {
      svg.appendChild(el("path", {
        id,
        d: bezier(kafX + kafW, kafMidY, consX, cy),
        fill: "none", stroke: "#1e3048",
        "stroke-width": 2, "stroke-dasharray": "5 4",
        "marker-end": "url(#arr)",
      }));
    });

    // ── Output labels (right of proc and noti) ────────────────────────────────
    svg.appendChild(el("text", {
      id: "lbl-events",
      x: consX + consW + 10, y: procCy + 4,
      fill: TOPIC_COLORS["orders.events"], "font-size": 10,
      "font-family": "monospace", "font-weight": 600,
    }, "→ orders.events"));

    svg.appendChild(el("text", {
      id: "lbl-notifs",
      x: consX + consW + 10, y: notiCy + 4,
      fill: TOPIC_COLORS["notifications"], "font-size": 10,
      "font-family": "monospace", "font-weight": 600,
    }, "→ notifications"));

    // ── Node boxes ────────────────────────────────────────────────────────────
    drawNodeBox(svg, prodX, kafMidY - prodH / 2, prodW, prodH, "#818cf8", "PRODUCER", "order-service");
    drawKafkaBox(svg, kafX, 25, kafW, kafH);
    drawConsumerBox(svg, consX, procY, consW, consH, "#818cf8", "PROCESSOR", "order-processor-group");
    drawConsumerBox(svg, consX, analY, consW, consH, "#f59e0b", "ANALYTICS", "analytics-group");
    drawConsumerBox(svg, consX, notiY, consW, consH, "#f472b6", "NOTIFICATION", "notification-group");

    // Particle layer on top
    const pg = el("g");
    pg.id = "particles";
    svg.appendChild(pg);
  }, []);

  useEffect(() => {
    buildFlow();
    const ro = new ResizeObserver(buildFlow);
    if (containerRef.current) ro.observe(containerRef.current);
    return () => ro.disconnect();
  }, [buildFlow]);

  useEffect(() => {
    if (trigger === null) return;
    const g = geomRef.current;
    if (!g) return;

    if (trigger.topic === "orders") {
      // Fan-out: producer → kafka, then kafka → all 3 consumers
      animateLine(g.prodCx, g.kafMidY, g.kafLeft, g.kafMidY, "l-prod-kaf", "#f59e0b", 500, () => {
        flashPartition(trigger.partition);
        spawnCurve(g.kafRight, g.kafMidY, g.consLeft, g.procCy, "l-kaf-proc", "#818cf8", 0);
        spawnCurve(g.kafRight, g.kafMidY, g.consLeft, g.analCy, "l-kaf-anal", "#f59e0b", 80);
        spawnCurve(g.kafRight, g.kafMidY, g.consLeft, g.notiCy, "l-kaf-noti", "#f472b6", 160);
      });
    } else if (trigger.topic === "orders.events") {
      // Processor published → flash output label
      flashEl("lbl-events", TOPIC_COLORS["orders.events"]);
    } else if (trigger.topic === "notifications") {
      flashEl("lbl-notifs", TOPIC_COLORS["notifications"]);
    }
  }, [trigger]);

  return (
    <div className="bg-surface border border-border rounded-xl p-5">
      <p className="text-xs font-semibold uppercase tracking-widest mb-4 text-muted">Message Flow</p>
      <div ref={containerRef}>
        <svg ref={svgRef} height={280} style={{ width: "100%", overflow: "visible", display: "block" }} />
      </div>
    </div>
  );
}

// ── Box builders ──────────────────────────────────────────────────────────────

function drawNodeBox(svg: SVGSVGElement, x: number, y: number, w: number, h: number, accent: string, title: string, sub: string) {
  const g = el("g");
  g.appendChild(el("rect", { x: x + 3, y: y + 4, width: w, height: h, rx: 10, fill: "rgba(0,0,0,0.4)" }));
  g.appendChild(el("rect", { x, y, width: w, height: h, rx: 10, fill: "#0e1929", stroke: accent, "stroke-width": 1.5 }));
  g.appendChild(el("rect", { x: x + 10, y, width: w - 20, height: 3, rx: 1.5, fill: accent, opacity: 0.7 }));
  g.appendChild(el("text", { x: x + w / 2, y: y + h / 2 - 4, "text-anchor": "middle", fill: "#e2e8f0", "font-size": 10, "font-weight": 700, "font-family": "monospace", "letter-spacing": 1.5 }, title));
  g.appendChild(el("text", { x: x + w / 2, y: y + h / 2 + 13, "text-anchor": "middle", fill: "#4a6080", "font-size": 9, "font-family": "sans-serif" }, sub));
  svg.appendChild(g);
}

function drawConsumerBox(svg: SVGSVGElement, x: number, y: number, w: number, h: number, accent: string, title: string, sub: string) {
  const g = el("g");
  g.appendChild(el("rect", { x: x + 2, y: y + 3, width: w, height: h, rx: 8, fill: "rgba(0,0,0,0.35)" }));
  g.appendChild(el("rect", { x, y, width: w, height: h, rx: 8, fill: "#0e1929", stroke: accent, "stroke-width": 1.5 }));
  g.appendChild(el("rect", { x: x + 8, y, width: w - 16, height: 3, rx: 1.5, fill: accent, opacity: 0.7 }));
  g.appendChild(el("text", { x: x + w / 2, y: y + h / 2 - 4, "text-anchor": "middle", fill: "#e2e8f0", "font-size": 9.5, "font-weight": 700, "font-family": "monospace", "letter-spacing": 1 }, title));
  g.appendChild(el("text", { x: x + w / 2, y: y + h / 2 + 12, "text-anchor": "middle", fill: "#4a6080", "font-size": 8.5, "font-family": "sans-serif" }, sub));
  svg.appendChild(g);
}

function drawKafkaBox(svg: SVGSVGElement, x: number, y: number, w: number, h: number) {
  const g = el("g");
  g.appendChild(el("rect", { x: x + 3, y: y + 4, width: w, height: h, rx: 12, fill: "rgba(0,0,0,0.4)" }));
  g.appendChild(el("rect", { x, y, width: w, height: h, rx: 12, fill: "#0a1525", stroke: "#f59e0b", "stroke-width": 1.8 }));
  g.appendChild(el("text", { x: x + w / 2, y: y + 20, "text-anchor": "middle", fill: "#f59e0b", "font-size": 9.5, "font-weight": 700, "font-family": "monospace", "letter-spacing": 2 }, "KAFKA BROKER"));
  g.appendChild(el("text", { x: x + w / 2, y: y + 34, "text-anchor": "middle", fill: "#64748b", "font-size": 9, "font-family": "sans-serif" }, "topic: orders"));

  // Partition chips
  const numP = 3, pW = 35, pH = 20, pGap = 8;
  const totalPW = numP * pW + (numP - 1) * pGap;
  const startX = x + (w - totalPW) / 2;
  const pY = y + 44;
  for (let i = 0; i < numP; i++) {
    const px = startX + i * (pW + pGap);
    g.appendChild(el("rect", { id: `svg-p${i}`, x: px, y: pY, width: pW, height: pH, rx: 4, fill: PART_COLORS[i], opacity: 0.65 }));
    g.appendChild(el("text", { x: px + pW / 2, y: pY + pH / 2 + 4, "text-anchor": "middle", fill: "#fff", "font-size": 8.5, "font-weight": 700, "font-family": "monospace" }, `P${i}`));
  }
  svg.appendChild(g);
}

// ── Animations ────────────────────────────────────────────────────────────────

function ease(t: number) { return t < 0.5 ? 2 * t * t : -1 + (4 - 2 * t) * t; }

function animateLine(x1: number, y1: number, x2: number, y2: number, lineId: string, color: string, dur: number, onDone?: () => void) {
  const pg = document.getElementById("particles");
  if (!pg) return;
  const dot = el("circle", { r: 5, fill: color, filter: "url(#glow)" });
  pg.appendChild(dot);
  let t0: number | null = null;
  function frame(ts: number) {
    if (!t0) t0 = ts;
    const t = Math.min((ts - t0) / dur, 1);
    const e = ease(t);
    dot.setAttribute("cx", String(x1 + (x2 - x1) * e));
    dot.setAttribute("cy", String(y1 + (y2 - y1) * e));
    if (t < 1) { requestAnimationFrame(frame); return; }
    const line = document.getElementById(lineId);
    if (line) { line.setAttribute("stroke", color); setTimeout(() => line.setAttribute("stroke", "#1e3048"), 300); }
    if (pg?.contains(dot)) pg.removeChild(dot);
    onDone?.();
  }
  requestAnimationFrame(frame);
}

function spawnCurve(x1: number, y1: number, x2: number, y2: number, lineId: string, color: string, delayMs: number) {
  setTimeout(() => {
    const pg = document.getElementById("particles");
    if (!pg) return;
    const dot = el("circle", { r: 4, fill: color, filter: "url(#glow)" });
    pg.appendChild(dot);
    const dur = 500;
    let t0: number | null = null;
    const cp = Math.abs(x2 - x1) * 0.45;
    function frame(ts: number) {
      if (!t0) t0 = ts;
      const t = Math.min((ts - t0) / dur, 1);
      const e = ease(t);
      // Cubic bezier point
      const bx = (1-e)**3*x1 + 3*(1-e)**2*e*(x1+cp) + 3*(1-e)*e**2*(x2-cp) + e**3*x2;
      const by = (1-e)**3*y1 + 3*(1-e)**2*e*y1      + 3*(1-e)*e**2*y2      + e**3*y2;
      dot.setAttribute("cx", String(bx));
      dot.setAttribute("cy", String(by));
      if (t < 1) { requestAnimationFrame(frame); return; }
      const line = document.getElementById(lineId);
      if (line) { line.setAttribute("stroke", color); setTimeout(() => line.setAttribute("stroke", "#1e3048"), 300); }
      if (pg?.contains(dot)) pg.removeChild(dot);
    }
    requestAnimationFrame(frame);
  }, delayMs);
}

function flashPartition(partition: number) {
  const chip = document.getElementById(`svg-p${partition}`);
  if (!chip) return;
  chip.setAttribute("opacity", "1");
  setTimeout(() => chip.setAttribute("opacity", "0.65"), 250);
}

function flashEl(id: string, color: string) {
  const el = document.getElementById(id);
  if (!el) return;
  const orig = el.getAttribute("fill") ?? color;
  el.setAttribute("fill", "#ffffff");
  setTimeout(() => el.setAttribute("fill", orig), 300);
}
