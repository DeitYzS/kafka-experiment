import { useState, useMemo } from "react";
import clsx from "clsx";
import type { KafkaEvent } from "../types";
import { PART_COLORS, TOPIC_COLORS } from "../types";

const MAX_VISIBLE = 60;

interface Props {
  messages: KafkaEvent[];
  onClear: () => void;
}

export function MessageTable({ messages, onClear }: Props) {
  const [paused, setPaused] = useState(false);

  const visible = useMemo(() => {
    return messages.slice(0, MAX_VISIBLE);
  }, [messages]);

  return (
    <div className="bg-surface border border-border rounded-xl overflow-hidden relative">
      {/* Header */}
      <div className="px-5 py-3 flex items-center justify-between border-b border-border">
        <div className="flex items-center gap-3">
          <h2 className="text-sm font-semibold">Live Messages</h2>
          <span className="text-xs px-2 py-0.5 rounded-full font-mono bg-border text-muted">
            {messages.length}
          </span>
        </div>
        <div className="flex gap-2">
          <GhostButton onClick={() => setPaused((p) => !p)}>
            {paused ? "▶ Resume" : "⏸ Pause"}
          </GhostButton>
          <GhostButton onClick={onClear}>Clear</GhostButton>
        </div>
      </div>

      {/* Paused badge */}
      {paused && (
        <span className="absolute top-3 right-3 bg-kafka/15 text-kafka border border-kafka/30 px-2.5 py-0.5 rounded-full text-[11px] font-semibold z-10">
          PAUSED
        </span>
      )}

      {/* Table */}
      <div className="overflow-x-auto max-h-[520px] overflow-y-auto">
        <table className="w-full border-collapse text-[13px]">
          <thead className="sticky top-0 z-10 bg-surface">
            <tr className="border-b border-border">
              {["Time", "Key", "Part", "Offset", "Topic", "Product", "Qty", "Amount", "Source"].map((h, i) => (
                <th
                  key={h}
                  className={clsx(
                    "px-4 py-2.5 text-xs font-semibold uppercase tracking-wider text-muted",
                    [3, 6, 7].includes(i) ? "text-right" : "text-left"
                  )}
                >
                  {h}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {visible.length === 0 ? (
              <tr>
                <td colSpan={9} className="px-4 py-16 text-center text-sm text-muted">
                  Waiting for messages…
                </td>
              </tr>
            ) : (
              visible.map((msg, idx) => (
                <MessageRow key={`${msg.topic}-${msg.partition}-${msg.offset}`} event={msg} isNew={!paused && idx === 0} />
              ))
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}

function MessageRow({ event, isNew }: { event: KafkaEvent; isNew: boolean }) {
  const order = (event.value ?? {}) as Record<string, unknown>;
  const partColor = PART_COLORS[event.partition % PART_COLORS.length];
  const topicColor = TOPIC_COLORS[event.topic] ?? "#94a3b8";
  const source = event.headers?.["source-service"] ?? "—";
  const ts = new Date(event.timestamp);
  const time = ts.toLocaleTimeString("en-US", { hour12: false });
  const amount = order.amount != null ? `$${Number(order.amount).toFixed(2)}` : "—";
  const isLive = Date.now() - ts.getTime() < 10_000;

  return (
    <tr
      className={clsx(
        "border-b border-border/60 hover:bg-white/[0.025] transition-colors",
        isNew && isLive && "animate-row-in"
      )}
    >
      <td className="px-4 py-2.5 font-mono text-xs text-muted whitespace-nowrap">{time}</td>
      <td className="px-4 py-2.5">
        <span className="font-mono text-xs px-2 py-0.5 rounded bg-white/[0.04] text-slate-400">
          {event.key || "—"}
        </span>
      </td>
      <td className="px-4 py-2.5">
        <span
          className="inline-flex items-center gap-1 px-1.5 py-px rounded-full text-[11px] font-semibold"
          style={{ background: `${partColor}22`, color: partColor }}
        >
          <span className="w-1.5 h-1.5 rounded-full inline-block" style={{ background: partColor }} />
          P{event.partition}
        </span>
      </td>
      <td className="px-4 py-2.5 text-right font-mono text-xs text-muted">{event.offset}</td>
      <td className="px-4 py-2.5">
        <span
          className="inline-block px-2 py-0.5 rounded text-[10px] font-semibold font-mono whitespace-nowrap"
          style={{ background: `${topicColor}22`, color: topicColor, border: `1px solid ${topicColor}44` }}
        >
          {event.topic}
        </span>
      </td>
      <td className="px-4 py-2.5 text-sm font-medium text-text">{String(order.product ?? "—")}</td>
      <td className="px-4 py-2.5 text-right font-mono text-sm text-text">{String(order.quantity ?? "—")}</td>
      <td className="px-4 py-2.5 text-right font-mono text-sm font-semibold text-kafka">{amount}</td>
      <td className="px-4 py-2.5 text-xs text-muted">{String(source)}</td>
    </tr>
  );
}

function GhostButton({ onClick, children }: { onClick: () => void; children: React.ReactNode }) {
  return (
    <button
      onClick={onClick}
      className="bg-transparent text-muted px-3 py-1 rounded-md text-xs border border-border hover:text-text hover:border-slate-600 transition-colors cursor-pointer"
    >
      {children}
    </button>
  );
}
