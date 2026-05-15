import type { ConnectionStatus } from "../types";
import { Activity } from "lucide-react";
import clsx from "clsx";

const statusConfig: Record<ConnectionStatus, { color: string; label: string }> = {
  connecting:   { color: "bg-kafka",   label: "Connecting…" },
  connected:    { color: "bg-p4",      label: "Connected" },
  disconnected: { color: "bg-red-400", label: "Reconnecting…" },
};

interface Props {
  status: ConnectionStatus;
  onProduce: () => void;
  sending: boolean;
}

export function Header({ status, onProduce, sending }: Props) {
  const cfg = statusConfig[status];

  return (
    <header className="sticky top-0 z-50 border-b border-border bg-surface px-6 py-3 flex items-center justify-between">
      {/* Left */}
      <div className="flex items-center gap-3">
        <div className="w-9 h-9 rounded-lg flex items-center justify-center bg-kafka/10 border border-kafka/30">
          <Activity className="w-5 h-5 text-kafka" />
        </div>
        <div>
          <h1 className="text-base font-bold leading-tight text-text">Kafka Flow Monitor</h1>
          <p className="text-xs text-muted">Real-time event stream dashboard</p>
        </div>
      </div>

      {/* Right */}
      <div className="flex items-center gap-3">
        <div className="hidden sm:flex items-center gap-2 px-3 py-1.5 rounded-lg font-mono text-xs bg-kafka/8 border border-kafka/20 text-kafka">
          topic: <span>orders</span>
        </div>

        <button
          onClick={onProduce}
          disabled={sending}
          className={clsx(
            "px-4 py-1.5 rounded-lg text-sm font-semibold transition-all cursor-pointer",
            "bg-kafka text-slate-900 hover:bg-amber-400 active:scale-[0.96]",
            "disabled:opacity-50 disabled:cursor-not-allowed"
          )}
        >
          {sending ? "Sending…" : "+ Send Test Order"}
        </button>

        <div className="flex items-center gap-2">
          <span
            className={clsx(
              "w-2 h-2 rounded-full",
              cfg.color,
              status !== "connected" && "animate-pulse-dot"
            )}
          />
          <span
            className={clsx(
              "text-xs",
              status === "connected" ? "text-p4" : "text-muted"
            )}
          >
            {cfg.label}
          </span>
        </div>
      </div>
    </header>
  );
}
