import type { Stats } from "../types";
import { PART_COLORS, TOPIC_COLORS } from "../types";
import { Sparkline } from "./Sparkline";

interface Props {
  stats: Stats;
  sparklineHistory: number[];
}

export function StatsRow({ stats, sparklineHistory }: Props) {
  const offsets = stats.partitions ?? {};
  const maxOff = Math.max(1, ...Object.values(offsets));
  const topicCounts = stats.topicCounts ?? {};
  const topicOrder = ["orders", "orders.events", "notifications", "orders.dlq"];
  const topProducts = stats.topProducts ?? [];
  const maxCount = Math.max(1, ...topProducts.map((p) => p.count));

  return (
    <div className="space-y-4">
      {/* Row 1: core metrics */}
      <div className="grid grid-cols-2 lg:grid-cols-4 gap-4">
        {/* Total */}
        <Card label="Total Messages">
          <p className="text-3xl font-bold font-mono text-text">
            {stats.total.toLocaleString()}
          </p>
        </Card>

        {/* Throughput + Sparkline */}
        <Card label="Throughput (5 s avg)">
          <div className="flex items-end gap-2">
            <p className="text-3xl font-bold font-mono text-text">
              {stats.rate.toFixed(1)}
            </p>
            <p className="mb-1 text-sm text-muted">msg/s</p>
          </div>
          <Sparkline history={sparklineHistory} />
        </Card>

        {/* Partition Offsets */}
        <Card label="Partition Offsets">
          <div className="space-y-2 mt-1">
            {Object.keys(offsets)
              .sort((a, b) => +a - +b)
              .map((part) => {
                const off = offsets[+part];
                const color = PART_COLORS[+part % PART_COLORS.length];
                const pct = Math.round((off / maxOff) * 100);
                return (
                  <div key={part} className="flex items-center gap-2">
                    <span className="font-mono text-xs w-6" style={{ color }}>{`P${part}`}</span>
                    <div className="flex-1 rounded-full overflow-hidden bg-border h-1.5">
                      <div
                        className="rounded-full transition-all duration-700 h-1.5"
                        style={{ width: `${pct}%`, background: color }}
                      />
                    </div>
                    <span className="font-mono text-xs text-muted w-8 text-right">{off}</span>
                  </div>
                );
              })}
          </div>
        </Card>

        {/* Topic Breakdown */}
        <Card label="Topic Breakdown">
          <div className="space-y-2 mt-1">
            {topicOrder.map((t) => {
              const count = topicCounts[t] ?? 0;
              const color = TOPIC_COLORS[t] ?? "#94a3b8";
              const maxTopic = Math.max(1, ...topicOrder.map((k) => topicCounts[k] ?? 0));
              const pct = Math.round((count / maxTopic) * 100);
              return (
                <div key={t} className="flex items-center gap-2">
                  <span className="w-2 h-2 rounded-full flex-shrink-0" style={{ background: color }} />
                  <span className="font-mono text-[10px] text-muted flex-1 truncate">{t}</span>
                  <div className="w-12 rounded-full overflow-hidden bg-border h-1">
                    <div className="h-1 rounded-full transition-all duration-700" style={{ width: `${pct}%`, background: color }} />
                  </div>
                  <span className="font-mono text-xs text-muted w-8 text-right">{count}</span>
                </div>
              );
            })}
          </div>
        </Card>
      </div>

      {/* Row 2: analytics */}
      <div className="grid grid-cols-1 lg:grid-cols-3 gap-4">
        {/* Total Revenue */}
        <Card label="Total Revenue">
          <p className="text-3xl font-bold font-mono text-kafka">
            ${(stats.totalRevenue ?? 0).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}
          </p>
          <p className="text-xs text-muted mt-1">from orders topic</p>
        </Card>

        {/* Average Order */}
        <Card label="Avg Order Value">
          <p className="text-3xl font-bold font-mono text-text">
            ${(stats.avgOrder ?? 0).toFixed(2)}
          </p>
          <p className="text-xs text-muted mt-1">per order</p>
        </Card>

        {/* Top Products */}
        <Card label="Top Products">
          <div className="space-y-2 mt-1">
            {topProducts.length === 0 ? (
              <p className="text-xs text-muted">No data yet…</p>
            ) : (
              topProducts.map((p) => {
                const pct = Math.round((p.count / maxCount) * 100);
                return (
                  <div key={p.name} className="flex items-center gap-2">
                    <span className="text-xs text-text flex-1 truncate">{p.name}</span>
                    <div className="w-16 rounded-full overflow-hidden bg-border h-1.5">
                      <div className="h-1.5 rounded-full transition-all duration-700 bg-kafka" style={{ width: `${pct}%` }} />
                    </div>
                    <span className="font-mono text-xs text-muted w-6 text-right">{p.count}</span>
                  </div>
                );
              })
            )}
          </div>
        </Card>
      </div>
    </div>
  );
}

function Card({ label, children }: { label: string; children: React.ReactNode }) {
  return (
    <div className="bg-surface border border-border rounded-xl p-5">
      <p className="text-xs font-semibold uppercase tracking-widest mb-1 text-muted">{label}</p>
      {children}
    </div>
  );
}
