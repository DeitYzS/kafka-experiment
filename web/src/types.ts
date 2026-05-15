// ── Types shared across the app ────────────────────────────────────────────

export interface KafkaEvent {
  partition: number;
  offset: number;
  key: string;
  topic: string;
  timestamp: string;
  headers: Record<string, string>;
  value: Record<string, unknown>;
}

export interface ProductStat {
  name: string;
  count: number;
  revenue: number;
}

export interface Stats {
  total: number;
  rate: number;
  partitions: Record<number, number>;
  topicCounts: Record<string, number>;
  totalRevenue: number;
  avgOrder: number;
  topProducts: ProductStat[];
}

export interface Envelope {
  type: "message" | "stats";
  data: KafkaEvent | Stats;
}

export type ConnectionStatus = "connecting" | "connected" | "disconnected";

export const PART_COLORS = ["#818cf8", "#f472b6", "#2dd4bf", "#fb923c", "#4ade80"];

// Color per topic name
export const TOPIC_COLORS: Record<string, string> = {
  "orders":        "#f59e0b",
  "orders.events": "#4ade80",
  "notifications": "#818cf8",
  "orders.dlq":    "#f87171",
};
