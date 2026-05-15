import { useEffect, useRef, useState, useCallback } from "react";
import type { KafkaEvent, Stats, Envelope, ConnectionStatus } from "../types";

const MAX_HISTORY = 200;

export function useKafkaStream() {
  const [messages, setMessages] = useState<KafkaEvent[]>([]);
  const [stats, setStats] = useState<Stats>({
    total: 0, rate: 0, partitions: {}, topicCounts: {},
    totalRevenue: 0, avgOrder: 0, topProducts: [],
  });
  const [status, setStatus] = useState<ConnectionStatus>("connecting");
  const sseRef = useRef<EventSource | null>(null);
  const reconnectRef = useRef<ReturnType<typeof setTimeout>>(undefined);

  const connect = useCallback(() => {
    sseRef.current?.close();
    clearTimeout(reconnectRef.current);
    setStatus("connecting");

    const sse = new EventSource("/api/stream");
    sseRef.current = sse;

    sse.onopen = () => setStatus("connected");

    sse.onmessage = (e) => {
      let env: Envelope;
      try {
        env = JSON.parse(e.data);
      } catch {
        return;
      }

      if (env.type === "message") {
        const event = env.data as KafkaEvent;
        setMessages((prev) => {
          const next = [event, ...prev];
          return next.length > MAX_HISTORY ? next.slice(0, MAX_HISTORY) : next;
        });
      } else if (env.type === "stats") {
        setStats(env.data as Stats);
      }
    };

    sse.onerror = () => {
      setStatus("disconnected");
      sse.close();
      reconnectRef.current = setTimeout(connect, 3000);
    };
  }, []);

  useEffect(() => {
    connect();
    return () => {
      sseRef.current?.close();
      clearTimeout(reconnectRef.current);
    };
  }, [connect]);

  const clearMessages = useCallback(() => setMessages([]), []);

  return { messages, stats, status, clearMessages };
}
