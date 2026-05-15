import { useEffect, useRef, useState } from "react";
import { Header } from "./components/Header";
import { FlowDiagram, type FlowTrigger } from "./components/FlowDiagram";
import { StatsRow } from "./components/StatsRow";
import { MessageTable } from "./components/MessageTable";
import { useKafkaStream } from "./hooks/useKafkaStream";
import { useSparkline } from "./hooks/useSparkline";
import { useProduce } from "./hooks/useProduce";

export default function App() {
  const { messages, stats, status, clearMessages } = useKafkaStream();
  const { history: sparkHistory, pushRate } = useSparkline();
  const { produce, sending } = useProduce();

  // Track latest event (partition + topic) for flow diagram animation
  const [latestEvent, setLatestEvent] = useState<FlowTrigger | null>(null);
  const prevLen = useRef(0);

  useEffect(() => {
    pushRate(stats.rate);
  }, [stats.rate, pushRate]);

  // When a new message arrives, trigger particle
  useEffect(() => {
    if (messages.length > 0 && messages.length !== prevLen.current) {
      const newest = messages[0];
      const age = Date.now() - new Date(newest.timestamp).getTime();
      if (age < 10_000) {
        setLatestEvent({ partition: newest.partition, topic: newest.topic });
        // Reset to allow re-trigger on same partition/topic
        const id = setTimeout(() => setLatestEvent(null), 50);
        prevLen.current = messages.length;
        return () => clearTimeout(id);
      }
    }
    prevLen.current = messages.length;
  }, [messages]);

  return (
    <div className="min-h-screen">
      <Header status={status} onProduce={produce} sending={sending} />

      <main className="p-5 space-y-5 max-w-screen-2xl mx-auto">
        <FlowDiagram trigger={latestEvent} />
        <StatsRow stats={stats} sparklineHistory={sparkHistory} />
        <MessageTable messages={messages} onClear={clearMessages} />
      </main>
    </div>
  );
}
