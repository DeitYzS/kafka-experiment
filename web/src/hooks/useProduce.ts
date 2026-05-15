import { useCallback, useState } from "react";

export function useProduce() {
  const [sending, setSending] = useState(false);

  const produce = useCallback(async () => {
    setSending(true);
    try {
      const res = await fetch("/api/produce", { method: "POST" });
      if (!res.ok) console.error("produce:", await res.text());
    } catch (e) {
      console.error("produce error:", e);
    } finally {
      setSending(false);
    }
  }, []);

  return { produce, sending };
}
