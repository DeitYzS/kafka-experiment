import { useState, useCallback, useRef, useEffect } from "react";

const SPARKLINE_SIZE = 60;

export function useSparkline() {
  const [history, setHistory] = useState<number[]>(new Array(SPARKLINE_SIZE).fill(0));
  const latestRate = useRef(0);

  const pushRate = useCallback((rate: number) => {
    latestRate.current = rate;
  }, []);

  useEffect(() => {
    const id = setInterval(() => {
      setHistory((prev) => {
        const next = [...prev, latestRate.current];
        return next.length > SPARKLINE_SIZE ? next.slice(-SPARKLINE_SIZE) : next;
      });
    }, 1000);
    return () => clearInterval(id);
  }, []);

  return { history, pushRate };
}
