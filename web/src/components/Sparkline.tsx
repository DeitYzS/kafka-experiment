import { useEffect, useRef } from "react";

interface Props {
  history: number[];
}

export function Sparkline({ history }: Props) {
  const canvasRef = useRef<HTMLCanvasElement>(null);

  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;

    const dpr = window.devicePixelRatio || 1;
    const rect = canvas.getBoundingClientRect();
    const w = rect.width || 200;
    const h = 28;
    canvas.width = w * dpr;
    canvas.height = h * dpr;

    const ctx = canvas.getContext("2d");
    if (!ctx) return;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, w, h);

    const max = Math.max(1, ...history);
    const step = w / (history.length - 1 || 1);

    ctx.beginPath();
    history.forEach((v, i) => {
      const x = i * step;
      const y = h - (v / max) * (h - 4) - 2;
      i === 0 ? ctx.moveTo(x, y) : ctx.lineTo(x, y);
    });

    ctx.strokeStyle = "rgba(245,158,11,0.9)";
    ctx.lineWidth = 1.5;
    ctx.stroke();
  }, [history]);

  return (
    <canvas
      ref={canvasRef}
      height={28}
      className="mt-2 w-full rounded block"
    />
  );
}
