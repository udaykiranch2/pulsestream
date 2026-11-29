import { useEffect, useRef } from 'react';
import { clockTime, number, type MetricRow } from './telemetry';

const colors = ['#72f2ba', '#75abff', '#f3bd76', '#dc9bff', '#faf382', '#7ae2e8'];

interface Props { rows: MetricRow[]; label: string; gapMs: number }

export default function Chart({ rows, label, gapMs }: Props) {
  const canvas = useRef<HTMLCanvasElement>(null);
  const sources = [...new Set(rows.map(row => row.source))].sort();
  useEffect(() => {
    const element = canvas.current;
    if (!element || rows.length === 0) return;
    const draw = () => {
      const scale = Math.min(2, window.devicePixelRatio);
      const width = element.clientWidth;
      const height = 270;
      element.width = width * scale;
      element.height = height * scale;
      const ctx = element.getContext('2d');
      if (!ctx || width < 120) return;
      ctx.scale(scale, scale);
      const left = 56;
      const right = width - 22;
      const top = 15;
      const bottom = height - 32;
      const values = rows.map(row => row.metricSum / row.sampleCount);
      const minimum = Math.min(0, ...values);
      const ceiling = Math.max(0, ...values);
      const maximum = ceiling + Math.max(1, (ceiling - minimum) * 0.15);
      const first = Math.min(...rows.map(row => row.windowStartMs));
      const last = Math.max(...rows.map(row => row.windowStartMs));
      const x = (time: number) => first === last ? (left + right) / 2 : left + (time - first) * (right - left) / (last - first);
      const y = (value: number) => bottom - (value - minimum) * (bottom - top) / (maximum - minimum);
      ctx.font = '11px system-ui';
      for (let index = 0; index <= 4; index++) {
        const value = minimum + (maximum - minimum) * index / 4;
        ctx.strokeStyle = '#27333b';
        ctx.beginPath();
        ctx.moveTo(left, y(value));
        ctx.lineTo(right, y(value));
        ctx.stroke();
        ctx.fillStyle = '#abb8c0';
        ctx.textAlign = 'right';
        ctx.fillText(number.format(value), left - 9, y(value) + 4);
      }
      const ticks = first === last ? 1 : width < 480 ? 2 : 4;
      ctx.fillStyle = '#abb8c0';
      ctx.textAlign = 'center';
      for (let index = 0; index < ticks; index++) {
        const time = first + (last - first) * index / Math.max(1, ticks - 1);
        const position = Math.max(left, Math.min(right - 16, x(time)));
        ctx.fillText(clockTime.format(time), position, bottom + 21);
      }
      const labels = [...new Set(rows.map(row => row.source))].sort();
      labels.forEach((source, index) => {
        const points = rows.filter(row => row.source === source).sort((a, b) => a.windowStartMs - b.windowStartMs);
        const color = colors[index % colors.length] ?? '#72f2ba';
        ctx.strokeStyle = color;
        ctx.lineWidth = 2;
        ctx.beginPath();
        let previous = -Infinity;
        for (const row of points) {
          const xp = x(row.windowStartMs);
          const yp = y(row.metricSum / row.sampleCount);
          if (row.windowStartMs - previous > gapMs) ctx.moveTo(xp, yp);
          else ctx.lineTo(xp, yp);
          previous = row.windowStartMs;
        }
        ctx.stroke();
        ctx.fillStyle = color;
        for (const row of points) {
          ctx.beginPath();
          ctx.arc(x(row.windowStartMs), y(row.metricSum / row.sampleCount), 3.2, 0, Math.PI * 2);
          ctx.fill();
        }
      });
    };
    const observer = new ResizeObserver(draw);
    observer.observe(element);
    draw();
    return () => observer.disconnect();
  }, [rows, gapMs]);
  return (
    <>
      <div className="graph">
        {rows.length > 0 && <canvas ref={canvas} aria-label={`Mean ${label} by source over UTC event time. Exact values are listed in the window results table.`} role="img" />}
        {rows.length === 0 && <div className="graph-empty">Finalized windows will appear here after the watermark advances.</div>}
      </div>
      {sources.length > 0 && <div className="legend" aria-label="Chart series">
        {sources.map((source, index) => <span key={source}><i style={{ background: colors[index % colors.length] }} />{source}</span>)}
      </div>}
    </>
  );
}
