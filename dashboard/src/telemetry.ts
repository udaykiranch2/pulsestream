export interface MetricRow {
  tenant: string;
  source: string;
  windowType: string;
  metric: string;
  windowStartMs: number;
  windowEndMs: number;
  sampleCount: number;
  metricSum: number;
  errorCount: number;
  lastIngestMs: number;
  firstVisibleMs: number;
}

export interface AlertRow {
  alertId: string;
  tenant: string;
  source: string;
  windowStartMs: number;
  windowEndMs: number;
  sampleCount: number;
  errorCount: number;
  errorRate: number;
}

export interface InvestigationWindow {
  tenant: string;
  source: string;
  dataset: string;
  window: string;
  windowStartMs: number;
  windowEndMs: number;
  sampleCount: number;
  errorCount: number;
}

interface ErrorExample {
  eventId: string;
  eventTimeMs: number;
  eventType: string;
  statusCode: number;
  latencyMs: number | null;
  requestId: string | null;
  traceId: string | null;
  deployment: string | null;
}

export interface WindowDiagnostics {
  examples: ErrorExample[];
  errorCount?: number;
}

export interface Filters {
  tenant: string;
  source: string;
  dataset: string;
  window: 'tumbling' | 'sliding';
  metric: string;
  hours: number;
  from: string;
  to: string;
}

interface Metrics { rows: MetricRow[]; truncated: boolean }
interface Alerts { alerts: AlertRow[]; truncated: boolean }

async function request<T>(path: string, signal: AbortSignal): Promise<T> {
  const response = await fetch(path, { signal });
  if (!response.ok) {
    const body = await response.json().catch(() => null) as { error?: string } | null;
    throw new Error(body?.error ?? `Analytics request failed (${response.status})`);
  }
  return response.json() as Promise<T>;
}

export function getWindowDiagnostics(window: InvestigationWindow, signal: AbortSignal) {
  const query = new URLSearchParams({
    tenant: window.tenant,
    source: window.source,
    dataset: window.dataset,
    window: window.window,
    from: new Date(window.windowStartMs).toISOString(),
    to: new Date(window.windowEndMs).toISOString(),
  });
  return request<WindowDiagnostics>(`/window-diagnostics?${query}`, signal);
}

export async function getTelemetry(filters: Filters, signal: AbortSignal) {
  const now = Date.now();
  const custom = filters.hours === 0;
  const base = new URLSearchParams({
    tenant: filters.tenant,
    source: filters.source,
    from: new Date(custom ? filters.from : now - filters.hours * 3_600_000).toISOString(),
    to: new Date(custom ? filters.to : now).toISOString(),
  });
  const query = new URLSearchParams(base);
  query.set('dataset', filters.dataset);
  query.set('window', filters.window);
  query.set('metric', filters.metric);
  const [metrics, alerts] = await Promise.all([
    request<Metrics>(`/metrics?${query}`, signal),
    filters.dataset === 'live'
      ? request<Alerts>(`/alerts?${base}`, signal)
      : Promise.resolve({ alerts: [], truncated: false }),
  ]);
  return { ...metrics, alerts: alerts.alerts, truncated: metrics.truncated || alerts.truncated };
}

export const metricLabels: Record<string, string> = {
  latencyMs: 'Latency', statusCode: 'HTTP status', bytes: 'Bytes', cpuPercent: 'CPU utilization',
};
export const dateTime = new Intl.DateTimeFormat(undefined, {
  month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23', timeZone: 'UTC',
});
export const clockTime = new Intl.DateTimeFormat(undefined, {
  hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23', timeZone: 'UTC',
});
export const number = new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 });
