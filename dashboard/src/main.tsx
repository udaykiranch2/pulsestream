import { StrictMode, useEffect, useState, type FormEvent } from 'react';
import { createRoot } from 'react-dom/client';
import Chart from './Chart';
import InvestigationDialog from './InvestigationDialog';
import { clockTime, dateTime, getTelemetry, metricLabels, number, type Filters, type InvestigationWindow } from './telemetry';
import './styles.css';

const initial: Filters = { tenant: 'demo-tenant', source: '', dataset: 'live', window: 'tumbling', metric: 'latencyMs', hours: 1, from: '', to: '' };
type Data = Awaited<ReturnType<typeof getTelemetry>>;

function Dashboard() {
  const [draft, setDraft] = useState(initial);
  const [filters, setFilters] = useState(initial);
  const [data, setData] = useState<Data>({ rows: [], alerts: [], truncated: false });
  const [refreshing, setRefreshing] = useState(true);
  const [auto, setAuto] = useState(true);
  const [version, setVersion] = useState(0);
  const [lastUpdate, setLastUpdate] = useState<number>();
  const [error, setError] = useState('');
  const [visible, setVisible] = useState(12);
  const [investigation, setInvestigation] = useState<InvestigationWindow | null>(null);

  useEffect(() => {
    let inFlight: AbortController | undefined;
    const update = () => {
      if (inFlight) return;
      const request = new AbortController();
      inFlight = request;
      setRefreshing(true);
      void getTelemetry(filters, request.signal)
        .then(payload => {
          if (request.signal.aborted) return;
          setData(payload);
          setError('');
          setLastUpdate(Date.now());
        })
        .catch((failure: unknown) => {
          if (!request.signal.aborted) setError(failure instanceof Error ? failure.message : 'Could not load analytics');
        })
        .finally(() => {
          if (!request.signal.aborted) setRefreshing(false);
          inFlight = undefined;
        });
    };
    update();
    const timer = auto ? window.setInterval(update, 5000) : undefined;
    return () => {
      inFlight?.abort();
      window.clearInterval(timer);
    };
  }, [filters, auto, version]);

  const apply = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    if (draft.hours === 0 && (!draft.from || !draft.to || new Date(draft.from) >= new Date(draft.to))) {
      setError('Choose a custom start time before the end time.');
      return;
    }
    setData({ rows: [], alerts: [], truncated: false });
    setError('');
    setFilters(draft);
    setVersion(current => current + 1);
    setVisible(12);
  };
  const updateDraft = <K extends keyof Filters,>(key: K, value: Filters[K]) => setDraft(current => ({ ...current, [key]: value }));
  const samples = data.rows.reduce((sum, row) => sum + row.sampleCount, 0);
  const total = data.rows.reduce((sum, row) => sum + row.metricSum, 0);
  const latest = data.rows[0];
  const label = metricLabels[filters.metric] ?? filters.metric;
  const rate = (value: number) => `${number.format(value * 100)}%`;

  return (
    <div className="app">
      <header className="topbar">
        <div className="brand"><span className="brand-mark" aria-hidden="true">▂▅▃▇</span>PulseStream</div>
        <div className="top-actions">
          <span className={`status ${error ? 'warning' : ''}`} role="status"><i />{error ? 'Refresh failed' : refreshing ? 'Refreshing' : 'Analytics online'}</span>
          <label className="autorefresh"><input type="checkbox" checked={auto} onChange={event => setAuto(event.target.checked)} /> Auto-refresh</label>
        </div>
      </header>
      <main>
        <div className="intro">
          <div><h1>Telemetry overview</h1><p>Event-time metrics and anomaly alerts for synthetic application traffic.</p></div>
          <button className="secondary" onClick={() => setVersion(current => current + 1)}>Refresh data</button>
        </div>
        <form className="filters panel" onSubmit={apply}>
          <label>Dataset<input value={draft.dataset} required maxLength={40} onChange={event => updateDraft('dataset', event.target.value.trim())} /></label>
          <label>Tenant<input value={draft.tenant} required maxLength={64} onChange={event => updateDraft('tenant', event.target.value.trim())} /></label>
          <label>Source<input value={draft.source} placeholder="All sources" maxLength={64} onChange={event => updateDraft('source', event.target.value.trim())} /></label>
          <label>Window<select value={draft.window} onChange={event => updateDraft('window', event.target.value === 'sliding' ? 'sliding' : 'tumbling')}>
            <option value="tumbling">Tumbling · 30 s</option><option value="sliding">Sliding · 60 s / 15 s</option>
          </select></label>
          <label>Metric<select value={draft.metric} onChange={event => updateDraft('metric', event.target.value)}>
            {Object.entries(metricLabels).map(([id, name]) => <option value={id} key={id}>{name}</option>)}
          </select></label>
          <label>Range<select value={draft.hours} onChange={event => updateDraft('hours', Number(event.target.value))}>
            <option value={0.25}>Last 15 minutes</option><option value={1}>Last hour</option><option value={6}>Last 6 hours</option>
            <option value={24}>Last 24 hours</option><option value={168}>Last 7 days</option><option value={0}>Custom range</option>
          </select></label>
          {draft.hours === 0 && <>
            <label>From (local)<input type="datetime-local" required value={draft.from} onChange={event => updateDraft('from', event.target.value)} /></label>
            <label>To (local)<input type="datetime-local" required value={draft.to} onChange={event => updateDraft('to', event.target.value)} /></label>
          </>}
          <button type="submit" className="primary">Apply filters</button>
        </form>
        {error && <p role="alert" className="notice">{error}</p>}
        {data.truncated && <p className="notice">Showing the latest available rows. Narrow the range to see all results.</p>}
        <section className="summary" aria-label="Summary">
          <article className="panel stat"><h2>{filters.window === 'sliding' ? 'Window samples' : 'Event samples'}</h2><strong>{number.format(samples)}</strong><p>{filters.window === 'sliding' ? 'Overlapping windows can share events' : 'Across the displayed windows'}</p></article>
          <article className="panel stat"><h2>Mean {label.toLowerCase()}</h2><strong>{samples ? number.format(total / samples) : '—'}{samples > 0 && filters.metric === 'latencyMs' && <small> ms</small>}{samples > 0 && filters.metric === 'cpuPercent' && <small> %</small>}</strong><p>Weighted by sample count</p></article>
          <article className="panel stat"><h2>Finalized windows</h2><strong>{number.format(data.rows.length)}</strong><p>{latest ? `Latest end ${clockTime.format(latest.windowEndMs)} UTC` : 'Awaiting aggregates'}</p></article>
        </section>
        <div className="overview">
          <section className="panel chart-panel">
            <div className="panel-heading"><div><h2>{label} by source</h2><p>Mean per window · UTC event time</p></div><span className="dataset">{filters.dataset}</span></div>
            <Chart rows={data.rows} label={label} gapMs={filters.window === 'tumbling' ? 30_000 : 15_000} />
          </section>
          <section className="panel alerts">
            <div className="panel-heading"><div><h2>Anomaly alerts</h2><p>Live error-rate threshold</p></div><span className="count">{data.alerts.length}</span></div>
            {filters.dataset !== 'live' ? <p className="empty">Replay datasets do not emit alerts.</p>
              : data.alerts.length === 0 ? <p className="empty">No alerts in this range.</p>
              : <ul>{data.alerts.map(alert => <li key={alert.alertId}>
                <div><strong>{alert.source}</strong><span className="alert-rate">{rate(alert.errorRate)}</span></div>
                <p>{alert.errorCount} errors / {alert.sampleCount} samples · {clockTime.format(alert.windowEndMs)} UTC</p>
                <button className="investigate" onClick={() => setInvestigation({ ...alert, dataset: 'live', window: 'tumbling' })}>
                  Investigate logs
                </button>
              </li>)}</ul>}
          </section>
        </div>
        <section className="panel table-panel">
          <div className="panel-heading"><div><h2>Window results</h2><p>Latest windows first</p></div><span className="muted">{lastUpdate ? `Updated ${clockTime.format(lastUpdate)} UTC` : 'Waiting for data'}</span></div>
          <div className="table-wrap"><table>
            <thead><tr><th>Window start (UTC)</th><th>Source</th><th>Samples</th><th>Mean</th><th>Errors</th><th>Logs</th></tr></thead>
            <tbody>
              {data.rows.slice(0, visible).map(row => <tr key={`${row.source}/${row.windowStartMs}`}>
                <td>{dateTime.format(row.windowStartMs)}</td><td>{row.source}</td><td>{number.format(row.sampleCount)}</td><td>{number.format(row.metricSum / row.sampleCount)}</td><td>{number.format(row.errorCount)}</td>
                <td><button className="investigate" aria-label={`Investigate logs for ${row.source} at ${dateTime.format(row.windowStartMs)} UTC`}
                  onClick={() => setInvestigation({ ...row, dataset: filters.dataset, window: row.windowType })}>Investigate</button></td>
              </tr>)}
              {data.rows.length === 0 && <tr><td colSpan={6} className="empty">No window results match the current filters.</td></tr>}
            </tbody>
          </table></div>
          {visible < data.rows.length && <button className="secondary more" onClick={() => setVisible(current => current + 50)}>Show more windows</button>}
        </section>
        {investigation && <InvestigationDialog target={investigation} onClose={() => setInvestigation(null)} />}
      </main>
    </div>
  );
}

const root = document.getElementById('root');
if (root) createRoot(root).render(<StrictMode><Dashboard /></StrictMode>);
