import { useEffect, useRef, useState } from 'react';
import { getWindowDiagnostics, number, type InvestigationWindow, type WindowDiagnostics } from './telemetry';

type LoadState = { stage: 'loading' } | { stage: 'loaded'; data: WindowDiagnostics } | { stage: 'failed'; message: string };

interface Props {
  target: InvestigationWindow;
  onClose: () => void;
}

export default function InvestigationDialog({ target, onClose }: Props) {
  const dialog = useRef<HTMLDialogElement>(null);
  const filterField = useRef<HTMLTextAreaElement>(null);
  const [state, setState] = useState<LoadState>({ stage: 'loading' });
  const [retry, setRetry] = useState(0);
  const [copyStatus, setCopyStatus] = useState('');

  useEffect(() => {
    if (dialog.current && !dialog.current.open) dialog.current.showModal();
  }, []);

  useEffect(() => {
    const request = new AbortController();
    setState({ stage: 'loading' });
    void getWindowDiagnostics(target, request.signal)
      .then(data => {
        if (!request.signal.aborted) setState({ stage: 'loaded', data });
      })
      .catch((failure: unknown) => {
        if (!request.signal.aborted) {
          setState({ stage: 'failed', message: failure instanceof Error ? failure.message : 'Error examples are unavailable.' });
        }
      });
    return () => request.abort();
  }, [target, retry]);

  const from = new Date(target.windowStartMs).toISOString();
  const to = new Date(target.windowEndMs).toISOString();
  const logFilters = [
    'Tenant: ' + target.tenant,
    'Source: ' + target.source,
    'Start UTC (inclusive): ' + from,
    'End UTC (exclusive): ' + to,
    'HTTP status: >= 500',
  ].join('\n');
  const examples = state.stage === 'loaded'
    ? [...state.data.examples].sort((a, b) => a.eventTimeMs - b.eventTimeMs)
    : [];

  async function copy(value: string, label: string, field?: HTMLTextAreaElement | null) {
    try {
      await navigator.clipboard.writeText(value);
      setCopyStatus(label + ' copied.');
    } catch {
      field?.select();
      setCopyStatus('Clipboard access is unavailable. Select and copy the text manually.');
    }
  }

  return (
    <dialog ref={dialog} className="investigation panel" aria-labelledby="investigation-title" onClose={onClose}>
      <div className="panel-heading">
        <div><h2 id="investigation-title">Investigate logs</h2><p>{target.source} · {target.dataset} · {target.window} window</p></div>
        <button type="button" className="secondary" onClick={() => dialog.current?.close()}>Close</button>
      </div>
      <div className="investigation-content">
        <section aria-label="Log filters" className="log-filter">
          <div className="log-section-heading">
            <div><h3>Log filters</h3><p>Use this time range and source in your application logs.</p></div>
            <button type="button" className="secondary" onClick={() => void copy(logFilters, 'Log filters', filterField.current)}>Copy filters</button>
          </div>
          <textarea readOnly ref={filterField} aria-label="Log search filters" value={logFilters} rows={5} />
          <p className="copy-status" role="status">{copyStatus}</p>
        </section>
        <section aria-labelledby="example-title" className="request-examples">
          <div className="log-section-heading">
            <div>
              <h3 id="example-title">Failed-request examples</h3>
              <p>{number.format(target.errorCount)} errors across {number.format(target.sampleCount)} selected samples.</p>
            </div>
            {state.stage !== 'loading' && examples.length === 0 && <button type="button" className="investigate"
              onClick={() => setRetry(count => count + 1)}>Refresh examples</button>}
          </div>
          {state.stage === 'loading' && <p className="examples-message" role="status">Loading failed-request examples…</p>}
          {state.stage === 'failed' && <p className="examples-message" role="alert">{state.message}</p>}
          {state.stage === 'loaded' && examples.length === 0 && <p className="examples-message">
            {target.errorCount > 0 ? 'Examples are unavailable for this window. Use the UTC range and source above.' : 'No failed-request examples for this window.'}
          </p>}
          {state.stage === 'loaded' && examples.length > 0 && <>
            <p className="examples-message">Showing {number.format(examples.length)} of {number.format(state.data.errorCount ?? examples.length)} server errors for this source.</p>
            <ol>
              {examples.map(example => (
                <li key={example.eventId} className="request-example">
                  <div className="request-summary"><strong>HTTP {example.statusCode}</strong><span>{example.eventType}</span>
                    {example.latencyMs !== null && <span>{number.format(example.latencyMs)} ms</span>}
                    <time dateTime={new Date(example.eventTimeMs).toISOString()}>{new Date(example.eventTimeMs).toISOString()}</time>
                  </div>
                  <dl>
                    {example.requestId && <div><dt>Request ID</dt><dd><code>{example.requestId}</code>{' '}
                      <button type="button" className="investigate" onClick={() => void copy(example.requestId ?? '', 'Request ID')}>Copy request ID</button>
                    </dd></div>}
                    {example.traceId && <div><dt>Trace ID</dt><dd><code>{example.traceId}</code>{' '}
                      <button type="button" className="investigate" onClick={() => void copy(example.traceId ?? '', 'Trace ID')}>Copy trace ID</button>
                    </dd></div>}
                    <div><dt>Event ID</dt><dd><code>{example.eventId}</code></dd></div>
                    {example.deployment && <div><dt>Deployment</dt><dd>{example.deployment}</dd></div>}
                  </dl>
                </li>
              ))}
            </ol>
          </>}
        </section>
      </div>
    </dialog>
  );
}
