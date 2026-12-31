import React, { useEffect, useRef, useState } from 'react';
import { createRoot } from 'react-dom/client';

// One-page dashboard: live clicks-per-second sparkline (WS) + aggregates.
// No auth by design — documented scope cut in the README.

const WINDOW = 60; // seconds of sparkline history

function App() {
  const [code, setCode] = useState('');
  const [live, setLive] = useState('');
  const [status, setStatus] = useState('idle');
  const [cps, setCps] = useState(0);
  const [stats, setStats] = useState(null);
  const history = useRef(new Array(WINDOW).fill(0));
  const canvas = useRef(null);
  const sock = useRef(null);

  useEffect(() => {
    if (!live) return undefined;
    // WebSocket: 1s cps frames from the server.
    const proto = location.protocol === 'https:' ? 'wss' : 'ws';
    const s = new WebSocket(`${proto}://${location.host}/live/${live}`);
    sock.current = s;
    s.onopen = () => setStatus('connected');
    s.onmessage = (e) => {
      try {
        const f = JSON.parse(e.data);
        setCps(f.cps);
        history.current.push(f.cps);
        history.current.shift();
      } catch { /* ignore malformed frame */ }
    };
    s.onclose = () => setStatus('closed');
    s.onerror = () => setStatus('error');
    // Aggregates refresh every 2s while live.
    const t = setInterval(() => fetchStats(live), 2000);
    fetchStats(live);
    return () => { s.close(); clearInterval(t); };
  }, [live]);

  useEffect(() => {
    // Sparkline render loop.
    let raf;
    const draw = () => {
      const c = canvas.current;
      if (c) {
        const w = c.width, h = c.height;
        const ctx = c.getContext('2d');
        ctx.clearRect(0, 0, w, h);
        const data = history.current;
        const max = Math.max(1, ...data);
        ctx.beginPath();
        ctx.moveTo(0, h - 4);
        data.forEach((v, i) => {
          const x = (i / (WINDOW - 1)) * (w - 8) + 4;
          const y = h - 4 - (v / max) * (h - 16);
          ctx.lineTo(x, y);
        });
        ctx.strokeStyle = '#4f8ef7';
        ctx.lineWidth = 2;
        ctx.stroke();
        ctx.fillStyle = '#8b94a3';
        ctx.font = '11px system-ui';
        ctx.fillText(`peak ${max}/s`, 8, 14);
      }
      raf = requestAnimationFrame(draw);
    };
    raf = requestAnimationFrame(draw);
    return () => cancelAnimationFrame(raf);
  }, []);

  async function fetchStats(code) {
    try {
      const res = await fetch(`/links/${code}/stats`);
      if (res.ok) setStats(await res.json());
      else setStats(null);
    } catch { setStats(null); }
  }

  function watch(e) {
    e.preventDefault();
    const c = code.trim();
    if (!c) return;
    history.current = new Array(WINDOW).fill(0);
    setStats(null);
    setLive(c);
  }

  return (
    <div className="wrap">
      <h1>Kite</h1>
      <div className="sub">live clicks dashboard — enter a link code to watch</div>
      <form className="row" onSubmit={watch}>
        <input
          placeholder="link code (e.g. bmhit0)"
          value={code}
          onChange={(e) => setCode(e.target.value)}
        />
        <button type="submit">{live === code && status === 'connected' ? 'Watching' : 'Watch'}</button>
        {live && (
          <button type="button" className="off" onClick={() => { sock.current?.close(); setLive(''); setStatus('idle'); }}>
            Stop
          </button>
        )}
      </form>
      <div className="status">stream: {live ? `${live} — ${status}` : 'not connected'} · last second: {cps} clicks</div>
      <canvas ref={canvas} width={688} height={120} />
      <div className="totals">
        <div className="card"><div className="n">{stats ? stats.total_clicks : '—'}</div><div className="l">total clicks</div></div>
        <div className="card"><div className="n">{stats ? stats.last_24h : '—'}</div><div className="l">last 24h</div></div>
        <div className="card"><div className="n">{stats ? stats.last_7d : '—'}</div><div className="l">last 7d</div></div>
      </div>
      <div className="cols">
        <div>
          <table>
            <thead><tr><th>Country</th><th>Clicks (7d)</th></tr></thead>
            <tbody>
              {(stats?.countries ?? []).map((c) => (
                <tr key={c.key}><td>{c.key}</td><td>{c.clicks}</td></tr>
              ))}
            </tbody>
          </table>
        </div>
        <div>
          <table>
            <thead><tr><th>Referrer</th><th>Clicks (7d)</th></tr></thead>
            <tbody>
              {(stats?.referrers ?? []).map((c) => (
                <tr key={c.key}><td>{c.key}</td><td>{c.clicks}</td></tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}

createRoot(document.getElementById('root')).render(<App />);
