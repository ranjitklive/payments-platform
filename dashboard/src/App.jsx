import { useEffect, useMemo, useState } from "react";

const money = (minor, cur) =>
  new Intl.NumberFormat("en-GB", { style: "currency", currency: cur }).format(minor / 100);

function usePolling(url, ms) {
  const [data, setData] = useState([]);
  const [error, setError] = useState(null);
  useEffect(() => {
    let alive = true;
    const load = async () => {
      try {
        const r = await fetch(url);
        if (!r.ok) throw new Error(`${r.status}`);
        const j = await r.json();
        if (alive) { setData(j); setError(null); }
      } catch (e) {
        if (alive) setError(e.message);
      }
    };
    load();
    const t = setInterval(load, ms);
    return () => { alive = false; clearInterval(t); };
  }, [url, ms]);
  return { data, error };
}

export default function App() {
  const { data: payments, error } = usePolling("/api/v1/payments?limit=100", 2000);
  const [account, setAccount] = useState(null);
  const { data: ledger } = usePolling(account ? `/api/v1/accounts/${account}/ledger` : "/api/healthz-none", 3000);

  const stats = useMemo(() => {
    const s = { PENDING: 0, SETTLED: 0, FAILED: 0, volume: 0 };
    for (const p of payments) {
      s[p.status] = (s[p.status] || 0) + 1;
      if (p.status === "SETTLED") s.volume += p.amount_minor;
    }
    return s;
  }, [payments]);

  return (
    <main>
      <h1>Payments</h1>
      {error && <p className="err">API error: {error}</p>}
      <section className="stats">
        <div><b>{stats.PENDING}</b><span>Pending</span></div>
        <div><b>{stats.SETTLED}</b><span>Settled</span></div>
        <div><b>{stats.FAILED}</b><span>Failed</span></div>
        <div><b>{money(stats.volume, "GBP")}</b><span>Settled volume</span></div>
      </section>

      <table>
        <thead>
          <tr><th>Created</th><th>Payment</th><th>Account</th><th>Amount</th><th>Status</th><th>Reason</th></tr>
        </thead>
        <tbody>
          {payments.map((p) => (
            <tr key={p.id}>
              <td>{new Date(p.created_at).toLocaleTimeString()}</td>
              <td className="mono">{p.id.slice(0, 8)}</td>
              <td><button className="link" onClick={() => setAccount(p.account_id)}>{p.account_id}</button></td>
              <td>{money(p.amount_minor, p.currency)}</td>
              <td><span className={`pill ${p.status}`}>{p.status}</span></td>
              <td>{p.reason}</td>
            </tr>
          ))}
        </tbody>
      </table>

      {account && (
        <section>
          <h2>Ledger: {account} <button className="link" onClick={() => setAccount(null)}>close</button></h2>
          <table>
            <thead><tr><th>Time</th><th>Payment</th><th>Direction</th><th>Amount</th></tr></thead>
            <tbody>
              {(Array.isArray(ledger) ? ledger : []).map((e) => (
                <tr key={e.entry_id}>
                  <td>{new Date(e.created_at).toLocaleTimeString()}</td>
                  <td className="mono">{e.payment_id.slice(0, 8)}</td>
                  <td>{e.direction}</td>
                  <td>{money(e.amount_minor, e.currency)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </section>
      )}
    </main>
  );
}
