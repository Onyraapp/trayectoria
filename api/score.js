// Ranking diario de Trayectoria. Guarda los puntajes en Upstash Redis.
// Necesita estas variables (las agrega sola la integración de Upstash en Vercel):
//   KV_REST_API_URL y KV_REST_API_TOKEN  (o UPSTASH_REDIS_REST_URL y UPSTASH_REDIS_REST_TOKEN)

const URL_ = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const DAY = 864e5;
const KEEP = 60 * 60 * 24 * 30; // se borra solo a los 30 días
const TOP = 10;

async function redis(cmds) {
  const r = await fetch(URL_.replace(/\/$/, '') + '/pipeline', {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + TOKEN, 'Content-Type': 'application/json' },
    body: JSON.stringify(cmds),
  });
  if (!r.ok) throw new Error('redis ' + r.status);
  const out = await r.json();
  return out.map((x) => {
    if (x && x.error) throw new Error(x.error);
    return x ? x.result : null;
  });
}

function dateOk(d) {
  if (typeof d !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(d)) return false;
  const t = Date.parse(d + 'T00:00:00Z');
  if (isNaN(t)) return false;
  const diff = t - Date.now();
  return diff > -2 * DAY && diff < DAY; // el "hoy" de cualquier huso horario
}
const modeOk = (m) => m === 'sa' || m === 'eu';
const idOk = (i) => typeof i === 'string' && /^[a-z0-9]{12,32}$/.test(i);

function cleanName(n) {
  if (typeof n !== 'string') return '';
  return n.replace(/[\u0000-\u001f\u007f]/g, '').replace(/\s+/g, ' ').trim().slice(0, 16);
}

async function board(mode, date, id) {
  const k = `rk:${mode}:${date}`, kn = `rk:n:${mode}:${date}`;
  const [top, rank, score] = await redis([
    ['ZREVRANGE', k, '0', String(TOP - 1), 'WITHSCORES'],
    ['ZREVRANK', k, id || '-'],
    ['ZSCORE', k, id || '-'],
  ]);
  const ids = [];
  for (let i = 0; i < top.length; i += 2) ids.push(top[i]);
  const want = ids.slice();
  if (rank !== null && rank >= TOP) want.push(id);
  const names = want.length ? (await redis([['HMGET', kn, ...want]]))[0] : [];
  const out = { top: [], mine: null };
  for (let i = 0; i < ids.length; i++) {
    const row = { n: names[i] || 'Jugador', p: Math.round(Number(top[i * 2 + 1])) };
    if (id && ids[i] === id) row.me = true;
    out.top.push(row);
  }
  if (rank !== null && id) {
    out.mine = { rank: Number(rank), p: Math.round(Number(score)), n: (rank >= TOP ? names[names.length - 1] : names[rank]) || 'Jugador' };
  }
  return out;
}

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  if (!URL_ || !TOKEN) return res.status(503).json({ error: 'sin_base' });
  try {
    if (req.method === 'GET') {
      const { mode, date, id } = req.query || {};
      if (!modeOk(mode) || !dateOk(date)) return res.status(400).json({ error: 'datos' });
      return res.status(200).json(await board(mode, date, idOk(id) ? id : null));
    }
    if (req.method === 'POST') {
      let b = req.body;
      if (typeof b === 'string') { try { b = JSON.parse(b); } catch (e) { b = null; } }
      if (!b || typeof b !== 'object') return res.status(400).json({ error: 'datos' });
      const name = cleanName(b.name);
      const pts = b.pts, ok = b.ok;
      if (!idOk(b.id) || !modeOk(b.mode) || !dateOk(b.date) || !name ||
          !Number.isInteger(pts) || pts < 0 || pts > 100 ||
          !Number.isInteger(ok) || ok < 0 || ok > 5) return res.status(400).json({ error: 'datos' });

      // Límite simple: 20 guardados por minuto desde la misma conexión.
      const ip = String(req.headers['x-forwarded-for'] || '').split(',')[0].trim() || 'x';
      const [, hits] = await redis([['SET', 'rl:' + ip, '0', 'EX', '60', 'NX'], ['INCR', 'rl:' + ip]]);
      if (hits > 20) return res.status(429).json({ error: 'lento' });

      const k = `rk:${b.mode}:${b.date}`, kn = `rk:n:${b.mode}:${b.date}`;
      // A igual puntaje queda arriba quien lo guardó antes.
      const early = (Date.now() - Date.parse(b.date + 'T00:00:00Z') + 2 * DAY) / 1e10;
      const [added] = await redis([['ZADD', k, 'NX', String(pts - early), b.id]]);
      if (added === 1) {
        await redis([['HSET', kn, b.id, name], ['EXPIRE', k, String(KEEP)], ['EXPIRE', kn, String(KEEP)]]);
      }
      return res.status(200).json(await board(b.mode, b.date, b.id));
    }
    res.setHeader('Allow', 'GET, POST');
    return res.status(405).json({ error: 'metodo' });
  } catch (e) {
    return res.status(500).json({ error: 'base' });
  }
};
