const path = require('path');
const express = require('express');
const cors = require('cors');

const app = express();
const PORT = process.env.PORT || 3000;
const SNAP_API_BASE = 'https://api.snapearn.co.ke/api';
const SNAP_API_KEY = process.env.SNAPEARN_API_KEY;
const DELAY_MS = 3000;

app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

let activeJob = null;

function log(msg) {
  console.log(`[${new Date().toISOString()}] ${msg}`);
}

function normalizePhone(raw) {
  const digits = String(raw || '').replace(/\D/g, '');
  if (digits.startsWith('254') && digits.length === 12) return digits;
  if (digits.startsWith('0') && digits.length === 10) return `254${digits.slice(1)}`;
  if ((digits.startsWith('7') || digits.startsWith('1')) && digits.length === 9) {
    return `254${digits}`;
  }
  return null;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function runBatchJob(job) {
  log(`BATCH START | id=${job.id} | total=${job.phones.length} | amount=${job.amount} | interval=${DELAY_MS}ms`);

  for (let i = 0; i < job.phones.length; i++) {
    if (job.cancelRequested) {
      job.status = 'cancelled';
      log(`BATCH CANCELLED | id=${job.id} | processed=${i}/${job.phones.length}`);
      return;
    }

    const phone = job.phones[i];
    const index = i + 1;
    const reference = `${job.referencePrefix}-${index}-${Date.now().toString().slice(-4)}`;

    log(`[${index}/${job.phones.length}] Sending STK Push -> phone=${phone}, amount=${job.amount}, ref=${reference}`);

    try {
      const res = await fetch(`${SNAP_API_BASE}/stk-push.php`, {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${SNAP_API_KEY}`,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({
          phone,
          amount: job.amount,
          reference,
          description: job.description,
        }),
      });

      const data = await res.json().catch(() => ({}));
      const txnId = data.id || data.transaction_id || data.data?.id || null;

      job.results.push({
        index,
        phone,
        reference,
        httpStatus: res.status,
        ok: res.ok,
        txnId,
        response: data,
      });

      log(`[${index}/${job.phones.length}] Response <- phone=${phone}, http=${res.status}, ok=${res.ok}, txnId=${txnId || 'n/a'}`);
    } catch (err) {
      job.results.push({
        index,
        phone,
        reference,
        httpStatus: 0,
        ok: false,
        txnId: null,
        error: err.message,
      });
      log(`[${index}/${job.phones.length}] ERROR <- phone=${phone}, message=${err.message}`);
    }

    if (i < job.phones.length - 1 && !job.cancelRequested) {
      log(`[${index}/${job.phones.length}] Waiting ${DELAY_MS / 1000}s before next STK Push...`);
      await sleep(DELAY_MS);
    }
  }

  job.status = 'completed';
  job.finishedAt = new Date().toISOString();
  const okCount = job.results.filter((r) => r.ok).length;
  log(`BATCH COMPLETE | id=${job.id} | succeeded=${okCount}/${job.results.length}`);
}

app.get('/health', (_req, res) => {
  res.status(200).json({ ok: true });
});

app.post('/api/bot/start', (req, res) => {
  if (!SNAP_API_KEY) {
    return res.status(500).json({ error: 'SNAPEARN_API_KEY is not set in Render environment variables' });
  }
  if (activeJob && activeJob.status === 'running') {
    return res.status(409).json({ error: 'A batch is already running. Stop it first or wait for completion.' });
  }

  const rawList = Array.isArray(req.body.phones)
    ? req.body.phones
    : String(req.body.phones || '').split(/[\s,;\n]+/);

  const phones = rawList.map(normalizePhone).filter(Boolean);
  const amount = Number(req.body.amount);
  const referencePrefix = String(req.body.referencePrefix || 'BOT').trim() || 'BOT';
  const description = String(req.body.description || 'STK Push').trim() || 'STK Push';

  if (!phones.length) {
    return res.status(400).json({ error: 'No valid Kenyan phone numbers found (use 2547..., 07..., 2541..., or 01...)' });
  }
  if (!Number.isFinite(amount) || amount < 1) {
    return res.status(400).json({ error: 'Amount must be greater than 0' });
  }

  activeJob = {
    id: `job_${Date.now()}`,
    status: 'running',
    startedAt: new Date().toISOString(),
    finishedAt: null,
    cancelRequested: false,
    amount,
    referencePrefix,
    description,
    phones,
    results: [],
  };

  runBatchJob(activeJob);
  return res.status(202).json({
    message: 'Batch started (5s interval). Watch Render Logs for live progress.',
    jobId: activeJob.id,
    totalNumbers: phones.length,
  });
});

app.post('/api/bot/stop', (_req, res) => {
  if (!activeJob || activeJob.status !== 'running') {
    return res.status(400).json({ error: 'No running batch to stop' });
  }
  activeJob.cancelRequested = true;
  log(`STOP REQUESTED | id=${activeJob.id}`);
  return res.json({ ok: true, message: 'Stop signal sent' });
});

app.get('/api/bot/status', (_req, res) => {
  if (!activeJob) return res.json({ status: 'idle', results: [] });
  return res.json({
    id: activeJob.id,
    status: activeJob.status,
    total: activeJob.phones.length,
    processed: activeJob.results.length,
    results: activeJob.results,
  });
});

app.get('/api/transaction/:id', async (req, res) => {
  try {
    if (!SNAP_API_KEY) {
      return res.status(500).json({ error: 'SNAPEARN_API_KEY is not set' });
    }
    const txnId = encodeURIComponent(String(req.params.id || '').trim());
    const upstream = await fetch(`${SNAP_API_BASE}/transaction.php?id=${txnId}`, {
      headers: { Authorization: `Bearer ${SNAP_API_KEY}` },
    });
    const data = await upstream.json().catch(() => ({}));
    return res.status(upstream.status).json(data);
  } catch (err) {
    return res.status(502).json({ error: err.message });
  }
});

app.listen(PORT, () => {
  log(`STK Bot server listening on port ${PORT}`);
});
