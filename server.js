const path = require('path');
const express = require('express');
const cors = require('cors');

const app = express();
const PORT = process.env.PORT || 3000;
const SNAP_API_BASE = 'https://api.snapearn.co.ke/api';
const SNAP_API_KEY = process.env.SNAPEARN_API_KEY;
const BOT_ADMIN_TOKEN = process.env.BOT_ADMIN_TOKEN;

const DELAY_MS = Number(process.env.DELAY_MS || 2500);
const REQUEST_TIMEOUT_MS = Number(process.env.REQUEST_TIMEOUT_MS || 15000);
const MAX_RETRIES = Number(process.env.MAX_RETRIES || 2); // Total attempts = 1 + MAX_RETRIES
const RETRY_BASE_DELAY_MS = Number(process.env.RETRY_BASE_DELAY_MS || 1000);
const MAX_STORED_RESULTS = Number(process.env.MAX_STORED_RESULTS || 2000);

app.disable('x-powered-by');
app.use(cors());
app.use(express.json({ limit: '256kb' }));
app.use(express.static(path.join(__dirname, 'public')));

let activeJob = null;
let jobLock = false;

function log(msg) {
  console.log(`[${new Date().toISOString()}] ${msg}`);
}

function requireAdmin(req, res, next) {
  if (!BOT_ADMIN_TOKEN) {
    return res.status(503).json({ error: 'BOT_ADMIN_TOKEN is not configured' });
  }
  const auth = req.headers.authorization || '';
  if (auth !== `Bearer ${BOT_ADMIN_TOKEN}`) {
    return res.status(401).json({ error: 'Unauthorized' });
  }
  return next();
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

function sanitizePrefix(raw) {
  const cleaned = String(raw || 'BOT')
    .replace(/[^a-zA-Z0-9_-]/g, '')
    .slice(0, 20);
  return cleaned || 'BOT';
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function isUpstreamSuccess(httpStatus, data) {
  if (httpStatus < 200 || httpStatus >= 300) return false;
  if (!data || typeof data !== 'object') return false;
  if (data.success === false || data.ok === false) return false;
  const statusStr = String(data.status || '').toLowerCase();
  if (['failed', 'error', 'cancelled', 'rejected'].includes(statusStr)) return false;
  return true;
}

function isRetryableFailure(httpStatus, data, networkError) {
  if (networkError) return true;
  if (httpStatus === 408 || httpStatus === 429 || httpStatus >= 500) return true;
  const msg = String(data?.message || data?.error || '').toLowerCase();
  if (msg.includes('rate') || msg.includes('timeout') || msg.includes('busy') || msg.includes('try again')) {
    return true;
  }
  return false;
}

async function sendStkWithImmediateRetries(job, phone, index) {
  const maxAttempts = 1 + Math.max(0, MAX_RETRIES);
  let lastRecord = null;

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    if (job.cancelRequested) {
      return {
        index,
        phone,
        reference: null,
        attempts: attempt - 1,
        httpStatus: 0,
        ok: false,
        txnId: null,
        cancelled: true,
        error: 'Cancelled before send',
      };
    }

    const reference = `${job.referencePrefix}-${index}-a${attempt}-${Date.now().toString().slice(-4)}`;
    log(`[${index}/${job.phones.length}] STK attempt ${attempt}/${maxAttempts} -> phone=${phone}, amount=${job.amount}, ref=${reference}`);

    try {
      const res = await fetch(`${SNAP_API_BASE}/stk-push.php`, {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${SNAP_API_KEY}`,
          'Content-Type': 'application/json',
        },
        signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
        body: JSON.stringify({
          phone,
          amount: job.amount,
          reference,
          description: job.description,
        }),
      });

      const rawText = await res.text();
      let data = {};
      try {
        data = rawText ? JSON.parse(rawText) : {};
      } catch {
        data = { message: rawText.slice(0, 200) };
      }

      const txnId = data.id || data.transaction_id || data.data?.id || null;
      const accepted = isUpstreamSuccess(res.status, data);

      lastRecord = {
        index,
        phone,
        reference,
        attempts: attempt,
        httpStatus: res.status,
        ok: accepted,
        txnId,
        message: data.message || data.error || null,
      };

      log(`[${index}/${job.phones.length}] Attempt ${attempt} <- http=${res.status}, accepted=${accepted}, txnId=${txnId || 'n/a'}`);

      if (accepted) {
        return lastRecord;
      }

      const shouldRetry = attempt < maxAttempts && isRetryableFailure(res.status, data, false);
      if (!shouldRetry) {
        return lastRecord;
      }
    } catch (err) {
      lastRecord = {
        index,
        phone,
        reference,
        attempts: attempt,
        httpStatus: 0,
        ok: false,
        txnId: null,
        error: err.message,
      };
      log(`[${index}/${job.phones.length}] Attempt ${attempt} ERROR <- ${err.message}`);

      if (attempt >= maxAttempts) {
        return lastRecord;
      }
    }

    const backoffMs = RETRY_BASE_DELAY_MS * attempt;
    log(`[${index}/${job.phones.length}] Immediate retry in ${backoffMs}ms...`);
    await sleep(backoffMs);
  }

  return lastRecord;
}

async function runBatchJob(job) {
  log(`BATCH START | id=${job.id} | total=${job.phones.length} | amount=${job.amount} | retries=${MAX_RETRIES}`);

  try {
    for (let i = 0; i < job.phones.length; i++) {
      if (job.cancelRequested) {
        job.status = 'cancelled';
        job.finishedAt = new Date().toISOString();
        log(`BATCH CANCELLED | id=${job.id} | processed=${i}/${job.phones.length}`);
        return;
      }

      const phone = job.phones[i];
      const index = i + 1;
      const record = await sendStkWithImmediateRetries(job, phone, index);

      job.processedCount += 1;
      if (record.ok) job.succeededCount += 1;
      else job.failedCount += 1;

      if (job.results.length < MAX_STORED_RESULTS) {
        job.results.push(record);
      } else {
        job.truncatedResults = true;
      }

      if (record.cancelled) {
        job.status = 'cancelled';
        job.finishedAt = new Date().toISOString();
        return;
      }

      if (i < job.phones.length - 1 && !job.cancelRequested) {
        await sleep(DELAY_MS);
      }
    }

    job.status = 'completed';
    job.finishedAt = new Date().toISOString();
    log(`BATCH COMPLETED | id=${job.id} | ok=${job.succeededCount}/${job.phones.length} | failed=${job.failedCount}`);
  } catch (err) {
    job.status = 'failed';
    job.error = err.message;
    job.finishedAt = new Date().toISOString();
    log(`BATCH FAILED | id=${job.id} | error=${err.message}`);
  }
}

app.get('/health', (_req, res) => {
  res.status(200).json({ ok: true });
});

app.post('/api/bot/start', requireAdmin, (req, res) => {
  if (!SNAP_API_KEY) {
    return res.status(500).json({ error: 'SNAPEARN_API_KEY is not set in environment variables' });
  }
  if (jobLock || (activeJob && activeJob.status === 'running')) {
    return res.status(409).json({ error: 'A batch is already running. Stop it first or wait for completion.' });
  }

  const rawList = Array.isArray(req.body.phones)
    ? req.body.phones
    : String(req.body.phones || '').split(/[\s,;\n]+/);

  const phones = [...new Set(rawList.map(normalizePhone).filter(Boolean))];
  const amount = Number(req.body.amount);
  const referencePrefix = sanitizePrefix(req.body.referencePrefix);
  const description = String(req.body.description || 'STK Push').trim().slice(0, 80) || 'STK Push';

  if (!phones.length) {
    return res.status(400).json({ error: 'No valid Kenyan phone numbers found (2547..., 07..., 2541..., or 01...)' });
  }
  if (!Number.isInteger(amount) || amount < 1) {
    return res.status(400).json({ error: 'Amount must be a whole number greater than 0' });
  }

  jobLock = true;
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
    processedCount: 0,
    succeededCount: 0,
    failedCount: 0,
    truncatedResults: false,
    results: [],
  };

  runBatchJob(activeJob).finally(() => {
    jobLock = false;
  });

  return res.status(202).json({
    message: `Batch started (${DELAY_MS}ms spacing, up to ${MAX_RETRIES} immediate retries per number).`,
    jobId: activeJob.id,
    totalNumbers: phones.length,
  });
});

app.post('/api/bot/stop', requireAdmin, (_req, res) => {
  if (!activeJob || activeJob.status !== 'running') {
    return res.status(400).json({ error: 'No running batch to stop' });
  }
  activeJob.cancelRequested = true;
  log(`STOP REQUESTED | id=${activeJob.id}`);
  return res.json({ ok: true, message: 'Stop signal sent' });
});

app.get('/api/bot/status', requireAdmin, (_req, res) => {
  if (!activeJob) return res.json({ status: 'idle', results: [] });
  return res.json({
    id: activeJob.id,
    status: activeJob.status,
    startedAt: activeJob.startedAt,
    finishedAt: activeJob.finishedAt,
    total: activeJob.phones.length,
    processed: activeJob.processedCount,
    succeeded: activeJob.succeededCount,
    failed: activeJob.failedCount,
    truncatedResults: activeJob.truncatedResults,
    results: activeJob.results,
  });
});

app.get('/api/transaction/:id', requireAdmin, async (req, res) => {
  try {
    if (!SNAP_API_KEY) {
      return res.status(500).json({ error: 'SNAPEARN_API_KEY is not set' });
    }
    const txnId = encodeURIComponent(String(req.params.id || '').trim());
    const upstream = await fetch(`${SNAP_API_BASE}/transaction.php?id=${txnId}`, {
      headers: { Authorization: `Bearer ${SNAP_API_KEY}` },
      signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
    });
    const rawText = await upstream.text();
    let data = {};
    try {
      data = rawText ? JSON.parse(rawText) : {};
    } catch {
      data = { raw: rawText.slice(0, 500) };
    }
    return res.status(upstream.status).json(data);
  } catch (err) {
    return res.status(502).json({ error: err.message });
  }
});

const server = app.listen(PORT, () => {
  log(`STK Bot server listening on port ${PORT}`);
});

function shutdown(signal) {
  log(`Received ${signal}, shutting down...`);
  if (activeJob && activeJob.status === 'running') {
    activeJob.cancelRequested = true;
  }
  const forceTimer = setTimeout(() => process.exit(1), 10000);
  forceTimer.unref();
  server.close(() => {
    clearTimeout(forceTimer);
    process.exit(0);
  });
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
