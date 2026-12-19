require('dotenv').config();
const express = require('express');
const axios = require('axios');
const path = require('path');

const app = express();
const PORT = process.env.PORT || 3000;

const LIPWA_API_KEY = process.env.LIPWA_API_KEY;
const LIPWA_CHANNEL_ID = process.env.LIPWA_CHANNEL_ID || 'CH_EIU3939';
const DEFAULT_CALLBACK_URL = process.env.CALLBACK_URL || 'https://callback.com';

// Rate limit: 20 requests per minute = 1 request every 3,000 ms
const MAX_PER_MINUTE = 20;
const INTERVAL_MS = Math.ceil(60000 / MAX_PER_MINUTE);

const queue = [];
const recentLogs = [];
const MAX_UI_LOGS = 100;
let isProcessing = false;

function log(level, message, meta = null) {
  const timestamp = new Date().toISOString();
  const entry = { timestamp, level, message, meta };
  const formatted = `[${timestamp}] [${level}] ${message}${meta ? ' | ' + JSON.stringify(meta) : ''}`;

  // Output to stdout/stderr for Render Logs
  if (level === 'ERROR') {
    console.error(formatted);
  } else {
    console.log(formatted);
  }

  recentLogs.unshift(entry);
  if (recentLogs.length > MAX_UI_LOGS) recentLogs.pop();
}

function normalizePhone(raw) {
  const digits = String(raw).replace(/\D/g, '');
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

async function sendStkPush(job) {
  const { phone, amount, apiRef, callbackUrl, batchId, index, total } = job;

  log('INFO', `[Batch ${batchId}] (${index}/${total}) Sending STK Push to ${phone} for KES ${amount}`);

  try {
    const response = await axios({
      method: 'POST',
      url: 'https://pay.lipwa.app/api/payments',
      headers: {
        Authorization: `Bearer ${LIPWA_API_KEY}`,
        'Content-Type': 'application/json',
      },
      data: {
        phone_number: phone,
        amount: Number(amount),
        channel_id: LIPWA_CHANNEL_ID,
        callback_url: callbackUrl || DEFAULT_CALLBACK_URL,
        api_ref: apiRef,
      },
      timeout: 15000,
    });

    log('SUCCESS', `[Batch ${batchId}] (${index}/${total}) STK Push accepted for ${phone}`, response.data);
  } catch (err) {
    if (err.response) {
      log(
        'ERROR',
        `[Batch ${batchId}] (${index}/${total}) Lipwa API rejected ${phone} (HTTP ${err.response.status})`,
        err.response.data
      );
    } else {
      log(
        'ERROR',
        `[Batch ${batchId}] (${index}/${total}) Network/request error for ${phone}: ${err.message}`
      );
    }
  }
}

async function processQueue() {
  if (isProcessing) return;
  isProcessing = true;

  log('INFO', `Queue processor started. Rate limit: ${MAX_PER_MINUTE} req/min (${INTERVAL_MS}ms spacing).`);

  while (queue.length > 0) {
    const job = queue.shift();
    const startTime = Date.now();

    await sendStkPush(job);

    if (queue.length > 0) {
      const elapsed = Date.now() - startTime;
      const waitMs = Math.max(0, INTERVAL_MS - elapsed);
      log('INFO', `Waiting ${waitMs}ms before next request (${queue.length} remaining in queue)...`);
      await sleep(waitMs);
    }
  }

  log('INFO', 'Queue empty. Processor idle.');
  isProcessing = false;
}

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// Queue a batch of phone numbers
app.post('/api/send', (req, res) => {
  if (!LIPWA_API_KEY) {
    log('ERROR', 'Cannot process request: LIPWA_API_KEY is not set in environment variables.');
    return res.status(500).json({ error: 'Server is missing LIPWA_API_KEY environment variable.' });
  }

  const { numbers, amount, apiRef } = req.body;

  if (!Array.isArray(numbers) || numbers.length === 0) {
    return res.status(400).json({ error: 'Provide at least one phone number.' });
  }

  const numericAmount = Number(amount);
  if (!numericAmount || numericAmount <= 0) {
    return res.status(400).json({ error: 'Amount must be a positive number.' });
  }

  const batchId = Math.random().toString(36).slice(2, 8).toUpperCase();
  const validPhones = [];
  const invalidPhones = [];

  for (const raw of numbers) {
    const trimmed = String(raw).trim();
    if (!trimmed) continue;
    const normalized = normalizePhone(trimmed);
    if (normalized) {
      validPhones.push(normalized);
    } else {
      invalidPhones.push(trimmed);
    }
  }

  if (invalidPhones.length > 0) {
    log('ERROR', `[Batch ${batchId}] Skipped invalid phone numbers`, invalidPhones);
  }

  if (validPhones.length === 0) {
    return res.status(400).json({
      error: 'No valid Kenyan phone numbers found.',
      invalidPhones,
    });
  }

  const refValue = apiRef ? String(apiRef).trim() : `BATCH-${batchId}`;

  validPhones.forEach((phone, idx) => {
    queue.push({
      phone,
      amount: numericAmount,
      apiRef: `${refValue}-${idx + 1}`,
      callbackUrl: DEFAULT_CALLBACK_URL,
      batchId,
      index: idx + 1,
      total: validPhones.length,
    });
  });

  log(
    'INFO',
    `[Batch ${batchId}] Queued ${validPhones.length} STK Push requests (KES ${numericAmount} each).`
  );

  // Start background queue processor
  processQueue();

  res.json({
    batchId,
    queued: validPhones.length,
    invalidPhones,
    estimatedSeconds: validPhones.length * (INTERVAL_MS / 1000),
    queueLength: queue.length,
  });
});

// Live status & logs for the web UI
app.get('/api/status', (req, res) => {
  res.json({
    queueLength: queue.length,
    isProcessing,
    rateLimit: `${MAX_PER_MINUTE} requests/minute`,
    logs: recentLogs,
  });
});

// Lipwa payment callback webhook
app.post('/webhook/lipwa', (req, res) => {
  log('CALLBACK', 'Received Lipwa payment callback', req.body);
  res.status(200).json({ received: true });
});

app.listen(PORT, () => {
  log('INFO', `Lipwa STK Push Bot listening on port ${PORT}`);
  log('INFO', `Channel ID: ${LIPWA_CHANNEL_ID} | Callback URL: ${DEFAULT_CALLBACK_URL}`);
  if (!LIPWA_API_KEY) {
    log('ERROR', 'WARNING: LIPWA_API_KEY is missing! Set it in Render Environment Variables.');
  }
});
