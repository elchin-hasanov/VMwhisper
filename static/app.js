(() => {
  const transcriptEl = document.getElementById('transcript');
  const statusEl = document.getElementById('status');

  const btnCopy = document.getElementById('copyAll');
  const btnDownload = document.getElementById('download');
  const btnClear = document.getElementById('clear');
  const autoScrollEl = document.getElementById('autoscroll');

  /** @type {{ts: string, text: string}[]} */
  let paragraphs = [];

  /** @type {string} */
  let lastMinuteHeader = '';

  /** @type {Map<string, HTMLElement>} */
  const paragraphByMinute = new Map();

  function setStatus(text) {
    statusEl.textContent = text;
  }

  function maybeScrollToBottom() {
    if (!autoScrollEl.checked) return;
    transcriptEl.scrollTop = transcriptEl.scrollHeight;
  }

  function renderLine(ts, text) {
    const row = document.createElement('div');
    row.className = 'line';

    const tsEl = document.createElement('div');
    tsEl.className = 'ts';
    tsEl.textContent = ts;

    const textEl = document.createElement('div');
    textEl.className = 'text';
    textEl.textContent = text;

    row.appendChild(tsEl);
    row.appendChild(textEl);

    transcriptEl.appendChild(row);
    maybeScrollToBottom();
  }

  function renderParagraph(ts, text) {
    // Ensure header exists
    renderMinuteHeader(ts);

    let el = paragraphByMinute.get(ts);
    if (!el) {
      el = document.createElement('p');
      el.className = 'para';
      el.dataset.minute = ts;
      transcriptEl.appendChild(el);
      paragraphByMinute.set(ts, el);
    }
    el.textContent = text;
    maybeScrollToBottom();
  }

  function renderMinuteHeader(ts) {
    if (!ts) return;
    if (ts === lastMinuteHeader) return;
    lastMinuteHeader = ts;

    const box = document.createElement('div');
    box.className = 'minute';
    box.textContent = ts;
    transcriptEl.appendChild(box);
    maybeScrollToBottom();
  }

  function renderInfo(text) {
    const box = document.createElement('div');
    box.className = 'info';
    box.textContent = text;
    transcriptEl.prepend(box);
  }

  function transcriptAsText() {
  // Only spoken text (no timestamps).
  return paragraphs.map(p => p.text).join('\n\n');
  }

  function timestampForFilename() {
    const d = new Date();
    const pad = (n) => String(n).padStart(2, '0');
    return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}_${pad(d.getHours())}-${pad(d.getMinutes())}-${pad(d.getSeconds())}`;
  }

  async function loadTranscript() {
    try {
      const res = await fetch('/transcript');
      const data = await res.json();

      const items = Array.isArray(data.items) ? data.items : [];
  paragraphs = [];
      lastMinuteHeader = '';
  paragraphByMinute.clear();
      transcriptEl.innerHTML = '';

      for (const it of items) {
        if (it.type === 'ts') {
          renderMinuteHeader(it.ts);
        } else if (it.type === 'para') {
          const ts = it.ts || '--:--';
          const text = it.text || '';
          if (!text.trim()) continue;
          paragraphs.push({ ts, text });
          renderParagraph(ts, text);
        }
      }
      maybeScrollToBottom();
    } catch (e) {
      // ignore
    }
  }

  function connectWs() {
    const url = `${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}/ws`;
    const ws = new WebSocket(url);

    ws.onopen = () => {
      setStatus('Connected');
      // Keep-alive ping so proxies don’t close idle connections.
      window.__wsPing = window.setInterval(() => {
        if (ws.readyState === WebSocket.OPEN) ws.send('ping');
      }, 15000);
    };

    ws.onmessage = (ev) => {
      let msg;
      try { msg = JSON.parse(ev.data); } catch { return; }

      if (msg.type === 'info') {
        setStatus(msg.text);
        renderInfo(msg.text);
        return;
      }

      if (msg.type === 'line') {
        // Backwards compat (shouldn't happen anymore)
        const ts = lastMinuteHeader || '--:--';
        const text = msg.text || '';
        if (!text.trim()) return;
        paragraphs.push({ ts, text });
        renderParagraph(ts, text);
        return;
      }

      if (msg.type === 'ts') {
        renderMinuteHeader(msg.ts);
        return;
      }

      if (msg.type === 'para' || msg.type === 'para_update') {
        const ts = msg.ts || lastMinuteHeader || '--:--';
        const text = msg.text || '';
        if (!text.trim()) return;

        // Upsert paragraph
        const idx = paragraphs.findIndex(p => p.ts === ts);
        if (idx >= 0) paragraphs[idx] = { ts, text };
        else paragraphs.push({ ts, text });

        renderParagraph(ts, text);
        return;
      }
    };

    ws.onclose = () => {
      setStatus('Disconnected. Reconnecting…');
      if (window.__wsPing) window.clearInterval(window.__wsPing);
      window.setTimeout(connectWs, 1000);
    };

    ws.onerror = () => {
      // onclose will handle reconnect
    };
  }

  btnCopy.addEventListener('click', async () => {
    const text = transcriptAsText();
    try {
      await navigator.clipboard.writeText(text);
      renderInfo('Copied transcript to clipboard.');
    } catch {
      renderInfo('Clipboard copy failed (browser permissions).');
    }
  });

  btnDownload.addEventListener('click', () => {
    const text = transcriptAsText();
    const blob = new Blob([text], { type: 'text/plain;charset=utf-8' });
    const a = document.createElement('a');
    a.href = URL.createObjectURL(blob);
    a.download = `transcript_${timestampForFilename()}.txt`;
    document.body.appendChild(a);
    a.click();
    a.remove();
    URL.revokeObjectURL(a.href);
  });

  btnClear.addEventListener('click', async () => {
    try {
      await fetch('/clear', { method: 'POST' });
    } finally {
  paragraphs = [];
  lastMinuteHeader = '';
  paragraphByMinute.clear();
      transcriptEl.innerHTML = '';
      renderInfo('Cleared.');
    }
  });

  // boot
  loadTranscript();
  connectWs();
})();
