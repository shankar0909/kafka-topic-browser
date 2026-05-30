const topicInput = document.getElementById('topic');
const modeSelect = document.getElementById('mode');
const maxMessagesInput = document.getElementById('maxMessages');
const fetchButton = document.getElementById('fetchButton');
const startButton = document.getElementById('startButton');
const stopButton = document.getElementById('stopButton');
const clearButton = document.getElementById('clearButton');
const statusBox = document.getElementById('status');
const resultsBox = document.getElementById('results');
const countBadge = document.getElementById('countBadge');

let livePollTimer = null;

modeSelect.addEventListener('change', updateModeButtons);
fetchButton.addEventListener('click', fetchExistingMessages);
startButton.addEventListener('click', startLiveCapture);
stopButton.addEventListener('click', stopLiveCapture);
clearButton.addEventListener('click', clearResults);

updateModeButtons();

function updateModeButtons() {
    const liveMode = modeSelect.value === 'LIVE_CAPTURE';
    fetchButton.classList.toggle('hidden', liveMode);
    startButton.classList.toggle('hidden', !liveMode);
    stopButton.classList.toggle('hidden', !liveMode);
}

function requestPayload() {
    return {
        topic: topicInput.value.trim(),
        maxMessages: Number(maxMessagesInput.value || 100)
    };
}

function validatePayload(payload) {
    if (!payload.topic) {
        throw new Error('Topic is required.');
    }
    if (!payload.maxMessages || payload.maxMessages < 1) {
        throw new Error('Max Messages must be greater than zero.');
    }
}

async function fetchExistingMessages() {
    try {
        setBusy(true, 'Fetching existing messages...');
        const payload = requestPayload();
        validatePayload(payload);
        const response = await postJson('/api/browser/fetch', payload);
        renderMessages(response.messages || []);
        setStatus(`Fetched ${response.count || 0} message(s).`);
    } catch (error) {
        setStatus(error.message, true);
    } finally {
        setBusy(false);
    }
}

async function startLiveCapture() {
    try {
        setBusy(true, 'Starting live capture...');
        clearResults();
        const payload = requestPayload();
        validatePayload(payload);
        await postJson('/api/browser/live/start', payload);
        setStatus('Live capture started. Produce a Kafka event now.');
        startPollingLiveMessages();
    } catch (error) {
        setStatus(error.message, true);
    } finally {
        setBusy(false);
    }
}

async function stopLiveCapture() {
    try {
        setBusy(true, 'Stopping live capture...');
        stopPollingLiveMessages();
        const response = await postJson('/api/browser/live/stop', {});
        renderMessages(response.messages || []);
        setStatus('Live capture stopped.');
    } catch (error) {
        setStatus(error.message, true);
    } finally {
        setBusy(false);
    }
}

function startPollingLiveMessages() {
    stopPollingLiveMessages();
    livePollTimer = setInterval(loadLiveMessages, 1000);
    loadLiveMessages();
}

function stopPollingLiveMessages() {
    if (livePollTimer) {
        clearInterval(livePollTimer);
        livePollTimer = null;
    }
}

async function loadLiveMessages() {
    try {
        const response = await fetch('/api/browser/live/messages');
        const body = await parseResponse(response);
        renderMessages(body.messages || []);
        if (!body.running) {
            stopPollingLiveMessages();
            setStatus(`Live capture stopped. Captured ${body.count || 0} message(s).`);
        } else {
            setStatus(`Live capture running. Captured ${body.count || 0} message(s).`);
        }
    } catch (error) {
        stopPollingLiveMessages();
        setStatus(error.message, true);
    }
}

async function postJson(url, payload) {
    const response = await fetch(url, {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(payload)
    });
    return parseResponse(response);
}

async function parseResponse(response) {
    const body = await response.json().catch(() => ({}));
    if (!response.ok) {
        throw new Error(body.message || `Request failed with HTTP ${response.status}`);
    }
    return body;
}

function renderMessages(messages) {
    countBadge.textContent = `${messages.length} message${messages.length === 1 ? '' : 's'}`;
    if (!messages.length) {
        resultsBox.className = 'results empty';
        resultsBox.textContent = 'No messages loaded.';
        return;
    }

    resultsBox.className = 'results';
    resultsBox.innerHTML = '';
    messages.forEach((message, index) => {
        const article = document.createElement('article');
        article.className = 'message';
        article.innerHTML = `
            <div class="message-meta">
                <strong>#${index + 1}</strong>
                <span>Partition: ${escapeHtml(String(message.partition))}</span>
                <span>Offset: ${escapeHtml(String(message.offset))}</span>
                <span>Key: ${escapeHtml(message.key ?? '')}</span>
            </div>
            <pre>${escapeHtml(formatValue(message.value))}</pre>
        `;
        resultsBox.appendChild(article);
    });
}

function formatValue(value) {
    if (value === null || value === undefined) {
        return '';
    }
    try {
        return JSON.stringify(JSON.parse(value), null, 2);
    } catch {
        return String(value);
    }
}

function clearResults() {
    renderMessages([]);
    setStatus('Ready.');
}

function setBusy(busy, message) {
    fetchButton.disabled = busy;
    startButton.disabled = busy;
    stopButton.disabled = busy;
    if (message) {
        setStatus(message);
    }
}

function setStatus(message, isError = false) {
    statusBox.textContent = message;
    statusBox.style.color = isError ? '#b42318' : '#60708a';
}

function escapeHtml(value) {
    return String(value)
        .replaceAll('&', '&amp;')
        .replaceAll('<', '&lt;')
        .replaceAll('>', '&gt;')
        .replaceAll('"', '&quot;')
        .replaceAll("'", '&#039;');
}
