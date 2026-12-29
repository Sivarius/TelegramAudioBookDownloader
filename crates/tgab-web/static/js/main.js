import { byId, escapeHtml } from './utils.js';
import { applyStatusPayload, updateRunButtons } from './status.js';

/* ─── toast ─────────────────────────────────────────────────────────── */
let toastTimer = null;
function showToast(text) {
  const toast = byId('toast');
  const label = byId('toast-text');
  if (!toast || !label) return;
  label.textContent = text;
  toast.classList.add('show');
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => toast.classList.remove('show'), 2400);
}

/* ─── form actions (server-rendered HTML swap) ──────────────────────── */
async function runFormAction(action) {
  const form = document.querySelector('form');
  if (!form) return;

  // URL-encoded body keeps the handler contract identical to the legacy form.
  const formData = new FormData(form);
  const params = new URLSearchParams();
  for (const [key, value] of formData.entries()) {
    params.append(key, value);
  }

  try {
    const response = await fetch(action, {
      method: 'POST',
      body: params,
      cache: 'no-store',
      headers: {
        'X-Requested-With': 'fetch',
        'Content-Type': 'application/x-www-form-urlencoded;charset=UTF-8',
      },
    });

    const contentType = String(response.headers.get('content-type') || '').toLowerCase();
    const text = await response.text();

    if (!contentType.includes('text/html')) {
      const target = byId('result-message');
      if (target) target.textContent = text || '';
      showResultToast(text || '');
      return;
    }

    const doc = new DOMParser().parseFromString(text, 'text/html');

    const srcMsg = doc.querySelector('#result-message');
    const tgtBanner = byId('result-banner');
    const tgtMsg = byId('result-message');
    if (srcMsg && tgtMsg) {
      tgtMsg.innerHTML = srcMsg.innerHTML;
      if (tgtBanner) {
        tgtBanner.classList.toggle('show', !!srcMsg.innerHTML.trim());
      }
      showResultToast(srcMsg.textContent || '');
    }

    ['need-code-hint', 'need-password-hint'].forEach((id) => {
      const src = doc.querySelector(`#${id}`);
      const tgt = byId(id);
      if (src && tgt) {
        tgt.innerHTML = src.innerHTML;
        const banner = tgt.closest('.hint-banner') || tgt;
        if (banner.classList.contains('hint-banner')) {
          banner.classList.toggle('show', !!src.innerHTML.trim());
        }
      }
    });

    const previewMap = [
      ['#preview-table-body', 'preview-table-body'],
      ['#remote-preview-table-body', 'remote-preview-table-body'],
      ['#remote-preview-meta', 'remote-preview-meta'],
    ];
    previewMap.forEach(([srcSelector, targetId]) => {
      const src = doc.querySelector(srcSelector);
      const target = byId(targetId);
      if (src && target) target.innerHTML = src.innerHTML;
    });

    // Server may echo the channel status fields back.
    const srcUpdated = doc.querySelector('#status-updated');
    const tgtUpdated = byId('status-updated');
    if (srcUpdated && tgtUpdated) tgtUpdated.textContent = srcUpdated.textContent;

    refreshPreviewAfterAction();
    await refreshDebugLogs();
  } catch (error) {
    const target = byId('result-message');
    if (target) target.textContent = `Результат: ошибка запроса (${error})`;
    showToast(`Ошибка запроса: ${error}`);
  }
}

function showResultToast(text) {
  const clean = String(text || '').trim();
  if (clean) showToast(clean);
}

function submitControlAction(action) {
  const form = document.querySelector('form');
  if (!form) return;
  form.setAttribute('action', action);
  runFormAction(action);
}

/* ─── theme & tabs ──────────────────────────────────────────────────── */
function applyTheme(theme) {
  document.documentElement.setAttribute('data-theme', theme);
  const button = byId('theme-toggle');
  if (button) {
    const label = theme === 'dark' ? 'Светлая тема' : 'Тёмная тема';
    const tip = button.querySelector('.tip');
    if (tip) tip.textContent = label;
    button.title = label;
  }
}

function activateTab(tabId) {
  document.querySelectorAll('.tab-panel').forEach((element) => element.classList.remove('active'));
  document.querySelectorAll('.tab-btn').forEach((element) => element.classList.remove('active'));

  const panel = byId(tabId);
  const button = document.querySelector(`.tab-btn[data-tab-target="${tabId}"]`);
  if (panel) panel.classList.add('active');
  if (button) button.classList.add('active');
}

function bindRevealToggle(toggleId, selector) {
  const toggle = byId(toggleId);
  if (!toggle) return;

  const apply = () => {
    document.querySelectorAll(selector).forEach((input) => {
      input.type = toggle.checked ? 'text' : 'password';
    });
  };

  toggle.addEventListener('change', apply);
  apply();
}

function toggleProxyFields() {
  const type = (byId('proxy_type')?.value || 'none').toLowerCase();
  const mtGroup = byId('mtproxy-group');
  const netGroup = byId('netproxy-group');
  if (mtGroup) mtGroup.classList.toggle('hidden', type !== 'mtproxy');
  if (netGroup) netGroup.classList.toggle('hidden', type !== 'socks5' && type !== 'http');
}

/* ─── saved channels sidebar ────────────────────────────────────────── */
let channelItems = [];
let selectedChannelRef = '';

const CHANNEL_PREFS = [
  ['check_new', 'Проверять новые главы'],
  ['auto_download', 'Автозагрузка'],
  ['auto_sftp', 'Автозагрузка на SFTP'],
  ['auto_ftps', 'Автозагрузка на FTPS'],
  ['cleanup_local', 'Очищать локальное после выгрузки'],
];

function channelStatusClass(item) {
  if (item.last_error) return 'bad';
  if (!item.check_new) return 'off';
  return 'ok';
}

function channelBadge(item) {
  if (item.last_error) return '<span class="ch-new err">ошибка</span>';
  if (item.has_new_audio) return '<span class="ch-new">новые</span>';
  if (!item.check_new) return '<span class="ch-new mute">пауза</span>';
  return '<span class="ch-new mute">0</span>';
}

function renderChannelList() {
  const list = byId('channel-menu-list');
  const count = byId('channel-count');
  if (!list) return;
  if (count) count.textContent = String(channelItems.length);

  if (!channelItems.length) {
    list.innerHTML = '<div class="ch-empty">Нет сохранённых каналов. Укажите CHANNEL_ID и запустите проверку/предпросмотр.</div>';
    return;
  }

  list.innerHTML = channelItems.map((item) => {
    const ref = item.channel_ref || '';
    const title = item.channel_title || ref || 'канал';
    const letter = (title.trim()[0] || '#').toUpperCase();
    const on = ref === selectedChannelRef ? ' on' : '';
    const dot = channelStatusClass(item);
    return `
      <button type="button" class="ch-item${on}" data-channel-ref="${escapeHtml(ref)}">
        <span class="ch-av">${escapeHtml(letter)}</span>
        <span class="ch-main">
          <span class="ch-title">${escapeHtml(title)}</span>
          <span class="ch-ref">${escapeHtml(ref)}</span>
        </span>
        <span class="ch-side"><span class="dot ${dot === 'ok' ? '' : dot}"></span>${channelBadge(item)}</span>
      </button>`;
  }).join('');

  list.querySelectorAll('.ch-item').forEach((button) => {
    button.addEventListener('click', () => {
      const item = channelItems.find((entry) => entry.channel_ref === button.dataset.channelRef);
      if (item) selectChannel(item);
    });
  });
}

function renderChannelPrefs(item) {
  const box = byId('channel-prefs');
  if (!box) return;
  if (!item) {
    box.innerHTML = '<div class="small-note">Выберите сохранённый канал слева, чтобы менять его флаги мониторинга.</div>';
    return;
  }

  const rows = CHANNEL_PREFS.map(([key, label]) => `
    <div class="sw-row">
      <span>${escapeHtml(label)}</span>
      <label class="sw"><input type="checkbox" data-channel-pref="${key}" ${item[key] ? 'checked' : ''}><span class="tr"></span></label>
    </div>`).join('');

  box.innerHTML = `
    <div class="ch-prefs">
      ${rows}
      <div class="actions-inline">
        <button type="button" class="btn sm primary" id="channel-prefs-save">Сохранить настройки канала</button>
        <button type="button" class="btn sm danger" id="channel-prefs-delete">Удалить канал</button>
      </div>
    </div>`;

  byId('channel-prefs-save')?.addEventListener('click', async () => {
    const form = document.querySelector('form');
    if (!form) return;
    const data = new FormData(form);
    data.set('channel_ref', item.channel_ref || '');
    data.set('channel_id', String(item.channel_id || 0));
    data.set('channel_title', item.channel_title || '');
    CHANNEL_PREFS.forEach(([key]) => {
      const input = box.querySelector(`input[data-channel-pref="${key}"]`);
      data.set(key, input && input.checked ? '1' : '0');
    });
    try {
      const response = await fetch('/channels_preferences_update', { method: 'POST', body: data });
      const result = await response.json();
      setChannelStatusText(result.message || '');
      showToast(result.message || 'Настройки канала сохранены.');
      await loadChannelMenu(false);
    } catch (error) {
      showToast(`Ошибка сохранения канала: ${error}`);
    }
  });

  byId('channel-prefs-delete')?.addEventListener('click', async () => {
    if (!window.confirm(`Удалить канал ${item.channel_ref} из сохранённых?`)) return;
    const data = new FormData();
    data.set('channel_ref', item.channel_ref || '');
    try {
      const response = await fetch('/channels_delete', { method: 'POST', body: data });
      const result = await response.json();
      setChannelStatusText(result.message || '');
      showToast(result.message || 'Канал удалён.');
      if (selectedChannelRef === item.channel_ref) selectedChannelRef = '';
      await loadChannelMenu(false);
    } catch (error) {
      showToast(`Ошибка удаления канала: ${error}`);
    }
  });
}

function setChannelStatusText(text) {
  const status = byId('channel-menu-status');
  if (status && text) status.textContent = text;
}

function selectChannel(item, announce = true) {
  selectedChannelRef = item.channel_ref || '';

  const channelInput = byId('channel_id');
  if (channelInput) channelInput.value = selectedChannelRef;

  const crumb = byId('channel-crumb');
  if (crumb) crumb.textContent = selectedChannelRef;
  const titlePill = byId('channel-title-pill');
  if (titlePill) titlePill.textContent = `${item.channel_title || selectedChannelRef} · ${item.status || 'канал'}`;

  const name = byId('set-name');
  if (name) name.textContent = item.channel_title || selectedChannelRef;
  const ref = byId('set-ref');
  if (ref) ref.textContent = `${selectedChannelRef} · ${item.channel_id || 0}`;
  const checked = byId('set-checked');
  if (checked) checked.textContent = item.last_checked_at || 'никогда';
  const lastFile = byId('set-lastfile');
  if (lastFile) lastFile.textContent = item.last_file_path || '—';
  const lastMsg = byId('set-lastmsg');
  if (lastMsg) lastMsg.textContent = String(item.last_message_id || 0);
  const avatar = byId('set-av');
  if (avatar) avatar.textContent = ((item.channel_title || selectedChannelRef || '#').trim()[0] || '#').toUpperCase();

  const cleanupSftp = byId('cleanup_local_after_sftp');
  const cleanupFtps = byId('cleanup_local_after_ftps');
  if (cleanupSftp) cleanupSftp.checked = !!item.cleanup_local;
  if (cleanupFtps) cleanupFtps.checked = !!item.cleanup_local;

  const statusFile = byId('status-file');
  if (statusFile) statusFile.textContent = `Последний файл: ${item.last_file_path || ''}`;
  const statusCurrent = byId('status-current');
  if (statusCurrent) statusCurrent.textContent = `Текущий message_id: ${item.last_message_id || ''}`;

  renderChannelPrefs(item);
  renderChannelList();
  if (announce) showToast(`Канал: ${item.channel_title || selectedChannelRef}`);
}

async function loadChannelMenu(refresh = false) {
  const form = document.querySelector('form');
  const status = byId('channel-menu-status');
  const list = byId('channel-menu-list');
  if (!form || !status || !list) return;

  const data = new FormData(form);
  data.set('refresh', refresh ? '1' : '0');
  status.textContent = refresh ? 'Проверка каналов…' : 'Чтение кэша каналов…';

  try {
    const response = await fetch('/channels_status', { method: 'POST', body: data });
    const payload = await response.json();
    channelItems = Array.isArray(payload.items) ? payload.items : [];
    status.textContent = payload.message || '';

    if (!selectedChannelRef) {
      const match = channelItems.find((item) => item.channel_ref === (byId('channel_id')?.value || '').trim());
      if (match) selectChannel(match, false);
      else if (channelItems.length) selectChannel(channelItems[0], false);
      else renderChannelPrefs(null);
    } else {
      const match = channelItems.find((item) => item.channel_ref === selectedChannelRef);
      if (match) {
        const name = byId('set-name');
        if (name) name.textContent = match.channel_title || selectedChannelRef;
      }
    }
    renderChannelList();
  } catch (error) {
    status.textContent = `Ошибка загрузки списка: ${error}`;
    channelItems = [];
    renderChannelList();
  }
}

/* ─── QR login ──────────────────────────────────────────────────────── */
let qrPollTimer = null;
let qrCountdownTimer = null;
let qrSeconds = 0;

function setQrStatus(text, tone) {
  const box = byId('qr-status');
  const label = byId('qr-status-text');
  if (box) box.className = `qr-state ${tone || 'warn'}`;
  if (label) label.textContent = text;
  const dot = box?.querySelector('.dot');
  if (dot) dot.className = `dot ${tone === 'ok' ? '' : tone === 'bad' ? 'bad' : tone === 'warn' ? 'warn' : ''}`;
}

function setAuthView(authorized, user) {
  const authOk = byId('auth-ok');
  const qrFlow = byId('qr-flow');
  if (authOk) authOk.classList.toggle('hidden', !authorized);
  if (qrFlow) qrFlow.classList.toggle('hidden', authorized);
  if (authorized) {
    const who = byId('auth-user');
    if (who) {
      const username = user && user.username ? `@${user.username}` : 'вход выполнен';
      const idPart = user && user.user_id ? ` · id ${user.user_id}` : '';
      who.textContent = `${username}${idPart}`;
    }
  } else {
    const box = byId('qr-box');
    if (box) box.innerHTML = '';
    const timer = byId('qr-timer');
    if (timer) timer.textContent = '';
    const twofa = byId('qr-2fa');
    if (twofa) twofa.classList.add('hidden');
    setQrStatus('Вход не выполнен', 'warn');
  }
}

function stopQrTimers() {
  clearInterval(qrPollTimer);
  clearInterval(qrCountdownTimer);
  qrPollTimer = null;
  qrCountdownTimer = null;
}

function startQrCountdown() {
  clearInterval(qrCountdownTimer);
  qrSeconds = 60;
  const timer = byId('qr-timer');
  const tick = () => {
    if (timer) timer.textContent = qrSeconds > 0 ? `Код действует 0:${String(qrSeconds).padStart(2, '0')}` : 'Код истёк — обновите QR';
    if (qrSeconds <= 0) {
      clearInterval(qrCountdownTimer);
      qrCountdownTimer = null;
      clearInterval(qrPollTimer);
      qrPollTimer = null;
      setQrStatus('Код истёк', 'bad');
      return;
    }
    qrSeconds -= 1;
  };
  tick();
  qrCountdownTimer = setInterval(tick, 1000);
}

function handleQrPayload(payload) {
  if (!payload) return;
  if (payload.svg) {
    const box = byId('qr-box');
    if (box) box.innerHTML = payload.svg;
  }
  const status = payload.status;
  if (status === 'waiting' || status === 'token') {
    setQrStatus('Ожидание сканирования…', 'warn');
    const box = byId('qr-box');
    const empty = box && !box.querySelector('svg');
    if (empty && payload.url && window.QRCode) {
      // no-op: the server renders the QR SVG itself
    }
    if (!qrCountdownTimer) startQrCountdown();
    return;
  }
  if (status === 'migrated') {
    setQrStatus(`Переезд на DC ${payload.dc_id || '?'}…`, 'warn');
    return;
  }
  if (status === 'needs_2fa') {
    setQrStatus('Требуется пароль 2FA', 'warn');
    byId('qr-2fa')?.classList.remove('hidden');
    return;
  }
  if (status === 'authorized') {
    stopQrTimers();
    setAuthView(true, { username: payload.username, user_id: payload.user_id });
    showToast('Вход выполнен: сессия активна');
    return;
  }
  if (payload.error) {
    setQrStatus(String(payload.error), 'bad');
    stopQrTimers();
  }
}

async function pollQrOnce() {
  try {
    const response = await fetch('/api/v1/auth/qr/poll', { method: 'POST', cache: 'no-store' });
    const payload = await response.json().catch(() => ({}));
    if (!response.ok) {
      handleQrPayload(payload);
      return;
    }
    handleQrPayload(payload);
  } catch (error) {
    setQrStatus(`Ошибка опроса: ${error}`, 'bad');
  }
}

async function startQrFlow() {
  stopQrTimers();
  setQrStatus('Запрос QR-кода…', 'warn');
  const twofa = byId('qr-2fa');
  if (twofa) twofa.classList.add('hidden');
  try {
    const response = await fetch('/api/v1/auth/qr/start', { method: 'POST', cache: 'no-store' });
    const payload = await response.json().catch(() => ({}));
    if (!response.ok) {
      setQrStatus(payload.error || `Ошибка запуска QR (${response.status})`, 'bad');
      return;
    }
    startQrCountdown();
    handleQrPayload(payload);
    qrPollTimer = setInterval(pollQrOnce, 2000);
  } catch (error) {
    setQrStatus(`Ошибка запуска QR: ${error}`, 'bad');
  }
}

async function loadAuthStatus() {
  try {
    const response = await fetch('/api/v1/auth/status', { cache: 'no-store' });
    const payload = await response.json().catch(() => ({}));
    setAuthView(!!payload.authorized, payload.user || null);
  } catch {
    setAuthView(false, null);
  }
}

function bindQrActions() {
  byId('qr-start-btn')?.addEventListener('click', startQrFlow);
  byId('qr-refresh-btn')?.addEventListener('click', startQrFlow);
  byId('relogin-btn')?.addEventListener('click', () => {
    setAuthView(false, null);
    startQrFlow();
  });
  byId('qr-password-btn')?.addEventListener('click', submitQrPassword);
  byId('qr-password-input')?.addEventListener('keydown', (event) => {
    if (event.key === 'Enter') submitQrPassword();
  });
}

async function submitQrPassword() {
  const input = byId('qr-password-input');
  const password = input ? input.value : '';
  if (!password) {
    setQrStatus('Введите пароль 2FA', 'bad');
    return;
  }
  try {
    const response = await fetch('/api/v1/auth/qr/password', {
      method: 'POST',
      cache: 'no-store',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ password }),
    });
    const payload = await response.json().catch(() => ({}));
    if (!response.ok) {
      setQrStatus(payload.error || 'Пароль отклонён', 'bad');
      return;
    }
    if (input) input.value = '';
    handleQrPayload(payload);
  } catch (error) {
    setQrStatus(`Ошибка входа: ${error}`, 'bad');
  }
}

/* ─── debug log ─────────────────────────────────────────────────────── */
async function refreshDebugLogs() {
  const toggle = byId('debug-toggle');
  const box = byId('debug-box');
  const pre = byId('debug-log');
  if (!toggle || !box || !pre) return;

  if (!toggle.checked) {
    box.classList.remove('show');
    return;
  }

  box.classList.add('show');
  try {
    const response = await fetch('/debug_logs', { cache: 'no-store' });
    if (!response.ok) return;

    const data = await response.json();
    const nextText = (data.lines || []).join('\n') || 'No logs yet.';
    const autoScroll = byId('debug-autoscroll') ? !!byId('debug-autoscroll').checked : true;
    const prevScrollTop = pre.scrollTop;

    pre.textContent = nextText;

    if (autoScroll) {
      pre.scrollTop = pre.scrollHeight;
    } else {
      const maxScroll = Math.max(0, pre.scrollHeight - pre.clientHeight);
      pre.scrollTop = Math.min(prevScrollTop, maxScroll);
    }
  } catch {
    // ignore debug polling errors
  }
}

function applyDebugColumnsVisibility(enabled) {
  document.body.classList.toggle('debug-mode', !!enabled);
}

async function applyDownloadNewRange(enabled) {
  const fromInput = byId('from_index');
  const toInput = byId('to_index');
  const form = document.querySelector('form');
  const status = byId('channel-menu-status');
  const result = byId('result-message');
  if (!fromInput || !toInput || !form) return;

  if (!enabled) {
    fromInput.disabled = false;
    toInput.disabled = false;
    return;
  }

  const data = new FormData(form);
  fromInput.disabled = false;
  toInput.disabled = false;
  try {
    const response = await fetch('/suggest_new_range', { method: 'POST', body: data });
    const payload = await response.json().catch(() => ({}));
    if (!payload || !payload.ok) {
      if (status && payload?.message) status.textContent = payload.message;
      if (result && payload?.message) result.textContent = `Результат: ${payload.message}`;
      return;
    }

    fromInput.value = payload.from_index || '';
    toInput.value = payload.to_index || '';
    if (status && payload.message) status.textContent = payload.message;
    if (result && payload.message) result.textContent = `Результат: ${payload.message}`;
    if (payload.message) showToast(payload.message);
    fromInput.disabled = true;
    toInput.disabled = true;
  } catch {
    if (result) result.textContent = 'Результат: не удалось получить диапазон новых глав.';
  }
}

/* ─── SSE status stream ─────────────────────────────────────────────── */
function connectStatusStream() {
  if (!window.EventSource) return;

  // v2 SSE endpoint: named `state`, `progress` and `log` events.
  const eventSource = new EventSource('/api/v1/events');

  const handleStateEvent = (event) => {
    try {
      const payload = JSON.parse(event.data || '{}');
      applyStatusPayload(payload);
    } catch {
      // ignore malformed payload
    }
  };

  eventSource.addEventListener('state', handleStateEvent);
  eventSource.onmessage = handleStateEvent;
}

/* ─── primary actions ───────────────────────────────────────────────── */
function toggleDownloadRun() {
  return (async () => {
    try {
      const response = await fetch('/status', { cache: 'no-store' });
      const state = await response.json();
      const running = !!state.running;
      const mode = String(state.mode || 'idle');

      if (running && mode === 'download') {
        submitControlAction('/stop_download');
        return;
      }
      submitControlAction('/start');
    } catch {
      submitControlAction('/start');
    }
  })();
}

function bindPrimaryActions() {
  byId('download-toggle-btn')?.addEventListener('click', toggleDownloadRun);
  byId('form-download-btn')?.addEventListener('click', toggleDownloadRun);
  // #upload-toggle-btn stays disabled: the v2 upload worker runs continuously.
}

function bindFormSubmitRouting() {
  const form = document.querySelector('form');
  if (!form) return;

  let lastClickedFormAction = null;

  const actionButtons = form.querySelectorAll('button[type="submit"][formaction]');
  actionButtons.forEach((button) => {
    button.addEventListener('click', async (event) => {
      event.preventDefault();
      const action = button.getAttribute('formaction') || form.getAttribute('action') || '/authorize';
      lastClickedFormAction = action;
      await runFormAction(action);
    });
  });

  form.addEventListener('submit', async (event) => {
    event.preventDefault();
    const submitter = event.submitter;
    const action =
      (submitter && submitter.getAttribute('formaction')) ||
      lastClickedFormAction ||
      form.getAttribute('action') ||
      '/authorize';
    lastClickedFormAction = null;
    await runFormAction(action);
  });
}

/* ─── preview: table + remote catalog in one card ───────────────────── */
let previewPage = 1;
let previewPageSize = 10;
let previewFilter = 'all';
let previewView = 'channel';
let previewSearch = '';
const previewSelected = new Set();

function getPreviewRows() {
  const tbody = byId('preview-table-body');
  if (!tbody) return [];
  return Array.from(tbody.querySelectorAll('tr[data-index]'));
}

function rowMatchesPreview(row) {
  const downloaded = row.getAttribute('data-downloaded') === '1';
  if (previewFilter === 'new' && downloaded) return false;
  if (previewFilter === 'done' && !downloaded) return false;
  if (previewSearch) {
    const cells = row.querySelectorAll('td');
    const title = (cells[4]?.textContent || '').toLowerCase();
    if (!title.includes(previewSearch)) return false;
  }
  return true;
}

function bindPreviewRowSelection(rows) {
  rows.forEach((row) => {
    if (row.dataset.bound === '1') return;
    row.dataset.bound = '1';
    row.addEventListener('click', () => {
      const index = row.getAttribute('data-index') || '';
      if (previewSelected.has(index)) {
        previewSelected.delete(index);
        row.classList.remove('sel');
      } else {
        previewSelected.add(index);
        row.classList.add('sel');
      }
      updatePreviewSelection();
    });
  });
}

function updatePreviewSelection() {
  const count = byId('preview-selected-count');
  if (count) count.textContent = `выбрано ${previewSelected.size}`;
  const bulk = byId('preview-bulk-btn');
  if (bulk) bulk.disabled = previewSelected.size === 0;
}

function renderPreviewPage() {
  const rows = getPreviewRows();
  const visible = rows.filter(rowMatchesPreview);
  const totalPages = Math.max(1, Math.ceil(visible.length / previewPageSize));
  if (previewPage > totalPages) previewPage = totalPages;

  const start = (previewPage - 1) * previewPageSize;
  const end = start + previewPageSize;
  const inPage = new Set(visible.slice(start, end));

  rows.forEach((row) => {
    row.style.display = inPage.has(row) ? '' : 'none';
  });

  const info = byId('preview-page-info-bottom');
  if (info) info.textContent = `Стр. ${previewPage} из ${totalPages}`;
  const total = byId('preview-total-top');
  if (total) total.textContent = rows.length ? `${visible.length} из ${rows.length} сообщений` : '';

  const prev = byId('preview-prev-page-bottom');
  if (prev) prev.disabled = previewPage <= 1;
  const next = byId('preview-next-page-bottom');
  if (next) next.disabled = previewPage >= totalPages;
}

function refreshPreviewRows() {
  const rows = getPreviewRows();
  const existing = new Set(rows.map((row) => row.getAttribute('data-index') || ''));
  [...previewSelected].forEach((index) => {
    if (!existing.has(index)) previewSelected.delete(index);
  });
  rows.forEach((row) => row.classList.toggle('sel', previewSelected.has(row.getAttribute('data-index') || '')));
  bindPreviewRowSelection(rows);
  renderPreviewPage();
  updatePreviewSelection();
}

function refreshPreviewAfterAction() {
  previewPage = 1;
  previewSelected.clear();
  refreshPreviewRows();
  updateRemoteMeta();
}

function refreshRemoteFootCount() {
  const body = byId('remote-preview-table-body');
  const foot = byId('remote-preview-foot-count');
  if (!body || !foot) return;
  const rows = Array.from(body.querySelectorAll('tr')).filter((row) => !row.querySelector('td[colspan]'));
  foot.textContent = rows.length ? `${rows.length} записей` : 'нет данных';
}

function updateRemoteMeta() {
  refreshRemoteFootCount();
}

function setPreviewView(view) {
  previewView = view === 'remote' ? 'remote' : 'channel';
  const channel = previewView === 'channel';
  document.querySelectorAll('#preview-switch button').forEach((button) => {
    button.classList.toggle('on', button.dataset.previewView === previewView);
  });
  byId('toolbar-channel')?.classList.toggle('hidden', !channel);
  byId('toolbar-remote')?.classList.toggle('hidden', channel);
  byId('scroll-channel')?.classList.toggle('hidden', !channel);
  byId('scroll-remote')?.classList.toggle('hidden', channel);
  byId('preview-foot-channel')?.classList.toggle('hidden', !channel);
  byId('preview-foot-remote')?.classList.toggle('hidden', channel);
  const label = byId('preview-refresh-label');
  if (label) label.textContent = channel ? 'Обновить' : 'Обновить каталог';
  if (!channel) refreshRemoteFootCount();
}

function bindPreviewControls() {
  const pageSize = byId('preview-page-size');
  if (pageSize) {
    previewPageSize = Number(pageSize.value) || 10;
    pageSize.addEventListener('change', () => {
      previewPageSize = Number(pageSize.value) || 10;
      previewPage = 1;
      renderPreviewPage();
    });
  }

  const search = byId('preview-search');
  if (search) {
    search.addEventListener('input', () => {
      previewSearch = search.value.trim().toLowerCase();
      previewPage = 1;
      renderPreviewPage();
    });
  }

  document.querySelectorAll('#preview-filters button').forEach((button) => {
    button.addEventListener('click', () => {
      previewFilter = button.dataset.previewFilter || 'all';
      document.querySelectorAll('#preview-filters button').forEach((other) => {
        other.classList.toggle('on', other === button);
      });
      previewPage = 1;
      renderPreviewPage();
    });
  });

  document.querySelectorAll('#preview-switch button').forEach((button) => {
    button.addEventListener('click', () => setPreviewView(button.dataset.previewView));
  });

  byId('preview-refresh-btn')?.addEventListener('click', () => {
    if (previewView === 'remote') runFormAction('/preview_ftps');
    else runFormAction('/preview');
  });

  byId('preview-bulk-btn')?.addEventListener('click', () => {
    const indices = [...previewSelected].map(Number).filter((value) => Number.isFinite(value));
    if (!indices.length) return;
    const from = Math.min(...indices);
    const to = Math.max(...indices);
    const fromInput = byId('from_index');
    const toInput = byId('to_index');
    if (fromInput) fromInput.value = String(from);
    if (toInput) toInput.value = String(to);
    showToast(`Скачивание выбранных: с ${from} по ${to}`);
    submitControlAction('/start');
  });

  updateRemoteMeta();
  setPreviewView('channel');
}

function previewPrevPage() {
  if (previewPage > 1) {
    previewPage -= 1;
    renderPreviewPage();
  }
}

function previewNextPage() {
  const rows = getPreviewRows().filter(rowMatchesPreview);
  const totalPages = Math.max(1, Math.ceil(rows.length / previewPageSize));
  if (previewPage < totalPages) {
    previewPage += 1;
    renderPreviewPage();
  }
}

window.previewPrevPage = previewPrevPage;
window.previewNextPage = previewNextPage;

/* ─── init ──────────────────────────────────────────────────────────── */
function init() {
  const app = byId('app');
  if (app && window.matchMedia('(max-width: 1240px)').matches) {
    app.classList.remove('ch-open');
  }

  byId('theme-toggle')?.addEventListener('click', () => {
    const current = localStorage.getItem('theme') || 'dark';
    const next = current === 'dark' ? 'light' : 'dark';
    localStorage.setItem('theme', next);
    applyTheme(next);
  });
  applyTheme(localStorage.getItem('theme') || 'dark');
  updateRunButtons({ running: false, mode: 'idle' });

  document.querySelectorAll('.tab-btn').forEach((button) => {
    button.addEventListener('click', () => activateTab(button.getAttribute('data-tab-target')));
  });
  activateTab('tab-control');
  const hashTab = (location.hash || '').replace('#', '');
  if (hashTab && byId(hashTab)) activateTab(hashTab);

  byId('log-drawer-toggle')?.addEventListener('click', () => {
    const toggle = byId('debug-toggle');
    if (toggle) {
      toggle.checked = !toggle.checked;
      toggle.dispatchEvent(new Event('change'));
    }
  });

  bindRevealToggle('show-sftp-settings', '.sftp-secret');
  bindRevealToggle('show-ftps-settings', '.ftps-secret');

  byId('proxy_type')?.addEventListener('change', toggleProxyFields);
  toggleProxyFields();

  const autoscrollToggle = byId('debug-autoscroll');
  if (autoscrollToggle) {
    const saved = localStorage.getItem('debugAutoscroll');
    if (saved === '0') autoscrollToggle.checked = false;
    if (saved === '1') autoscrollToggle.checked = true;
    autoscrollToggle.addEventListener('change', () => {
      localStorage.setItem('debugAutoscroll', autoscrollToggle.checked ? '1' : '0');
    });
  }

  const useSftp = byId('use_sftp');
  const useFtps = byId('use_ftps');
  useSftp?.addEventListener('change', (event) => {
    if (event.target.checked && useFtps) useFtps.checked = false;
  });
  useFtps?.addEventListener('change', (event) => {
    if (event.target.checked && useSftp) useSftp.checked = false;
  });

  byId('channel-menu-toggle')?.addEventListener('click', () => {
    if (!app) return;
    if (window.matchMedia('(max-width: 1240px)').matches) {
      app.classList.toggle('ch-open');
    } else {
      app.classList.toggle('ch-collapsed');
      byId('channel-menu-toggle')?.classList.toggle('on', !app.classList.contains('ch-collapsed'));
    }
  });

  byId('channel-menu-refresh')?.addEventListener('click', async () => {
    await loadChannelMenu(true);
    showToast('Статусы каналов обновлены');
  });

  byId('channel-add-btn')?.addEventListener('click', () => {
    activateTab('tab-control');
    const input = byId('channel_id');
    if (input) {
      input.focus();
      input.select();
    }
    showToast('Укажите @channel в поле CHANNEL_ID и сохраните настройки');
  });

  byId('debug-toggle')?.addEventListener('change', async (event) => {
    const enabled = !!event.target.checked;
    applyDebugColumnsVisibility(enabled);
    try {
      const data = new FormData();
      data.set('enabled', enabled ? '1' : '0');
      await fetch('/debug_mode', { method: 'POST', body: data });
    } catch {
      // ignore debug mode errors
    }
    refreshDebugLogs();
  });

  byId('download_new')?.addEventListener('change', (event) => {
    applyDownloadNewRange(!!event.target.checked);
  });
  applyDownloadNewRange(!!byId('download_new')?.checked);

  bindPrimaryActions();
  bindFormSubmitRouting();
  bindPreviewControls();
  bindQrActions();
  refreshPreviewRows();

  loadChannelMenu(false);
  loadAuthStatus();

  setInterval(() => {
    if (byId('debug-toggle')?.checked) refreshDebugLogs();
  }, 2000);

  applyDebugColumnsVisibility(!!byId('debug-toggle')?.checked);
  connectStatusStream();
  refreshDebugLogs();
}

init();
