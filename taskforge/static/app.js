const $ = (selector) => document.querySelector(selector);
const state = { jobs: [], runs: [], selectedRun: null, explanations: {}, token: sessionStorage.getItem('taskforge-token') || '' };

function escapeHtml(value) {
  return String(value ?? '').replace(/[&<>"']/g, char => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[char]));
}

async function api(path, options = {}) {
  const response = await fetch(path, {
    ...options,
    headers: {
      'Content-Type': 'application/json',
      ...(state.token ? { Authorization: `Bearer ${state.token}` } : {}),
      ...(options.headers || {})
    }
  });
  if (response.status === 401) {
    $('#token-dialog').showModal();
    throw new Error('Enter the admin token to continue.');
  }
  const data = await response.json().catch(() => ({}));
  if (!response.ok) {
    const detail = data.detail;
    throw new Error(typeof detail === 'string' ? detail : (Array.isArray(detail) ? detail.map(x => x.msg).join('; ') : `Request failed (${response.status})`));
  }
  return data;
}

function toast(message, error = false) {
  const el = $('#toast');
  el.textContent = message;
  el.className = `show${error ? ' error' : ''}`;
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => el.className = '', 4000);
}

function dateLabel(value) {
  if (!value) return '—';
  return new Date(value).toLocaleString(undefined, { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' });
}

function statusBadge(status) {
  return `<span class="badge ${escapeHtml(status)}">${escapeHtml(status)}</span>`;
}

function jobIcon(kind) { return { demo: '⚡', report: '▥', webhook: '↗' }[kind] || '▤'; }
function jobKind(kind) { return { demo: 'Demo task', report: 'Run report', webhook: 'Webhook delivery' }[kind] || kind; }
function scheduleLabel(job) {
  if (job.schedule === 'cron') return `${job.cron} (${job.timezone})`;
  if (job.schedule === 'interval') return `Every ${job.interval_seconds}s`;
  if (job.schedule === 'once') return 'One time';
  return 'Manual';
}

function renderJobs() {
  $('#job-count').textContent = state.jobs.length;
  $('#jobs-list').innerHTML = state.jobs.length ? state.jobs.map(job => `
    <div class="table-row jobs-grid">
      <div class="item-name"><span class="item-icon">${jobIcon(job.kind)}</span><span><strong>${escapeHtml(job.name)}</strong><small>${escapeHtml(jobKind(job.kind))} · ${escapeHtml(job.id.slice(0, 8))}</small></span></div>
      <div class="secondary-text">${escapeHtml(scheduleLabel(job))}</div>
      <div class="secondary-text">${job.next_run_at ? dateLabel(job.next_run_at) : '—'}</div>
      <div>${statusBadge(job.enabled ? 'enabled' : 'paused')}</div>
      <div class="row-actions"><button class="mini-button" data-action="run" data-id="${job.id}" title="Run now">▶ Run</button><button class="mini-button" data-action="toggle" data-id="${job.id}" title="${job.enabled ? 'Pause schedule' : 'Resume schedule'}">${job.enabled ? 'Ⅱ' : '▶'}</button></div>
    </div>`).join('') : `<div class="empty"><strong>No jobs yet</strong>Create your first workflow to start tracking reliable work.</div>`;
}

function renderRuns() {
  const filter = $('#run-filter').value;
  const runs = state.runs.filter(run => filter === 'all' || run.status === filter);
  $('#run-count').textContent = state.runs.length;
  $('#runs-list').innerHTML = runs.length ? runs.map(run => `
    <div class="table-row runs-grid">
      <div class="item-name"><span class="item-icon">${jobIcon(run.job_kind)}</span><span><strong>${escapeHtml(run.job_name)}</strong><small>${escapeHtml(run.id.slice(0, 8))} · ${escapeHtml(run.source)} · ${escapeHtml(run.priority)} priority</small></span></div>
      <div>${statusBadge(run.status)}</div>
      <div class="secondary-text">${run.attempt_count}</div>
      <div class="secondary-text">${dateLabel(run.started_at || run.created_at)}</div>
      <div class="row-actions"><button class="mini-button" data-action="details" data-id="${run.id}">Details →</button></div>
    </div>`).join('') : `<div class="empty"><strong>No matching runs</strong>Run a job to see its execution history here.</div>`;
}

async function refresh() {
  try {
    const [overview, jobs, runs, workers] = await Promise.all([api('/api/overview'), api('/api/jobs'), api('/api/runs'), api('/api/workers')]);
    state.jobs = jobs;
    state.runs = runs;
    $('#metric-jobs').textContent = overview.jobs;
    $('#metric-queued').textContent = overview.runs.queued + overview.runs.running;
    $('#metric-success').textContent = overview.runs.succeeded;
    $('#metric-failed').textContent = overview.runs.failed;
    $('#worker-count').textContent = overview.workers_alive;
    $('#workers-list').innerHTML = workers.length ? workers.map(worker => `<div class="table-row"><strong>${escapeHtml(worker.worker_id)}</strong> · ${worker.alive ? 'Online' : 'Offline'} · ${worker.current_run ? `Run ${escapeHtml(worker.current_run.slice(0, 8))}` : 'Idle'} · Last seen ${dateLabel(worker.seen_at)}</div>`).join('') : '<div class="empty">No workers connected</div>';
    renderJobs();
    renderRuns();
    if (state.selectedRun && $('#run-dialog').open) await showRun(state.selectedRun, false);
  } catch (error) {
    if (!$('#token-dialog').open) toast(error.message, true);
  }
}

function updateForm() {
  const kind = $('#kind').value;
  const schedule = $('#schedule').value;
  $('#demo-fields').hidden = kind !== 'demo';
  $('#webhook-fields').hidden = kind !== 'webhook';
  $('#once-fields').hidden = schedule !== 'once';
  $('#interval-fields').hidden = schedule !== 'interval';
  $('#cron-fields').hidden = schedule !== 'cron';
}

function openJob() {
  $('#job-form').reset();
  updateForm();
  $('#job-dialog').showModal();
}

async function submitJob(event) {
  event.preventDefault();
  const data = new FormData(event.currentTarget);
  const kind = data.get('kind');
  const schedule = data.get('schedule');
  let payload = {};
  if (kind === 'demo') payload = { delay_seconds: Number(data.get('delay_seconds')), fail_first_attempts: Number(data.get('fail_first_attempts')), message: 'Task completed successfully' };
  if (kind === 'webhook') {
    try { payload = { url: data.get('url'), body: JSON.parse(data.get('body') || '{}') }; }
    catch { toast('Webhook body must be valid JSON.', true); return; }
  }
  const body = { name: data.get('name').trim(), kind, payload, schedule,
    max_attempts: Number(data.get('max_attempts')), priority: data.get('priority') };
  if (schedule === 'interval') body.interval_seconds = Number(data.get('interval_seconds'));
  if (schedule === 'cron') { body.cron = data.get('cron'); body.timezone = data.get('timezone'); }
  if (schedule === 'once') {
    if (!data.get('run_at')) { toast('Choose a date and time for this job.', true); return; }
    body.run_at = new Date(data.get('run_at')).toISOString();
  }
  try {
    await api('/api/jobs', { method: 'POST', body: JSON.stringify(body) });
    $('#job-dialog').close();
    toast('Job created. Run it now or wait for its schedule.');
    await refresh();
  } catch (error) { toast(error.message, true); }
}

async function showRun(id, open = true) {
  const run = await api(`/api/runs/${id}`);
  state.selectedRun = id;
  $('#detail-title').textContent = run.job_name;
  const attempts = run.attempts.map(attempt => `<div class="attempt"><span class="attempt-num">${attempt.number}</span><div><strong>${escapeHtml(attempt.status)} · ${dateLabel(attempt.started_at)}</strong>${attempt.error ? `<p>${escapeHtml(attempt.error)}</p>` : ''}</div></div>`).join('');
  const result = run.result ? `<div class="detail-section"><h3>Result</h3><p>${escapeHtml(run.result.message || JSON.stringify(run.result))}</p>${run.result.csv ? `<button class="mini-button" data-action="download" data-id="${run.id}">↓ Download CSV</button>` : ''}</div>` : '';
  $('#run-detail').innerHTML = `
    <div class="detail-meta"><div><small>Status</small>${statusBadge(run.status)}</div><div><small>Run ID</small><strong>${escapeHtml(run.id)}</strong></div><div><small>Started</small><strong>${dateLabel(run.started_at)}</strong></div><div><small>Finished</small><strong>${dateLabel(run.finished_at)}</strong></div></div>
    ${run.error ? `<div class="detail-section"><h3>Latest error</h3><div class="error-box">${escapeHtml(run.error)}</div></div>` : ''}
    <div class="detail-section"><h3>Attempts (${run.attempts.length})</h3>${attempts || '<p>No attempts yet. The worker will pick up this run shortly.</p>'}</div>
    ${result}
    ${run.status === 'failed' ? `<div class="detail-section"><h3>Recover this run</h3><div class="detail-actions"><button class="button primary" data-action="retry" data-id="${run.id}">↻ Retry as new run</button><button class="button subtle" data-action="explain" data-id="${run.id}">✦ Explain failure with AI</button></div><p class="ai-disclosure">AI sends a redacted error and attempt summary to the configured provider when you click. It does not retry jobs or change settings.</p><div id="ai-result">${state.explanations[run.id] ? `<div class="ai-note">${escapeHtml(state.explanations[run.id])}</div>` : ''}</div></div>` : ''}`;
  if (open && !$('#run-dialog').open) $('#run-dialog').showModal();
}

async function handleAction(event) {
  const button = event.target.closest('[data-action]');
  if (!button) return;
  const { action, id } = button.dataset;
  try {
    if (action === 'run') { await api(`/api/jobs/${id}/run`, { method: 'POST' }); toast('Run queued.'); await refresh(); }
    if (action === 'toggle') { await api(`/api/jobs/${id}/toggle`, { method: 'POST' }); await refresh(); }
    if (action === 'details') await showRun(id);
    if (action === 'retry') { await api(`/api/runs/${id}/retry`, { method: 'POST' }); $('#run-dialog').close(); toast('New retry run queued.'); await refresh(); }
    if (action === 'explain') {
      const target = $('#ai-result');
      target.innerHTML = '<div class="ai-note">Analyzing the run…</div>';
      const result = await api(`/api/runs/${id}/explain`, { method: 'POST' });
      state.explanations[id] = result.explanation;
      target.innerHTML = `<div class="ai-note">${escapeHtml(result.explanation)}</div>`;
    }
    if (action === 'download') {
      const run = await api(`/api/runs/${id}`);
      const blob = new Blob([run.result.csv], {type:'text/csv'});
      const anchor = document.createElement('a');
      anchor.href = URL.createObjectURL(blob);
      anchor.download = `taskforge-runs-${id.slice(0,8)}.csv`;
      anchor.click();
      URL.revokeObjectURL(anchor.href);
    }
  } catch (error) { toast(error.message, true); }
}

$('#new-job').addEventListener('click', openJob);
$('#new-job-secondary').addEventListener('click', openJob);
$('#close-job').addEventListener('click', () => $('#job-dialog').close());
$('#cancel-job').addEventListener('click', () => $('#job-dialog').close());
$('#close-run').addEventListener('click', () => { state.selectedRun = null; $('#run-dialog').close(); });
$('#job-form').addEventListener('submit', submitJob);
$('#kind').addEventListener('change', updateForm);
$('#schedule').addEventListener('change', updateForm);
$('#run-filter').addEventListener('change', renderRuns);
document.addEventListener('click', handleAction);
$('#token-form').addEventListener('submit', async event => {
  event.preventDefault();
  state.token = new FormData(event.currentTarget).get('token');
  sessionStorage.setItem('taskforge-token', state.token);
  $('#token-dialog').close();
  await refresh();
});
refresh();
setInterval(refresh, 3000);
