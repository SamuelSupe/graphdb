import { t } from './i18n.js';
import { settings, saveSettings, request } from './api.js';
import { e, button, field, structuredView, notice, toast } from './ui.js';

export async function connectionPage(ctx) {
  const original = { data: settings.data, admin: settings.admin, token: settings.token };
  ctx.html(`<form id="connection-form" class="connection-form form-stack"><fieldset class="connection-group"><legend>${e(t('apiConnection'))}</legend>${notice(t('connectionHint'))}<div class="form-grid">${field('dataURL', settings.data, 'text', 'required')}${field('adminURL', settings.admin, 'text', 'required')}</div>${field('token', settings.token, 'password', 'autocomplete="off"')}</fieldset><p class="hint">${e(t('credentialsHint'))}</p><div class="toolbar"><button type="submit" class="primary">${e(t('connect'))}</button>${button('forget', 'forget')}${button('apiReference', 'reference')}</div><p class="form-error" role="alert"></p></form>`);
  const form = ctx.root.querySelector('form');
  const values = () => { const fields = Object.fromEntries(new FormData(form)); return { ...settings, data: fields.dataURL.trim(), admin: fields.adminURL.trim(), token: fields.token }; };
  ctx.dirty = () => ['data', 'admin', 'token'].some(key => values()[key] !== original[key]);
  form.onsubmit = async event => {
    event.preventDefault();
    const submit = form.querySelector('[type=submit]'); submit.disabled = true;
    try {
      saveSettings(values());
      const results = await Promise.allSettled([request('data', '/v1/health', { tenantID: '' }), request('admin', '/v1/health', { tenantID: '' }), request('admin', '/v1/tenants?limit=1', { tenantID: '' })]);
      const failures = results.filter(result => result.status === 'rejected');
      ctx.dirty = () => false;
      ctx.connection(failures.length ? 'disconnected' : 'connected');
      if (failures.length) { form.querySelector('.form-error').textContent = failures.map(result => result.reason.message).join('\n'); toast(t('requestFailed'), true); }
      else { await ctx.reloadTenants(); toast(t('connected')); await ctx.refresh(); }
    } catch (error) { form.querySelector('.form-error').textContent = error.message; }
    finally { submit.disabled = false; }
  };
  ctx.action = async action => {
    if (action === 'reference') ctx.result(await ctx.get('admin', '/openapi.yaml', { raw: true }));
    if (action === 'forget') {
      settings.token = ''; settings.routerToken = ''; settings.raftToken = '';
      form.elements.namedItem('token').value = '';
      toast(t('noCredentials'));
    }
  };
}

export async function clusterPage(ctx) {
  const [diagRes, readyRes] = await Promise.allSettled([
    ctx.get('admin', '/v1/diagnostics', { tenantID: '' }),
    ctx.get('admin', '/v1/readiness', { tenantID: '' }),
  ]);
  if (!ctx.valid()) return;
  const diag = diagRes.status === 'fulfilled' ? diagRes.value : { error: diagRes.reason?.message || t('requestFailed') };
  const ready = readyRes.status === 'fulfilled' ? readyRes.value : { error: readyRes.reason?.message || t('requestFailed') };
  const summary = {
    deployment: diag.deployment,
    mode: diag.mode,
    storage_backend: diag.storage_backend,
    coordination: diag.coordination,
    object_store: diag.object_store,
    ingest_wal: diag.ingest_wal,
    readiness: ready,
    build: diag.build,
  };
  ctx.html(`${notice(t('clusterCloudNativeNotice'))}<div class="toolbar">${button('metrics', 'metrics')}${button('writerLease', 'writer')}${button('connection', 'navigate:connection')}</div>${structuredView(summary)}`);
  ctx.action = async action => {
    if (action === 'metrics') ctx.result(await ctx.get('admin', '/v1/metrics', { raw: true, tenantID: '' }));
    else if (action === 'writer') ctx.result(await ctx.get('admin', '/v1/control/writer-lease'));
  };
}
