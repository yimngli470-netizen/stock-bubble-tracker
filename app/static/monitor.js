(() => {
  'use strict';
  const $ = id => document.getElementById(id);
  const escape = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const time = value => value ? new Date(value).toLocaleString([], {month:'short',day:'numeric',hour:'numeric',minute:'2-digit'}) : 'Not recorded';
  const number = row => typeof row.value === 'number' && Number.isFinite(row.value) ? row.value.toFixed(2) + (row.unit === '%' ? '%' : row.unit === 'x' ? 'x' : '') : 'Unavailable';
  const stateLabel = row => ({normal:row.kind === 'overheat' ? 'No overheating flag' : 'No valuation flag',watch:'Watch',confirming:'Awaiting confirmation',alert:'Risk flag active',insufficient_data:'Insufficient fresh data'}[row.status] || 'Unknown');
  const feedNames = {market_prices:'SPY / QQQ closing prices',volatility:'VIX term structure',equity_options:'Cboe equity put/call',issuer_valuation:'Issuer index valuation',daily_cape:'Daily CAPE'};
  function render(data) {
    const worker = data.worker;
    const healthy = worker && Date.now() - new Date(worker.checked_at).getTime() < 90 * 60000;
    $('status').innerHTML = `<span>Assessment session <b>${escape(data.as_of)}</b></span><span>Next market collection <b>${escape(time(data.next_collection_at))}</b></span><span>Worker <b>${healthy ? 'Online' : 'Not recently checked'}</b>${worker ? ' &middot; ' + escape(time(worker.checked_at)) : ''}</span><span>Email <b>${worker?.notifications_enabled ? 'Enabled' : 'Disabled on this worker'}</b></span>`;
    $('conditions').innerHTML = data.conditions.map(row => `<article class="condition ${escape(row.status)}"><div class="condition-head"><div><h2>${escape(row.title)}</h2><div class="horizon">${escape(row.horizon)}</div></div><i data-lucide="${row.kind === 'overheat' ? 'thermometer-sun' : 'chart-no-axes-combined'}"></i></div><div class="flag">${stateLabel(row)}</div><p>${row.status === 'insufficient_data' ? escape(row.missing.length ? 'Unavailable or stale: ' + row.missing.join(', ') : 'Worker assessment needs refreshing.') : escape(row.matched.length ? row.matched.join(' / ') : 'The combined condition is not present.')}${row.active && row.status !== 'alert' ? ' Last confirmed risk flag remains active.' : ''}</p><p class="assessed">Assessed ${escape(time(row.evaluated_at))}</p><details><summary>Rule &amp; limitations</summary><p>${escape(row.description)}</p><p>Heuristic thresholds, not a backtested trading policy. Missing data does not clear an existing alert.</p></details></article>`).join('');
    const inputs = data.conditions.flatMap(row => row.inputs);
    $('inputs').innerHTML = inputs.map(row => {
      const source = /^https:\/\//.test(row.source_url) ? `<a href="${escape(row.source_url)}" target="_blank" rel="noopener noreferrer">${escape(row.source)}</a>` : escape(row.source);
      return `<tr><td>${escape(row.label)}</td><td class="numeric">${escape(number(row))}</td><td>${escape(row.observed_date || 'Unavailable')}</td><td class="quality-${escape(row.quality)}">${escape(row.quality.replaceAll('_',' '))}<span class="sub">${row.lag_sessions ?? '?'} session lag / ${row.allowed_lag_sessions} allowed</span></td><td>${escape(time(row.fetched_at))}</td><td>${source}</td></tr>`;
    }).join('');
    $('feeds').innerHTML = data.feeds.length ? data.feeds.map(feed => `<div class="feed"><strong>${escape(feedNames[feed.feed] || feed.feed)}</strong><p>Checked ${escape(time(feed.attempted_at))}</p><p>Last success ${escape(time(feed.succeeded_at))}</p>${feed.error ? `<p class="failure">${escape(feed.error)}</p>` : '<p>Fetch succeeded</p>'}</div>`).join('') : '<p class="empty">Waiting for the first collection.</p>';
    $('email-state').textContent = worker?.notifications_enabled ? 'Amazon SNS enabled' : 'No sender configured on this worker';
    $('alerts').innerHTML = data.alerts.length ? data.alerts.map(alert => `<div class="alert-row"><div>${escape(alert.subject)}<span class="sub">${escape(alert.date)} &middot; ${alert.attempts} submission attempts</span></div><span>${escape(alert.status === 'sent' ? 'Submitted to SNS' : alert.status)}${alert.sent_at ? ' &middot; ' + escape(time(alert.sent_at)) : ''}${alert.error ? '<br>' + escape(alert.error) : ''}</span></div>`).join('') : '<p class="empty">No market-condition notifications recorded yet.</p>';
    $('version').textContent = 'Experimental rules / ' + data.rule_version;
    window.lucide?.createIcons();
  }
  let loading = false;
  async function refresh() {
    if (loading) return;
    loading = true;
    $('refresh').disabled = true;
    try {
      const response = await fetch('/market-monitor', {cache:'no-store', signal:AbortSignal.timeout(20000)});
      if (!response.ok) throw new Error(`Market data request failed (${response.status})`);
      render(await response.json());
      $('error').hidden = true;
    } catch (error) {
      $('error').textContent = `${error.message}. Any displayed assessment may be out of date.`;
      $('error').hidden = false;
      $('status').textContent = 'Connection unavailable. Current risk status is unknown.';
    } finally {
      loading = false;
      $('refresh').disabled = false;
    }
  }
  $('refresh').addEventListener('click', refresh);
  window.lucide?.createIcons();
  refresh();
  setInterval(refresh, 60000);
})();
