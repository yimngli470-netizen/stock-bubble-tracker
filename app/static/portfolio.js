"use strict";
const M = window.PortfolioMath;
const main = document.getElementById("main");
const views = ["overview", "portfolio", "scenarios", "quality"];
const escapeHtml = value => String(value ?? "").replace(/[&<>"']/g, char => ({ "&":"&amp;", "<":"&lt;", ">":"&gt;", '"':"&quot;", "'":"&#39;" }[char]));
const fmt = (value, digits = 1, suffix = "") => M.isNumber(value) ? (Math.abs(value) < 0.5 * 10 ** -digits ? 0 : value).toLocaleString(undefined, { minimumFractionDigits:digits, maximumFractionDigits:digits }) + suffix : "Not supplied";
const pct = value => fmt(value, 1, "%");
const money = value => M.isNumber(value) ? "$" + fmt(value, 0) : "Not supplied";
const icon = name => `<i data-lucide="${name}" aria-hidden="true"></i>`;
const badge = (text, tone = "") => `<span class="badge ${tone}">${escapeHtml(text)}</span>`;
const state = { portfolio:null, revision:0, updated:null, evidence:null, evidenceError:null, portfolioError:null, loading:true, dirty:false, draft:null, refreshing:false, view:"overview" };
let key = sessionStorage.getItem("portfolio-access") || "";
const accessHash = new URLSearchParams(location.hash.slice(1));
if (accessHash.has("access")) {
  key = accessHash.get("access");
  sessionStorage.setItem("portfolio-access", key);
  history.replaceState(null, "", "/#overview");
}
if (["#euphoria", "#disconnect", "#crypto"].includes(location.hash)) location.replace("/market" + location.hash);
state.view = views.includes(location.hash.slice(1)) ? location.hash.slice(1) : "overview";
let scenario = { preset:"ai", shocks:M.presetShocks("ai"), trim:0, allCash:false };
let toastTimer;
function icons() { window.lucide?.createIcons(); }
function toast(text) { const node = document.getElementById("toast"); node.textContent = text; node.hidden = false; clearTimeout(toastTimer); toastTimer = setTimeout(() => { node.hidden = true; }, 4500); }
async function api(path, options = {}) {
  const response = await fetch(path, { cache:"no-store", ...options, headers:{ ...options.headers, ...(path === "/portfolio" ? { Authorization:`Bearer ${key}` } : {}) } });
  const data = await response.json();
  if (!response.ok) {
    const detail = Array.isArray(data.detail) ? data.detail.map(row => `${row.loc.slice(1).join(".")}: ${row.msg}`).join("\n") : data.detail;
    const error = new Error(detail || `Request failed (${response.status})`); error.status = response.status; throw error;
  }
  return data;
}
async function refresh() {
  if (state.refreshing || state.dirty) return;
  state.refreshing = true;
  const requestKey = key;
  const button = document.getElementById("refresh"); button.disabled = true;
  const jobs = [api("/evidence").then(data => { state.evidence = data; state.evidenceError = null; }).catch(error => { state.evidenceError = error.message; })];
  if (key) jobs.push(api("/portfolio").then(data => {
    if (key !== requestKey) return;
    if (!state.dirty) { state.portfolio = data.portfolio; state.revision = data.revision; state.updated = data.updated_at; }
    state.portfolioError = null;
  }).catch(error => {
    if (key !== requestKey) return;
    state.portfolioError = error.message;
    if (error.status === 401) { key = ""; sessionStorage.removeItem("portfolio-access"); state.portfolio = null; }
  }));
  await Promise.all(jobs);
  state.loading = false; state.refreshing = false; button.disabled = false;
  if (!state.dirty) render();
  document.getElementById("connection").textContent = state.evidenceError ? "Evidence unavailable" : `Checked ${new Date().toLocaleTimeString([], { hour:"2-digit", minute:"2-digit" })}`;
}
function title(heading, subtitle, actions = "") { return `<div class="page-heading"><div><h2>${heading}</h2><p class="muted small">${subtitle}</p></div><div class="actions">${actions}</div></div>`; }
function locked() {
  return `<section class="empty"><h2>${key ? "Portfolio snapshot unavailable" : "Private portfolio locked"}</h2><p>${escapeHtml(state.portfolioError || "Holdings and employer compensation are protected. Market evidence is available without portfolio access.")}</p><button data-action="unlock" class="primary">${icon("key-round")}Unlock portfolio</button></section>`;
}
function newSnapshot() {
  return `<section class="empty"><h2>No portfolio snapshot</h2><p>No investment holdings have been saved.</p><button data-action="new" class="primary">${icon("plus")}Create snapshot</button></section>`;
}
function definition(rows) { return `<dl class="definition-list">${rows.map(([label, value]) => `<div><dt>${label}</dt><dd>${value}</dd></div>`).join("")}</dl>`; }
function records() { return state.evidence?.groups.flatMap(group => group.records) || []; }
function evidenceItems() {
  if (!state.evidence) return `<p class="muted">Market evidence unavailable. No market stance assigned.</p>`;
  const groups = state.evidence.groups;
  const credit = records().find(row => row.key === "credit");
  const vix = records().find(row => row.key === "vix");
  return `<div class="evidence-grid">${groups.map((group, index) => `<article class="evidence-item">
    <div class="section-head"><h3>${index ? "Valuation & macro proxies" : "Sentiment & positioning"}</h3>${badge("Experimental", "warn")}</div>
    <div class="reading num">${M.isNumber(group.score) ? fmt(group.score, 0) + '<span class="muted small"> / 100 points</span>' : '<span class="muted">Insufficient data</span>'}</div>
    <p>${index ? "Mixed economic universes; source vintages unverified." : "Low sentiment can coexist with worsening market stress."}</p>
    <div class="small muted">${fmt(group.coverage_pct, 0)}% of original weight available</div><div class="progress"><span style="width:${group.coverage_pct}%"></span></div>
    <p><a href="/market#${index ? "disconnect" : "euphoria"}">Component charts</a></p>
  </article>`).join("")}<article class="evidence-item"><div class="section-head"><h3>Stress observations</h3>${badge("Not a forecast")}</div>
    ${definition([["HY credit spread", credit && M.isNumber(credit.value) ? pct(credit.value) : "Unavailable"], ["VIX", vix && M.isNumber(vix.value) ? fmt(vix.value) : "Unavailable"]])}
    <p>Stored: credit ${escapeHtml(credit?.stored_date || "unknown")}; VIX ${escapeHtml(vix?.stored_date || "unknown")}. ${credit?.status !== "recent_snapshot" || vix?.status !== "recent_snapshot" ? "Stale or incomplete observations." : "Source publication times not stored."}</p>
    <a class="small" href="#quality">Inspect data quality</a></article></div>`;
}
function overview() {
  let html = title("Portfolio overview", "Reported allocations, market context and decision readiness", `<a href="#scenarios">Compare scenarios ${icon("arrow-right")}</a>`);
  html += `<div class="notice">${icon("shield-alert")}<div><strong>Allocation policy not validated</strong><p>No buy, sell or target-weight recommendation. A lower score does not establish a safer market.</p></div></div>`;
  if (!key) html += locked();
  else if (!state.portfolio) html += state.portfolioError ? locked() : newSnapshot();
  else {
    const p = state.portfolio, weights = M.allocation(p), totalEquity = weights.core_equity + weights.equity;
    html += `<div class="stats">
      <div class="stat"><span class="muted small">TOTAL EQUITIES</span><div class="stat-value">${pct(totalEquity)}</div><p>Direct stocks and equity funds</p></div>
      <div class="stat"><span class="muted small">QQQ + SPY CORE</span><div class="stat-value">${pct(weights.core_equity)}</div><p>Combined allocation</p></div>
      <div class="stat"><span class="muted small">CONFIRMED CASH</span><div class="stat-value">${weights.cash ? pct(weights.cash) : weights.remainder ? "Unconfirmed" : pct(0)}</div><p>${pct(weights.remainder)} unreconciled balance</p></div>
      <div class="stat"><span class="muted small">DRAWDOWN TOLERANCE</span><div class="stat-value">${pct(p.drawdown_tolerance_pct)}</div><p>Preference, not a guaranteed limit</p></div>
    </div><div class="two-col"><section><div class="section-head"><h2>Investment allocation</h2><a href="#portfolio">Edit snapshot</a></div>
      <div class="allocation-bar" role="img" aria-label="Investment allocation">${Object.entries(weights).filter(([,value]) => value > 0).map(([asset, value]) => `<span style="width:${value}%;background:${M.classes[asset].color}" title="${M.classes[asset].label}: ${pct(value)}"></span>`).join("")}</div>
      ${Object.entries(weights).filter(([,value]) => value > 0).map(([asset, value]) => `<div class="allocation-row"><span class="swatch" style="background:${M.classes[asset].color}"></span><span>${M.classes[asset].label}</span><strong class="num">${pct(value)}</strong></div>`).join("")}
      <p class="muted small" style="margin-top:12px">Reported ${escapeHtml(p.as_of)}. ${escapeHtml(p.remainder_note)}. Not a live account valuation.</p></section>
    <section><div class="section-head"><h2>Decision readiness</h2>${badge("Incomplete", "warn")}</div>${definition([
      ["Investment account type", escapeHtml(p.account_type === "unknown" ? "Not confirmed" : p.account_type)],
      ["Tax-lot assessment", "Not available"], ["ETF underlying holdings", "Not loaded"], ["Observed portfolio drawdown", "No value history"],
      ["Equity allocation floor", pct(p.equity_floor_pct)], ["Horizon", p.horizon_years + " years"],
    ])}<p class="muted small" style="margin-top:12px">${p.equity_floor_pct === 0 ? "A full cash allocation is permitted for evaluation, not currently recommended." : "Allocation floor is a user preference, not a validated target."}</p></section></div>
    <section><div class="section-head"><h2>Employer exposure</h2>${badge("Outside investment portfolio")}</div>
      <div class="two-col"><div>${definition([["Employer", escapeHtml(p.employer.company || "Not supplied")], ["Vested shares", money(p.employer.vested_usd)], ["Unvested awards, gross", money(p.employer.unvested_usd)]])}</div>
      <div>${definition([["Next 12 months vesting, gross", money(p.employer.next_12m_vesting_usd)], ["Portfolio value", money(p.value_usd)]])}<p class="muted small" style="margin-top:12px">${escapeHtml(p.employer.note || "Unvested awards are excluded from the liquid allocation denominator.")}</p></div></div></section>`;
  }
  return html + `<section><div class="section-head"><h2>Market evidence</h2><a href="#quality">Sources & limitations</a></div>${evidenceItems()}</section>`;
}
const assetOptions = selected => Object.entries(M.classes).filter(([key]) => key !== "remainder").map(([key, info]) => `<option value="${key}" ${selected === key ? "selected" : ""}>${info.label}</option>`).join("");
function field(label, name, value, type = "text", attrs = "") { return `<label>${label}<input name="${name}" type="${type}" value="${escapeHtml(value)}" ${attrs}></label>`; }
function holdingRow(holding, index) { return `<tr data-holding="${index}"><td><input aria-label="Holding ${index + 1}" data-field="symbol" value="${escapeHtml(holding.symbol)}" maxlength="32" required></td><td><input aria-label="Weight ${index + 1}" data-field="weight_pct" type="number" min="0" max="100" step="0.01" value="${holding.weight_pct}" required></td><td><select aria-label="Asset class ${index + 1}" data-field="asset_class">${assetOptions(holding.asset_class)}</select></td><td><input aria-label="Note ${index + 1}" data-field="note" value="${escapeHtml(holding.note)}" maxlength="240"></td><td><button type="button" class="icon-button" data-remove="${index}" aria-label="Remove ${escapeHtml(holding.symbol || "holding")}" title="Remove holding">${icon("trash-2")}</button></td></tr>`; }
function editor() {
  if (!key) return locked();
  if (!state.portfolio && !state.draft) return newSnapshot();
  const p = state.draft || state.portfolio;
  return title("Portfolio snapshot", `Manual estimates | Saved revision ${state.revision}`, `<button data-action="import">${icon("upload")}Import JSON</button><button data-action="export">${icon("download")}Export saved snapshot</button><input type="file" id="import-file" accept="application/json,.json" hidden>`)
    + `<form id="portfolio-form"><div class="form-grid">
    ${field("Snapshot date", "as_of", p.as_of, "date", "required")}${field("Investment portfolio value ($)", "value_usd", p.value_usd, "number", 'min="0.01" step="0.01"')}
    <label>Account type<select name="account_type">${["unknown", "taxable", "retirement", "mixed"].map(type => `<option value="${type}" ${p.account_type === type ? "selected" : ""}>${type === "unknown" ? "Not confirmed" : type}</option>`).join("")}</select></label>
    ${field("Tax residency", "tax_residency", p.tax_residency, "text", 'maxlength="80"')}
    ${field("Horizon (years)", "horizon_years", p.horizon_years, "number", 'min="1" max="60" step="1" required')}
    ${field("Drawdown tolerance (%)", "drawdown_tolerance_pct", p.drawdown_tolerance_pct, "number", 'min="0.1" max="100" step="0.1" required')}
    ${field("Minimum equity allocation (%)", "equity_floor_pct", p.equity_floor_pct, "number", 'min="0" max="100" step="0.1" required')}
    ${field("Remaining balance description", "remainder_note", p.remainder_note, "text", 'maxlength="240"')}
    </div><section><div class="section-head"><h2>Investment holdings</h2><span id="allocation-total" class="muted small"></span></div>
    <div class="table-wrap"><table class="holdings-table"><thead><tr><th class="symbol-col">Holding</th><th class="weight-col">Weight %</th><th class="class-col">Asset class</th><th class="note-col">Purpose / note</th><th></th></tr></thead><tbody id="holding-rows">${p.holdings.map(holdingRow).join("")}</tbody></table></div>
    <button type="button" data-action="add" style="margin-top:14px">${icon("plus")}Add holding</button></section>
    <section><div class="section-head"><h2>Employer exposure</h2>${badge("Outside investment portfolio")}</div><div class="form-grid">
    ${field("Employer", "employer.company", p.employer.company, "text", 'maxlength="80"')}
    ${field("Vested shares ($)", "employer.vested_usd", p.employer.vested_usd, "number", 'min="0" step="0.01"')}
    ${field("Unvested awards, gross ($)", "employer.unvested_usd", p.employer.unvested_usd, "number", 'min="0" step="0.01"')}
    ${field("Next 12 months vesting, gross ($)", "employer.next_12m_vesting_usd", p.employer.next_12m_vesting_usd, "number", 'min="0" step="0.01"')}
    <div class="wide-field">${field("Employer / hedge context", "employer.note", p.employer.note, "text", 'maxlength="500"')}</div></div>
    <p class="muted small">Unvested awards are contingent compensation, not investable cash. A TSLA position has no assumed one-for-one offset against Uber shares.</p></section>
    <p id="form-error" class="form-error" role="alert"></p><div class="save-strip"><span id="save-status" class="small muted">${state.dirty ? "Unsaved changes" : "Saved snapshot"}</span><div class="actions"><button type="button" data-action="discard">Discard changes</button><button type="submit" class="primary">${icon("save")}Save snapshot</button></div></div></form>`;
}
function quality() {
  let html = title("Data quality", `Evidence date: ${escapeHtml(state.evidence?.as_of || "unavailable")}`, `<a href="/market#euphoria">Market charts ${icon("arrow-up-right")}</a>`);
  if (!state.evidence) return html + `<div class="empty">Evidence unavailable. No scores or allocation stance assigned.</div>`;
  const labels = { recent_snapshot:"Recent snapshot", period_unverified:"Source period unverified", stale:"Stale", missing:"Missing", future_dated:"Future dated" };
  html += `<div class="notice">${icon("database-zap")}<div><strong>Collection dates are not publication dates</strong><p>${escapeHtml(state.evidence.freshness_policy)} Composite display requires 80% of original weight and six sentiment / five valuation inputs. These are data safeguards, not investment thresholds.</p></div></div>`;
  for (const group of state.evidence.groups) {
    html += `<section><div class="section-head"><h2>${group.key === "sentiment" ? "Sentiment & positioning" : "Valuation & macro proxies"}</h2>${badge(fmt(group.coverage_pct, 0) + "% weight available", group.coverage_pct < 80 ? "bad" : "warn")}</div>
    <div class="table-wrap"><table class="quality-table"><thead><tr><th>Signal / role</th><th>Raw value</th><th>Stored date</th><th>Quality</th><th>Source / cadence</th><th>Limitation</th></tr></thead><tbody>${group.records.map(row => `<tr>
      <td><strong>${escapeHtml(row.label)}</strong><div class="muted small">${escapeHtml(row.role)}</div></td><td>${M.isNumber(row.value) ? fmt(row.value, 2) : "Unavailable"}</td>
      <td>${escapeHtml(row.stored_date || "Unknown")}<div class="small muted">${row.age_days === null ? "No observation" : row.age_days + " days old"}</div>${row.latest_source_period ? `<div class="small muted">Latest native period: ${escapeHtml(row.latest_source_period)}</div>` : ""}</td>
      <td>${badge(labels[row.status], ["missing", "stale", "future_dated"].includes(row.status) ? "bad" : row.status === "period_unverified" ? "warn" : "")}<div class="small muted">Release time: unknown</div><div class="small muted">Retrieval time: unknown</div></td>
      <td class="source-cell"><a href="${escapeHtml(row.source_url)}" target="_blank" rel="noopener noreferrer">${escapeHtml(row.source)}</a><div class="small muted">${escapeHtml(row.cadence)}</div></td><td class="limitation">${escapeHtml(row.limitation)}</td></tr>`).join("")}</tbody></table></div></section>`;
  }
  return html + `<section><h2>Not yet supported</h2>${definition(state.evidence.missing_research.map(item => [escapeHtml(item), badge("Not validated", "warn")]))}<p class="small muted" style="margin-top:14px">Selected historical episodes contain estimated inputs. They are not an out-of-sample test or a calibrated crash probability.</p></section>`;
}
function scenarios() {
  if (!key) return locked();
  if (!state.portfolio) return newSnapshot();
  const p = state.portfolio;
  return title("Scenario comparison", `Snapshot ${escapeHtml(p.as_of)} | Hypothetical instantaneous shocks, not forecasts or backtests`, badge("Before taxes and costs", "warn"))
    + `<div class="notice">${icon("scale")}<div><strong>No recommended allocation</strong><p>Taxes, interest, inflation over time, transaction costs and option protection are excluded. Employer shares and future compensation remain outside these results. Zero equity is permitted only when your saved floor is zero.</p></div></div>
    <div class="scenario-controls"><label>Scenario<select id="scenario-preset">${Object.entries(M.presets).map(([key, preset]) => `<option value="${key}" ${scenario.preset === key ? "selected" : ""}>${preset.label}</option>`).join("")}</select></label>
    <label>Move core to cash (percentage points of portfolio)<input id="core-trim" type="number" step="0.1" min="0" max="${M.allocation(p).core_equity}" value="${scenario.trim}" ${scenario.allCash ? "disabled" : ""}></label></div>
    <label class="check-label"><input id="all-cash" type="checkbox" ${scenario.allCash ? "checked" : ""}>Compare 100% investment-account cash</label>
    <div id="scenario-results"></div>
    <div class="table-wrap"><table><thead><tr><th>Asset class</th><th>Assumed return %</th><th class="right">Current weight</th><th class="right">Compared weight</th><th class="right">Current loss / gain</th><th class="right">Compared loss / gain</th></tr></thead><tbody id="shock-rows">${Object.entries(M.classes).map(([key, info]) => `<tr><td>${info.label}</td><td><input aria-label="${info.label} shock" data-shock="${key}" type="number" min="-100" max="1000" step="1" value="${scenario.shocks[key]}" style="width:95px"></td><td class="right" data-before="${key}"></td><td class="right" data-after="${key}"></td><td class="right" data-loss-before="${key}"></td><td class="right" data-loss-after="${key}"></td></tr>`).join("")}</tbody></table></div>
    <p class="small muted" style="margin-top:15px">Contributions are percentage points of the whole investment portfolio. The unreconciled balance has its own editable shock; a 0% assumption does not confirm it is cash.</p>`;
}
function updateScenario() {
  if (!state.portfolio) return;
  const inputs = [...main.querySelectorAll("[data-shock]")];
  const trimInput = document.getElementById("core-trim");
  if (inputs.some(input => !input.checkValidity() || input.value === "") || (!scenario.allCash && (!trimInput.checkValidity() || trimInput.value === ""))) {
    document.getElementById("scenario-results").innerHTML = `<p class="form-error">Enter valid shock assumptions and a core reduction within the current allocation.</p>`;
    main.querySelectorAll("[data-before], [data-after], [data-loss-before], [data-loss-after]").forEach(node => { node.textContent = "--"; });
    return;
  }
  inputs.forEach(input => { scenario.shocks[input.dataset.shock] = Number(input.value); });
  scenario.trim = Number(trimInput.value);
  const result = M.shockResult(state.portfolio, scenario.shocks, scenario.trim, scenario.allCash);
  const weights = M.allocation(state.portfolio);
  const comparedEquity = scenario.allCash ? 0 : weights.core_equity + weights.equity - scenario.trim;
  const breach = comparedEquity < state.portfolio.equity_floor_pct;
  const classFor = value => value < 0 ? "negative" : "positive";
  document.getElementById("scenario-results").innerHTML = `<div class="scenario-results"><div><h3>Current portfolio</h3><div class="stat-value ${classFor(result.current)}">${pct(result.current)}</div></div><div><h3>Compared portfolio</h3><div class="stat-value ${classFor(result.proposed)}">${pct(result.proposed)}</div></div><div><h3>Difference</h3><div class="stat-value ${classFor(result.difference)}">${fmt(result.difference, 1, " pp")}</div></div></div>
    <p class="small ${breach ? "negative" : "muted"}">${breach ? "This comparison breaches your saved equity floor. It is not an eligible allocation." : "Comparison only; not an allocation instruction."} ${result.proposed < -state.portfolio.drawdown_tolerance_pct ? "Compared loss exceeds your stated tolerance in this scenario." : "Being within tolerance in one scenario does not establish a maximum loss."}</p>`;
  for (const row of result.contributions) {
    main.querySelector(`[data-before="${row.key}"]`).textContent = pct(row.weightBefore);
    main.querySelector(`[data-after="${row.key}"]`).textContent = pct(row.weightAfter);
    main.querySelector(`[data-loss-before="${row.key}"]`).textContent = fmt(row.before, 2, " pp");
    main.querySelector(`[data-loss-after="${row.key}"]`).textContent = fmt(row.after, 2, " pp");
  }
}
function render() {
  if (state.dirty && state.view === "portfolio") return;
  document.querySelectorAll("[data-view]").forEach(link => { if (link.dataset.view === state.view) link.setAttribute("aria-current", "page"); else link.removeAttribute("aria-current"); });
  if (state.loading) return;
  main.innerHTML = ({ overview, portfolio:editor, quality, scenarios }[state.view])();
  if (state.evidenceError) main.insertAdjacentHTML("afterbegin", `<div class="notice"><div><strong>Evidence refresh failed</strong><p>${state.evidence ? "Previously fetched values remain visible; do not treat them as refreshed." : "No current evidence available."}</p></div></div>`);
  icons();
  if (state.view === "portfolio") updateTotal();
  if (state.view === "scenarios" && state.portfolio) updateScenario();
}
function readForm() {
  const form = document.getElementById("portfolio-form"), data = new FormData(form);
  const p = structuredClone(state.draft || state.portfolio);
  const optionalNumber = name => data.get(name) === "" ? null : Number(data.get(name));
  for (const name of ["as_of", "account_type", "tax_residency", "remainder_note"]) p[name] = data.get(name);
  for (const name of ["horizon_years", "drawdown_tolerance_pct", "equity_floor_pct"]) p[name] = Number(data.get(name));
  p.value_usd = optionalNumber("value_usd");
  p.employer = { company:data.get("employer.company"), note:data.get("employer.note") };
  for (const name of ["vested_usd", "unvested_usd", "next_12m_vesting_usd"]) p.employer[name] = optionalNumber("employer." + name);
  p.holdings = [...form.querySelectorAll("[data-holding]")].map(row => Object.fromEntries([...row.querySelectorAll("[data-field]")].map(input => [input.dataset.field, input.dataset.field === "weight_pct" ? Number(input.value) : input.value.trim()])));
  return p;
}
function updateTotal() {
  const node = document.getElementById("allocation-total"); if (!node) return;
  const total = [...main.querySelectorAll('[data-field="weight_pct"]')].reduce((sum, input) => sum + Number(input.value), 0);
  node.textContent = `${pct(total)} allocated | ${pct(100 - total)} unreconciled`;
  node.className = total > 100 ? "negative small" : "muted small";
}
function markDirty() { state.dirty = true; document.getElementById("save-status").textContent = "Unsaved changes"; updateTotal(); }
function blankPortfolio() { return { as_of:new Date().toLocaleDateString("en-CA"), value_usd:null, account_type:"unknown", tax_residency:"", horizon_years:10, drawdown_tolerance_pct:30, equity_floor_pct:0, holdings:[], remainder_note:"Unreconciled", employer:{ company:"", vested_usd:null, unvested_usd:null, next_12m_vesting_usd:null, note:"" } }; }
function editDraft(p) { state.draft = p; state.dirty = false; state.view = "portfolio"; history.replaceState(null, "", "#portfolio"); render(); markDirty(); }
main.addEventListener("click", async event => {
  const button = event.target.closest("button"); if (!button) return;
  if (button.hasAttribute("data-remove")) { const row = button.closest("tr"); row.remove(); markDirty(); return; }
  const action = button.dataset.action;
  if (action === "unlock") document.getElementById("unlock-dialog").showModal();
  if (action === "new") editDraft(blankPortfolio());
  if (action === "add") {
    const body = document.getElementById("holding-rows");
    body.insertAdjacentHTML("beforeend", holdingRow({ symbol:"", weight_pct:0, asset_class:"equity", note:"" }, Date.now()));
    icons(); markDirty(); body.lastElementChild.querySelector("input").focus();
  }
  if (action === "discard") { if (state.dirty && !confirm("Discard unsaved portfolio changes?")) return; state.draft = null; state.dirty = false; render(); }
  if (action === "export") {
    if (!state.portfolio) return toast("No saved snapshot to export.");
    const url = URL.createObjectURL(new Blob([JSON.stringify(state.portfolio, null, 2)], { type:"application/json" }));
    const link = document.createElement("a"); link.href = url; link.download = `portfolio-${state.portfolio.as_of}.json`; link.click(); setTimeout(() => URL.revokeObjectURL(url), 1000);
  }
  if (action === "import") document.getElementById("import-file").click();
});
main.addEventListener("input", event => {
  if (event.target.closest("#portfolio-form")) markDirty();
  if (event.target.matches("[data-shock], #core-trim")) updateScenario();
});
main.addEventListener("change", async event => {
  if (event.target.closest("#portfolio-form")) markDirty();
  if (event.target.id === "scenario-preset") { scenario.preset = event.target.value; scenario.shocks = M.presetShocks(scenario.preset); render(); }
  if (event.target.id === "all-cash") { scenario.allCash = event.target.checked; render(); }
  if (event.target.id === "import-file") {
    const file = event.target.files[0]; if (!file) return;
    try {
      if (file.size > 1000000) throw new Error("Snapshot file is too large.");
      const p = JSON.parse(await file.text());
      if (!p || !Array.isArray(p.holdings) || p.holdings.length > 200 || !p.employer || !p.as_of || !p.holdings.every(h => h && typeof h.symbol === "string" && M.isNumber(h.weight_pct) && h.weight_pct >= 0 && h.weight_pct <= 100 && h.asset_class in M.classes && h.asset_class !== "remainder")) throw new Error("Not a valid portfolio snapshot.");
      if (state.dirty && !confirm("Replace the unsaved draft with this import?")) return;
      editDraft(p); toast("Imported as a draft. Not saved yet.");
    } catch (error) { toast(error.message); }
  }
});
main.addEventListener("submit", async event => {
  if (event.target.id !== "portfolio-form") return;
  event.preventDefault(); const button = event.submitter; button.disabled = true;
  const errorNode = document.getElementById("form-error"); errorNode.textContent = "";
  try {
    const result = await api("/portfolio", { method:"PUT", headers:{ "Content-Type":"application/json" }, body:JSON.stringify({ revision:state.revision, portfolio:readForm() }) });
    state.portfolio = result.portfolio; state.revision = result.revision; state.updated = result.updated_at; state.draft = null; state.dirty = false; render(); toast("Portfolio snapshot saved.");
  } catch (error) { errorNode.textContent = error.message; button.disabled = false; }
});
document.querySelector(".main-nav").addEventListener("click", event => {
  if (!event.target.closest("a")) return;
  if (state.dirty && !confirm("Leave without saving portfolio changes?")) event.preventDefault();
  else { state.dirty = false; state.draft = null; }
});
window.addEventListener("hashchange", () => {
  const requested = location.hash.slice(1);
  if (state.dirty && requested !== state.view) {
    if (!confirm("Leave without saving portfolio changes?")) { history.replaceState(null, "", "#" + state.view); return; }
    state.dirty = false; state.draft = null;
  }
  state.view = views.includes(requested) ? requested : "overview"; render();
});
window.addEventListener("beforeunload", event => { if (state.dirty) { event.preventDefault(); event.returnValue = ""; } });
document.getElementById("refresh").addEventListener("click", () => { if (state.dirty) toast("Save or discard the draft before refreshing."); else refresh(); });
document.getElementById("lock").addEventListener("click", () => {
  if (state.dirty && !confirm("Lock and discard unsaved changes?")) return;
  key = ""; sessionStorage.removeItem("portfolio-access"); state.portfolio = null; state.draft = null; state.dirty = false; state.portfolioError = null; render(); toast("Portfolio locked.");
});
document.getElementById("close-unlock").addEventListener("click", () => document.getElementById("unlock-dialog").close());
document.getElementById("unlock-form").addEventListener("submit", async event => {
  event.preventDefault(); const button = event.submitter; button.disabled = true; key = document.getElementById("access-key").value.trim();
  try {
    const result = await api("/portfolio"); sessionStorage.setItem("portfolio-access", key);
    state.portfolio = result.portfolio; state.revision = result.revision; state.updated = result.updated_at; state.portfolioError = null;
    document.getElementById("unlock-dialog").close(); document.getElementById("access-key").value = ""; document.getElementById("unlock-error").textContent = ""; render();
  } catch (error) { key = ""; document.getElementById("unlock-error").textContent = error.message; }
  finally { button.disabled = false; }
});
icons(); refresh(); setInterval(refresh, 60000);
