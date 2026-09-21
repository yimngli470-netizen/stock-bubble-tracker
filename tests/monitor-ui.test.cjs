const {test} = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const source = fs.readFileSync(require('node:path').join(__dirname, '../app/static/monitor.js'), 'utf8');

async function render(data, fail = false) {
  const elements = new Map();
  const document = {getElementById(id) {
    if (!elements.has(id)) elements.set(id, {innerHTML:'', textContent:'', hidden:true, addEventListener(event, fn) {this[event] = fn;}});
    return elements.get(id);
  }};
  const context = {document, window:{}, Date, Number, String, AbortSignal, setInterval() {},
    fetch:async () => {if (fail) throw new Error('Test outage'); return {ok:true,json:async()=>data};}};
  vm.runInNewContext(source, context);
  await new Promise(resolve => setImmediate(resolve));
  return elements;
}
function fixture(status = 'normal', value = 10) {
  return {as_of:'2026-09-18',rule_version:'test',worker:null,feeds:[],alerts:[],conditions:[{
    kind:'overheat',title:'Short-term overheating',horizon:'Days to weeks',status,active:false,
    matched:[],missing:[],description:'Test rule',evaluated_at:null,
    inputs:[{label:'Test input',value,unit:'%',quality:'missing',observed_date:null,source:'<script>bad</script>',source_url:'javascript:bad()',lag_sessions:null,allowed_lag_sessions:0}],
  }]};
}
test('missing, invalid, and nonfinite values never invoke toFixed', async () => {
  for (const value of [null, undefined, NaN, Infinity, '', '10']) {
    const elements = await render(fixture('insufficient_data', value));
    assert.match(elements.get('inputs').innerHTML, /Unavailable/);
    assert.equal(elements.get('error').hidden, true);
  }
});
test('all flag states render explicitly', async () => {
  for (const [status, expected] of Object.entries({normal:'No overheating flag',watch:'Watch',confirming:'Awaiting confirmation',alert:'Risk flag active',insufficient_data:'Insufficient fresh data'})) {
    const elements = await render(fixture(status));
    assert.match(elements.get('conditions').innerHTML, new RegExp(expected));
  }
});
test('source content is escaped and unsafe source URLs are not links', async () => {
  const elements = await render(fixture());
  assert.match(elements.get('inputs').innerHTML, /&lt;script&gt;/);
  assert.doesNotMatch(elements.get('inputs').innerHTML, /href=|<script>/);
});
test('missing data preserves visibility of a previously active flag', async () => {
  const data = fixture('insufficient_data');
  data.conditions[0].active = true;
  const elements = await render(data);
  assert.match(elements.get('conditions').innerHTML, /Last confirmed risk flag remains active/);
});
test('outage does not leave a reassuring current status', async () => {
  const elements = await render(null, true);
  assert.equal(elements.get('error').hidden, false);
  assert.match(elements.get('status').textContent, /unknown/);
  assert.equal(elements.get('refresh').disabled, false);
});
