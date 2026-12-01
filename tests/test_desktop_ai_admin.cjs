// Verify the operator view with synthetic accounts; no hosted services are contacted.
const test = require('node:test');
const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const { JSDOM } = require('jsdom');
const page = readFileSync(join(__dirname,'../web_app/admin.html'),'utf8');
const tick = () => new Promise(resolve => setImmediate(resolve));

test('admin usage table filters by date and clears private rows and late results on logout', async () => {
  const dom = new JSDOM(page,{url:'https://asv.example/admin.html',runScripts:'outside-only'});
  const {window:w} = dom, doc = w.document;
  let setAuth, resolver;
  const calls = [];
  w.SUPABASE_URL = 'https://db.example';
  w.SUPABASE_KEY = 'public-test-key';
  w.ADMIN_API_BASE = 'https://worker.example';
  w.supabase = {createClient:() => ({auth:{
    getSession:async () => ({data:{session:null}}),
    onAuthStateChange:callback => {setAuth=callback;}
  }})};
  const report = {users:1,questions:2,estimated_usd:0.025,per_user:[
    {email:'person@st.spec.ed.jp',user_id:'user',questions:2,extractions:1,input_tokens:20,output_tokens:10,estimated_usd:0.025}
  ]};
  w.fetch = async (url, options) => {
    if (!url.includes('desktop_ai_usage')) return Response.json({ok:true,users:[]});
    calls.push({url,options});
    return new Promise(resolve => {resolver = result => resolve(Response.json(result));});
  };
  const session = role => ({access_token:'test-session',user:{id:role,email:'role@example.invalid',app_metadata:{role}}});
  try {
    w.eval(Array.from(doc.scripts).find(s => !s.src).textContent);
    await tick();
    setAuth('SIGNED_IN',session('teacher'));
    assert.equal(doc.getElementById('desktopUsagePanel').hidden,true);
    assert.equal(calls.length,0);
    setAuth('SIGNED_IN',session('admin'));
    assert.equal(doc.getElementById('desktopUsagePanel').hidden,false);
    assert.equal(calls[0].options.headers.Authorization,'Bearer test-session');
    resolver(report); await tick();
    const row = doc.querySelector('#usageRows tr');
    assert.equal(row.querySelector('th[scope=row]').textContent,'person@st.spec.ed.jp');
    assert.equal(row.cells[1].textContent,'2');
    doc.getElementById('usageFrom').value='2026-12-01';
    doc.getElementById('usageTo').value='2026-12-02';
    doc.getElementById('usageRange').dispatchEvent(new w.Event('submit',{cancelable:true}));
    assert.match(calls.at(-1).url,/from=2026-12-01&to=2026-12-02/);
    setAuth('SIGNED_OUT',null);
    resolver(report); await tick();
    assert.equal(doc.getElementById('usageRows').textContent,'');
    assert.equal(doc.getElementById('desktopUsagePanel').hidden,true);
  } finally {dom.window.close();}
});
