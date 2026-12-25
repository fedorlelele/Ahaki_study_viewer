// Run the Worker against the D1 schema using SQLite and synthetic Supabase identities.
const {test} = require('node:test');
const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const {randomUUID,webcrypto} = require('node:crypto');
const vm = require('node:vm');
const {JSDOM} = require('jsdom');
const {DatabaseSync} = require('node:sqlite');
const {createHash} = require('node:crypto');
const schema = readFileSync('workers/sql/feedback_d1.sql','utf8');
const code = readFileSync('workers/worker.js','utf8').replace('export default {','globalThis.worker = {');

function localD1(db) {
  function query(stmt,args=[]) {
    return {
      bind: (...values)=>query(stmt,values),
      first: ()=>stmt.get(...args) || null,
      all: ()=>({results:stmt.all(...args)}),
      run: ()=>({meta:stmt.run(...args)})
    };
  }
  return {
    prepare: sql=>query(db.prepare(sql)),
    batch(queries) {
      db.exec('begin');
      try {
        const result = queries.map(q=>q.all());
        db.exec('commit');
        return result;
      } catch(err) { db.exec('rollback'); throw err; }
    }
  };
}
test('unified feedback API and D1 storage',async t => {
  const db = new DatabaseSync(':memory:');
  t.after(()=>db.close());
  db.exec(schema);
  db.exec(schema);
  const token = randomUUID();
  db.prepare('UPDATE inbox_settings SET digest_sha256=? WHERE id=1').run(createHash('sha256').update(token).digest('hex'));
  const env = {SUPABASE_URL:'https://db.invalid',SUPABASE_ANON_KEY:'publishable',SUPABASE_SERVICE_KEY:'test-service',ASV_FEEDBACK:localD1(db)};
  const archive = {feedback:[],edit_requests:[]};
  let incomplete = false;
  const service = async (url,opts) => {
    const {pathname,searchParams} = new URL(url);
    if (pathname === '/auth/v1/user') {
      const role = opts.headers.Authorization.slice(7);
      if (role === 'invalid') return Response.json({}, {status:401});
      return Response.json({id:'account-' + role,email:'private@example.invalid',app_metadata:{role},user_metadata:{role:'admin'}});
    }
    assert.equal(opts.headers.apikey,env.SUPABASE_SERVICE_KEY);
    if (pathname === '/rest/v1/user_flags') return Response.json([{disabled:searchParams.get('user_id')==='eq.account-disabled'}]);
    const rows = archive[pathname.split('/').at(-1)];
    assert.ok(rows);
    assert.doesNotMatch(searchParams.get('select'),/anon_id|created_email|created_by|\*/);
    const total = rows.length + Number(incomplete);
    return Response.json(rows,{headers:{'Content-Range':'*/'+total}});
  };
  let clock = Date.parse('2026-12-25T04:12:20Z');
  class FixedTime extends Date { constructor(...args) { super(...(args.length ? args : [clock])); } }
  const ctx = vm.createContext({Request, Response, Blob, URL, URLSearchParams, TextEncoder, Intl, Date:FixedTime, crypto:webcrypto, fetch:service});
  vm.runInContext(code,ctx);
  const api = (path,role,data,extra={}) => ctx.worker.fetch(new Request('https://worker.invalid'+path,{
    method:data ? 'POST':'GET',headers:{'Content-Type':'application/json','CF-Connecting-IP':'192.0.2.5',
      ...(role ? {Authorization:'Bearer '+role} : {}),...extra},body:data ? JSON.stringify(data):undefined
  }),env);
  const draft = (extra = {}) => ({source:'web',request_id:randomUUID(),category:'request',message:' 改善案です ',...extra});
  const inbox = async (query = '') => {
    const result = await api('/admin/feedback'+query,'admin');
    assert.equal(result.status,200);
    assert.match(result.headers.get('Cache-Control'),/no-store/);
    return result.json();
  };
  await t.test('only the Worker can access SQL; only an enabled administrator can manage tickets',async () => {
    for (const role of [null,'student','teacher','unapproved','disabled']) {
      assert.equal((await api('/admin/feedback',role)).status,role?403:401);
      assert.equal((await api('/admin/feedback',role,{id:1,revision:1,status:'resolved'})).status,role?403:401);
    }
    assert.equal((await api('/feedback','disabled',draft())).status,403);
    assert.equal((await api('/feedback','invalid',draft())).status,401);
    assert.equal((await api('/feedback',null,draft(),{Authorization:'bad'})).status,401);
    assert.equal((await api('/feedback/summary',null)).status,401);
    assert.equal((await api('/feedback/summary','admin')).status,401);
    assert.equal((await api('/feedback/summary',randomUUID())).status,401);
    assert.equal((await api('/admin/feedback',token)).status,403);
  });

  await t.test('guests and every role, all clients, trusted role, no contact details, retry idempotency',async () => {
    for (const [source,role] of [['web',null],['simple','student'],['mac','teacher'],['windows','admin'],['tag_lab','unapproved'],['print',null]]) {
      const report = draft({source,role:'admin',email:'private@example.invalid',created_by:'x',flags:['priority'],status:'closed'});
      const response = await api('/feedback',role,report);
      assert.equal(response.status,200);
      const receipt = await response.json();
      assert.deepEqual(Object.keys(receipt).sort(),['id','ok']);
      assert.deepEqual(await (await api('/feedback',role,report)).json(),receipt);
      assert.equal((await api('/feedback',role,{...report,message:'別の指摘'})).status,409);
      const {items} = await inbox('?source='+source);
      assert.equal(items.length,1);
      const item = items[0];
      assert.equal(item.reporter_role,role||'guest');
      assert.equal(item.message,'改善案です');
      assert.equal(item.status,'new');
      assert.equal('flags' in item,false);
      assert.equal('labels' in item,false);
      assert.doesNotMatch(JSON.stringify(item),/private@|request_id|actor|created_by|192\.0/);
    }
    assert.equal(db.prepare('SELECT count(*) n FROM submissions').get().n,6);
  });

  await t.test('invalid serials, missing context, too much text, invalid filters fail before storing anything',async () => {
    for (const fields of [{category:'unknown'},{category:'question'},{category:'explanation'},{category:'tag'},
      {category:'answer',serial:'Z00-321'},{serial:[]},{source:'legacy'},{message:'  '},{message:'a\0'},{message:'あ'.repeat(2001)},
      {request_id:'bad'}]) {
      assert.equal((await api('/feedback',null,draft(fields))).status,400,JSON.stringify(fields).slice(0,60));
    }
    assert.equal((await api('/feedback',null,draft({message:'a'.repeat(25000)}))).status,413);
    assert.equal((await api('/feedback',null,draft(),{'Content-Type':'text/plain'})).status,415);
    for (const query of ['status=bad','category=bad','serial=not-a-number','before=-1','source=bad'])
      assert.equal((await api('/admin/feedback?'+query,'admin')).status,400);
    assert.equal((await inbox()).items.length,6);
  });

  await t.test('targeted reports, limited notification surface, optimistic updates, category and status filters',async () => {
    const {summary} = await inbox();
    const report = draft({category:'deep_dive',serial:'B01-099',message:'非公開の本文'});
    const {id} = await (await api('/feedback','student',report)).json();
    assert.ok(id>0);
    assert.equal((await api('/feedback','student',draft({category:'tag',tag:'筋肉'}))).status,200);
    {
      const counts = await (await api('/feedback/summary?after='+summary.latest_id,token)).json();
      assert.deepEqual(counts,{latest_id:id+1,new_count:8,active_count:8,arrivals:2,by_category:{tag:1,deep_dive:1}});
      assert.doesNotMatch(JSON.stringify(counts),/非公開|B01|筋肉|role|actor/);
    }
    const {items} = await inbox('?serial=B01-099&category=deep_dive&status=active');
    assert.equal(items.length,1);
    const update = {id,revision:1,status:'reviewing'};
    assert.equal((await api('/admin/feedback','admin',{...update,status:'bad'})).status,400);
    assert.equal((await api('/admin/feedback','admin',update)).status,200);
    assert.equal((await api('/admin/feedback','admin',update)).status,409);
    assert.equal((await inbox('?status=reviewing')).items[0].revision,2);
    assert.equal((await inbox('?status=new&serial=B01-099')).items.length,0);
    assert.equal((await api('/admin/feedback','admin',{...update,revision:2,status:'resolved'})).status,200);
    assert.equal((await inbox('?status=active&serial=B01-099')).items.length,0);
    assert.equal((await inbox('?status=resolved')).items[0].message,report.message);
    assert.equal((await (await api('/feedback','student',report)).json()).id,id);
  });
  await t.test('shared guest throttle is atomic and retry remains possible at the limit',async () => {
    let retry;
    const guest = data=>api('/feedback',null,data,{'CF-Connecting-IP':'192.0.2.99'});
    for(let i=0;i<5;i++) {
      retry=draft();
      assert.equal((await guest(retry)).status,200);
    }
    assert.equal((await guest(draft())).status,429);
    assert.equal((await guest(retry)).status,200);
    for (let i=0;i<9;i++) {
      clock+=60000;
      for(let j=0;j<5;j++) assert.equal((await guest(draft())).status,200);
    }
    clock+=60000;
    assert.equal((await guest(draft())).status,429);
    clock+=86400000;
    const same=draft();
    const receipts=await Promise.all(Array.from({length:7},()=>guest(same).then(r=>r.json())));
    assert.ok(receipts[0].id);
    assert.equal(new Set(receipts.map(r=>r.id)).size,1);
    assert.equal(db.prepare('SELECT count(*) n FROM submissions').get().n,1);
  });
  await t.test('older proposals and reports import once, incomplete reads cannot close originals',async () => {
    archive.edit_requests.push({id:7,serial:'A02-002',kind:'choices',note:'選択肢を修正',
      payload:{choices:['新','別の案',{email:'private@example.invalid'}],author:'private@example.invalid'},status:'open',created_email:'private@example.invalid'});
    archive.feedback.push({id:2,serial:'A02-003',kind:'explanation',comment:'旧報告'});
    await inbox();
    const {items} = await inbox('?source=legacy');
    assert.equal(items.length,2);
    assert.equal(items.find(row=>row.serial==='A02-002').message,'【選択肢】選択肢を修正\n旧修正案　新 ／ 別の案');
    assert.doesNotMatch(JSON.stringify(items),/private@/);
    archive.edit_requests[0].status='applied';
    archive.feedback.length=0;
    incomplete=true;
    const stale=await inbox('?source=legacy&status=new');
    assert.equal(stale.archiveWarning,true);
    assert.equal(stale.items.length,2);
    assert.deepEqual(await (await api('/feedback/summary',token)).json(),stale.summary);
    incomplete=false;
    assert.equal((await inbox('?source=legacy&status=resolved')).items.length,2);
    for(let i=1;i<=36;i++) archive.feedback.push({id:10+i,serial:'A01-001',kind:'tag',comment:'報告 '+i});
    const first = await inbox('?status=active&source=legacy');
    assert.equal(first.items.length,25);
    assert.ok(first.has_more);
    const second = await inbox('?status=active&source=legacy&before='+first.items.at(-1).id);
    assert.equal(second.items.length,11);
    assert.equal(second.has_more,false);
    assert.equal(new Set([...first.items,...second.items].map(i=>i.id)).size,36);
    archive.edit_requests.push(
      {id:8,serial:'B01-003',kind:'tag',payload:{add:['手'],remove:['足']}},
      {id:9,serial:'B01-004',kind:'answer',payload:{answer_indices:[1,2]}},
      {id:10,serial:'B01-005',kind:'explanation',note:'長い案',payload:{body:'あ'.repeat(3000)}});
    const [long,answer,tag] = (await inbox('?source=legacy')).items;
    assert.equal(tag.message,'旧修正案　追加　手\n削除　足');
    assert.equal(answer.message,'旧修正案　1 ／ 2');
    assert.equal(long.message.length,2000);
    assert.match(long.message,/以下省略/);
  });
  await t.test('published form to Worker to database to administrator and digest',async t=>{
    const dom = new JSDOM('<button data-feedback="question" data-serial="B01-111">報告</button>',
      {url:'https://viewer.invalid/',runScripts:'outside-only'});
    const w = dom.window;
    t.after(()=>w.close());
    w.HTMLDialogElement.prototype.showModal = function(){this.open=true;};
    w.AI_API_BASE = 'https://worker.invalid';
    // Pass the form's actual serialized request to the Worker. Only the
    // cross-realm AbortSignal is incompatible with Node's Request.
    w.fetch = (url,options) => ctx.worker.fetch(new Request(url,{...options,signal:undefined}),env);
    w.eval(readFileSync('docs/web_app/shared/feedback.js','utf8'));
    w.AsvFeedback.mountWeb({source:'web'});
    const $ = selector => w.document.querySelector(selector);
    $('button').click();
    $('[name=category]').value='explanation';
    $('textarea').value='この問題の解説を確認してください。';
    const {summary} = await inbox();
    await $('form').onsubmit(new w.Event('submit'));
    const {items} = await inbox('?serial=B01-111&status=new');
    assert.equal(items.length,1);
    assert.equal(items[0].category,'explanation');
    assert.equal(items[0].reporter_role,'guest');
    assert.equal(items[0].message,$('textarea').value);
    assert.ok($('[role=status]').textContent.includes('受付番号 '+items[0].id));
    const digest = await (await api('/feedback/summary?after='+summary.latest_id,token)).json();
    assert.equal(digest.arrivals,1);
    assert.deepEqual(digest.by_category,{explanation:1});
  });
});
