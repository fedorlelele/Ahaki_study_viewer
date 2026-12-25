const {test} = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const {JSDOM} = require('jsdom');
const tick = () => new Promise(resolve => setImmediate(resolve));
function page(t, name = 'index') {
  const html = fs.readFileSync('web_app/' + name + '.html','utf8');
  const dom = new JSDOM(html,{url:'https://asv.example/' + name + '.html',runScripts:'outside-only'});
  const w = dom.window;
  t.after(() => w.close());
  w.HTMLDialogElement.prototype.showModal = function() {this.open = true;};
  w.HTMLDialogElement.prototype.close = function() {this.open = false;this.dispatchEvent(new w.Event('close'));};
  w.ADMIN_API_BASE = 'https://worker.example/';
  for (const f of ['feedback','feedback-inbox']) w.eval(fs.readFileSync('web_app/shared/' + f + '.js','utf8'));
  return {w, d:w.document, $:selector=>w.document.querySelector(selector)};
}
const session = (role='admin') => ({user:{id:role,app_metadata:{role}},access_token:role+'-token'});

test('all four Web views load one shared form, old guest write paths removed, ratings intact',t=>{
  for (const name of ['index','simple','tag_study','print_export']) {
    const {$,d} = page(t,name);
    assert.ok($('script[src^="./shared/feedback.js"]'));
    assert.ok($('link[href^="./shared/feedback.css"]'));
    assert.ok($('button[data-feedback="general"]'));
    assert.match(d.documentElement.outerHTML,/mountWeb/);
    if (name==='index') {
      assert.doesNotMatch(d.documentElement.outerHTML,/reportMode|guest-report|submitGuestEditRequest|sendReport\(/);
      assert.match(d.documentElement.outerHTML,/question_qa\/like/);
      assert.match(d.documentElement.outerHTML,/analytics\/ai_feedback/);
      assert.match(d.documentElement.outerHTML,/buildProposalList\(q, "answer"\)/);
    }
  }
});

test('a targeted submission preserves its draft and ID across network loss, validates, and restores keyboard focus',async t=>{
  const {w,d,$} = page(t);
  const calls = [];
  let resolve;
  const send = data => { calls.push(JSON.parse(JSON.stringify(data))); return new Promise(r => {resolve=r;}); };
  const btn = $('button[data-feedback]');
  const form = w.AsvFeedback.create({source:'windows',send,exists:id=>id==='A01-002'});
  form.open(btn,{serial:'A01-002'});
  const input = name => $('#asv-feedback-dialog [name='+name+']');
  const submit = $('.asv-submit');
  assert.equal(d.activeElement,input('category'));
  assert.equal(input('category').value,'question');
  input('serial').value = 'A02-111';
  submit.click();
  assert.equal(d.activeElement,input('serial'));
  input('serial').value = 'Ａ０１００２';
  input('message').value = '   ';
  submit.click();
  assert.equal(d.activeElement,input('message'));
  assert.equal(calls.length,0);
  input('message').value=' 解説が違います ';
  input('category').value='explanation';
  assert.equal($('#asv-feedback-dialog input[type=checkbox]'),null);
  submit.click();
  submit.click();
  assert.equal(calls.length,1);
  assert.equal(input('message').disabled,true);
  const id = calls[0].request_id;
  assert.match(id,/^[a-f\d-]{36}$/);
  assert.deepEqual(calls[0],{source:'windows',category:'explanation',serial:'A01-002',tag:null,message:'解説が違います',request_id:id});
  resolve({ok:false,message:'オフライン'});
  await tick();
  assert.match($('#asv-feedback-dialog [role=alert]').textContent,/オフライン/);
  assert.equal(input('message').value,' 解説が違います ');
  submit.click();
  assert.deepEqual(calls[1],calls[0]);
  resolve({ok:true,id:28});
  await tick();
  assert.equal(submit.hidden,true);
  assert.match(d.activeElement.textContent,/受付番号 28/);
  $('.asv-cancel').click();
  assert.equal(d.activeElement,btn);
  assert.equal($('#asv-feedback-dialog'),null);
});

test('guest and ASV login send minimal data with current token, tag-lab context, and fresh ID on edits',async t=>{
  const {w,$} = page(t,'tag_study');
  const requests = [];
  let active = null;
  w.fetch = async (url,opts) => {
    requests.push({url,...opts,body:JSON.parse(opts.body)});
    return Response.json({message:'再試行してください'},{status:503});
  };
  w.AsvFeedback.mountWeb({source:'tag_lab',client:{auth:{getSession:async()=>({data:{session:active}})}},context:()=>({tag:'上腕二頭筋'})});
  $('button[data-feedback]').click();
  assert.equal($('dialog [name=category]').value,'tag');
  assert.equal($('dialog [name=tag]').value,'上腕二頭筋');
  $('dialog textarea').value = '例';
  $('.asv-submit').click();
  await tick();
  active = session('teacher');
  $('dialog textarea').value = '例2';
  $('.asv-submit').click();
  await tick();
  assert.equal(requests[0].url,'https://worker.example/feedback');
  assert.equal(requests[0].headers.Authorization,undefined);
  assert.equal(requests[1].headers.Authorization,'Bearer teacher-token');
  assert.equal(requests[1].body.serial,null);
  assert.equal(requests[1].body.tag,'上腕二頭筋');
  assert.notEqual(requests[0].body.request_id,requests[1].body.request_id);
  assert.doesNotMatch(JSON.stringify(requests[1].body),/teacher|email|session/);
});

test('admin inbox: status, untrusted text, filters, account switches and late responses',async t=>{
  const {w,d,$} = page(t,'admin');
  let setAuth,delay,release;
  const summary={new_count:1,active_count:1,latest_id:31,arrivals:1};
  const calls=[];
  const row={id:31,status:'new',serial:'A02-111',category:'answer',revision:4,source:'mac',
    reporter_role:'student',message:'<img src="bad" onerror="alert(1)">',created_at:'2026-12-25T00:00:00Z'};
  w.SUPABASE_URL='https://test.invalid'; w.SUPABASE_KEY='public';
  w.supabase={createClient:()=>({auth:{getSession:async()=>({data:{session:null}}),onAuthStateChange:fn=>{setAuth=fn;}}})};
  w.fetch=async (url,options)=>{
    if (!url.includes('/admin/feedback')) return Response.json({users:[],per_user:[],ok:true});
    calls.push({url,options});
    if (options.method==='POST') return Response.json({ok:true,summary:{new_count:0,active_count:1}});
    if (delay) await new Promise(resolve=>{release=resolve;});
    return Response.json({items:[row],summary,has_more:false});
  };
  w.eval([...d.scripts].find(s=>!s.src).textContent);
  await tick();
  setAuth('SIGNED_IN',session('teacher'));
  assert.ok($('#feedbackInbox').hidden);
  assert.equal(calls.length,0);
  setAuth('SIGNED_IN',session());
  await tick();
  assert.ok(!$('#feedbackInbox').hidden);
  assert.equal(calls[0].options.headers.Authorization,'Bearer admin-token');
  assert.match(calls[0].url,/status=active/);
  assert.equal($('#feedbackList img'),null);
  assert.equal($('.feedback-message').textContent,row.message);
  assert.match($('#feedbackList a').href,/q=A02-111/);
  $('.feedback-triage select').value='reviewing';
  assert.equal($('.feedback-triage input'),null);
  $('.feedback-triage button').click();
  await tick();
  assert.deepEqual(JSON.parse(calls[1].options.body),{id:31,revision:4,status:'reviewing'});
  assert.equal($('.feedback-state').textContent,'対応中');
  assert.equal($('#feedbackCounts').textContent,'新着 0件　未完了 1件');
  delay=true;
  $('#feedbackFilters [name=serial]').value='ａ０２１１１';
  $('#feedbackFilters button').click();
  assert.match(calls.at(-1).url,/serial=A02-111/);
  setAuth('SIGNED_OUT',null);
  release();
  await tick();
  assert.equal($('#feedbackCounts').textContent,'');
  assert.equal($('#feedbackList').textContent,'');
  assert.ok($('#feedbackInbox').hidden);
});

test('no feedback notification permission, polling, or optional label controls remain', t=>{
  for (const name of ['admin','index']) {
    const {$,d} = page(t,name);
    assert.equal($('#feedbackNotify, #feedbackBadge, [name=label]'),null);
    assert.doesNotMatch(d.documentElement.outerHTML,/feedback-watch|AsvFeedbackWatch/);
  }
  for(const file of ['feedback','feedback-inbox']){
    const code=fs.readFileSync('web_app/shared/' + file + '.js','utf8');
    assert.doesNotMatch(code,/Notification|setInterval|ラベルを付ける|labels:|flags:/);
  }
});
