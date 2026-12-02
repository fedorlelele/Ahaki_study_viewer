const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const {JSDOM} = require('jsdom');
const component = fs.readFileSync('web_app/shared/school-chat.js','utf8');
const settle = () => new Promise(resolve => setImmediate(resolve));
async function waitForState(predicate, description) {
  const deadline = Date.now() + 5000;
  while (!predicate()) {
    if (Date.now() >= deadline) assert.fail(description);
    await new Promise(resolve => setTimeout(resolve, 5));
  }
}
const first = {serial:'A06-048', subject:'生理学', context:'問題1の解説'};
const second = {serial:'A10-002', context:'問題2の解説'};

function setup(t, {user = 'student', agreed = true, publicConsent = agreed, mobile = false} = {}) {
  const dom = new JSDOM('<main><button data-school-chat-serial="A06-048">開く</button></main>', {url:'https://asv.invalid/', runScripts:'outside-only'});
  t.after(() => dom.window.close());
  const w = dom.window, d = w.document, launcher = d.querySelector('button');
  w.matchMedia = () => ({matches:mobile, addEventListener() {}});
  if (mobile) Object.defineProperty(w,'visualViewport',{value:Object.assign(new w.EventTarget(),{height:780,offsetTop:0,scale:1})});
  const calls = [], notices = [];
  const session = id => id ? {user:{id}} : null;
  let notify;
  const auth = {
    onAuthStateChange(fn) { notify = fn; },
    getSession:async () => ({data:{session:session(user)}}),
    signInWithOtp:async value => { calls.push(['otp', value]); return {}; },
    verifyOtp:async value => { calls.push(['verify',value]); return {data:{session:session('confirmed')}}; }
  };
  const profile = {eligible:true,mode:agreed?'auto':'off',school_auto_consent:agreed,school_web:publicConsent,school_revision:'r1'};
  const service = {
    profile:async id => { calls.push(['profile',id]); return {...profile}; },
    setConsent:async (id,accept) => {
      calls.push(['consent',id,accept]);
      Object.assign(profile,{mode:accept?'auto':'off',school_auto_consent:accept,school_web:accept,school_revision:'r2'});
      return {...profile};
    },
    send: async (id,body) => { calls.push(['send',id,body]); return {answer:'**理由**',receipt:'rec',candidate:{status:'none'}}; },
    retryCandidate: async () => ({status:'published',item:{id:'item',question:'候補',answer:'解説',web_share:true}}),
    withdraw: async () => ({status:'none'})
  };
  w.AhakiSchoolAPI = {create:() => service};
  w.AhakiMarkdown = {render(el, value) { const strong = d.createElement('strong'); strong.textContent=value; el.append(strong); }};
  w.addEventListener('asv:question-qa-changed',e => notices.push(e.detail.serial));
  w.eval(component);
  const chat = w.AhakiSchoolChat.mount({supabaseClient:{auth},apiBase:'https://worker.invalid'});
  const $ = selector => d.querySelector(selector);
  const submit = name => $('[data-form="'+name+'"]').dispatchEvent(new w.Event('submit',{bubbles:true,cancelable:true}));
  const type = value => { $('#sc-input').value=value; $('#sc-input').dispatchEvent(new w.Event('input')); };
  const enter = options => $('#sc-input').dispatchEvent(new w.KeyboardEvent('keydown',{key:'Enter',bubbles:true,cancelable:true,...options}));
  return {w,d,$,service,calls,notices,chat,launcher,submit,type,enter,user:id=>notify(id?'SIGNED_IN':'SIGNED_OUT',session(id))};
}

test('per-question chat supports Markdown, Japanese input, follow-ups, reopening, and focus return', async t => {
  const ui=setup(t);
  ui.chat.open(first,ui.launcher); await waitForState(() => !ui.$('[data-form=send]').hidden, 'school profile is ready');
  assert.equal(ui.d.activeElement.id,'sc-title');
  assert.equal(ui.launcher.getAttribute('aria-expanded'),'true');
  ui.type('最初の質問');
  ui.enter({isComposing:true}); ui.enter({shiftKey:true}); ui.enter({keyCode:229});
  assert.ok(!ui.calls.some(c => c[0]==='send'));
  ui.enter(); await settle();
  assert.equal(ui.$('.sc-response .markdown-body strong').textContent,'**理由**');
  ui.type('続きの下書き');
  ui.chat.close();
  assert.equal(ui.d.activeElement,ui.launcher);
  ui.chat.open(second,ui.launcher); await settle();
  assert.equal(ui.$('#sc-input').value,'');
  assert.equal(ui.$('.sc-history').children.length,0);
  ui.chat.open(first,ui.launcher); await settle();
  assert.equal(ui.$('#sc-input').value,'続きの下書き');
  ui.enter(); await settle();
  assert.deepEqual(Array.from(ui.calls.filter(c=>c[0]==='send')[1][2].messages,m=>m.content),['最初の質問','**理由**','続きの下書き']);
});

test('the chat menu keeps reading controls out of the conversation and full-width reading preserves the draft', async t => {
  const ui = setup(t);
  ui.chat.open(first,ui.launcher);
  await waitForState(() => !ui.$('[data-form=send]').hidden, 'school profile is ready');
  ui.type('質問'); ui.enter(); await settle();
  ui.type('続きの質問');
  const options = ui.$('[data-act=options]');
  const expand = ui.$('[data-act=expand]');
  assert.equal(ui.$('#sc-options').hidden,true);
  assert.equal(ui.$('.sc-content').tabIndex,0);
  options.click();
  assert.equal(options.getAttribute('aria-expanded'),'true');
  assert.equal(ui.$('[data-form=send]').hidden,true);
  expand.click();
  assert.equal(ui.$('main').inert,true);
  assert.equal(expand.getAttribute('aria-pressed'),'true');
  assert.equal(ui.d.activeElement.textContent,'学校AIの回答');
  assert.equal(ui.$('#sc-input').value,'続きの質問');
  options.click(); expand.click();
  assert.equal(ui.$('main').inert,false);
  options.click(); ui.$('[data-act=read-answer]').click();
  assert.equal(ui.$('#sc-options').hidden,true);
  assert.equal(ui.d.activeElement.textContent,'学校AIの回答');
  ui.chat.close();
  assert.equal(ui.d.activeElement,ui.launcher);
});

test('school OTP login and mandatory shared settings precede sending; public auto-registration starts unchecked', async t => {
  const ui=setup(t,{user:null,agreed:false,mobile:true});
  ui.chat.open(first,ui.launcher); await waitForState(() => !ui.$('.sc-auth').hidden, 'email sign-in is ready');
  assert.equal(ui.$('main').inert,true);
  ui.$('#sc-email').value='any@example.com'; ui.submit('email'); await settle();
  assert.ok(!ui.calls.some(c=>c[0]==='otp'));
  ui.$('#sc-email').value='STUDENT@st.spec.ed.jp'; ui.submit('email'); await settle();
  assert.equal(ui.calls.find(c=>c[0]==='otp')[1].email,'student@st.spec.ed.jp');
  ui.$('#sc-code').value='１２３４５６'; ui.submit('code');
  await waitForState(() => ui.$('.sc-settings').open, 'verified account is prompted for consent');
  assert.equal(ui.calls.find(c=>c[0]==='verify')[1].token,'123456');
  assert.ok(ui.$('.sc-settings').open);
  assert.ok(ui.$('[data-form="send"]').hidden);
  assert.equal(ui.$('#sc-consent').checked,false);
  assert.equal(ui.d.querySelectorAll('.sc-settings input[type=checkbox]').length,1);
  ui.$('#sc-consent').click();
  ui.submit('settings'); await settle();
  assert.deepEqual(ui.calls.find(c=>c[0]==='consent'),['consent','confirmed',true]);
  ui.type('質問'); ui.enter(); await settle();
  assert.equal(ui.calls.find(c=>c[0]==='send')[2].webRevision,'r2');
  ui.chat.close(); assert.equal(ui.$('main').inert,false);
});

test('on a phone the question opens above the keyboard and returns to the same draft and reading position', async t => {
  const ui = setup(t,{mobile:true});
  ui.chat.open({...first,questionText:'問題と選択肢だけ',context:'正答と解説を含む内部コンテキスト'},ui.launcher);
  await waitForState(() => !ui.$('[data-form=send]').hidden,'school chat is ready');
  const view = ui.w.visualViewport, panel = ui.$('#school-chat-panel'), content = ui.$('.sc-content');
  Object.assign(view,{height:357,offsetTop:24}); view.dispatchEvent(new ui.w.Event('resize'));
  assert.equal(panel.style.getPropertyValue('--sc-view-height'),'357px');
  assert.equal(panel.style.getPropertyValue('--sc-view-top'),'24px');
  const reference = ui.$('[data-act=reference]');
  content.scrollTop=174; ui.type('途中の質問'); reference.click();
  assert.equal(ui.$('.sc-reference-text').textContent,'問題と選択肢だけ');
  assert.equal(ui.d.activeElement.id,'sc-reference-title');
  assert.equal(ui.$('[data-form=send]').hidden,true);
  assert.equal(content.hidden,true);
  assert.equal(reference.getAttribute('aria-expanded'),'true');
  ui.submit('send'); assert.ok(!ui.calls.some(call=>call[0]==='send'));
  ui.$('#sc-reference').scrollTop=81;
  panel.dispatchEvent(new ui.w.KeyboardEvent('keydown',{key:'Escape',bubbles:true}));
  assert.equal(ui.d.activeElement,reference);
  assert.equal(ui.$('#sc-input').value,'途中の質問');
  assert.equal(content.scrollTop,174);
  reference.click(); assert.equal(ui.$('#sc-reference').scrollTop,81); reference.click();
  ui.$('#sc-input').focus(); ui.enter(); await settle();
  assert.equal(ui.d.activeElement,content);
  view.scale=2; view.dispatchEvent(new ui.w.Event('resize'));
  assert.equal(panel.style.getPropertyValue('--sc-view-height'),'');
  ui.chat.close(); assert.equal(ui.d.activeElement,ui.launcher);
});

test('desktop-only legacy consent requires a fresh choice before school questions can be sent', async t => {
  const ui = setup(t, {agreed:true, publicConsent:false});
  ui.chat.open(first, ui.launcher);
  await waitForState(() => ui.$('.sc-settings').open, 'public consent is requested');
  assert.equal(ui.$('#sc-consent').checked,false);
  ui.type('再同意の前'); ui.submit('send');
  assert.ok(!ui.calls.some(call => ['consent','send'].includes(call[0])));
  ui.$('#sc-consent').click(); ui.submit('settings'); await settle();
  ui.type('再同意の後'); ui.submit('send'); await settle();
  assert.equal(ui.calls.find(call => call[0] === 'send')[2].webRevision,'r2');
  ui.$('#sc-consent').click(); ui.submit('settings'); await settle();
  assert.ok(ui.$('[data-form=send]').hidden);
  assert.deepEqual(ui.calls.filter(call => call[0] === 'consent').map(call => call[2]),[true,false]);
});

test('changing account clears conversations and discards an in-flight answer', async t => {
  const ui=setup(t);
  let complete;
  ui.service.send=async()=>new Promise(resolve=>{complete=resolve;});
  ui.chat.open(first,ui.launcher); await waitForState(() => !ui.$('[data-form=send]').hidden, 'school profile is ready');
  ui.type('前の利用者の相談'); ui.submit('send');
  ui.user('other'); await waitForState(() => ui.calls.some(c => c[0] === 'profile' && c[1] === 'other'), 'new profile is ready');
  complete({answer:'前の利用者の回答'}); await settle();
  assert.equal(ui.$('.sc-history').textContent,'');
  assert.equal(ui.$('#sc-input').value,'');
  ui.user('student'); await settle(); assert.equal(ui.$('.sc-history').textContent,'');
});

test('a failed candidate can be retried independently and its owner can withdraw it', async t => {
  const ui=setup(t);
  ui.service.send=async()=>({answer:'回答',receipt:'saved',candidate:{status:'error'}});
  ui.chat.open(first,ui.launcher); await waitForState(() => !ui.$('[data-form=send]').hidden, 'school profile is ready');
  ui.type('質問'); ui.enter(); await settle();
  ui.$('.sc-publication button').click(); await settle();
  assert.match(ui.$('.sc-publication').textContent,/公開|登録しました/);
  ui.w.confirm=()=>true; ui.$('.sc-publication button').click(); await settle();
  assert.match(ui.$('.sc-publication').textContent,/取り下げました/);
  assert.deepEqual(ui.notices,[first.serial,first.serial]);
});
