const {test} = require('node:test');
const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const vm = require('node:vm');
const source = readFileSync(require.resolve('../web_app/shared/school-ai.js'), 'utf8');
const origin = 'https://school.example';
const student = {access_token:'fixture-token',user:{id:'student'}};
function setup() {
  const ctx = vm.createContext({AbortController,setTimeout,clearTimeout});
  vm.runInContext(source,ctx);
  let session = student;
  const calls = [];
  const api = ctx.AhakiSchoolAPI.create({apiBase:origin+'/',supabaseClient:{
    auth:{getSession:async () => ({data:{session}})}
  },fetchImpl:async (url, init) => {
    calls.push({url,init,body:init.body && JSON.parse(init.body)});
    return Response.json(url.endsWith('/session') ? {user_id:'student',eligible:true} :
      url.endsWith('/chat') ? {answer:'確認用の回答',receipt:'receipt',candidate:{status:'published'}} : {status:'none'});
  }});
  return {api,calls,switchTo:next=>{session=next;}};
}

test('Web school questions use the existing authenticated settings, receipt and visibility contract', async () => {
  const {api,calls} = setup();
  assert.equal((await api.profile('student')).eligible,true);
  await api.setConsent('student',true);
  assert.deepEqual(calls[1].body,{source:'school',mode:'auto',school_auto_consent:true,web_share:true});
  const messages = [{role:'user',content:'学習上の疑問'}];
  const turn = {turnId:'turn',context:'症例と選択肢・正答・解説',serial:'A06-048',messages,webRevision:'confirmed'};
  const result = await api.send('student',turn);
  assert.equal(result.candidate.status,'published');
  assert.equal(calls[2].url,origin+'/desktop-ai/chat');
  assert.deepEqual(calls[2].body,{turn_id:'turn',context:turn.context,serial:turn.serial,messages,school_auto_consent:true,web_share_revision:'confirmed'});
  await api.retryCandidate('student',{...turn,receipt:result.receipt,prompt:messages[0].content,answer:result.answer,webRevision:'confirmed'});
  assert.equal(calls[3].body.web_share_revision,'confirmed');
  assert.equal(calls[3].body.receipt,'receipt');
  await api.withdraw('student','item');
  assert.deepEqual(calls[4].body,{id:'item',action:'withdraw'});
  await api.setConsent('student',false);
  assert.deepEqual(calls.at(-1).body,{source:'school',mode:'off',school_auto_consent:false,web_share:false});
  for (const {init} of calls) {
    assert.equal(init.headers.Authorization,'Bearer fixture-token');
    assert.equal(init.redirect,'error');
    assert.equal(init.cache,'no-store');
  }
});

test('Web chat does not send a question on a changed account or guest session', async () => {
  const {api,calls,switchTo} = setup();
  for (const session of [null,{...student,user:{id:'different'}},{...student,user:{id:'student',is_anonymous:true}}]) {
    switchTo(session);
    await assert.rejects(api.send('student',{}), {code:'unauthorized'});
  }
  assert.equal(calls.length,0);
});
