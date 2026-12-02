// Connect the production Worker handlers to the real PostgreSQL consent schema.
// Only the surrounding hosted services (Auth, PostgREST transport, Pages and OpenAI) are simulated.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const vm = require('node:vm');
const { randomUUID, webcrypto } = require('node:crypto');
const { PGlite } = require(process.env.AHAKI_PGLITE_MODULE || '@electric-sql/pglite');
const workerPath = join(__dirname, '../workers');
const source = readFileSync(join(workerPath, 'worker.js'), 'utf8').replace('export default {', 'globalThis.worker = {');
const json = (data, status = 200) => Response.json(data, {status});
const serial = 'A01-001';
const problem = {serial,subject:'生理学',stem:'体温が下がる理由はどれか。',choices:['蒸発','吸収'],answer_index:1,
  answer_indices:[1],answer_text:'蒸発',explanation_latest:'汗の蒸発で体から熱が奪われる。'};
const env = {SUPABASE_URL:'https://db.invalid',SUPABASE_ANON_KEY:'public-fixture',SUPABASE_SERVICE_KEY:'service-fixture',DESKTOP_OPENAI_KEY:'school-fixture'};
const identifier = name => {
  assert.match(name, /^[a-z_]+$/);
  return '"' + name + '"';
};

async function postgresResponse(db, resource, url, options) {
  const body = options.body ? JSON.parse(options.body) : {};
  const operation = options.method || 'GET';
  const args = [];
  function bind(value) { args.push(value); return '$' + args.length; }
  if (resource.startsWith('rpc/')) {
    const namedArgs = Object.entries(body).map(([name,value]) => identifier(name) + ' => ' + bind(value));
    const result = await db.query('select ' + identifier(resource.slice(4)) + '(' + namedArgs.join(',') + ') as result', args);
    return json(result.rows[0].result);
  }
  const table = identifier(resource);
  if (operation === 'POST') {
    assert.equal(resource, 'desktop_ai_usage');
    const cols = Object.keys(body).map(identifier);
    const vals = Object.values(body).map(bind);
    try { await db.query('insert into ' + table + '(' + cols + ') values (' + vals + ')', args); }
    catch (err) {
      if (err.code === 'PT403') return json({code:err.code},403);
      if (err.code === 'PT429') return json({code:err.code},429);
      if (err.code === '23505') return json({code:err.code},409);
      throw err;
    }
    return new Response(null, {status:201});
  }
  let sql;
  if (operation === 'PATCH') {
    assert.ok(['desktop_ai_usage','desktop_ai_qa'].includes(resource));
    sql = 'update ' + table + ' set ' + Object.entries(body).map(([key,value]) => identifier(key) + '=' + bind(value)).join(',');
  } else {
    const cols = url.searchParams.get('select').split(',').map(identifier);
    sql = 'select ' + cols.join(',') + ' from ' + table;
  }
  const clauses = [];
  for (const [key,value] of url.searchParams) {
    if (['select','order','limit','offset'].includes(key)) continue;
    if (value === 'not.is.null') clauses.push(identifier(key) + ' is not null');
    else {
      assert.ok(value.startsWith('eq.'));
      clauses.push(identifier(key) + '=' + bind(value.slice(3)));
    }
  }
  if (clauses.length) sql += ' where ' + clauses.join(' and ');
  if (operation === 'GET' && url.searchParams.has('limit')) {
    if (url.searchParams.has('order')) {
      const terms = url.searchParams.get('order').split(',').map(term => {
        const [column,direction] = term.split('.');
        assert.ok(['asc','desc'].includes(direction));
        return identifier(column) + ' ' + direction;
      });
      sql += ' order by ' + terms.join(',');
    }
    sql += ' limit ' + bind(Number(url.searchParams.get('limit'))) + ' offset ' + bind(Number(url.searchParams.get('offset')));
  }
  const result = await db.query(sql, args);
  return operation === 'PATCH' ? new Response(null, {status:204}) : json(result.rows);
}

test('desktop clients: school and personal chat sharing, public reads and budget via Worker and PostgreSQL', async () => {
  const db = new PGlite();
  const config = {...env, DESKTOP_AI_DEFAULT_EFFORT:'medium'};
  const alice = {id:randomUUID(),email:'student@st.spec.ed.jp',email_confirmed_at:'2026-12-01',app_metadata:{role:'student'}};
  const outside = {id:randomUUID(),email:'learner@example.com',email_confirmed_at:'2026-12-01',app_metadata:{}};
  const administrator = {id:randomUUID(),email:'admin@example.com',app_metadata:{role:'admin'}};
  const auth = {alice, outside, administrator};
  const providerCalls = [];
  const webId = randomUUID(), consentSerial = 'A01-003';
  let indexMissing = false;
  let nextAnswer = '汗の蒸発で熱が奪われます。', budget = false, omitUsage = false, redirectStatus = null;
  let schoolQuestionCount = 0, beforeSchoolInsert = null;
  let fetchError = null;
  const fetch = async (input, options = {}) => {
    const url = new URL(input);
    try {
      if (url.host === 'db.invalid') {
        if (url.pathname === '/auth/v1/user') {
          const user = auth[options.headers.Authorization.slice(7)];
          return user ? json(user) : json({},401);
        }
        const table = url.pathname.slice('/rest/v1/'.length);
        if (table === 'desktop_ai_usage' && options.method === 'POST' && beforeSchoolInsert) {
          const precondition = beforeSchoolInsert;
          beforeSchoolInsert = null;
          await precondition();
        }
        if (table === 'user_flags') return json(url.searchParams.get('user_id') === 'eq.' + auth.suspended?.id ? [{disabled:true}] : []);
        if (table === 'question_overrides') return json([]);
        if (indexMissing && table === 'rpc/desktop_ai_web_qa_index') return json({code:'PGRST202'},404);
        if (table === 'question_beginner_qa') return json([{updated_at:'2022-02-03T00:00:00Z',items:[{question:'従来の疑問',answer:'従来の解説'}]}]);
        if (table === 'question_qa') {
          assert.equal(options.headers.apikey,env.SUPABASE_ANON_KEY);
          assert.equal(options.headers.Authorization,'Bearer '+env.SUPABASE_ANON_KEY);
          assert.equal(url.searchParams.get('status'),'eq.ok');
        }
        return await postgresResponse(db, table, url, options);
      }
      if (url.host === 'fedorlelele.github.io') {
        if (url.pathname.endsWith('/questions_manifest.json')) return json({chunks:[{path:'questions/questions_0001.json',first_serial:serial,last_serial:consentSerial}]});
        if (url.pathname.endsWith('/questions/questions_0001.json')) return json([problem,{...problem,serial:consentSerial}]);
      }
      if (url.href === 'https://api.openai.com/v1/responses') {
        const body = JSON.parse(options.body);
        providerCalls.push(body);
        assert.equal(options.headers.Authorization, 'Bearer school-fixture');
        assert.equal(options.redirect,'manual'); // workerd rejects "error" and "follow" could send the school key elsewhere.
        if (redirectStatus) return new Response(null,{status:redirectStatus,headers:{Location:'https://untrusted.invalid/redirect'}});
        assert.equal(body.store,false);
        if (budget) return json({error:{code:'project_spend_limit_exceeded'}},429);
        const text = body.text?.format && JSON.parse(body.input).prompt === '汗はなぜ体温を下げますか？'
          ? JSON.stringify({eligible:true,question:'学校の学習用の疑問その'+(++schoolQuestionCount),answer:'汗の蒸発で熱が奪われるためです。'})
          : nextAnswer;
        return json({model:body.model,service_tier:body.service_tier,status:'completed',output:[{type:'message',content:[{type:'output_text',text}]}],usage:omitUsage ? undefined : {input_tokens:90,input_tokens_details:{cached_tokens:4,cache_write_tokens:8},output_tokens:12}});
      }
      throw new Error('Unexpected fixture request: ' + url.origin + url.pathname);
    } catch (err) { fetchError = err; throw err; }
  };
  const ctx = vm.createContext({Request,Response,Headers,URL,URLSearchParams,Date,Intl,atob,btoa,crypto:webcrypto,AbortSignal,TextEncoder,TextDecoder,fetch});
  vm.runInContext(source, ctx);
  async function invoke(path, body, user='alice', expected=200, personalKey=null) {
    const request = new Request('https://worker.invalid' + path, {
      method:body === undefined ? 'GET' : 'POST',
      headers:{...(user ? {Authorization:'Bearer '+user} : {}), ...(personalKey ? {'X-ASV-Personal-Key':personalKey} : {}), 'Content-Type':'application/json'},
      ...(body === undefined ? {} : {body:JSON.stringify(body)})
    });
    const response = await ctx.worker.fetch(request, config);
    const data = await response.json();
    if (fetchError) throw fetchError;
    assert.equal(response.status, expected, path + ' ' + JSON.stringify(data));
    return data;
  }
  const publicItems = async (user=null) => (await invoke('/desktop-ai/qa?serial='+serial+'&collection=community',undefined,user)).items;
  const beginnerItems = async (query='') => (await invoke('/desktop-ai/qa?serial='+serial+query,undefined,null)).items;
  let aliceSchoolRevision = null;
  const chatInput = () => ({school_auto_consent:true,web_share_revision:aliceSchoolRevision, serial, context:problem.stem, messages:[{role:'user', content:'汗はなぜ体温を下げますか？'}],turn_id:randomUUID()});
  const proposal = (asked, answer) => ({serial,context:asked.context,prompt:asked.messages.at(-1).content,
    turn_id:asked.turn_id,answer:answer.answer,receipt:answer.receipt,source:'school',web_share_revision:asked.web_share_revision});
  try {
    await db.exec('create role anon; create role authenticated; create role service_role bypassrls; create schema auth; create table auth.users (id uuid primary key, email text)');
    for (const file of ['desktop_personal_auth.sql','desktop_ai.sql','desktop_ai_usage_report.sql','desktop_ai_budget.sql']) await db.exec(readFileSync(join(workerPath,'sql',file),'utf8'));
    await db.query('insert into auth.users(id,email) values ($1,$2), ($3,$4), ($5,$6)', [alice.id,alice.email,outside.id,outside.email,administrator.id,administrator.email]);
    await db.exec('create table question_qa(id uuid primary key default gen_random_uuid(), serial text, question text, answer text, model text, view_count int, like_count int, created_at timestamptz default now(), status text, created_by uuid)');
    await db.query(`insert into question_qa(id,serial,question,answer,status,created_by) values
      ($1,$2,'Web掲載済みの疑問？','Webからの答え','ok',$3),(gen_random_uuid(),$2,'非公開','非公開','error',$3),
      (gen_random_uuid(),'A01-002','別の問題','別の答え','ok',$3)`,[webId,serial,alice.id]);
    assert.deepEqual((await publicItems()).map(x=>x.question),['Web掲載済みの疑問？']);
    const [web] = await publicItems('administrator');
    assert.equal(web.id,'web-'+webId); assert.equal(web.source,'shared');
    assert.equal(web.can_withdraw,false); assert.equal(web.mine,false); assert.ok(!('created_by' in web));
    assert.deepEqual((await publicItems('expired-token')).map(x=>x.id),[web.id]);
    await invoke('/desktop-ai/decision',{id:web.id,action:'withdraw'},'administrator',400);
    assert.deepEqual((await beginnerItems()).map(x=>x.question),['従来の疑問']);
    assert.deepEqual(await beginnerItems('&collection=beginner'),await beginnerItems());
    await invoke('/desktop-ai/qa?serial='+serial+'&collection=unknown',undefined,null,400);
    const initial = await invoke('/desktop-ai/session');
    assert.equal(initial.eligible,true); // An empty roster is sufficient.
    assert.equal(initial.preferred_provider,'school');
    assert.deepEqual(initial.models,[{id:'gpt-6.2-sol',efforts:['medium']}]);
    assert.equal(initial.default_model,'gpt-6.2-sol');
    assert.equal(initial.default_effort,'medium');
    assert.equal(initial.mode,null);
    assert.equal(initial.personal_mode,null);
    assert.equal(initial.school_web,null); assert.equal(initial.personal_web,null);
    assert.equal((await invoke('/desktop-ai/session',undefined,'outside')).eligible,false);
    assert.equal((await invoke('/desktop-ai/session',undefined,'outside')).preferred_provider,'personal');
    await invoke('/desktop-ai/provider',{provider:'school'},'outside',403);
    await invoke('/desktop-ai/chat',chatInput(),'outside',403);
    await invoke('/desktop-ai/chat',chatInput(),null,401);
    auth.unconfirmed = {...alice, email_confirmed_at:null};
    auth.similarDomain = {...alice, email:'student@dept.st.spec.ed.jp'};
    auth.anonymous = {...alice, is_anonymous:true};
    auth.suspended = {...alice, id:randomUUID()};
    for (const token of ['unconfirmed','similarDomain','anonymous']) {
      assert.equal((await invoke('/desktop-ai/session',undefined,token)).eligible,false);
      await invoke('/desktop-ai/chat',chatInput(),token,403);
    }
    await invoke('/desktop-ai/chat',chatInput(),'suspended',403);
    // Everyone with a verified address in this domain, regardless of ASV role.
    for (const role of ['student','teacher','admin','']) {
      auth.school = {...alice, id:randomUUID(),email:'member@ST.SPEC.ED.JP',app_metadata:{role}};
      assert.equal((await invoke('/desktop-ai/session',undefined,'school')).eligible,true);
    }
    assert.equal(providerCalls.length,0);
    // Legacy automatic sharing did not authorize use on the new mandatory terms.
    await db.query("select desktop_ai_set_provider_mode($1,'school','auto',true)",[alice.id]);
    assert.equal((await invoke('/desktop-ai/session')).school_auto_consent,false);
    assert.equal((await invoke('/desktop-ai/chat',chatInput(),'alice',403)).code,'school_auto_consent_required');
    await invoke('/desktop-ai/settings',{mode:'auto'},'alice',403);
    assert.equal(providerCalls.length,0);
    const terms = (accepted,web=accepted) => ({source:'school',mode:accepted?'auto':'off',school_auto_consent:accepted,web_share:web});

    await invoke('/desktop-ai/provider',{provider:'personal'});
    assert.equal((await invoke('/desktop-ai/session')).mode,'auto');
    assert.equal((await invoke('/desktop-ai/session')).personal_mode,null);
    aliceSchoolRevision = (await invoke('/desktop-ai/settings',terms(true))).school_revision;
    const legacy = chatInput(); delete legacy.school_auto_consent;
    await invoke('/desktop-ai/chat',legacy,'alice',403);
    assert.equal(providerCalls.length,0);
    assert.equal((await invoke('/desktop-ai/session')).preferred_provider,'personal');
    auth.secondStudent = {...alice,id:randomUUID(),email:'second@st.spec.ed.jp'};
    await db.query('insert into auth.users values ($1)', [auth.secondStudent.id]);
    const second = await invoke('/desktop-ai/session', undefined, 'secondStudent');
    assert.equal(second.preferred_provider,'school');
    assert.equal(second.mode,null);
    assert.equal(second.personal_mode,null);
    await invoke('/desktop-ai/settings',terms(false),'secondStudent');
    assert.equal((await invoke('/desktop-ai/session')).mode,'auto');
    const asked = chatInput(), answer = await invoke('/desktop-ai/chat',asked);
    assert.equal(answer.candidate.item.web_share,true);
    assert.ok(answer.receipt);
    assert.equal(answer.candidate.status,'published');
    assert.equal(providerCalls[0].model,'gpt-6.2-sol');
    assert.equal(providerCalls[0].service_tier,'default');
    assert.equal(providerCalls[0].max_output_tokens,8192);
    assert.equal(providerCalls[0].reasoning.effort,'medium');
    await invoke('/desktop-ai/candidate',{...proposal(asked,answer),answer:'異なる回答'},'alice',403);
    nextAnswer = JSON.stringify({eligible:true,question:'汗が体温を下げるのはなぜ？',answer:'汗の蒸発で熱が奪われるためです。'});
    const automatic = await invoke('/desktop-ai/candidate',proposal(asked,answer));
    assert.equal(automatic.status,'published');
    const calls = providerCalls.length;
    await invoke('/desktop-ai/candidate',proposal(asked,answer));
    assert.equal(providerCalls.length,calls);
    const publicItem = (await publicItems()).find(x => x.id === automatic.item.id);
    assert.equal(publicItem.id,automatic.item.id);
    for (const field of ['owner_id','email','turn_id','receipt','user_id']) assert.equal(field in publicItem,false);
    assert.equal(publicItem.mine,false);
    assert.equal(publicItem.can_withdraw,false);
    assert.equal((await publicItems('alice')).find(x=>x.id===automatic.item.id).mine,true);
    assert.equal((await publicItems('administrator')).find(x=>x.id===automatic.item.id).can_withdraw,true);
    assert.deepEqual((await beginnerItems()).map(x=>x.question),['従来の疑問']);
    const references = JSON.parse(providerCalls.at(-1).input).existing_questions;
    assert.deepEqual(references,['従来の疑問','Web掲載済みの疑問？']);

    const privateTurn = {serial, context:asked.context, turn_id:randomUUID(), source:'personal',prompt:'追加の疑問',answer:'個人の回答'};
    const before = providerCalls.length;
    await invoke('/desktop-ai/candidate',privateTurn,'alice',403);
    assert.equal(providerCalls.length,before);
    nextAnswer = JSON.stringify({eligible:true,question:'蒸発とは何ですか？',answer:'液体が気体になることです。'});
    const draft = await invoke('/desktop-ai/candidate',{...privateTurn, personal_opt_in:true});
    assert.equal(draft.status,'pending');
    assert.ok(!(await publicItems()).some(x => x.id === draft.item.id));
    await invoke('/desktop-ai/decision',{id:draft.item.id,action:'approve'},'outside',403);
    await invoke('/desktop-ai/decision',{id:draft.item.id,action:'approve'});
    const published = (await publicItems()).find(x => x.id === draft.item.id);
    assert.equal(published.question,draft.item.question); assert.equal(published.answer,draft.item.answer);

    await invoke('/desktop-ai/decision',{id:draft.item.id,action:'withdraw'});
    assert.ok(!(await publicItems()).some(x => x.id === draft.item.id));
    await invoke('/desktop-ai/settings',terms(false));
    const beforeOff = providerCalls.length;
    assert.equal((await invoke('/desktop-ai/candidate',{...privateTurn,turn_id:randomUUID(),personal_opt_in:true})).status,'none');
    assert.equal(providerCalls.length,beforeOff);
    const personalSetting = personal_mode => invoke('/desktop-ai/settings',{source:'personal',personal_mode,web_share:personal_mode === 'auto'});
    const personalCandidate = (revision,webRevision) => invoke('/desktop-ai/candidate',{
      ...privateTurn,turn_id:randomUUID(),personal_revision:revision,web_share_revision:webRevision
    });
    const review = await personalSetting('review');
    assert.equal(review.mode,'off'); assert.equal(review.school_auto_consent,false);
    assert.equal(review.personal_mode,'review');
    assert.ok(review.personal_revision);
    await invoke('/desktop-ai/provider',{provider:'school'});
    const afterSwitch = await invoke('/desktop-ai/session');
    assert.equal(afterSwitch.personal_revision,review.personal_revision);
    assert.equal(afterSwitch.preferred_provider,'school');
    // Foundation UUIDs may be serialized in uppercase, PostgreSQL returns lowercase.
    const forReview = await personalCandidate(review.personal_revision.toUpperCase());
    assert.equal(forReview.status,'pending');
    await invoke('/desktop-ai/settings',{source:'personal',personal_mode:'auto',web_share:false},'alice',403);
    const automaticPersonal = await personalSetting('auto');
    assert.notEqual(automaticPersonal.personal_revision,review.personal_revision);
    assert.ok(!(await publicItems()).some(x => x.id === forReview.item.id));
    const beforeStale = providerCalls.length;
    assert.equal((await personalCandidate(review.personal_revision)).status,'none');
    assert.equal(providerCalls.length,beforeStale);
    nextAnswer = JSON.stringify({eligible:true,question:'汗が乾くときの熱はどこから来ますか？',answer:'体の熱が汗の蒸発に使われます。'});
    assert.equal((await personalCandidate(automaticPersonal.personal_revision)).status,'none');
    assert.equal(providerCalls.length,beforeStale);
    const shared = await personalCandidate(automaticPersonal.personal_revision,automaticPersonal.personal_revision);
    assert.equal(shared.item.web_share,true);
    assert.equal(shared.status,'published');
    assert.ok((await publicItems()).some(x => x.id === shared.item.id));
    await personalSetting('off');
    assert.equal((await invoke('/desktop-ai/decision',{id:forReview.item.id,action:'approve'})).status,'none');
    assert.equal((await personalCandidate(automaticPersonal.personal_revision)).status,'none');
    const afterOff = await invoke('/desktop-ai/session');
    assert.equal(afterOff.mode,'off'); assert.equal(afterOff.personal_mode,'off');
    await invoke('/desktop-ai/chat',chatInput(),'alice',403);
    aliceSchoolRevision = (await invoke('/desktop-ai/settings',terms(true))).school_revision;
    budget = true;
    const stopped = await invoke('/desktop-ai/chat',chatInput(),'alice',429);
    assert.equal(stopped.code,'budget_exhausted');
    assert.equal((await publicItems()).length,3);
    await invoke('/admin/desktop_ai_usage',undefined,'alice',403);
    await invoke('/admin/desktop_ai_usage',undefined,null,401);
    auth.teacher = {...alice, app_metadata:{role:'teacher'}};
    await invoke('/admin/desktop_ai_usage',undefined,'teacher',403);
    await invoke('/admin/desktop_ai_usage?from=2026-02-31',undefined,'administrator',400);
    const report = await invoke('/admin/desktop_ai_usage',undefined,'administrator');
    assert.equal(report.users,1); assert.equal(report.questions,1); assert.equal(report.models[0].extractions,4);
    assert.equal(report.per_user.length,1);
    assert.equal(report.per_user[0].email,alice.email);
    assert.equal(report.per_user[0].questions,1); assert.equal(report.per_user[0].extractions,4);
    assert.ok(!('answer' in report.per_user[0]) && !('prompt' in report.per_user[0]));

    assert.ok(Number(report.estimated_usd) > 0);
    assert.equal(providerCalls.find(call => call.text?.format?.type === 'json_schema').max_output_tokens,2048);
    assert.equal((await db.query("select amount_usd::float8 as n from desktop_ai_budget_ledger join desktop_ai_usage using(id) where billing_state='rejected'")).rows[0].n,0);
    budget = false;
    // A second student shares only future, Web-aware turns on a separate question.
    const student = 'secondStudent';
    const webPath = '/desktop-ai/qa?collection=web-community&serial='+consentSerial;
    const webFeed = async (user=null) => {
      const result = await invoke(webPath,undefined,user);
      assert.equal(result.collection,'web-community');
      return result.items;
    };
    const index = () => invoke('/ai/question_qa_index',undefined,null);
    const ask = async (revision,expected=200) => {
      const body = {...chatInput(),serial:consentSerial,web_share_revision:revision};
      return {body, reply:await invoke('/desktop-ai/chat',body,student,expected)};
    };
    let sequence = 0;
    const preferences = body => invoke('/desktop-ai/settings',body,student);
    // Install a desktop-only preference and published row as created by the previous release.
    const [{previous}] = (await db.query("select desktop_ai_school_terms($1,true,false) as previous",[auth[student].id])).rows;
    await db.query("insert into desktop_ai_qa(owner_id,turn_id,serial,source,status,question,answer,published_at) values ($1,$2,$3,'school','published','従来の学校の疑問','回答',now())",
      [auth[student].id,randomUUID(),consentSerial]);
    assert.equal((await invoke('/desktop-ai/session',undefined,student)).school_auto_consent,false);
    const callsBeforeConsent = providerCalls.length;
    await invoke('/desktop-ai/settings',terms(true,false),student,403);
    await ask(previous.school_revision,403);
    assert.deepEqual(await webFeed(),[]);
    const optedIn = await preferences(terms(true,true));
    assert.notEqual(optedIn.school_revision,previous.school_revision);
    assert.equal(optedIn.school_web,true); assert.equal(optedIn.personal_web,null);
    await invoke('/desktop-ai/settings',{mode:'auto',web_share:'true'},student,400);
    const scope = {web_share_revision:optedIn.school_revision};
    assert.equal((await preferences(terms(true))).school_revision,optedIn.school_revision);
    await ask(undefined,403); await ask(previous.school_revision,403);
    assert.equal(providerCalls.length,callsBeforeConsent);
    assert.deepEqual(await webFeed(),[]);
    const current = await ask(scope.web_share_revision);
    const schoolWeb = current.reply.candidate;
    assert.equal(schoolWeb.status,'published'); assert.equal(schoolWeb.item.web_share,true);
    assert.equal(schoolWeb.item.web_share_revision,scope.web_share_revision);
    const [post] = await webFeed('administrator');
    assert.deepEqual(Object.keys(post).sort(),['answer','id','published_at','question']);
    assert.equal(post.id,'desktop-'+schoolWeb.item.id); assert.equal(post.question,schoolWeb.item.question);
    assert.deepEqual(await webFeed(),[post]);
    // Even under the current settings, a receipt issued without Web consent cannot be upgraded on retry.
    await db.query("update desktop_ai_usage set web_share_revision=null where id=$1",[current.reply.receipt]);
    const callsBeforeRetry = providerCalls.length;
    const oldRetry = await invoke('/desktop-ai/candidate',{...proposal(current.body,current.reply),serial:consentSerial,...scope},student);
    assert.equal(oldRetry.status,'none');
    assert.equal(providerCalls.length,callsBeforeRetry);
    const listed = await index(); assert.ok(listed.serials.includes(consentSerial));
    assert.equal(Date.parse(listed.latest_by_serial[consentSerial]),Date.parse(post.published_at));
    indexMissing = true;
    const preMigrationIndex = await index();
    assert.ok(preMigrationIndex.serials.includes(serial)); assert.ok(!preMigrationIndex.serials.includes(consentSerial));
    indexMissing = false;
    await preferences(terms(false));
    await invoke('/desktop-ai/decision',{id:schoolWeb.item.id,action:'withdraw'},student);
    assert.deepEqual(await webFeed(),[]); assert.ok(!(await index()).serials.includes(consentSerial));

    const optPersonal = () => preferences({source:'personal',personal_mode:'review',web_share:true});
    const personalConsent = await optPersonal();
    assert.equal(personalConsent.school_auto_consent,false);
    assert.equal(personalConsent.school_web,false); assert.equal(personalConsent.personal_web,true);
    const personalFields = {web_share_revision:personalConsent.personal_revision};
    const propose = async (revision,fields) => {
      nextAnswer = JSON.stringify({eligible:true,question:'個人の新しい疑問その'+(++sequence),answer:'回答'});
      return invoke('/desktop-ai/candidate',{...privateTurn,serial:consentSerial,turn_id:randomUUID(),
        personal_revision:revision,...fields},student);
    };
    const approve = (item,fields) => invoke('/desktop-ai/decision',{id:item.id,action:'approve',...fields},student);
    const oldClient = await propose(personalConsent.personal_revision,{});
    assert.equal(oldClient.status,'pending'); assert.equal(oldClient.item.web_share,false);
    assert.equal((await approve(oldClient.item,personalFields)).item.web_share,false);
    const legacyApproval = await propose(personalConsent.personal_revision,personalFields);
    assert.equal(legacyApproval.item.web_share,true);
    assert.equal((await approve(legacyApproval.item,{})).item.web_share,false);
    const wrongScope = await propose(personalConsent.personal_revision,personalFields);
    assert.equal((await approve(wrongScope.item,{web_share_revision:randomUUID()})).item.web_share,false);
    const revoked = await propose(personalConsent.personal_revision,personalFields);
    await preferences({source:'personal',personal_mode:'review',web_share:false});
    const rejoined = await optPersonal();
    assert.notEqual(rejoined.personal_revision,personalConsent.personal_revision);
    assert.equal((await approve(revoked.item,{web_share_revision:rejoined.personal_revision})).item.web_share,false);
    assert.equal((await propose(personalConsent.personal_revision,personalFields)).status,'none');
    const personalNew = {web_share_revision:rejoined.personal_revision};
    const eligibleDraft = await propose(rejoined.personal_revision,personalNew);
    assert.deepEqual(await webFeed(),[]);
    assert.equal((await approve(eligibleDraft.item,personalNew)).item.web_share,true);
    assert.deepEqual((await webFeed()).map(row=>row.id),['desktop-'+eligibleDraft.item.id]);
    await invoke('/desktop-ai/settings',{source:'personal',personal_mode:'auto'},student,403);
    await db.query("select desktop_ai_set_provider_mode($1,'personal','auto',false)",[auth[student].id]);
    const legacyPersonal = await invoke('/desktop-ai/session',undefined,student);
    assert.equal(legacyPersonal.personal_mode,null);
    const beforeLegacyPersonal = providerCalls.length;
    assert.equal((await propose(legacyPersonal.personal_revision,{web_share_revision:legacyPersonal.personal_revision})).status,'none');
    assert.equal(providerCalls.length,beforeLegacyPersonal);
    await invoke('/desktop-ai/settings',{...terms(false),web_share:true},student,403);
    // Only the two explicitly all-platform automatic publications appear in this feed.
    const mainWebFeed = await invoke('/desktop-ai/qa?collection=web-community&serial='+serial,undefined,null);
    assert.deepEqual(mainWebFeed.items.map(row => row.id).sort(),[automatic,shared].map(result => 'desktop-'+result.item.id).sort());
    await personalSetting('review');
    nextAnswer = JSON.stringify({eligible:true,question:'Web掲載済みの疑問',answer:'重複回答'});
    const duplicate = await invoke('/desktop-ai/candidate',{...privateTurn,turn_id:randomUUID(),personal_opt_in:true});
    assert.equal(duplicate.status,'none');
    const communityRefs = JSON.parse(providerCalls.at(-1).input).existing_questions;
    assert.ok(communityRefs.includes('Web掲載済みの疑問？') && communityRefs.includes(publicItem.question));
    assert.ok(communityRefs.includes('従来の疑問'));
    for (const status of [301,307]) {
      redirectStatus = status;
      const beforeRedirect = providerCalls.length;
      const refused = await invoke('/desktop-ai/chat',chatInput(),'alice',503);
      assert.equal(refused.code,'upstream_unavailable');
      assert.equal(providerCalls.length,beforeRedirect+1);
    }
    redirectStatus = null; omitUsage = true;
    const noUsage = chatInput();
    await invoke('/desktop-ai/chat',noUsage);
    const unknown = await db.query('select amount_usd::float8 as n,closed_at from desktop_ai_budget_ledger join desktop_ai_usage using(id) where turn_id=$1 and kind=\'chat\'',[noUsage.turn_id]);
    assert.equal(unknown.rows[0].n,4.73288);
    assert.ok(unknown.rows[0].closed_at);
    await invoke('/desktop-ai/chat',noUsage,'alice',409);
    const currentCalls = providerCalls.length;
    await db.exec("insert into desktop_ai_budget_ledger values(gen_random_uuid(),now(),now(),59.50,false)");
    assert.equal((await invoke('/desktop-ai/chat',chatInput(),'alice',429)).code,'budget_exhausted');
    await personalSetting('review');
    await invoke('/desktop-ai/candidate',{...privateTurn,turn_id:randomUUID(),personal_opt_in:true},'alice',429);
    assert.equal(providerCalls.length,currentCalls); // Both refusals occurred before OpenAI.
    assert.equal((await publicItems()).length,4);
    // Revoke after the Worker's first terms read. PostgreSQL must reject before any charge or upstream call.
    await db.query("delete from desktop_ai_budget_ledger where amount_usd=59.5");
    beforeSchoolInsert = () => db.query("select desktop_ai_school_terms($1,false,false)",[alice.id]);
    assert.equal((await invoke('/desktop-ai/chat',chatInput(),'alice',403)).code,'school_auto_consent_required');
    assert.equal(providerCalls.length,currentCalls);

    // A non-school ChatGPT publisher owns only its rows. No ASV login or school-funded call.
    const {randomBytes,createHash} = require('node:crypto');
    const externalKey = randomBytes(32).toString('base64url'), otherKey = randomBytes(32).toString('base64url');
    for (const key of [externalKey,otherKey]) {
      const hash = value => createHash('sha256').update(value).digest('hex');
      await db.query("select desktop_ai_activate_personal($1,$2)",[hash(key),hash('ASV publishing credential v1:'+key)]);
    }
    const ext = (path, body, expected=200, key=externalKey) => invoke('/desktop-ai/personal/'+path,body,null,expected,key);
    const pref = (mode,web) => ext('settings',{personal_mode:mode,web_share:web});
    const send = (revision,fields={}) => ext('candidate',{turn_id:randomUUID(),serial:consentSerial,question:'個人版での疑問？',answer:'共有する短い回答です。',
      personal_revision:revision,...fields});
    await ext('session',undefined,401,'invalid');
    assert.deepEqual(await ext('session'),{personal_mode:null,personal_revision:null,personal_web:null});
    const ep = await pref('review',false);
    const ed = await send(ep.personal_revision);
    assert.equal(ed.status,'pending');
    await ext('settings',{personal_mode:'auto',web_share:false},403);
    const [legacyActor] = (await db.query("select actor_id from desktop_ai_personal_settings where personal_revision=$1",[ep.personal_revision])).rows;
    await db.query("select desktop_ai_set_personal_sharing($1,'auto',false)",[legacyActor.actor_id]);
    const oldExternal = await ext('session');
    assert.equal(oldExternal.personal_mode,null);
    assert.equal((await send(oldExternal.personal_revision,{web_share_revision:oldExternal.personal_revision})).status,'none');
    const changed = await pref('auto',true);
    assert.equal((await send(changed.personal_revision,{question:'範囲の指定がない新しい質問'})).status,'none');
    assert.equal((await send(ep.personal_revision)).status,'none');
    await ext('decision',{id:ed.item.id,action:'approve'},404,otherKey);
    assert.equal((await ext('decision',{id:ed.item.id,action:'approve',web_share_revision:changed.personal_revision})).item.web_share,false);
    await ext('decision',{id:ed.item.id,action:'withdraw'});
    assert.equal((await send(changed.personal_revision,{question:'患者氏名は山田です。',web_share_revision:changed.personal_revision})).status,'none');
    const externalTurn = randomUUID();
    const publishingProof = {turn_id:externalTurn,web_share_revision:changed.personal_revision};
    const sharedExternal = await send(changed.personal_revision,publishingProof);
    assert.equal(sharedExternal.item.web_share,true); assert.equal(sharedExternal.status,'published');
    assert.deepEqual(await send(changed.personal_revision,publishingProof),sharedExternal);
    assert.equal((await send(changed.personal_revision,{web_share_revision:changed.personal_revision})).status,'none'); // Different turn, same published text.
    const feed = '/desktop-ai/qa?serial='+consentSerial+'&collection=all';
    for (const [key,owns] of [[externalKey,true],[otherKey,false],[null,false]]) {
      const list = await invoke(feed,undefined,null,200,key);
      assert.ok(list.items.some(r=>r.source==='existing'));
      const ownItem = list.items.find(r=>r.id===sharedExternal.item.id);
      assert.equal(ownItem.mine,owns); assert.equal(ownItem.can_withdraw,owns);
      assert.deepEqual(Object.keys(ownItem).sort(),['answer','can_withdraw','id','mine','published_at','question','source']);
    }
    assert.ok((await webFeed()).some(r=>r.id==='desktop-'+sharedExternal.item.id));
    await invoke('/desktop-ai/decision',{id:sharedExternal.item.id,action:'withdraw'},'administrator');
    assert.ok(!(await webFeed()).some(r=>r.id==='desktop-'+sharedExternal.item.id));
    assert.equal((await send(changed.personal_revision,publishingProof)).status,'none');
    await pref('off',false);
    assert.equal((await send(changed.personal_revision)).status,'none');
    // Multiple public submissions from one personal actor are throttled in the same transaction.
    const limiting = await pref('review',false);
    await db.query(`insert into desktop_ai_qa(personal_actor_id,turn_id,serial,source,status)
      select a.id,gen_random_uuid(),$1,'personal','none' from desktop_ai_personal_actors a cross join generate_series(1,20) n`,[serial]);
    const over = await ext('candidate',{turn_id:randomUUID(),serial,question:'別の疑問？',answer:'新たな回答',personal_revision:limiting.personal_revision},429);
    assert.equal(over.code,'rate_limited');
    assert.equal(providerCalls.length,currentCalls);
    // Read a second PostgREST page without exposing more rows in the old, unqualified client view.
    await db.query("insert into question_qa(serial,question,answer,status) select $1,'Webの追加'||n,'追加回答','ok' from generate_series(1,100) n",[serial]);
    const paged = await publicItems();
    assert.equal(paged.length,104);
    assert.equal(new Set(paged.map(x=>x.id)).size,104);
    const combined = await beginnerItems('&collection=all');
    assert.equal(combined.at(-1).question,'従来の疑問');
    assert.equal(combined.at(-1).published_at,'2022-02-03T00:00:00Z');
    for (const list of [paged,combined]) {
      const dates = list.map(item=>Date.parse(item.published_at));
      assert.ok(dates.every(Number.isFinite));
      assert.deepEqual(dates,[...dates].sort((a,b)=>b-a));
    }
    assert.equal((await beginnerItems()).length,1);
  } finally { await db.close(); }
});

test('the public Q&A editor uses the same booklet, corrections and answer rules as the reader', async () => {
  const reader = require('../web_app/shared/questions.js');
  const serial = 'B20-095';
  // This combination occurs in B20-095; the thirteen answer_none items use
  // an empty default key for an entirely different reason.
  const normal = {serial, stem:'試験問題', choices:['一番','二番','三番','四番'], case_text:'症例',
    answer_variants:{default:[1],braille:[1,2]}, answer_indices:[1], answer_index:1, answer_none:false,
    answer_notes:['採点上の注記','（点字：１．２．）'], explanation_latest:'最新の通常解説',
    override_updated_at:'2026-10-10T00:00:00Z'};
  const edits = [
    [normal, null],
    [normal, {updated_at:'2026-10-09T00:00:00Z',answer_index:4,explanation:'旧版'}],
    [normal, {updated_at:'2026-10-11T00:00:00Z',case_text:'最新症例',answer_indices:[2,3],explanation:'更新版'}],
    [normal, {updated_at:'2026-10-11T00:00:00Z',answer_none:true}],
    [{...normal,answer_variants:{default:[]},answer_indices:[],answer_none:true,answer_index:null}, null],
    [{...normal,answer_variants:undefined,answer_indices:[],answer_index:4}, null],
  ];
  for (const [base, change] of edits) {
    const fetch = async input => {
      const url = new URL(input);
      if (url.pathname.endsWith('/questions_manifest.json'))
        return json({chunks:[{first_serial:serial,last_serial:serial,path:'questions/questions_0016.json'}]});
      if (url.pathname.endsWith('/questions/questions_0016.json')) return json([base]);
      assert.equal(url.pathname,'/rest/v1/question_overrides');
      return json(change ? [change] : []);
    };
    const ctx = vm.createContext({fetch});
    vm.runInContext(source,ctx);
    const official = await ctx.desktopCanonicalQuestion(env,serial);
    const merged = reader.applyQuestionOverride(base,change);
    assert.deepEqual(Array.from(official.answers.default),reader.getAnswerIndices(merged));
    assert.deepEqual(Object.keys(official.answers),['default']);
    assert.equal(official.answer_none,Boolean(merged.answer_none));
    assert.equal(official.answer_label,merged.answer_none ? 'なし（全員正解）' : reader.formatAnswerLabel(merged));
    assert.equal(official.answer_notes,reader.getAnswerNote(merged));
    assert.equal(official.explanation,merged.explanation_latest);
    assert.equal(official.case_text,merged.case_text);
  }
});
