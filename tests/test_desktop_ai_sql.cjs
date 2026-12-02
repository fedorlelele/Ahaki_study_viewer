// Exercise the publication and consent transactions against PostgreSQL, without cloud credentials.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const { randomUUID } = require('node:crypto');
const { PGlite } = require(process.env.AHAKI_PGLITE_MODULE || '@electric-sql/pglite');

test('desktop school AI: database privacy, per-account consent, publication and costs', async t => {
  const db = new PGlite();
  const owner = randomUUID(), other = randomUUID();
  const migration = name => readFileSync(join(__dirname, '../workers/sql', name), 'utf8');
  const one = async (sql, params = []) => (await db.query(sql, params)).rows[0];
  const rpc = async (sql, params) => (await one('select public.' + sql + ' as result', params)).result;
  const mode = value => rpc('desktop_ai_set_mode($1,$2)', [owner, value]);
  const personalMode = value => rpc('desktop_ai_set_provider_mode($1,$2,$3)', [owner,'personal',value]);
  const decision = (id, action, user = owner, admin = false) =>
    rpc('desktop_ai_decide($1,$2,$3,$4)', [user, id, action, admin]);
  const begin = async (source, perProvider = false) => {
    const settings = await one('select revision,personal_revision from desktop_ai_settings where user_id=$1', [owner]);
    const revision = source === 'personal' ? (settings.personal_revision ?? settings.revision) : settings.revision;
    const turn = randomUUID();
    const args = [owner, turn, source, 'A01-001', revision];
    const start = () => perProvider
      ? rpc('desktop_ai_begin_candidate($1,$2,$3,$4,$5,$6)', [...args, true])
      : rpc('desktop_ai_begin_candidate($1,$2,$3,$4,$5)', args);
    const result = await start();
    assert.equal(result.status, 'generate');
    return { start, finish: (question, answer) => rpc('desktop_ai_finish_candidate($1,$2,$3,$4,$5,$6)',
      [owner, turn, result.lease, revision, question, answer]) };
  };
  try {
    await db.exec('create role anon; create role authenticated; create role service_role bypassrls; create schema auth; create table auth.users (id uuid primary key, email text)');
    // The prior desktop release stored only a required school mode.
    await db.exec(`create table desktop_ai_settings (
      user_id uuid primary key references auth.users(id) on delete cascade,
      mode text not null check (mode in ('auto','review','off')),
      revision uuid not null default gen_random_uuid())`);
    await db.query('insert into auth.users(id,email) values ($1,$2), ($3,$4)', [owner,'first@st.spec.ed.jp',other,'second@st.spec.ed.jp']);
    const original = await one("insert into desktop_ai_settings(user_id,mode) values ($1,'auto') returning revision",[owner]);
    await db.exec(migration('desktop_personal_auth.sql'));
    for (let i = 0; i < 2; i++) {
      await db.exec(migration('desktop_ai.sql'));
      await db.exec(migration('desktop_ai_usage_report.sql'));
    }
    const updated = await one('select mode,revision,personal_mode,personal_revision from desktop_ai_settings where user_id=$1',[owner]);
    assert.deepEqual(updated, {mode:'auto',revision:original.revision,personal_mode:null,personal_revision:null});
    await t.test('client roles cannot read candidates, transcripts or usage, or approve by direct RPC', async () => {
      for (const role of ['anon','authenticated']) {
        const row = await one(`select
          has_table_privilege($1,'public.desktop_ai_qa','select') as qa,
          has_table_privilege($1,'public.desktop_ai_students','insert') as enroll,
          has_table_privilege($1,'public.desktop_ai_settings','update') as consent,
          has_table_privilege($1,'public.desktop_ai_personal_settings','select') as external_settings,
          has_function_privilege($1,'public.desktop_ai_school_terms(uuid,boolean,boolean)','execute') as school_terms,
          has_function_privilege($1,'public.desktop_ai_set_personal_sharing(uuid,text,boolean)','execute') as external_settings_rpc,
          has_function_privilege($1,'public.desktop_ai_personal_submit(uuid,uuid,text,uuid,uuid,text,text)','execute') as external_submit,
          has_function_privilege($1,'public.desktop_ai_personal_decide(uuid,uuid,text,uuid,boolean)','execute') as external_decide,
          has_table_privilege($1,'public.desktop_ai_usage','select') as usage,
          has_function_privilege($1,'public.desktop_ai_decide(uuid,uuid,text,boolean)','execute') as decide,
          has_function_privilege($1,'public.desktop_ai_web_qa_index()','execute') as web_index,
          has_function_privilege($1,'public.desktop_ai_set_provider_mode(uuid,text,text,boolean)','execute') as web_consent,
          has_function_privilege($1,'public.desktop_ai_decide(uuid,uuid,text,boolean,uuid)','execute') as web_decide,
          has_function_privilege($1,'public.desktop_ai_begin_candidate(uuid,uuid,text,text,uuid,boolean,uuid)','execute') as web_candidate,
          has_function_privilege($1,'public.desktop_ai_usage_report(date,date)','execute') as report`, [role]);
        assert.ok(Object.values(row).every(v => v === false));
      }
    });
    await t.test('legacy personal opt-in always requires per-item approval, even with school auto', async () => {
      await mode('auto');
      const candidate = await begin('personal');
      assert.equal((await candidate.start()).status, 'busy');
      const draft = await candidate.finish('個人の質問', '共有する回答');
      assert.equal(draft.status, 'pending');
      assert.equal((await decision(draft.item.id, 'approve', other)).status, 'missing');
      assert.equal((await one("select count(*)::int as n from desktop_ai_qa where status='published'")).n, 0);
      const published = await decision(draft.item.id, 'approve');
      assert.deepEqual(published, { status:'published', item:draft.item });
      assert.deepEqual(await decision(draft.item.id, 'approve'), published);
      assert.equal((await decision(draft.item.id, 'withdraw', other, true)).status, 'none');
    });
    await t.test('school auto-publishes once; changing settings during extraction prevents publication and off clears pending previews', async () => {
      const candidate = await begin('school');
      const published = await candidate.finish('学校の質問？','短い回答');
      assert.equal(published.status, 'published');
      assert.deepEqual(await candidate.start(), published);
      assert.equal((await (await begin('school')).finish('学校の質問','重複した回答')).status, 'none');
      await mode('review');
      const pending = await (await begin('school')).finish('別の疑問？','回答');
      const inFlight = await begin('school');
      await mode('off');
      await mode('auto');
      assert.equal((await decision(pending.item.id, 'approve')).status, 'none');
      assert.equal((await inFlight.finish('古い候補', '古い回答')).status, 'none');
      assert.equal((await decision(published.item.id, 'withdraw')).status, 'none');
    });
    await t.test('independent revisions protect in-flight personal turns and pending previews across devices', async () => {
      await mode('review');
      await personalMode('auto');
      const schoolDraft = await (await begin('school')).finish('学校での疑問','学校の回答');
      const inFlight = await begin('personal', true);
      await personalMode('off');
      assert.equal((await inFlight.finish('個人の古い疑問','個人の古い回答')).status,'none');
      assert.equal((await decision(schoolDraft.item.id, 'approve')).status, 'published');
      await personalMode('review');
      const reviewDraft = await (await begin('personal', true)).finish('個人用の要承認','候補本文');
      assert.equal(reviewDraft.status,'pending');
      await personalMode('auto');
      await mode('off');
      assert.equal((await decision(reviewDraft.item.id, 'approve')).status,'published');
      assert.equal((await (await begin('personal',true)).finish('個人用の自動登録','自動登録する回答')).status,'published');
      // A previously published client announces that legacy manual drafts require preview.
      await mode('auto');
      const previousVersion = await begin('personal');
      assert.equal((await previousVersion.finish('旧版から個別送信した質問','承認を待つ回答')).status,'pending');
    });
    await t.test('personal consent can be recorded before school consent', async () => {
      const initialPersonal = await rpc('desktop_ai_set_provider_mode($1,$2,$3)',[other,'personal','review']);
      assert.equal(initialPersonal.mode,null); assert.equal(initialPersonal.personal_mode,'review');
      const laterSchool = await rpc('desktop_ai_set_mode($1,$2)',[other,'off']);
      const settings = await one('select mode,personal_revision from desktop_ai_settings where user_id=$1',[other]);
      assert.equal(laterSchool.mode,'off'); assert.equal(settings.personal_revision,initialPersonal.personal_revision);
    });
    await t.test('usage report uses inclusive UTC dates and counts chat answers separately from extractions', async () => {
      const insert = (user, kind, model, date) => db.query(`insert into desktop_ai_usage
        (user_id,turn_id,kind,model,status,input_tokens,cached_tokens,output_tokens,estimated_usd,created_at)
        values($1,$2,$3,$4,'complete',40,10,20,0.001,$5)`, [user, randomUUID(), kind, model, date]);
      await insert(owner, 'chat', 'model-a', '2026-12-01T00:00:00Z');
      await insert(owner, 'candidate', 'model-a', '2026-12-31T23:59:59Z');
      await insert(other, 'chat', 'model-b', '2026-12-12T12:00:00Z');
      await insert(owner, 'chat', 'model-a', '2027-01-01T00:00:00Z');
      const report = await rpc('desktop_ai_usage_report($1,$2)', ['2026-12-01','2026-12-31']);
      assert.equal(report.users, 2); assert.equal(report.questions, 2); assert.equal(report.estimated_usd, 0.003);
      const first = report.per_user.find(entry => entry.user_id === owner);
      const second = report.per_user.find(entry => entry.user_id === other);
      assert.equal(first.email,'first@st.spec.ed.jp'); assert.equal(first.questions,1);
      assert.equal(first.extractions,1); assert.equal(first.input_tokens,80); assert.equal(first.cached_input_tokens,20);
      assert.equal(first.output_tokens,40); assert.equal(first.estimated_usd,0.002);
      assert.equal(second.email,'second@st.spec.ed.jp'); assert.equal(second.extractions,0); assert.equal(second.estimated_usd,0.001);
      assert.deepEqual(report.models[0], { model:'model-a', questions:1, extractions:1, input_tokens:80,
        cached_input_tokens:20, output_tokens:40, estimated_usd:0.002 });
    });
  } finally { await db.close(); }
});

test('Web consent migration and legacy RPC signatures never expand old publications', async () => {
  const db = new PGlite();
  const owner = randomUUID(), oldPost = randomUUID(), pending = randomUUID();
  const sql = readFileSync(join(__dirname,'../workers/sql/desktop_ai.sql'),'utf8');
  try {
    await db.exec('create role anon; create role authenticated; create role service_role bypassrls; create schema auth; create table auth.users(id uuid primary key,email text)');
    await db.query('insert into auth.users values($1)',[owner]);
    // A populated table from the desktop-only release, without the new audience columns.
    await db.exec(`create table desktop_ai_qa (
      id uuid primary key, owner_id uuid references auth.users(id), turn_id uuid, serial text, source text, status text,
      question text, answer text, lease uuid, started_at timestamptz default now(), published_at timestamptz,
      personal_per_settings boolean not null default false, unique(owner_id,turn_id))`);
    await db.query(`insert into desktop_ai_qa(id,owner_id,turn_id,serial,source,status,question,answer,published_at)
      values($1,$2,gen_random_uuid(),'A06-048','school','published','旧公開','旧回答',now()),
            ($3,$2,gen_random_uuid(),'A06-048','school','pending','旧候補','旧回答',null)`,[oldPost,owner,pending]);
    await db.exec(readFileSync(join(__dirname,'../workers/sql/desktop_personal_auth.sql'),'utf8'));
    await db.exec(sql);
    const settings = async (mode,web) => (await db.query('select desktop_ai_set_provider_mode($1,$2,$3,$4) as v',
      [owner,'school',mode,web])).rows[0].v;
    const consent = await settings('review',true);
    assert.ok(consent.school_web && consent.school_revision);
    await db.exec(sql);
    const approveOld = await db.query("select desktop_ai_decide($1,$2,'approve',false,$3) as v",[owner,pending,consent.school_revision]);
    assert.equal(approveOld.rows[0].v.status,'published'); assert.equal(approveOld.rows[0].v.item.web_share,false);
    const unchanged = (await db.query("select desktop_ai_set_provider_mode($1,'school','review') as v",[owner])).rows[0].v;
    assert.equal(unchanged.school_web,true); assert.equal(unchanged.school_revision,consent.school_revision);
    const changed = (await db.query("select desktop_ai_set_mode($1,'auto') as v",[owner])).rows[0].v;
    assert.equal(changed.school_web,null); assert.notEqual(changed.school_revision,consent.school_revision);
    const rows = (await db.query("select status,web_share_revision from desktop_ai_qa order by id")).rows;
    assert.deepEqual(rows,[{status:'published',web_share_revision:null},{status:'published',web_share_revision:null}]);
    assert.deepEqual((await db.query('select desktop_ai_web_qa_index() as v')).rows[0].v,[]);
  } finally { await db.close(); }
});

test('school AI monthly budget reservations, reconciliation, month rollover and legacy adoption', async () => {
  const db = new PGlite();
  const migration = file => readFileSync(join(__dirname,'../workers/sql',file),'utf8');
  const owner = randomUUID(), other = randomUUID();
  const model = 'gpt-6.2-sol';
  async function reserve(user = owner, kind = 'chat', turn = randomUUID(), requestedModel = model) {
    return (await db.query(`insert into desktop_ai_usage(user_id,turn_id,kind,model,status,billing_state)
      values($1,$2,$3,$4,'started','reserved') returning id`,[user,turn,kind,requestedModel])).rows[0].id;
  }
  const finish = (id,state,status,input=0,cached=0,output=0) => db.query(`update desktop_ai_usage
    set billing_state=$2,status=$3,input_tokens=$4,cached_tokens=$5,output_tokens=$6 where id=$1`,
    [id,state,status,input,cached,output]);
  const budget = async id => (await db.query('select amount_usd::float8 as amount, closed_at is null as open from desktop_ai_budget_ledger where id=$1',[id])).rows[0];
  try {
    await db.exec('create role anon; create role authenticated; create role service_role bypassrls; create schema auth; create table auth.users(id uuid primary key,email text)');
    await db.exec(migration('desktop_personal_auth.sql'));
    await db.exec(migration('desktop_ai.sql'));
    await db.query('insert into auth.users(id) values($1),($2)',[owner,other]);
    const legacy = (await db.query("insert into desktop_ai_usage(user_id,turn_id,kind,model,status) values($1,gen_random_uuid(),'chat','old','complete') returning id",[owner])).rows[0].id;
    const knownLegacy = (await db.query("insert into desktop_ai_usage(user_id,turn_id,kind,model,status,created_at) values($1,gen_random_uuid(),'chat','gpt-5.4-mini','complete',now()-interval '1 month') returning id",[owner])).rows[0].id;
    for (let i=0; i<2; i++) await db.exec(migration('desktop_ai_budget.sql'));
    assert.deepEqual(await budget(knownLegacy),{amount:0.673728,open:false});
    assert.deepEqual(await budget(legacy),{amount:60,open:false});
    await assert.rejects(reserve(),{code:'PT429'});
    await assert.rejects(reserve(owner,'chat',randomUUID(),'gpt-5.4-mini'),{code:'PT503'});
    for (const role of ['anon','authenticated','service_role']) {
      const access = (await db.query("select has_table_privilege($1,'desktop_ai_budget_ledger','update') as writes",[role])).rows[0];
      assert.equal(access.writes,false);
    }
    // The earlier Worker did not mark an insert as budget-aware, even with a dated model.
    await assert.rejects(db.query("insert into desktop_ai_usage(user_id,turn_id,kind,model,status) values($1,gen_random_uuid(),'chat',$2,'started')",[owner,model]),{code:'PT503'});
    // Reconcile verified legacy costs. Leave room for exactly one chat.
    await db.query('update desktop_ai_budget_ledger set amount_usd=0 where id=$1',[knownLegacy]);
    await db.query('update desktop_ai_budget_ledger set amount_usd=$1 where id=$2',[55.26712,legacy]);
    const attempts = await Promise.allSettled([reserve(),reserve(other)]);
    assert.equal(attempts.filter(a=>a.status==='fulfilled').length,1);
    assert.equal(attempts.find(a=>a.status==='rejected').reason.code,'PT429');
    const id = attempts.find(a=>a.status==='fulfilled').value;
    assert.deepEqual(await budget(id),{amount:4.73288,open:true});
    await assert.rejects(reserve(other,'candidate'),{code:'PT429'});
    await finish(id,'metered','failed',100,20,25); // Incomplete reasoning output is still billable.
    assert.deepEqual(await budget(id),{amount:0.000412,open:false});
    const cand = await reserve(other,'candidate');
    assert.deepEqual(await budget(cand),{amount:4.64072,open:true});
    await finish(cand,'rejected','failed');
    assert.deepEqual(await budget(cand),{amount:0,open:false});

    // Prior closed months expire; a prior open request still consumes this month's funds.
    await db.exec("update desktop_ai_budget_ledger set opened_at=now()-interval '2 months',closed_at=now()-interval '1 month'");
    for (const [input, expected] of [[272000, 0.544126], [272001, 1.088141]]) {
      const priced = await reserve();
      await db.query('update desktop_ai_usage set cache_write_tokens=20 where id=$1',[priced]);
      await finish(priced,'metered','complete',input,60,23);
      assert.equal((await budget(priced)).amount,expected);
    }
    const turn = randomUUID();
    const unknown = await reserve(owner,'chat',turn);
    await finish(unknown,'unconfirmed','failed');
    await db.query("update desktop_ai_budget_ledger set opened_at=now()-interval '2 months' where id=$1",[unknown]);
    const retry = await reserve(owner,'chat',turn);
    assert.deepEqual(await budget(unknown),{amount:4.73288,open:true});
    await finish(retry,'unmetered','complete');
    assert.deepEqual(await budget(retry),{amount:4.73288,open:false});
    await db.query('delete from auth.users where id=$1',[owner]);
    assert.deepEqual(await budget(unknown),{amount:4.73288,open:true});
    await db.exec("insert into desktop_ai_budget_ledger values(gen_random_uuid(),now(),now(),59.10,false)");
    await assert.rejects(reserve(other),{code:'PT429'});
  } finally { await db.close(); }
});
