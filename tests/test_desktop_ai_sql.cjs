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
  const decision = (id, action, user = owner, admin = false) =>
    rpc('desktop_ai_decide($1,$2,$3,$4)', [user, id, action, admin]);
  const begin = async source => {
    const { revision } = await one('select revision from desktop_ai_settings where user_id=$1', [owner]);
    const turn = randomUUID();
    const start = () => rpc('desktop_ai_begin_candidate($1,$2,$3,$4,$5)', [owner, turn, source, 'A01-001', revision]);
    const result = await start();
    assert.equal(result.status, 'generate');
    return { start, finish: (question, answer) => rpc('desktop_ai_finish_candidate($1,$2,$3,$4,$5,$6)',
      [owner, turn, result.lease, revision, question, answer]) };
  };
  try {
    await db.exec('create role anon; create role authenticated; create role service_role bypassrls; create schema auth; create table auth.users (id uuid primary key)');
    for (let i = 0; i < 2; i++) {
      await db.exec(migration('desktop_ai.sql'));
      await db.exec(migration('desktop_ai_usage_report.sql'));
    }
    await db.query('insert into auth.users values ($1), ($2)', [owner, other]);
    await t.test('client roles cannot read candidates, transcripts or usage, or approve by direct RPC', async () => {
      for (const role of ['anon','authenticated']) {
        const row = await one(`select
          has_table_privilege($1,'public.desktop_ai_qa','select') as qa,
          has_table_privilege($1,'public.desktop_ai_students','insert') as enroll,
          has_table_privilege($1,'public.desktop_ai_settings','update') as consent,
          has_table_privilege($1,'public.desktop_ai_usage','select') as usage,
          has_function_privilege($1,'public.desktop_ai_decide(uuid,uuid,text,boolean)','execute') as decide,
          has_function_privilege($1,'public.desktop_ai_usage_report(date,date)','execute') as report`, [role]);
        assert.ok(Object.values(row).every(v => v === false));
      }
    });
    await t.test('a personal ChatGPT turn in automatic mode still requires the owner to approve its exact preview', async () => {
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
      assert.deepEqual(report.models[0], { model:'model-a', questions:1, extractions:1, input_tokens:80,
        cached_input_tokens:20, output_tokens:40, estimated_usd:0.002 });
    });
  } finally { await db.close(); }
});
