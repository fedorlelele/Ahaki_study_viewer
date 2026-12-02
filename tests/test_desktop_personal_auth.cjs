const {test} = require('node:test');
const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const {join} = require('node:path');
const vm = require('node:vm');
const {randomBytes, generateKeyPairSync, sign, createHash, webcrypto} = require('node:crypto');
const {PGlite} = require(process.env.AHAKI_PGLITE_MODULE || '@electric-sql/pglite');

test('personal publishing credentials require a matching signed OpenAI sign-in and never grant school access', async () => {
  const dir = join(__dirname, '../workers');
  const db = new PGlite();
  try {
    await db.exec('create role anon; create role authenticated; create role service_role;');
    const sql = readFileSync(join(dir, 'sql/desktop_personal_auth.sql'), 'utf8');
    await db.exec(sql);
    await db.exec(sql);
    const keypair = generateKeyPairSync('rsa', {modulusLength:2048});
    const publicKey = {...keypair.publicKey.export({format:'jwk'}), kid:'ASV-test'};
    const env = {SUPABASE_URL:'https://db.invalid',SUPABASE_SERVICE_KEY:'fixture'};
    const fetch = async (url, options) => {
      if (url === 'https://auth.openai.com/.well-known/jwks.json') {
        assert.equal(options.redirect, 'manual');
        return Response.json({keys:[publicKey]});
      }
      const target = new URL(url);
      assert.equal(target.origin, env.SUPABASE_URL);
      if (target.pathname === '/rest/v1/rpc/desktop_ai_activate_personal') {
        const {p_identity_hash:actor, p_key_hash:credential} = JSON.parse(options.body);
        const {rows} = await db.query('select desktop_ai_activate_personal($1,$2) as ok', [actor,credential]);
        return Response.json(rows[0].ok);
      }
      assert.equal(target.pathname, '/rest/v1/desktop_ai_personal_keys');
      const digest = target.searchParams.get('key_hash').slice(3);
      const {rows} = await db.query('select actor_id from desktop_ai_personal_keys where key_hash=$1',[digest]);
      return Response.json(rows);
    };
    const ctx = vm.createContext({fetch, crypto:webcrypto, atob, btoa, Response, Request, URL, TextEncoder, TextDecoder, AbortSignal});
    vm.runInContext(readFileSync(join(dir,'worker.js'),'utf8').replace('export default {', 'globalThis.worker = {'), ctx);
    const key = randomBytes(32).toString('base64url');
    const secondKey = randomBytes(32).toString('base64url');
    const client = 'sample-personal-client';
    const now = Math.floor(Date.now()/1000);
    const jwt = (secret, overrides = {}) => {
      const data = {iss:'https://auth.openai.com', aud:client, sub:'opaque-subject',
        nonce:createHash('sha256').update('ASV desktop Q&A v1:' + secret).digest('base64url'),
        iat:now-2,exp:now+3600,...overrides};
      const encode = obj => Buffer.from(JSON.stringify(obj)).toString('base64url');
      const signed = encode({alg:'RS256',kid:publicKey.kid}) + '.' + encode(data);
      return signed + '.' + sign('RSA-SHA256',Buffer.from(signed),keypair.privateKey).toString('base64url');
    };
    const request = (secret, body) => new Request('https://asv.invalid/desktop-ai/personal/activate', {
      method:body ? 'POST' : 'GET', headers:{'X-ASV-Personal-Key':secret}, body:body && JSON.stringify(body)
    });
    const activate = (secret, proof) => ctx.desktopPersonalActivate(request(secret,{client_id:client,id_token:proof}),env);
    const actor = secret => ctx.desktopPersonalActor(request(secret),env);
    await assert.rejects(actor(key), {status:401});
    for (const proof of [jwt(secondKey),jwt(key,{aud:'another-client'}),jwt(key,{iss:'other'}),
      jwt(key,{exp:now-1}),jwt(key,{aud:[client,'other']}),jwt(key).split('.').slice(0,2).join('.')+'.AA']) {
      await assert.rejects(activate(key,proof),{status:401});
    }
    assert.equal((await db.query('select count(*)::int n from desktop_ai_personal_actors')).rows[0].n,0);
    assert.equal((await activate(key,jwt(key))).ok,true);
    const owner = await actor(key);
    assert.equal((await activate(key,jwt(key))).ok,true);
    assert.equal(await actor(key),owner);
    await assert.rejects(activate(key,jwt(key,{sub:'unrelated-person'})),{status:401});
    assert.equal(await actor(key),owner);
    assert.equal((await activate(secondKey,jwt(secondKey))).ok,true);
    assert.equal(await actor(secondKey),owner);
    const {rows} = await db.query("select has_table_privilege('anon','desktop_ai_personal_keys','select') as read_keys, has_function_privilege('authenticated','desktop_ai_activate_personal(text,text)','execute') as register");
    assert.deepEqual(rows[0],{read_keys:false,register:false});
  } finally { await db.close(); }
});
