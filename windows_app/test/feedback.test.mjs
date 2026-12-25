import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createSchoolAPI} from '../main/school-api.mjs';
import {workerURL} from '../main/cloud-config.mjs';

const payload = {category:'tag',serial:'A01-001',tag:'解剖',message:'追加をお願いします',request_id:'00000000-0000-4000-a000-000000000001'};

for (const member of [false,true]) {
  test('Windows feedback uses the fixed Worker endpoint and only ASV credentials: ' + (member ? 'signed in' : 'guest'),async () => {
    const seen = [];
    const api = createSchoolAPI({
      store:{load:()=>member ? {userId:'student',refresh:'old'} : null,save(){}},
      fetchImpl:async (url,opts) => {
        if (url.includes('grant_type=refresh_token')) return Response.json({access_token:'access',refresh_token:'new',expires_in:3600,user:{id:'student'}});
        seen.push({url,opts});
        return Response.json({ok:true,id:14,private:'discard'});
      }
    });
    const reply = await api.submitFeedback({...payload,source:'web',labels:['missing'],reporter_role:'admin',url:'https://elsewhere.invalid',email:'user@example.org'});
    assert.deepEqual(reply,{ok:true,id:14});
    assert.equal(seen.length,1);
    const {url,opts} = seen[0];
    assert.equal(url,workerURL + '/feedback');
    assert.equal(opts.method,'POST');
    assert.equal(opts.redirect,'error');
    assert.equal(opts.headers.Authorization,member?'Bearer access':undefined);
    assert.deepEqual(JSON.parse(opts.body),{...payload,source:'windows'});
  });
}

test('Windows never silently drops login or acknowledges a failed submission',async () => {
  for (const member of [false,true]) {
    let calls = 0;
    const api = createSchoolAPI({store:{load:()=>member?{userId:'u',refresh:'old'}:null},
      fetchImpl:async () => {calls++;return Response.json({ok:true});}});
    await assert.rejects(api.submitFeedback(payload));
    assert.equal(calls,1);
  }
});
