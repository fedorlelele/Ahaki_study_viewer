import assert from 'node:assert/strict'
import test from 'node:test'
import {randomUUID} from 'node:crypto'
import {createDesktopChat} from '../main/desktop-chat.mjs'
import {createSchoolAPI} from '../main/school-api.mjs'
import {JSDOM} from 'jsdom'
import {readFileSync} from 'node:fs'
import {displaySharing, mountSchool} from '../renderer/school-ui.mjs'

const tick = () => new Promise(resolve => setImmediate(resolve))
function fixture(initialMode = null, {legacy = false, eligible = true, preferred, schoolConsent = false, schoolWeb = null, personalMode = null, personalWeb = null} = {}) {
  const calls = [], events = [], personalScopes = [], accounts = new Map(), guestStates = new Map()
  let mode = initialMode, revision = personalMode ? randomUUID() : null, schoolRevision = randomUUID(), saved = null
  const profile = () => ({user_id:saved.userId, email:saved.email, eligible, mode, ...(preferred ? {preferred_provider:preferred} : {}), ...(legacy ? {} : {school_auto_consent:schoolConsent,personal_mode:personalMode,personal_revision:revision,school_web:schoolWeb,personal_web:personalWeb,school_revision:schoolRevision}),
    models:[{id:'school-model',efforts:['auto','low','high']}],default_model:'school-model',default_effort:'low'})
  const school = {
    get saved() { return saved }, login: async email => { saved = {userId:email,email} },
    clear: () => { saved = null }, remember: prefs => Object.assign(saved,prefs), profile:async () => profile(),
    async request(path, options) {
      calls.push({path,...options})
      if (path.startsWith('/personal/')) {
        assert.equal(options.authenticated,false)
        assert.equal(options.personalKey,'ASV-key')
        if (path === '/personal/activate') return {ok:true}
        if (path === '/personal/settings') {
          personalMode = options.body.personal_mode; personalWeb = options.body.web_share; revision = randomUUID()
        }
        if (['/personal/settings','/personal/session'].includes(path)) return {personal_mode:personalMode, personal_web:personalWeb, personal_revision:revision}
        if (path === '/personal/decision') {
          if (options.body.id === 'old-public') throw Object.assign(new Error('対象のQ&Aが見つかりません。'),{status:404})
          return {status:options.body.action === 'approve' ? 'published' : 'none'}
        }
        if (path === '/personal/candidate') return {status:personalMode === 'auto' ? 'published' : 'pending',item:{id:randomUUID(),question:options.body.question,answer:options.body.answer,web_share:!!options.body.web_share_revision,web_share_revision:options.body.web_share_revision}}
      }
      if (path === '/provider') {
        preferred = options.body.provider
        return {preferred_provider:preferred}
      }
      if (path === '/settings') {
        if (options.body.source === 'personal') {
          assert.equal('mode' in options.body,false)
          personalMode = options.body.personal_mode; revision = randomUUID()
          if (Object.hasOwn(options.body,'web_share')) personalWeb = options.body.web_share
        } else {
          schoolConsent = options.body.school_auto_consent === true
          mode = options.body.mode; schoolRevision = randomUUID()
          if (Object.hasOwn(options.body,'web_share')) schoolWeb = options.body.web_share
        }
        return legacy ? {mode} : profile()
      }
      if (path === '/chat') {
        assert.equal(options.body.school_auto_consent,true)
        assert.equal(schoolConsent,true)
        return {answer:'学校の答え',model:'school-model',receipt:'school-receipt',candidate:{status:'published',item:{id:randomUUID(),question:'学校の質問',answer:'要約'}}}
      }
      if (path === '/candidate') {
        const item = {id:randomUUID(),question:'公開する質問',answer:'公開する回答',
          web_share:!!options.body.web_share_revision,web_share_revision:options.body.web_share_revision ?? null}
        return {status:(options.body.source === 'school' ? mode : personalMode) === 'auto' ? 'published' : 'pending',item}
      }
      if (path === '/decision') return {status:options.body.action === 'approve' ? 'published' : 'none'}
      return {items:[{id:'1',question:'教材の質問',answer:'教材の回答',source:'existing'},
        {id:'2',question:'生徒の質問',answer:'生徒の回答',source:'shared'}]}
    }
  }
  const service = createDesktopChat({userData:'/example',school,emit:e=>events.push(e),makePersonal({userData,emit}) {
    personalScopes.push(userData)
    const thread = []
    const state = () => ({accounts:[],activeAccountId:'private',canAsk:accounts.get(userData) === true,
      signedIn:accounts.get(userData) === true,models:[],busy:false})
    return {close() {},
      sharingConnection:() => state().canAsk ? {id:'private',key:'ASV-key',...guestStates.get(userData)} : null,
      saveSharing(id,change) { assert.equal(id,'private'); guestStates.set(userData,{...guestStates.get(userData),...change}) },
      sharingProof:async () => ({client_id:'private',id_token:'OpenID proof'}),
      summarizeForSharing:async () => ({question:'短い質問',answer:'短い回答'}),
      async handle(action,payload) {
      if (action === 'signIn') { accounts.set(userData,true); emit({type:'state',state:state()}) }
      if (action === 'history') return thread.map(t=>({...t}))
      if (action === 'send') {
        assert.ok(state().canAsk)
        const turn = {id:randomUUID(),question:payload.prompt,answer:'',state:'receiving'}
        thread.push(turn)
        const update = () => emit({type:'turn',problemId:payload.problemId,accountId:'private',turn:{...turn}})
        update(); turn.answer = '個人の答え'; turn.state = 'complete'; update()
      }
      return state()
    }}
  }})
  const send = async prompt => { await service.handle('send',{problemId:'A01-001',context:'解説',prompt}); await tick() }
  const history = () => service.handle('history',{problemId:'A01-001'})
  const login = email => service.handle('schoolLogin',{email:email || 'student@example',password:'test'})
  return {service,calls,events,send,history,login,personalScopes,remoteProvider(value) { preferred = value },
    remote(mode) { personalMode = mode; revision = randomUUID() }}
}

test('学校のAIは今回の自動登録同意が必須で旧設定を引き継がず、回答時の自動登録は一度だけ',async () => {
  for (const initial of [null,'review','auto','off']) {
    const {service,calls,send,history,login} = fixture(initial)
    assert.equal((await service.handle('state')).provider,'personal')
    for (const [collection,title] of [['beginner','教材の質問'],['community','生徒の質問']]) {
      assert.deepEqual((await service.handle('publicQA',{problemId:'A01-001',collection})).map(q=>q.question),[title])
      assert.equal(calls.at(-1).authenticated,false)
    }
    assert.equal((await login()).canAsk,false)
    await assert.rejects(send('なぜ？'),/同意/)
    await assert.rejects(service.handle('schoolSettings',{mode:'auto'}),/同意/)
    await assert.rejects(service.handle('schoolSettings',{mode:'review',schoolAutoConsent:true}),/同意/)
    assert.ok(!calls.some(c=>c.path==='/chat'))
    await service.handle('schoolSettings',{source:'school',mode:'auto',schoolAutoConsent:true,webShare:true})
    await assert.rejects(service.handle('selectEffort',{effort:'high'}),/学校が設定/)
    await assert.rejects(service.handle('selectModel',{id:'school-model'}),/学校が設定/)
    await send('なぜ？'); await send('その理由は？')
    const chat = calls.filter(c=>c.path==='/chat').at(-1).body
    assert.deepEqual(chat.messages.map(m => m.content),['なぜ？','学校の答え','その理由は？'])
    assert.ok(!('model' in chat) && !('effort' in chat))
    assert.ok(!calls.some(c=>c.path==='/candidate'))
    assert.equal((await history()).at(-1).sharing.status,'published')
    await service.handle('schoolSettings',{source:'school',mode:'off',schoolAutoConsent:false,webShare:false})
    await assert.rejects(send('停止後'),/同意/)
  }
})

test('個人のChatGPTは独立の確認後にだけ、その送信時に確認した設定で候補を作る',async () => {
  const {service,calls,send,history,login,personalScopes,remote} = fixture('auto')
  await login(); await service.handle('provider',{id:'personal'})
  assert.equal((await service.handle('state')).canAsk,false)
  await service.handle('signIn')
  await send('設定前の個人チャット')
  assert.equal(calls.length,0)
  const choose = mode => service.handle('schoolSettings',{source:'personal',mode,webShare:mode === 'auto'})
  await choose('review')
  assert.equal((await service.handle('state')).school.mode,'auto')
  await send('個人での質問')
  const turn = (await history()).at(-1), args = {problemId:'A01-001',turnId:turn.id}
  const created = calls.filter(c => c.path === '/candidate')
  assert.equal(created.length,1)
  assert.equal(created[0].body.prompt,'個人での質問')
  assert.ok(created[0].body.personal_revision)
  assert.equal(created[0].body.personal_opt_in,undefined)
  assert.equal(turn.sharing.status,'pending')
  await service.handle('decideCandidate',{...args,decision:'approve'})
  assert.deepEqual(calls.at(-1).body,{id:turn.sharing.item.id,action:'approve'})
  assert.equal((await history()).at(-1).sharing.status,'published')
  await service.handle('schoolSettings',{source:'school',mode:'off',schoolAutoConsent:false,webShare:false})
  await choose('auto')
  await send('自動登録する質問')
  assert.equal((await history()).at(-1).sharing.status,'published')
  remote('off')
  await send('他の端末で設定を取り消した質問')
  assert.equal(calls.filter(c => c.path === '/candidate').length,2)
  assert.equal((await history()).at(-1).sharing?.status,'none')
  await send('登録オフ後の質問')
  assert.equal(calls.filter(c => c.path === '/candidate').length,2)
  await service.handle('provider',{id:'school'})
  assert.deepEqual(await history(),[])
  await service.handle('schoolLogout')
  assert.equal((await service.handle('state')).canAsk,false)
  await login('another@example'); await service.handle('provider',{id:'personal'})
  assert.equal((await service.handle('state')).canAsk,false)
  assert.deepEqual(await history(),[])
  assert.notEqual(personalScopes[1],personalScopes.at(-1))
})

test('Web掲載はAIごとに同意後の新規ターンと、表示した公開候補の承認に紐づく',async () => {
  const {service,calls,login,send} = fixture('auto',{schoolConsent:true,schoolWeb:false,personalMode:'auto',personalWeb:false})
  await login()
  const configure = (source,webShare) => service.handle('schoolSettings',source === 'school'
    ? {source,mode:'auto',schoolAutoConsent:true,webShare} : {source,mode:'review',webShare})
  assert.equal((await service.handle('state')).canAsk,false)
  await assert.rejects(configure('school',false),/Web版/)
  await assert.rejects(send('Web同意前'),/同意/)
  assert.ok(!calls.some(c=>c.path==='/chat'))
  await configure('school',true)
  assert.equal((await service.handle('state')).school.personalWeb,false)
  await send('学校での同意後')
  const chat = calls.filter(c=>c.path==='/chat').at(-1)
  assert.ok(chat.body.web_share_revision)
  await service.handle('provider',{id:'personal'}); await service.handle('signIn')
  await send('旧自動登録からの個人質問')
  assert.ok(!calls.some(c=>c.path==='/candidate'))
  await configure('personal',true)
  await send('個人での同意後')
  const personal = calls.filter(c=>c.path==='/candidate').at(-1).body
  assert.equal(personal.web_share_revision,personal.personal_revision)
  assert.notEqual(personal.web_share_revision,chat.body.web_share_revision)
  await configure('personal',false)
  await send('個人での同意撤回後')
  assert.equal(calls.filter(c=>c.path==='/candidate').at(-1).body.web_share_revision,undefined)
  assert.equal((await service.handle('state')).school.schoolWeb,true)
})

test('3媒体への同意済み設定は新しい同意操作なしで引き継げる',async () => {
  const {service,calls,login,send} = fixture('auto',{schoolConsent:true,schoolWeb:true,personalMode:'auto',personalWeb:true})
  assert.ok((await login()).canAsk)
  await send('学校のAI')
  assert.ok(calls.find(c=>c.path==='/chat').body.web_share_revision)
  await service.handle('provider',{id:'personal'}); await service.handle('signIn')
  await send('個人のChatGPT')
  const candidate = calls.find(c=>c.path==='/candidate').body
  assert.ok(candidate.web_share_revision)
  assert.equal(candidate.web_share_revision,candidate.personal_revision)
  assert.ok(!calls.some(c=>c.path==='/settings'))
})

test('旧サーバーでは学校設定の候補に個人の会話を送らない',async () => {
  const {service,login,send,calls} = fixture('auto',{legacy:true})
  await login(); await service.handle('provider',{id:'personal'}); await service.handle('signIn')
  await assert.rejects(service.handle('schoolSettings',{source:'personal',mode:'auto',webShare:true}))
  await send('学校のAIには送らない質問')
  assert.deepEqual(calls,[])
})

test('ChatGPTのみで三種類を選べ、候補の短文だけを本人の鍵でASVに送り、承認と撤回ができる',async () => {
  for (const asvLogin of [false,true]) {
    const {service,login,send,calls,history} = fixture(null,{eligible:false})
    if (asvLogin) await login()
    await service.handle('signIn')
    const choose = (mode,webShare=mode === 'auto') => service.handle('schoolSettings',{source:'personal',mode,webShare})
    assert.equal((await service.handle('state')).school.personalSettingsAvailable,true)
    await send('設定前の私的な質問')
    await choose('off'); await send('登録しない私的な質問')
    assert.deepEqual(calls,[])
    await choose('review',true)
    await send('公開できない元の質問')
    const turn = (await history()).at(-1), claim = calls.at(-1)
    assert.equal(turn.sharing.status,'pending')
    assert.equal(claim.path,'/personal/candidate')
    assert.deepEqual(Object.keys(claim.body).sort(),['answer','personal_revision','question','serial','turn_id','web_share_revision'])
    assert.equal(claim.body.question,'短い質問'); assert.equal(claim.body.answer,'短い回答')
    assert.equal(claim.body.web_share_revision,claim.body.personal_revision)
    await service.handle('decideCandidate',{problemId:'A01-001',turnId:turn.id,decision:'approve'})
    assert.equal(calls.at(-1).body.web_share_revision,claim.body.personal_revision)
    assert.equal(calls.at(-1).path,'/personal/decision')
    await service.handle('withdrawQA',{problemId:'A01-001',id:turn.sharing.item.id})
    assert.equal(calls.at(-1).body.action,'withdraw')
    await choose('auto'); await send('その次の私的な質問')
    assert.equal((await history()).at(-1).sharing.status,'published')
    await choose('off'); const before = calls.length
    await send('停止後'); assert.equal(calls.length,before)
    assert.equal(calls.filter(c=>c.path==='/personal/activate').length,1)
    assert.ok(!calls.some(c=>c.authenticated || c.path==='/candidate' || JSON.stringify(c.body ?? {}).includes('私的な質問')))
  }
})

test('学校の利用資格が終わっても元のASVアカウントで旧投稿を取り下げられる',async () => {
  const {service,login,calls} = fixture(null,{eligible:false})
  await login(); await service.handle('signIn')
  const list = () => service.handle('publicQA',{collection:'community',problemId:'A01-001'})
  const withdraw = () => service.handle('withdrawQA',{id:'old-public',problemId:'A01-001'})
  await list()
  assert.notEqual(calls.at(-1).authenticated,false)
  await withdraw()
  assert.equal(calls.at(-1).path,'/decision')
  await service.handle('schoolSettings',{source:'personal',mode:'review',webShare:false})
  await list()
  assert.notEqual(calls.at(-1).authenticated,false)
  assert.equal(calls.at(-1).personalKey,'ASV-key')
  await withdraw()
  assert.deepEqual(calls.slice(-2).map(c=>c.path),['/personal/decision','/decision'])
})

test('学校APIのセッションを更新して並行リクエストに使い、読み取り専用の匿名要求に資格情報を付けない',async () => {
  const id = randomUUID(), calls = []
  let saved = {userId:id,email:'school@example',refresh:'original'}
  const api = createSchoolAPI({store:{load:()=>saved,save:v=>{saved=v}},fetchImpl:async(url,opt)=>{
    calls.push({url,opt})
    if (url.includes('refresh_token')) return Response.json({user:{id,email:'school@example'},access_token:'access',refresh_token:'rotated',expires_in:3600})
    if (url.endsWith('/session')) return Response.json({user_id:id,eligible:true,mode:null})
    return Response.json({items:[]})
  }})
  await Promise.all([api.profile(),api.profile()])
  assert.equal(calls.filter(c=>c.url.includes('grant_type')).length,1)
  assert.equal(saved.refresh,'rotated')
  assert.equal(calls.at(-1).opt.headers.Authorization,'Bearer access')
  await api.request('/qa?serial=A01-001',{authenticated:false})
  assert.equal(calls.at(-1).opt.headers.Authorization,undefined)
  api.clear()
  await assert.rejects(api.profile)
})

test('質問に使うAIを復元し、個人のログインが必要なときは学校には送信しない',async () => {
  const {service,calls,login,send,remoteProvider} = fixture('off',{preferred:'personal'})
  assert.equal((await login()).provider,'personal')
  assert.equal((await service.handle('state')).canAsk,false)
  await assert.rejects(send('個人の質問'))
  assert.equal(calls.length,0)
  await service.handle('provider',{id:'school'})
  assert.deepEqual(calls[0].body,{provider:'school'})
  assert.equal((await service.handle('state')).provider,'school')
  remoteProvider('personal')
  assert.equal((await service.handle('schoolRefresh')).provider,'personal')
})

test('メールOTPは確認先の照合・全角/先頭ゼロの6桁に対応し、希望したセッションだけ保存する',async () => {
  const id = randomUUID(), email = 'student@st.spec.ed.jp', calls = [], writes = []
  let stored = null
  const api = createSchoolAPI({store:{load:()=>stored,save:value=>{writes.push(value); stored=value}},fetchImpl:async (url,options) => {
    const body = options.body && JSON.parse(options.body)
    calls.push({url,body})
    if (url.endsWith('/otp')) return Response.json({})
    if (url.endsWith('/verify')) {
      if (body.token === '111111') return Response.json({error_code:'otp_expired'},{status:403})
      return Response.json({user:{id,email,email_confirmed_at:'2026-11-01'},access_token:'temporary',refresh_token:'rotatable',expires_in:5})
    }
    if (url.includes('refresh_token')) return Response.json({user:{id,email},access_token:'fresh',refresh_token:'rotated',expires_in:3600})
    return Response.json({user_id:id,eligible:true})
  }})
  await assert.rejects(api.sendCode('student@other.example'))
  assert.equal(calls.length,0)
  await api.sendCode(' Student@ST.SPEC.ED.JP ')
  assert.deepEqual(calls[0].body,{email,create_user:true})
  await assert.rejects(api.verifyCode('other@st.spec.ed.jp','012345'))
  await assert.rejects(api.verifyCode(email,'12345'))
  assert.equal(calls.length,1)
  await assert.rejects(api.verifyCode(email,'111111'),/有効期限/)
  await api.verifyCode(email,' ０１２３４５ ')
  assert.deepEqual(calls.at(-1).body,{email,token:'012345',type:'email'})
  assert.equal(api.otpEmail,'')
  await api.profile(); api.remember({route:'personal'})
  assert.deepEqual(writes,[])
  api.clear()
  await api.sendCode(email); await api.verifyCode(email,'012345',true)
  assert.equal(stored.refresh,'rotatable')
  await api.profile()
  assert.equal(stored.refresh,'rotated')
  assert.ok(!JSON.stringify(stored).includes('012345'))
  api.clear()
  assert.equal(stored,null)
})

test('送信先の変更中に完了した以前のOTPではログインしない',async () => {
  const email = 'first@st.spec.ed.jp', id = randomUUID()
  let resolveVerify
  const api = createSchoolAPI({store:{load:()=>null,save(){}},fetchImpl:async url => {
    if (url.endsWith('/otp')) return Response.json({})
    return new Promise(resolve => { resolveVerify=() => resolve(Response.json({
      user:{id,email,email_confirmed_at:'2026-11-01'},access_token:'a',refresh_token:'b',expires_in:3600})) })
  }})
  await api.sendCode(email)
  const first = api.verifyCode(email,'012345')
  await api.sendCode('second@st.spec.ed.jp')
  resolveVerify()
  await assert.rejects(first,/切り替わりました/)
  assert.equal(api.saved,null); assert.equal(api.otpEmail,'second@st.spec.ed.jp')
})

test('初回の確認は自動登録を選択し、個人のQ&Aは全文をカーソルで読んでから掲載できる',async () => {
  const html = readFileSync(new URL('../renderer/index.html',import.meta.url),'utf8')
  const {window} = new JSDOM(html)
  const doc = window.document, dialog = doc.querySelector('#sharing-dialog'), calls = []
  dialog.showModal = () => dialog.setAttribute('open','')
  dialog.close = () => dialog.removeAttribute('open')
  const ui = mountSchool(window,async(name,args) => {
    calls.push({name,args}); return {provider:args.source,school:{...school,mode:'auto',personalMode:args.source === 'personal' ? args.mode : null}}
  },s=>ui.showState(s))
  const school = {connected:true,eligible:true,userId:'s',email:'school@example',mode:null,personalMode:null,personalUsesSchool:true,personalSettingsAvailable:true,personalWebAvailable:true,schoolWeb:null,personalWeb:null}
  ui.showState({school,provider:'school'})
  assert.equal(dialog.open,true)
  assert.equal(doc.querySelector('#sharing-mode').value,'auto')
  assert.match(dialog.textContent,/全利用者/)
  assert.ok(doc.querySelector('#review-web-row').hidden)
  assert.equal(doc.querySelector('#sharing-mode-row').hidden,true)
  assert.match(dialog.textContent,/自動登録への同意が必要/)
  assert.equal(doc.querySelector('#school-auto-consent').checked,false)
  doc.querySelector('#school-auto-consent').click()
  assert.match(doc.querySelector('#sharing-label').textContent,/学校のAIで質問したとき/)
  assert.equal(calls.length,0)
  doc.querySelector('#sharing-save').click()
  await tick()
  assert.equal(dialog.open,false)
  assert.deepEqual(calls[0].args,{source:'school',mode:'auto',schoolAutoConsent:true,webShare:true})
  ui.showState({provider:'personal',school:{...school,mode:'auto'}})
  assert.ok(dialog.open)
  assert.match(doc.querySelector('#sharing-disclosure').textContent,/個人のChatGPT.*学校のAIに送/)
  assert.match(doc.querySelector('#sharing-label').textContent,/個人のChatGPTで質問したとき/)
  assert.ok(doc.querySelector('#review-web-row').hidden)
  assert.match(doc.querySelector('#sharing-save').textContent,/公開に同意/)
  doc.querySelector('#sharing-mode').value = 'review'
  doc.querySelector('#sharing-mode').dispatchEvent(new window.Event('change'))
  assert.equal(doc.querySelector('#review-web-row').hidden,false)
  doc.querySelector('#sharing-web').click()
  doc.querySelector('#sharing-save').click()
  await tick()
  assert.deepEqual(calls.at(-1).args,{source:'personal',mode:'review',webShare:true})
  const area = doc.createElement('div')
  const turn = {id:'t',state:'complete',sharing:{status:'pending',item:{id:'q',question:'公開する質問',answer:'公開できる答え'}}}
  displaySharing(doc,area,{state:{provider:'personal',school:{...school,personalMode:'review'}},turn,act:(name,args)=>calls.push({name,args})})
  assert.deepEqual(Array.from(area.querySelectorAll('.qa-field > strong'),e => e.textContent),['質問','回答'])
  assert.deepEqual(Array.from(area.querySelectorAll('textarea'),e=>e.value),['公開する質問','公開できる答え'])
  area.querySelector('button').click()
  await tick()
  assert.deepEqual(calls.at(-1),{name:'decideCandidate',args:{decision:'approve',turnId:'t'}})
})
