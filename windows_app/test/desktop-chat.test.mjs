import assert from 'node:assert/strict'
import test from 'node:test'
import {randomUUID} from 'node:crypto'
import {createDesktopChat} from '../main/desktop-chat.mjs'
import {createSchoolAPI} from '../main/school-api.mjs'
import {JSDOM} from 'jsdom'
import {readFileSync} from 'node:fs'
import {displaySharing, mountSchool} from '../renderer/school-ui.mjs'

const tick = () => new Promise(resolve => setImmediate(resolve))
function fixture(initialMode = null) {
  const calls = [], events = [], personalScopes = [], accounts = new Map()
  let mode = initialMode, saved = null
  const profile = () => ({user_id:saved.userId, email:saved.email, eligible:true, mode,
    models:[{id:'school-model',efforts:['auto','low','high']}],default_model:'school-model',default_effort:'low'})
  const school = {
    get saved() { return saved }, login: async email => { saved = {userId:email,email} },
    clear: () => { saved = null }, remember: prefs => Object.assign(saved,prefs), profile:async () => profile(),
    async request(path, options) {
      calls.push({path,...options})
      if (path === '/settings') { mode = options.body.mode; return {mode} }
      if (path === '/chat') return {answer:'学校の答え',model:'school-model',receipt:'school-receipt'}
      if (path === '/candidate') {
        const item = {id:randomUUID(),question:'公開する質問',answer:'公開する回答'}
        return {status:options.body.source === 'school' && mode === 'auto' ? 'published' : 'pending',item}
      }
      if (path === '/decision') return {status:options.body.action === 'approve' ? 'published' : 'none'}
      return {items:[{id:'1',question:'公開質問',answer:'公開回答',source:'existing'}]}
    }
  }
  const service = createDesktopChat({userData:'/example',school,emit:e=>events.push(e),makePersonal({userData,emit}) {
    personalScopes.push(userData)
    const thread = []
    const state = () => ({accounts:[],activeAccountId:'private',canAsk:accounts.get(userData) === true,
      signedIn:accounts.get(userData) === true,models:[],busy:false})
    return {close() {}, async handle(action,payload) {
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
  return {service,calls,events,send,history,login,personalScopes}
}

test('既定は学校のAI、設定未確定・登録オフの会話は候補にせず、問題内の文脈を維持する',async () => {
  const {service,calls,send,history,login} = fixture()
  assert.equal((await service.handle('state')).provider,'personal')
  assert.deepEqual((await service.handle('publicQA',{problemId:'A01-001'})).map(q=>q.question),['公開質問'])
  assert.equal(calls.at(-1).authenticated,false)
  assert.equal((await login()).provider,'school')
  await send('なぜ？')
  assert.equal(calls.some(c => c.path === '/candidate'),false)
  await service.handle('schoolSettings',{mode:'auto'})
  await service.handle('selectEffort',{effort:'high'})
  await send('その理由は？')
  assert.deepEqual(calls.filter(c => c.path === '/chat').at(-1).body.messages.map(m => m.content),['なぜ？','学校の答え','その理由は？'])
  assert.equal(calls.filter(c => c.path === '/chat').at(-1).body.effort,'high')
  assert.equal(calls.filter(c => c.path === '/candidate').length,1)
  assert.equal(calls.at(-1).body.receipt,'school-receipt')
  assert.equal((await history()).at(-1).sharing.status,'published')
  await service.handle('schoolSettings',{mode:'off'})
  await send('さらに？')
  assert.equal(calls.filter(c=> c.path === '/candidate').length,1)
  assert.deepEqual(await service.handle('history',{problemId:'別の問題'}),[])
})

test('個人ChatGPTのやりとりは学校APIへ自動送信しない。生徒が候補作成と掲載を個別に選ぶ',async () => {
  const {service,calls,send,history,login,personalScopes} = fixture('auto')
  await login(); await service.handle('provider',{id:'personal'})
  assert.equal((await service.handle('state')).canAsk,false)
  await service.handle('signIn')
  await send('個人での質問')
  const turn = (await history())[0], args = {problemId:'A01-001',turnId:turn.id}
  assert.ok(turn.canCreateCandidate)
  assert.equal(calls.length,0)
  await service.handle('personalCandidate',args)
  assert.deepEqual(calls.map(c=>c.path),['/candidate'])
  assert.equal(calls[0].body.personal_opt_in,true)
  assert.equal((await history())[0].sharing.status,'pending')
  const id = (await history())[0].sharing.item.id
  await service.handle('decideCandidate',{...args,decision:'approve'})
  assert.deepEqual(calls.at(-1).body,{id,action:'approve'})
  assert.equal((await history())[0].sharing.status,'published')
  await service.handle('provider',{id:'school'})
  assert.deepEqual(await history(),[])
  await service.handle('schoolLogout')
  assert.equal((await service.handle('state')).canAsk,false)
  await login('another@example'); await service.handle('provider',{id:'personal'})
  assert.equal((await service.handle('state')).canAsk,false)
  assert.deepEqual(await history(),[])
  assert.notEqual(personalScopes[1],personalScopes.at(-1))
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

test('初回の確認は自動登録を選択し、個人のQ&Aは全文をカーソルで読んでから掲載できる',async () => {
  const html = readFileSync(new URL('../renderer/index.html',import.meta.url),'utf8')
  const {window} = new JSDOM(html)
  const doc = window.document, dialog = doc.querySelector('#sharing-dialog'), calls = []
  dialog.showModal = () => dialog.setAttribute('open','')
  dialog.close = () => dialog.removeAttribute('open')
  const ui = mountSchool(window,async(name,args) => {
    calls.push({name,args}); return {school:{connected:true,eligible:true,mode:args.mode,userId:'s'}}
  },s=>ui.showState(s))
  const school = {connected:true,eligible:true,userId:'s',email:'school@example',mode:null}
  ui.showState({school})
  assert.equal(dialog.open,true)
  assert.equal(doc.querySelector('#sharing-mode').value,'auto')
  assert.match(dialog.textContent,/全利用者/)
  assert.equal(calls.length,0)
  doc.querySelector('#sharing-save').click()
  await tick()
  assert.equal(dialog.open,false)
  assert.equal(calls[0].args.mode,'auto')
  const area = doc.createElement('div')
  const turn = {id:'t',state:'complete',sharing:{status:'pending',item:{id:'q',question:'公開する質問',answer:'公開できる答え'}}}
  displaySharing(doc,area,{state:{provider:'personal',school:{...school,mode:'auto'}},turn,act:(name,args)=>calls.push({name,args})})
  assert.deepEqual(Array.from(area.querySelectorAll('textarea'),e=>e.value),['公開する質問','公開できる答え'])
  area.querySelector('button').click()
  await tick()
  assert.deepEqual(calls.at(-1),{name:'decideCandidate',args:{decision:'approve',turnId:'t'}})
})
