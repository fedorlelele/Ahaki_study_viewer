import {randomUUID, createHash} from 'node:crypto'
import {join} from 'node:path'
import {createChatService} from './chat.mjs'
import {createSchoolAPI, schoolStore} from './school-api.mjs'

const choose = new Set(['auto', 'review', 'off'])
const blank = {accounts:[], activeAccountId:null, signedIn:false, canAsk:false, busy:false,
  models:[], modelId:null, effort:null, status:'', loadingModels:false, modelError:'', answeringProblemId:null}
const required = value => {
  if (typeof value !== 'string' || !value.trim()) throw new Error('質問の内容を確認してください。')
  return value.trim()
}

export function createDesktopChat(options) {
  const {emit = () => {}, userData, safeStorage} = options
  const school = options.school ?? createSchoolAPI({store:schoolStore(userData, safeStorage)})
  const makePersonal = options.makePersonal ?? createChatService
  let personal, personalState = blank, profile = null, route = school.saved?.route || 'school'
  let operation = null, authBusy = false, syncing = null, closed = false, status = school.loadError || ''
  let generation = 0, settingVersion = 0, outgoingOrigin
  const histories = new Map(), annotations = new Map(), personalOrigins = new Map()

  function scope() { return school.saved?.userId || '' }
  function identity() { return schoolRoute() ? 'school:' + scope() : personalState.activeAccountId }
  function schoolRoute() { return Boolean(scope() && route === 'school' && profile?.eligible !== false) }
  function state() {
    const base = schoolRoute() ? {...blank, modelId:profile?.default_model || null, effort:profile?.default_effort || 'auto',
      activeAccountId:identity(), signedIn:profile?.eligible === true, canAsk:profile?.eligible === true, busy:!!operation, answeringProblemId:operation?.problemId || null} : personalState
    return {...base, busy:!!base.busy || authBusy, provider:schoolRoute() ? 'school' : 'personal',
      school:{connected:!!scope(), verified:!!profile, eligible:profile?.eligible === true, email:profile?.email || school.saved?.email || '', userId:scope(),
        otpEmail:school.otpEmail || '', mode:profile?.mode ?? null, personalMode:profile?.personal_mode ?? null,
        schoolWeb:profile?.school_web ?? null, personalWeb:profile?.personal_web ?? null,
        webSettingsAvailable:!!profile && Object.hasOwn(profile,'school_web') && Object.hasOwn(profile,'personal_web'),
        personalSettingsAvailable:!!profile && Object.hasOwn(profile, 'personal_revision') && Object.hasOwn(profile, 'personal_mode'), busy:authBusy, status},
      threadScope:JSON.stringify([scope(),schoolRoute() ? 'school' : 'personal', identity()]),
      status:schoolRoute() ? status : base.status}
  }
  function notify() { if (!closed) emit({type:'state', state:state()}) }
  function decorate(turn) { return {...turn, sharing:annotations.get(turn.id) || null} }
  function emitTurn(accountId, problemId, turn) {
    if (!closed) emit({type:'turn', accountId, problemId, turn:decorate(turn)})
  }
  function startPersonal() {
    personal?.close()
    const current = ++generation
    histories.clear(); annotations.clear(); personalOrigins.clear()
    const folder = scope() ? join(userData,'students',createHash('sha256').update(scope()).digest('hex')) : userData
    personalState = blank
    personal = makePersonal({...options, userData:folder, emit(event) {
      if (generation !== current || closed) return
      if (event.type === 'state') { personalState = event.state; notify() }
      else if (!schoolRoute()) {
        if (event.turn.state === 'receiving' && !event.turn.answer && outgoingOrigin) {
          personalOrigins.set(event.turn.id, outgoingOrigin)
        }
        emitTurn(event.accountId, event.problemId, event.turn)
        const origin = personalOrigins.get(event.turn.id)
        if (origin && event.turn.state === 'complete') {
          void candidate(event.turn, event.problemId, origin.context, 'personal', origin.revision, origin.webRevision)
        } else if (event.turn.state === 'interrupted') personalOrigins.delete(event.turn.id)
      }
    }})
  }
  startPersonal()
  async function refresh() {
    if (!scope()) return
    if (syncing) return syncing
    const current = generation, version = settingVersion
    const work = school.profile().then(data => {
      if (generation !== current || version !== settingVersion) return
      applyProfile(data)
      status = profile.eligible ? '' : 'このASVアカウントでの質問には、個人のChatGPTを利用してください。'
    }).catch(error => { if (generation === current) { profile = null; status = error.message } })
      .finally(() => { if (syncing === work) syncing = null; notify() })
    syncing = work
    return work
  }
  async function restoreProvider() {
    const current = generation, version = settingVersion
    await refresh()
    if (generation !== current || version !== settingVersion || operation || personalState.busy || !profile) return
    const preferred = profile.eligible ? profile.preferred_provider : 'personal'
    if (['school','personal'].includes(preferred) && route !== preferred) {
      route = preferred
      rememberSelection()
      notify()
    }
  }
  function thread(serial) {
    if (!histories.has(serial)) histories.set(serial, [])
    return histories.get(serial)
  }
  function rememberSelection() { school.remember({route}) }
  function checkIdle() {
    if (personalState.busy || authBusy || operation) throw new Error('実行中の操作が終わるか、中止してから切り替えてください。')
  }
  function requireSchool() { if (!profile?.eligible || !scope()) throw new Error('学校アカウントを確認してください。') }
  function sharingEnabled(source) {
    const mode = source === 'school' ? profile?.mode : profile?.personal_mode
    return profile?.eligible && (mode === 'auto' || mode === 'review')
  }
  function webRevision(source) {
    return sharingEnabled(source) && profile[source + '_web'] === true ? profile[source + '_revision'] : null
  }
  function applyProfile(data) {
    profile = data
    for (const [id, origin] of personalOrigins) {
      if (!sharingEnabled('personal') || origin.revision !== data.personal_revision) personalOrigins.delete(id)
    }
    for (const [id, entry] of annotations) {
      if (entry.status === 'pending' && !sharingEnabled(entry.source)) annotations.set(id,{status:'none',source:entry.source})
    }
  }

  async function candidate(turn, serial, context, source, proof, originalWebRevision) {
    if (!sharingEnabled(source) || annotations.has(turn.id)) return
    const current = generation, accountId = source === 'school' ? 'school:' + scope() : identity()
    const update = entry => {
      if (generation !== current || closed) return
      annotations.set(turn.id, {...entry,source})
      if (identity() === accountId) emitTurn(accountId, serial, turn)
    }
    update({status:'working'})
    try {
      if (source === 'personal') {
        // Check the remote setting before a private ChatGPT turn leaves this device.
        await refresh()
        if (current !== generation || closed) return
        if (!profile) throw new Error('個人のChatGPTの登録設定を確認できませんでした。')
        if (!sharingEnabled(source) || profile.personal_revision !== proof || !personalOrigins.has(turn.id)) {
          update({status:'none'}); return
        }
      }
      const result = await school.request('/candidate', {body:{serial, context, prompt:turn.question, answer:turn.answer,
        turn_id:turn.id, source, ...(originalWebRevision ? {web_share_revision:originalWebRevision} : {}),
        ...(source === 'personal' ? {personal_revision:proof} : {receipt:proof})}})
      if (current === generation) personalOrigins.delete(turn.id)
      if (result.status === 'pending' && !sharingEnabled(source)) update({status:'none'})
      else update(result)
      if (result.status === 'published' && !closed) emit({type:'qaChanged', problemId:serial})
    } catch (error) { update({status:'error', message:error.message}) }
  }
  async function schoolAnswer(payload) {
    requireSchool(); checkIdle()
    const serial = required(payload.problemId), prompt = required(payload.prompt), context = required(payload.context)
    if (prompt.length > 60000) throw new Error('質問を60,000文字以内にしてください。')
    const history = thread(serial), messages = [{role:'user',content:prompt}]
    let length = prompt.length
    for (let i = history.length - 1; i >= 0; i--) {
      const turn = history[i]
      if (turn.state !== 'complete') continue
      length += turn.question.length + turn.answer.length
      if (messages.length + 2 > 64 || length > 100000 || turn.answer.length > 60000) break
      messages.unshift({role:'user',content:turn.question}, {role:'assistant',content:turn.answer})
    }
    const turn = {id:randomUUID(), question:prompt, answer:'', state:'receiving'}
    history.push(turn)
    const controller = new AbortController(), accountId = identity()
    const permitted = sharingEnabled('school'), originalWebRevision = webRevision('school')
    operation = {controller, problemId:serial}
    status = ''
    emitTurn(accountId, serial, turn); notify()
    void (async () => {
      let receipt
      try {
        const result = await school.request('/chat', {signal:controller.signal, body:{serial,context,messages,turn_id:turn.id,
          ...(originalWebRevision ? {web_share_revision:originalWebRevision} : {})}})
        controller.signal.throwIfAborted()
        turn.answer = required(result.answer); turn.state = 'complete'; receipt = result.receipt
      } catch (error) { turn.state = 'interrupted'; turn.error = controller.signal.aborted ? '回答を中止しました。' : error.message }
      finally { operation = null; emitTurn(accountId, serial, turn); notify() }
      if (permitted && receipt && turn.state === 'complete' && !closed) void candidate(turn, serial, context, 'school', receipt, originalWebRevision)
    })()
  }

  async function handle(action, payload = {}) {
    switch (action) {
      case 'state':
        personalState = await personal.handle('state')
        break
      case 'schoolRefresh':
        if (!authBusy && !operation && !personalState.busy) await restoreProvider(); break
      case 'schoolSendCode':
      case 'schoolVerifyCode':
      case 'schoolLogin':
      case 'schoolLogout': {
        checkIdle()
        authBusy = true; notify()
        try {
          if (action !== 'schoolLogout' && scope()) throw new Error('学校アカウントを切り替えるには、先にログアウトしてください。')
          if (action === 'schoolSendCode') {
            await school.sendCode(payload.email)
            status = 'メールに届いた6桁の確認コードを入力してください。'
            break
          }
          if (action === 'schoolVerifyCode') await school.verifyCode(payload.email,payload.code,payload.remember)
          else if (action === 'schoolLogin') await school.login(payload.email,payload.password,payload.remember)
          else school.clear()
          profile = null; syncing = null; status = ''; route = 'school'
          startPersonal(); personalState = await personal.handle('state')
          if (action !== 'schoolLogout') {
            await restoreProvider()
            if (!profile) {
              const error = status
              school.clear(); startPersonal(); personalState = await personal.handle('state')
              throw new Error(error)
            }
          }
        } finally { authBusy = false; notify() }
        break
      }
      case 'provider': {
        checkIdle()
        if (!['school','personal'].includes(payload.id) || (payload.id === 'school' && !profile?.eligible)) throw new Error('利用するAIを確認してください。')
        authBusy = true; ++settingVersion; notify()
        try {
          if (profile?.eligible && Object.hasOwn(profile,'preferred_provider')) {
            const result = await school.request('/provider',{body:{provider:payload.id}})
            if (result.preferred_provider !== payload.id) throw new Error('使用するAIの設定を保存できません。')
            profile = {...profile,preferred_provider:result.preferred_provider}
          }
          route = payload.id
          if (scope()) rememberSelection()
          if (scope()) await refresh()
        } finally { authBusy = false; notify() }
        break
      }
      case 'schoolSettings': {
        requireSchool()
        const source = payload.source || 'school'
        if (!['school','personal'].includes(source) || !choose.has(payload.mode)) throw new Error('登録方法を選んでください。')
        if (source === 'personal' && !state().school.personalSettingsAvailable) throw new Error('個人のChatGPTの登録設定を取得できません。')
        const current = generation
        const body = source === 'personal' ? {source,personal_mode:payload.mode} : {source,mode:payload.mode}
        if (payload.webShare !== undefined) {
          if (typeof payload.webShare !== 'boolean') throw new Error('Web版の掲載設定を確認してください。')
          if (state().school.webSettingsAvailable) body.web_share = payload.mode !== 'off' && payload.webShare
          else if (payload.webShare) throw new Error('Web版の掲載設定を取得できません。')
        }
        const result = await school.request('/settings', {body})
        if ('web_share' in body && result[source + '_web'] !== body.web_share) throw new Error('Web版の掲載設定を確認できませんでした。')
        if (current === generation && profile) {
          ++settingVersion
          applyProfile({...profile,...result})
        }
        notify()
        break
      }
      case 'publicQA': {
        const {collection} = payload
        if (!['beginner','community'].includes(collection)) throw new Error('Q&Aの種類を選んでください。')
        const path = '/qa?serial=' + encodeURIComponent(required(payload.problemId)) + '&collection=' + collection
        let data
        if (collection === 'community' && scope() && profile) {
          try { data = await school.request(path) } catch { /* Public reading also works without a session. */ }
        }
        data ??= await school.request(path, {authenticated:false})
        // Earlier Workers return both collections even when given a collection filter.
        const source = collection === 'beginner' ? 'existing' : 'shared'
        return (data.items || []).filter(item => item.source === source)
      }
      case 'withdrawQA': {
        if (!scope()) throw new Error('ASVアカウントを確認してください。')
        const current = generation
        await school.request('/decision', {body:{id:required(payload.id),action:'withdraw'}})
        if (current !== generation) break
        const history = schoolRoute() ? thread(payload.problemId) : await personal.handle('history',payload)
        for (const [id, entry] of annotations) if (entry.item?.id === payload.id) {
          annotations.set(id, {status:'withdrawn'})
          const turn = history.find(t => t.id === id)
          if (turn) emitTurn(identity(),payload.problemId,turn)
        }
        emit({type:'qaChanged', problemId:payload.problemId})
        break
      }
      case 'retryPersonalCandidate': case 'decideCandidate': {
        requireSchool()
        const serial = required(payload.problemId), current = generation, accountId = identity()
        const source = schoolRoute() ? 'school' : 'personal'
        if (!sharingEnabled(source)) throw new Error('みんなのQ&Aへの登録を設定で有効にしてください。')
        const turns = schoolRoute() ? thread(serial) : await personal.handle('history',{problemId:serial})
        if (current !== generation || accountId !== identity()) throw new Error('アカウントが切り替わりました。')
        const turn = turns.find(t => t.id === payload.turnId && t.state === 'complete')
        if (!turn) throw new Error('現在表示中の回答を選んでください。')
        if (action === 'retryPersonalCandidate') {
          const origin = personalOrigins.get(turn.id)
          if (source !== 'personal' || !origin || annotations.get(turn.id)?.status !== 'error') throw new Error('この候補を再試行できません。')
          annotations.delete(turn.id)
          await candidate(turn,serial,origin.context,'personal',origin.revision,origin.webRevision)
        } else {
          const entry = annotations.get(turn.id)
          if (entry?.status !== 'pending' || !['dismiss','approve'].includes(payload.decision)) throw new Error('登録待ちの候補を選んでください。')
          const body = {id:entry.item.id,action:payload.decision}
          if (body.action === 'approve' && entry.item.web_share === true && entry.item.web_share_revision) {
            body.web_share_revision = entry.item.web_share_revision
          }
          const result = await school.request('/decision',{body})
          if (generation !== current) break
          annotations.set(turn.id,{...entry, item:result.item || entry.item, status:result.status === 'published' ? 'published' : 'none'})
          if (identity() === accountId) emitTurn(accountId,serial,turn)
          emit({type:'qaChanged', problemId:serial})
        }
        break
      }
      default: {
        if (schoolRoute()) {
          if (action === 'cancel') operation?.controller.abort()
          else if (action === 'history') return thread(required(payload.problemId)).map(decorate)
          else if (action === 'send') await schoolAnswer(payload)
          else if (action === 'models') await refresh()
          else if (action === 'selectModel' || action === 'selectEffort') {
            throw new Error('学校のAIのモデルとエフォートは学校が設定します。')
          } else throw new Error('この操作は個人のChatGPTを選択してから利用してください。')
        } else if (action === 'history') return (await personal.handle(action,payload)).map(decorate)
        else {
          if (authBusy) throw new Error('認証中です。')
          const current = generation
          if (action === 'send' && sharingEnabled('personal') && profile.personal_revision) {
            outgoingOrigin = {context:payload.context, revision:profile.personal_revision, webRevision:webRevision('personal')}
          }
          try {
            const next = await personal.handle(action,payload)
            if (current === generation) personalState = next
          } finally { if (action === 'send') outgoingOrigin = null }
        }
      }
    }
    return state()
  }
  return {handle, close() { closed = true; operation?.controller.abort(); personal.close() }}
}
