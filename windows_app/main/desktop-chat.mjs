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
  const histories = new Map(), annotations = new Map(), personalOrigins = new Map(), schoolRetries = new Map()

  function scope() { return school.saved?.userId || '' }
  function identity() { return schoolRoute() ? 'school:' + scope() : personalState.activeAccountId }
  function schoolRoute() { return Boolean(scope() && route === 'school' && profile?.eligible !== false) }
  function usesSchoolAccount() { return !!scope() && profile?.eligible === true }
  function guestConnection() {
    if (scope() && profile?.eligible !== false) return null
    return personal?.sharingConnection?.() ?? null
  }
  function personalSettings() { return usesSchoolAccount() ? profile : guestConnection()?.settings }
  function guestRequest(path, key, body) {
    return school.request(path,{authenticated:false,personalKey:key,body})
  }
  async function refreshGuest(connection) {
    if (!connection?.activated) return connection?.settings
    const result = await guestRequest('/personal/session',connection.key)
    if (guestConnection()?.key !== connection.key) return null
    personal.saveSharing(connection.id,{settings:result})
    return result
  }
  function state() {
    const base = schoolRoute() ? {...blank, modelId:profile?.default_model || null, effort:profile?.default_effort || 'auto',
      activeAccountId:identity(), signedIn:profile?.eligible === true, canAsk:sharingEnabled('school'), busy:!!operation, answeringProblemId:operation?.problemId || null} : personalState
    return {...base, busy:!!base.busy || authBusy, provider:schoolRoute() ? 'school' : 'personal',
      school:{connected:!!scope(), verified:!!profile, eligible:profile?.eligible === true, email:profile?.email || school.saved?.email || '', userId:scope(),
        otpEmail:school.otpEmail || '', mode:profile?.mode ?? null, personalMode:personalSettings()?.personal_mode ?? null, schoolAutoConsent:sharingEnabled('school'),
        schoolWeb:profile?.school_web ?? null, personalWeb:personalSettings()?.personal_web ?? null,
        personalUsesSchool:usesSchoolAccount(), personalAccountId:personalState.signedIn ? personalState.activeAccountId : null,
        personalWebAvailable:!!guestConnection() || (usesSchoolAccount() && Object.hasOwn(profile,'personal_web')),
        personalSettingsAvailable:!!guestConnection() || (usesSchoolAccount() && Object.hasOwn(profile, 'personal_revision') && Object.hasOwn(profile, 'personal_mode')), busy:authBusy, status},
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
    histories.clear(); annotations.clear(); personalOrigins.clear(); schoolRetries.clear()
    const folder = scope() ? join(userData,'students',createHash('sha256').update(scope()).digest('hex')) : userData
    personalState = blank
    personal = makePersonal({...options, userData:folder, emit(event) {
      if (generation !== current || closed) return
      if (event.type === 'state') {
        if (personalState.activeAccountId !== event.state.activeAccountId || (personalState.signedIn && !event.state.signedIn)) personalOrigins.clear()
        personalState = event.state; notify()
      } else if (!schoolRoute()) {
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
    if (source === 'school') return usesSchoolAccount() && profile.mode === 'auto' && profile.school_auto_consent === true
      && profile.school_web === true && !!profile.school_revision
    const settings = personalSettings()
    return !!settings?.personal_revision && (settings.personal_mode === 'review' || (settings.personal_mode === 'auto' && settings.personal_web === true))
  }
  function webRevision(source) {
    const settings = source === 'school' ? profile : personalSettings()
    return sharingEnabled(source) && settings?.[source + '_web'] === true ? settings[source + '_revision'] : null
  }
  function applyProfile(data) {
    profile = data
    for (const [id, origin] of personalOrigins) {
      if (!sharingEnabled('personal') || origin.revision !== personalSettings()?.personal_revision) personalOrigins.delete(id)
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
    const guest = source === 'personal' && guestConnection()
    function sameConsent() {
      return generation === current && !closed && identity() === accountId && personalOrigins.has(turn.id)
        && sharingEnabled(source) && personalSettings()?.personal_revision === proof
        && (!guest || (guest.activated && guestConnection()?.key === guest.key))
    }
    update({status:'working'})
    try {
      if (source === 'personal') {
        // Check the remote setting before a private ChatGPT turn leaves this device.
        if (guest) await refreshGuest(guest)
        else await refresh()
        if (current !== generation || closed) return
        if (!personalSettings()) throw new Error('個人のChatGPTの登録設定を確認できませんでした。')
        if (!sameConsent()) {
          update({status:'none'}); return
        }
      }
      let result
      if (guest) {
        const origin = personalOrigins.get(turn.id)
        origin.draft ??= await personal.summarizeForSharing(guest.id,{context,question:turn.question,answer:turn.answer})
        if (!sameConsent() || !origin.draft) result = {status:'none'}
        else {
          result = await guestRequest('/personal/candidate',guest.key,{serial,turn_id:turn.id,
            question:origin.draft.question,answer:origin.draft.answer,personal_revision:proof,
            ...(originalWebRevision ? {web_share_revision:originalWebRevision} : {})})
        }
      } else result = await school.request('/candidate', {body:{serial, context, prompt:turn.question, answer:turn.answer,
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
    if (!sharingEnabled('school')) throw new Error('学校のAIを利用するには、設定でQ&Aの自動登録とWeb版・Mac版・Windows版への公開に同意してください。')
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
    const originalWebRevision = webRevision('school')
    operation = {controller, problemId:serial}
    status = ''
    emitTurn(accountId, serial, turn); notify()
    void (async () => {
      try {
        const result = await school.request('/chat', {signal:controller.signal, body:{serial,context,messages,turn_id:turn.id,school_auto_consent:true,
          ...(originalWebRevision ? {web_share_revision:originalWebRevision} : {})}})
        controller.signal.throwIfAborted()
        turn.answer = required(result.answer); turn.state = 'complete'
        const entry = result.candidate || {status:'error',message:'Q&Aの登録状況を確認できませんでした。'}
        annotations.set(turn.id, {...entry,source:'school'})
        if (entry.status === 'error' && result.receipt) schoolRetries.set(turn.id,{context,receipt:result.receipt,originalWebRevision})
        if (entry.status === 'published' && !closed) emit({type:'qaChanged',problemId:serial})
      } catch (error) { turn.state = 'interrupted'; turn.error = controller.signal.aborted ? '回答を中止しました。' : error.message }
      finally { operation = null; emitTurn(accountId, serial, turn); notify() }
    })()
  }

  async function handle(action, payload = {}) {
    switch (action) {
      case 'state':
        personalState = await personal.handle('state')
        break
      case 'schoolRefresh':
        if (!authBusy && !operation && !personalState.busy) {
          await restoreProvider()
          if (guestConnection()?.activated) await refreshGuest(guestConnection())
        }
        break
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
        checkIdle()
        const source = payload.source || 'school', mode = payload.mode
        if (!choose.has(mode) || !['school','personal'].includes(source)) throw new Error('登録方法を選んでください。')
        if (payload.webShare !== undefined && typeof payload.webShare !== 'boolean') throw new Error('Web版の掲載設定を確認してください。')
        if (mode === 'auto' && payload.webShare !== true) throw new Error('自動登録にはWeb版・Mac版・Windows版への公開に同意してください。')
        const web = mode !== 'off' && payload.webShare === true
        const guest = source === 'personal' && guestConnection()
        const current = generation
        authBusy = true; notify()
        try {
          if (guest) {
            let connection = guest
            if (!guest.activated && mode !== 'off') {
              const proof = await personal.sharingProof()
              connection = guestConnection()
              if (connection?.id !== guest.id) throw new Error('ChatGPTの接続が切り替わりました。')
              const registered = await guestRequest('/personal/activate',connection.key,proof)
              if (registered.ok !== true) throw new Error('Q&Aの登録用接続を確認できませんでした。')
              personal.saveSharing(guest.id,{activated:true})
              connection = guestConnection()
            }
            const settings = connection.activated
              ? await guestRequest('/personal/settings',connection.key,{personal_mode:mode,web_share:web})
              : {personal_mode:'off',personal_web:false,personal_revision:null}
            if (settings.personal_mode !== mode || settings.personal_web !== web) throw new Error('Q&Aの登録設定を確認できませんでした。')
            personal.saveSharing(guest.id,{settings})
          } else {
            requireSchool()
            if (source === 'personal' && !state().school.personalSettingsAvailable) throw new Error('個人のChatGPTの登録設定を取得できません。')
            const body = source === 'personal' ? {source,personal_mode:mode} : {source,mode}
            if (source === 'school') {
              if (typeof payload.schoolAutoConsent !== 'boolean' || mode !== (payload.schoolAutoConsent ? 'auto' : 'off')) {
                throw new Error('学校のAIを使うには、Q&Aの自動登録への同意を選んでください。')
              }
              body.school_auto_consent = payload.schoolAutoConsent
            }
            body.web_share = web
            const result = await school.request('/settings', {body})
            if (result[source + '_web'] !== web) throw new Error('Web版の掲載設定を確認できませんでした。')
            if (source === 'school' && result.school_auto_consent !== payload.schoolAutoConsent) throw new Error('学校のAIの利用同意を確認できませんでした。')
            if (current === generation && profile) { ++settingVersion; applyProfile({...profile,...result}) }
          }
        } finally { authBusy = false; notify() }
        break
      }
      case 'publicQA': {
        const {collection} = payload
        if (!['beginner','community'].includes(collection)) throw new Error('Q&Aの種類を選んでください。')
        const path = '/qa?serial=' + encodeURIComponent(required(payload.problemId)) + '&collection=' + collection
        let data
        const guest = guestConnection()
        if (collection === 'community') {
          if (scope() && profile) {
            try { data = await school.request(path,{personalKey:guest?.activated ? guest.key : undefined}) }
            catch { /* A personal Q&A connection may still be valid. */ }
          }
          if (!data && guest?.activated) {
            try { data = await guestRequest(path,guest.key) } catch { /* Reading is also public. */ }
          }
        }
        data ??= await school.request(path, {authenticated:false})
        // Earlier Workers return both collections even when given a collection filter.
        const source = collection === 'beginner' ? 'existing' : 'shared'
        return (data.items || []).filter(item => item.source === source)
      }
      case 'withdrawQA': {
        const guest = guestConnection(), body = {id:required(payload.id),action:'withdraw'}
        const current = generation
        if (guest?.activated) {
          try { await guestRequest('/personal/decision',guest.key,body) }
          catch (error) {
            // Their original ASV account can still own posts after school eligibility ends.
            if (error.status !== 404 || !scope()) throw error
            await school.request('/decision',{body})
          }
        } else {
          if (!scope()) throw new Error('このQ&Aを登録したアカウントでログインしてください。')
          await school.request('/decision',{body})
        }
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
      case 'retrySchoolCandidate': case 'retryPersonalCandidate': case 'decideCandidate': {
        const serial = required(payload.problemId), current = generation, accountId = identity()
        const source = schoolRoute() ? 'school' : 'personal'
        if (!sharingEnabled(source)) throw new Error('みんなのQ&Aへの登録を設定で有効にしてください。')
        const turns = schoolRoute() ? thread(serial) : await personal.handle('history',{problemId:serial})
        if (current !== generation || accountId !== identity()) throw new Error('アカウントが切り替わりました。')
        const turn = turns.find(t => t.id === payload.turnId && t.state === 'complete')
        if (!turn) throw new Error('現在表示中の回答を選んでください。')
        if (action === 'retrySchoolCandidate') {
          const origin = schoolRetries.get(turn.id)
          if (source !== 'school' || !origin || annotations.get(turn.id)?.status !== 'error') throw new Error('この候補を再試行できません。')
          annotations.delete(turn.id)
          await candidate(turn,serial,origin.context,'school',origin.receipt,origin.originalWebRevision)
          if (annotations.get(turn.id)?.status !== 'error') schoolRetries.delete(turn.id)
        } else if (action === 'retryPersonalCandidate') {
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
          const guest = guestConnection()
          const result = guest?.activated ? await guestRequest('/personal/decision',guest.key,body) : await school.request('/decision',{body})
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
          if (action === 'send' && sharingEnabled('personal') && personalSettings()?.personal_revision) {
            outgoingOrigin = {context:payload.context, revision:personalSettings().personal_revision, webRevision:webRevision('personal')}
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
