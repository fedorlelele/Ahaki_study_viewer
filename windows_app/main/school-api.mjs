import {mkdirSync, readFileSync, renameSync, rmSync, writeFileSync} from 'node:fs'
import {join} from 'node:path'
import {randomUUID} from 'node:crypto'
import {publicKey, supabaseURL, workerURL} from './cloud-config.mjs'

const worker = workerURL + '/desktop-ai'
const modes = new Set(['auto', 'review', 'off'])

export function schoolStore(directory, safeStorage) {
  const path = join(directory, 'school-session.bin')
  return {
    load() {
      try {
        const data = readFileSync(path)
        return JSON.parse(safeStorage.decryptString(data))
      } catch (error) {
        if (error.code === 'ENOENT') return null
        throw new Error('学校アカウントの保存情報を開けません。ログインし直してください。')
      }
    },
    save(value) {
      if (!value) { rmSync(path, {force:true}); return }
      if (!safeStorage.isEncryptionAvailable()) throw new Error('学校アカウントの接続を安全に保存できません。')
      mkdirSync(directory, {recursive:true})
      const temporary = path + '.' + randomUUID()
      try {
        writeFileSync(temporary, safeStorage.encryptString(JSON.stringify(value)), {mode:0o600, flag:'wx', flush:true})
        renameSync(temporary, path)
      } finally { rmSync(temporary, {force:true}) }
    }
  }
}

export function createSchoolAPI({store, fetchImpl = fetch}) {
  let session = null, renewal = null, loadError = ''
  try { session = store.load() } catch (error) { loadError = error.message }
  let persistent = Boolean(session), authVersion = 0, pendingEmail = ''
  let access = '', expires = 0
  let lifetime = new AbortController()
  async function json(url, options) {
    let response
    try { response = await fetchImpl(url, {...options, redirect:'error'}) }
    catch (error) {
      if (options.signal?.aborted) throw new Error('通信を中止しました。')
      throw new Error('学校のサービスに接続できません。ネットワークを確認してください。')
    }
    const data = await response.json().catch(() => ({}))
    if (!response.ok) {
      let message = (url.startsWith(worker) || url === workerURL + '/feedback') ? data?.message : null
      if (url.endsWith('/verify')) message = '確認コードが違うか、有効期限が切れています。最新のメールにある6桁のコードを入力してください。'
      if (url.endsWith('/otp')) message = '確認コードを送信できません。メールアドレスと接続を確認してください。'
      if (url.startsWith(supabaseURL) && response.status === 429) message = 'しばらく待ってからもう一度お試しください。'
      const error = new Error(message || (response.status === 400 || response.status === 401 ?
        '学校アカウントのメールアドレスとパスワードを確認して、ログインし直してください。' :
        '学校のサービスを利用できません（HTTP ' + response.status + '）。'))
      error.status = response.status
      throw error
    }
    return data
  }
  const auth = (path, body, signal) => json(supabaseURL + '/auth/v1/' + path, {
    method:'POST', headers:{apikey:publicKey, 'Content-Type':'application/json'}, body:JSON.stringify(body), signal
  })
  function record(data, expected) {
    const id = data.user?.id
    if (!id || (expected && expected.userId !== id) || !data.access_token || !data.refresh_token) throw new Error('学校アカウントの認証結果を確認できません。')
    const next = {...expected, userId:id, email:data.user.email, refresh:data.refresh_token}
    if (persistent) store.save(next)
    session = next
    access = data.access_token
    expires = Date.now() + Number(data.expires_in || 0) * 1000
    loadError = ''
  }
  async function token() {
    if (!session) throw new Error('学校アカウントでログインしてください。')
    if (access && expires > Date.now() + 60000) return access
    if (!renewal) {
      const before = session, signal = lifetime.signal
      const promise = auth('token?grant_type=refresh_token', {refresh_token:before.refresh}, AbortSignal.any([signal, AbortSignal.timeout(25000)]))
        .then(data => {
          signal.throwIfAborted()
          if (session?.userId !== before.userId) throw new Error('学校アカウントが切り替わりました。')
          record(data, session)
          return access
        }).finally(() => { if (renewal === promise) renewal = null })
      renewal = promise
    }
    return renewal
  }
  async function request(path, {body, authenticated = true, personalKey, signal} = {}) {
    const headers = {Accept:'application/json'}
    const scope = lifetime.signal
    if (authenticated) headers.Authorization = 'Bearer ' + await token()
    if (personalKey) headers['X-ASV-Personal-Key'] = personalKey
    if (body !== undefined) headers['Content-Type'] = 'application/json'
    const signals = [AbortSignal.timeout(path === '/chat' || path === '/candidate' ? 300000 : 30000)]
    if (authenticated) signals.push(scope)
    if (signal) signals.push(signal)
    return json(worker + path, {method:body === undefined ? 'GET' : 'POST', headers,
      body:body === undefined ? undefined : JSON.stringify(body), signal:AbortSignal.any(signals)})
  }
  function clear() {
    if (persistent || loadError) store.save(null)
    persistent = false
    ++authVersion
    pendingEmail = ''
    lifetime.abort()
    lifetime = new AbortController()
    session = null; access = ''; expires = 0; renewal = null; loadError = ''
  }
  function completeLogin(data, attempt, remember) {
    if (attempt !== authVersion || session) throw new Error('ログイン操作が切り替わりました。')
    clear()
    persistent = remember === true
    record(data)
  }
  function schoolEmail(value) {
    const email = typeof value === 'string' ? value.trim().toLowerCase() : ''
    if (!/^[^@\s]+@st\.spec\.ed\.jp$/.test(email)) throw new Error('@st.spec.ed.jp の学校メールアドレスを入力してください。')
    return email
  }
  return {
    get saved() { return session },
    get otpEmail() { return pendingEmail },
    get loadError() { return loadError },
    async sendCode(value) {
      const email = schoolEmail(value)
      const attempt = ++authVersion
      if (session) throw new Error('学校アカウントからログアウトしてください。')
      if (email !== pendingEmail) pendingEmail = ''
      await auth('otp', {email, create_user:true}, AbortSignal.timeout(30000))
      if (attempt !== authVersion || session) throw new Error('確認コードの送信先が切り替わりました。')
      pendingEmail = email
    },
    async verifyCode(value, code, remember = false) {
      const email = schoolEmail(value)
      if (session || email !== pendingEmail) throw new Error('入力したメールアドレスに確認コードを送ってください。')
      const token = typeof code === 'string' ? code.normalize('NFKC').trim() : ''
      if (!/^[0-9]{6}$/.test(token)) throw new Error('確認コードを6桁の数字で入力してください。')
      const attempt = ++authVersion
      const data = await auth('verify', {email,token,type:'email'}, AbortSignal.timeout(30000))
      if (data?.user?.email?.toLowerCase() !== email || !data?.user?.email_confirmed_at) throw new Error('確認済みの学校メールアドレスを確認できません。')
      completeLogin(data, attempt, remember)
    },
    async login(email, password, remember = false) {
      if (session) throw new Error('学校アカウントからログアウトしてください。')
      if (typeof email !== 'string' || !email.trim() || typeof password !== 'string' || !password) throw new Error('学校のメールアドレスとパスワードを入力してください。')
      const attempt = ++authVersion
      const data = await auth('token?grant_type=password', {email:email.trim(), password}, AbortSignal.timeout(30000))
      completeLogin(data, attempt, remember)
    },
    async submitFeedback({request_id, category, serial, tag, message}) {
      const headers = {'Content-Type':'application/json'}
      const scope = lifetime.signal
      if (session) headers.Authorization = 'Bearer ' + await token()
      const body = JSON.stringify({request_id, source:'windows', category, serial, tag, message})
      const result = await json(workerURL + '/feedback', {method:'POST', headers, body,
        signal:AbortSignal.any([scope,AbortSignal.timeout(25000)])})
      if (result?.ok !== true || !Number.isSafeInteger(result.id) || result.id < 1) throw new Error('受付結果を確認できません。もう一度送信してください。')
      return {ok:true,id:result.id}
    },
    async profile() {
      const profile = await request('/session')
      if (profile.user_id !== session?.userId || typeof profile.eligible !== 'boolean') throw new Error('ASVアカウントを確認できません。')
      if ([profile.mode,profile.personal_mode].some(value => value != null && !modes.has(value))) throw new Error('学校の登録設定を取得できません。')
      return profile
    },
    remember(prefs) {
      if (!session) return
      const next = {...session, ...prefs}
      if (persistent) store.save(next)
      session = next
    },
    clear, request
  }
}
