import {mkdirSync, readFileSync, renameSync, rmSync, writeFileSync} from 'node:fs'
import {join} from 'node:path'
import {randomUUID} from 'node:crypto'
import {publicKey, supabaseURL} from './cloud-config.mjs'

const worker = 'https://ahaki-api.fedorp4pdk.workers.dev/desktop-ai'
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
      const message = url.startsWith(worker) ? data.message : null
      const error = new Error(message || (response.status === 400 || response.status === 401 ?
        '学校アカウントのメールアドレスとパスワードを確認して、ログインし直してください。' :
        '学校のサービスを利用できません（HTTP ' + response.status + '）。'))
      error.status = response.status
      throw error
    }
    return data
  }
  const auth = (grant, body, signal) => json(supabaseURL + '/auth/v1/token?grant_type=' + grant, {
    method:'POST', headers:{apikey:publicKey, 'Content-Type':'application/json'}, body:JSON.stringify(body), signal
  })
  function record(data, expected) {
    const id = data.user?.id
    if (!id || (expected && expected.userId !== id) || !data.access_token || !data.refresh_token) throw new Error('学校アカウントの認証結果を確認できません。')
    const next = {...expected, userId:id, email:data.user.email, refresh:data.refresh_token}
    store.save(next)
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
      const promise = auth('refresh_token', {refresh_token:before.refresh}, AbortSignal.any([signal, AbortSignal.timeout(25000)]))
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
  async function request(path, {body, authenticated = true, signal} = {}) {
    const headers = {Accept:'application/json'}
    const scope = lifetime.signal
    if (authenticated) headers.Authorization = 'Bearer ' + await token()
    if (body !== undefined) headers['Content-Type'] = 'application/json'
    const signals = [AbortSignal.timeout(path === '/chat' || path === '/candidate' ? 300000 : 30000)]
    if (authenticated) signals.push(scope)
    if (signal) signals.push(signal)
    return json(worker + path, {method:body === undefined ? 'GET' : 'POST', headers,
      body:body === undefined ? undefined : JSON.stringify(body), signal:AbortSignal.any(signals)})
  }
  function clear() {
    store.save(null)
    lifetime.abort()
    lifetime = new AbortController()
    session = null; access = ''; expires = 0; renewal = null; loadError = ''
  }
  return {
    get saved() { return session },
    get loadError() { return loadError },
    async login(email, password) {
      if (typeof email !== 'string' || !email.trim() || typeof password !== 'string' || !password) throw new Error('学校のメールアドレスとパスワードを入力してください。')
      const data = await auth('password', {email:email.trim(), password}, AbortSignal.timeout(30000))
      clear()
      record(data)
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
      store.save(next); session = next
    },
    clear, request
  }
}
