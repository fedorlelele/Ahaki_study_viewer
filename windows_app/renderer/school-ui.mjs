// Expose a real caret to PC-Talker. Chromium prevents arrow-key navigation in
// native read-only textareas, so protect these display fields via input events.
function readingField(document, label, value) {
  const field = document.createElement('textarea')
  field.className = 'reading-text'
  field.rows = 1
  field.spellcheck = false
  field.setAttribute('aria-label', label)
  field.setAttribute('aria-readonly', 'true')
  field.defaultValue = value
  field.addEventListener('beforeinput', event => event.preventDefault())
  field.addEventListener('input', () => {
    if (field.value === value) return
    const caret = field.selectionStart
    field.value = value
    field.setSelectionRange(caret,caret)
  })
  return field
}

export function displaySharing(document, area, {turn, state, act}) {
  area.replaceChildren()
  const sharing = turn.sharing, school = state.school
  if (turn.state !== 'complete' || !school?.eligible) return
  const enabled = school.mode === 'auto' || school.mode === 'review'
  function button(label, action, args) {
    const el = document.createElement('button')
    el.type = 'button'; el.textContent = label
    el.addEventListener('click', async () => {
      for (const control of area.querySelectorAll('button')) control.disabled = true
      await act(action, {...args, turnId:turn.id})
      for (const control of area.querySelectorAll('button')) control.disabled = false
    })
    area.append(el)
  }
  function message(text) {
    const p = document.createElement('p')
    p.setAttribute('role','status'); p.textContent = text; area.append(p)
  }
  if (sharing?.status === 'published') {
    message('やさしいQ&Aに登録しました。')
    if (sharing.item) {
      const details = document.createElement('details')
      const summary = document.createElement('summary')
      summary.textContent = '登録した内容を見る'
      details.append(summary, readingField(document, '公開した質問', sharing.item.question), readingField(document, '公開した回答', sharing.item.answer))
      area.append(details)
    }
    return
  }
  if (sharing?.status === 'withdrawn') { message('取り下げました。'); return }
  if (!enabled) return
  if (sharing?.status === 'pending' && sharing.item) {
    message('公開候補です。以下の質問と回答は登録するとデスクトップ版の全利用者が読めます。')
    area.append(readingField(document, '公開候補の質問',sharing.item.question),readingField(document, '公開候補の回答',sharing.item.answer))
    button('この内容で登録する','decideCandidate',{decision:'approve'})
    button('見送る','decideCandidate',{decision:'dismiss'})
    return
  }
  if (sharing?.status === 'working') { message('やさしいQ&Aの候補を作成しています。'); return }
  if (sharing?.status === 'error') message(sharing.message)
  if (sharing?.status === 'none') {
    if (state.provider === 'personal') message('この回答からの登録はありません。')
    return
  }
  if (state.provider === 'personal' && turn.canCreateCandidate) {
    button('この質問と回答を学校のAIに送り、共有候補を作る','personalCandidate',{})
  }
}

export function mountSchool(window, invoke, receive) {
  const doc = window.document, get = id => doc.getElementById(id)
  if (!get('sharing-dialog')) return null
  const dialog = get('sharing-dialog'), publicQA = get('public-qa')
  let info = {}, problem = '', revision = 0, submitted = false, askedUser = null, wasUser = ''
  const errorText = error => String(error?.message || error).replace(/^Error invoking remote method '[^']+': (?:Error: )?/, '')
  function present() {
    if (!info.eligible || dialog.open) return
    askedUser = info.userId
    get('sharing-mode').value = info.mode || 'auto'
    get('sharing-status').textContent = ''
    dialog.showModal()
    get('sharing-mode').focus()
  }
  async function action(name, args, report = 'school-status') {
    try { receive(await invoke(name,args)); return true }
    catch (error) { get(report).textContent = errorText(error); return false }
  }
  function showState(state) {
    const wasVerified = info.verified
    info = state.school || {}
    get('school-signin').hidden = !!info.connected
    get('school-connected').hidden = !info.connected
    get('school-identity').textContent = info.email || ''
    get('school-status').textContent = info.status || ''
    get('school-sharing-open').disabled = !info.eligible
    get('school-signout').disabled = state.busy
    get('school-signin').querySelector('button').disabled = state.busy
    if (wasUser !== info.userId) {
      askedUser = null
      if (dialog.open) dialog.close()
      wasUser = info.userId
      if (publicQA.open) void refreshItems()
    } else if (wasVerified !== info.verified && publicQA.open) void refreshItems()
    if (info.eligible && info.mode == null && askedUser !== info.userId) present()
  }
  async function refreshItems() {
    const version = ++revision, serial = problem
    const parent = get('qa-items')
    parent.replaceChildren()
    if (!serial || !publicQA.open) return
    get('qa-status').textContent = 'やさしいQ&Aを読み込み中…'
    try {
      const items = await invoke('publicQA',{problemId:serial})
      if (revision !== version || !publicQA.open) return
      get('qa-status').textContent = items.length ? items.length + '件' : 'この問題のやさしいQ&Aはまだありません。'
      for (const [i,item] of items.entries()) {
        const article = doc.createElement('article'), title = doc.createElement('h3')
        title.textContent = 'Q&A ' + (i + 1)
        article.append(title,readingField(doc,'質問 ' + (i+1),item.question),readingField(doc,'回答 ' + (i+1),item.answer))
        if (item.can_withdraw || item.mine) {
          const undo = doc.createElement('button')
          undo.textContent = 'このQ&Aを取り下げる'
          undo.addEventListener('click', async () => {
            if (!window.confirm('このQ&Aを全利用者の一覧から取り下げますか？')) return
            undo.disabled = true
            if (!await action('withdrawQA',{id:item.id,problemId:serial},'qa-status')) undo.disabled = false
          })
          article.append(undo)
        }
        parent.append(article)
      }
    } catch (error) { if (revision === version) get('qa-status').textContent = errorText(error) }
  }
  publicQA.addEventListener('toggle',refreshItems)
  get('qa-refresh').addEventListener('click',refreshItems)
  window.addEventListener('asv:problem',event => {
    const serial = event.detail?.question?.serial || ''
    if (problem === serial) return
    problem = serial; ++revision
    get('qa-items').replaceChildren()
    get('qa-status').textContent = ''
    if (publicQA.open) void refreshItems()
  })
  window.addEventListener('asv:qa-changed',event => {
    if (event.detail === problem && publicQA.open) void refreshItems()
  })
  get('school-signin').addEventListener('submit', async event => {
    event.preventDefault()
    const field = get('school-password'), password = field.value
    field.value = ''
    await action('schoolLogin',{email:get('school-email').value,password})
  })
  get('school-sharing-open').onclick = present
  get('school-signout').onclick = () => action('schoolLogout',{})
  get('school-verify').onclick = () => action('schoolRefresh',{})
  get('sharing-save').onclick = async () => {
    if (submitted) return
    submitted = true; get('sharing-save').disabled = true
    try { if (await action('schoolSettings',{mode:get('sharing-mode').value},'sharing-status')) dialog.close() }
    finally { submitted = false; get('sharing-save').disabled = false }
  }
  get('sharing-close').onclick = () => dialog.close()
  return {
    showState, present,
    openSettings() {
      if (!get('settings').open) get('settings-open').click()
      const focus = info.connected ? get('school-sharing-open') : get('school-email')
      const target = focus.disabled ? get('school-verify') : focus
      target.focus()
    },
    async initialize() {
      await action('state',{})
      if (info.connected) await action('schoolRefresh',{})
    }
  }
}
