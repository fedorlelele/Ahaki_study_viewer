import {renderMarkdown, spokenMarkdown} from './chat-markdown.mjs'

// Expose a real caret to PC-Talker. Chromium prevents arrow-key navigation in
// native read-only textareas, so protect these display fields via input events.
export function readingField(document, label, value) {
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

function qaFields(document, item, questionLabel, answerLabel, origin) {
  return [['質問',questionLabel,item.question],['回答',answerLabel,item.answer]].map(([heading,label,text]) => {
    const showOrigin = heading === '質問' && origin
    const group = document.createElement(showOrigin ? 'div' : 'label'), title = document.createElement(showOrigin ? 'h3' : 'strong')
    const field = readingField(document,label,text)
    group.className = 'qa-field'
    title.textContent = heading
    group.append(title)
    if (showOrigin) {
      title.setAttribute('aria-label',label)
      field.setAttribute('aria-description',origin.description)
      // Keep the native textarea and its caret. The second grid layer follows the
      // same line breaks so the badge can sit immediately after its last character.
      const line = document.createElement('span'), layout = document.createElement('span')
      const badge = document.createElement('span')
      line.className = 'qa-question-line'
      layout.className = 'reading-text qa-question-layout'
      layout.setAttribute('aria-hidden','true')
      badge.className = 'qa-origin'
      badge.textContent = origin.label
      layout.append(text,badge)
      line.append(field,layout)
      group.append(line)
    } else group.append(field)
    return group
  })
}

export function displaySharing(document, area, {turn, state, act}) {
  area.replaceChildren()
  const sharing = turn.sharing, school = state.school
  if (turn.state !== 'complete' || !school) return
  const mode = state.provider === 'personal' ? school.personalMode : 'auto'
  const enabled = mode === 'auto' || mode === 'review'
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
    message('みんなのQ&Aに登録しました。')
    if (sharing.item) {
      const details = document.createElement('details')
      const summary = document.createElement('summary')
      summary.textContent = '登録した内容を見る'
      details.append(summary, ...qaFields(document,sharing.item,'公開した質問','公開した回答'))
      area.append(details)
    }
    return
  }
  if (sharing?.status === 'withdrawn') { message('取り下げました。'); return }
  if (!enabled) return
  if (sharing?.status === 'pending' && sharing.item) {
    const audience = sharing.item.web_share === true && sharing.item.web_share_revision ? 'Web版・Mac版・Windows版' : 'Mac版・Windows版'
    message('この内容で登録すると、ログインしていない人を含む' + audience + 'の全利用者が読めます。')
    area.append(...qaFields(document,sharing.item,'公開候補の質問','公開候補の回答'))
    button('この内容で登録する','decideCandidate',{decision:'approve'})
    button('見送る','decideCandidate',{decision:'dismiss'})
    return
  }
  if (sharing?.status === 'working') { message('みんなのQ&Aの候補を作成しています。'); return }
  if (sharing?.status === 'error') {
    message(sharing.message || 'Q&Aの自動登録を完了できませんでした。')
    button('Q&A候補の作成を再試行',state.provider === 'personal' ? 'retryPersonalCandidate' : 'retrySchoolCandidate',{})
  }
  if (sharing?.status === 'none') {
    if (state.provider === 'personal') message('この回答からの登録はありません。')
    return
  }
}

export function mountSchool(window, invoke, receive) {
  const doc = window.document, get = id => doc.getElementById(id)
  if (!get('sharing-dialog')) return null
  const dialog = get('sharing-dialog')
  let info = {}, provider = 'school', selectedSource = 'school', problem = '', submitted = false, wasUser = ''
  const prompted = new Set()
  const errorText = error => String(error?.message || error).replace(/^Error invoking remote method '[^']+': (?:Error: )?/, '')
  function present(source = provider) {
    if (dialog.open || (source === 'personal' ? !info.personalSettingsAvailable : !info.eligible)) return
    const personal = source === 'personal', name = personal ? '個人のChatGPT' : '学校のAI'
    selectedSource = source
    prompted.add(source)
    get('sharing-title').textContent = name + 'から「みんなのQ&A」への登録'
    get('sharing-label').textContent = name + 'で質問したときの登録方法'
    get('school-consent-row').hidden = personal
    get('school-auto-consent').checked = info.schoolAutoConsent === true && info.schoolWeb === true
    get('sharing-mode-row').hidden = !personal
    get('sharing-mode-help').hidden = !personal
    get('sharing-disclosure').textContent = !personal
      ? '学校のAIを利用するには、質問から作った学習用Q&Aの自動登録への同意が必要です。チェックを外して保存すると、学校のAIの利用を停止できます。'
      : info.personalUsesSchool
      ? '「自動登録」または「その都度ユーザーが承認」を選ぶと、設定後に個人のChatGPTで質問するたび、問題とその1往復の質問・回答を学校のAIに送ってQ&A候補を作ります。'
      : '「自動登録」または「その都度ユーザーが承認」を選ぶと、登録時にChatGPTの本人確認情報をASVに送り、個人のChatGPTプランで作った短い質問と回答をASVに保存します。「その都度ユーザーが承認」では候補を自分で確認してから公開します。'
    get('sharing-mode').value = personal ? info.personalMode || 'auto' : 'auto'
    get('sharing-web').checked = personal && info.personalMode === 'review' && info.personalWeb === true
    updateWebControl()
    get('sharing-status').textContent = ''
    dialog.showModal()
    get(personal ? 'sharing-mode' : 'school-auto-consent').focus()
  }
  function updateWebControl() {
    const field = get('sharing-web')
    const personal = selectedSource === 'personal'
    const review = personal && get('sharing-mode').value === 'review'
    get('review-web-row').hidden = !review
    get('sharing-web-help').hidden = !review
    field.disabled = !review || !info.personalWebAvailable
    const auto = personal ? get('sharing-mode').value === 'auto' : get('school-auto-consent').checked
    get('sharing-save').textContent = auto ? '公開に同意して自動登録を使う' : '設定を保存'
  }
  get('sharing-mode').addEventListener('change',updateWebControl)
  get('school-auto-consent').addEventListener('change',updateWebControl)
  async function action(name, args, report = 'school-status') {
    try { receive(await invoke(name,args)); return true }
    catch (error) { get(report).textContent = errorText(error); return false }
  }
  function showState(state) {
    const wasVerified = info.verified
    info = state.school || {}
    provider = state.provider || 'school'
    const picker = get('school-provider'), schoolOption = picker.options[0]
    schoolOption.disabled = !info.eligible
    schoolOption.hidden = !info.eligible
    picker.value = info.eligible ? provider : 'personal'
    picker.disabled = !info.eligible || !!state.busy
    get('school-signin').hidden = !!info.connected
    get('school-connected').hidden = !info.connected
    get('school-identity').textContent = info.email || ''
    get('school-status').textContent = info.status || ''
    get('school-sharing-open').disabled = !info.eligible || !!state.busy
    get('personal-sharing-open').disabled = !info.personalSettingsAvailable || !!state.busy
    get('school-signout').disabled = state.busy
    for (const control of get('school-signin').querySelectorAll('input,button')) control.disabled = !!state.busy
    if (info.connected) {
      get('school-email').value = ''
      get('school-code').value = ''
      get('school-password').value = ''
      get('school-remember').checked = false
      get('school-password-options').open = false
    }
    showCodeForm()
    const sharingUser = JSON.stringify([info.userId, info.personalAccountId])
    if (wasUser !== sharingUser) {
      prompted.clear()
      if (dialog.open) dialog.close()
      wasUser = sharingUser
      refreshCommunity()
    } else if (wasVerified !== info.verified) refreshCommunity()
    const personal = provider === 'personal'
    const needsConsent = personal
      ? info.personalMode == null || (info.personalMode === 'auto' && info.personalWeb !== true) || (info.personalMode === 'review' && info.personalWeb == null)
      : !info.schoolAutoConsent || info.schoolWeb !== true
    if (needsConsent && !prompted.has(provider) && !state.busy) present(provider)
  }
  function mountCollection(panel) {
    const trigger = get('community-open'), label = trigger.textContent
    const status = panel.querySelector('[role="status"]'), parent = panel.querySelector('.qa-items')
    const reload = panel.querySelector('button')
    let revision = 0
    async function refresh() {
      const version = ++revision, serial = problem
      parent.replaceChildren()
      status.textContent = ''
      if (!serial || panel.hidden) return
      status.textContent = label + 'を読み込み中…'
      try {
        const groups = [['beginner','事前に自動生成'], ['community','利用者の質問から生成']]
        const results = await Promise.allSettled(groups.map(([collection]) => invoke('publicQA',{problemId:serial,collection})))
        if (revision !== version || panel.hidden) return
        const items = [], failed = []
        for (const [index, result] of results.entries()) {
          const [collection, origin] = groups[index]
          if (result.status === 'fulfilled') {
            for (const item of result.value) {
              const date = Date.parse(item.published_at || item.created_at)
              items.push({item, origin, collection, date:Number.isFinite(date) ? date : -Infinity})
            }
          } else failed.push(origin + 'の読み込みに失敗しました。')
        }
        status.textContent = (items.length ? items.length + '件。' : (failed.length ? '' : 'この問題のQ&Aはまだありません。')) + failed.join(' ')
        // For equal or unknown dates, keep the source's order (including the order within a prepared set).
        items.sort((left,right) => left.date === right.date ? 0 : right.date - left.date)
        for (const [i,{item,origin,collection}] of items.entries()) {
          const article = doc.createElement('article')
          article.append(...qaFields(doc,item,'質問 ' + (i+1),'回答 ' + (i+1), {
            label:collection === 'beginner' ? '事前' : 'ユーザー', description:origin
          }))
          if (collection === 'community' && (item.can_withdraw || item.mine)) {
            const undo = doc.createElement('button')
            undo.type = 'button'
            undo.textContent = 'このQ&Aを取り下げる'
            undo.addEventListener('click', async () => {
              if (!window.confirm('このQ&Aを全利用者の一覧から取り下げますか？')) return
              undo.disabled = true
              if (!await action('withdrawQA',{id:item.id,problemId:serial},status.id)) undo.disabled = false
              else if (problem === serial && !panel.hidden && doc.activeElement === doc.body) trigger.focus()
            })
            article.append(undo)
          }
          parent.append(article)
        }
      } catch (error) { if (revision === version && !panel.hidden) status.textContent = errorText(error) }
    }
    reload.addEventListener('click',refresh)
    return refresh
  }
  const refreshCommunity = mountCollection(doc.querySelector('[data-collection="community"]'))
  const deepPanel = get('deep-panel'), deepStatus = get('deep-status'), deepBody = get('deep-body')
  const readingMode = get('deep-reading-mode')
  let deepRevision = 0, explanation = ''
  function renderDeepDive(useCaret) {
    readingMode.setAttribute('aria-pressed',String(useCaret))
    if (useCaret) {
      const field = readingField(doc,'深掘り解説の本文',spokenMarkdown(doc,explanation))
      deepBody.replaceChildren(field)
      field.focus()
    } else deepBody.replaceChildren(renderMarkdown(doc,explanation))
  }
  async function refreshDeepDive() {
    const revision = ++deepRevision
    explanation = ''
    deepBody.replaceChildren()
    deepStatus.textContent = ''
    readingMode.hidden = true
    if (!problem || deepPanel.hidden) return
    deepStatus.textContent = '深掘り解説を読み込み中…'
    try {
      const result = await window.asv.deepDive(problem)
      if (revision !== deepRevision) return
      explanation = result.text
      if (!explanation) { deepStatus.textContent = 'この問題にはまだ深掘り解説がありません。'; return }
      deepStatus.textContent = result.cached ? '端末に保存した深掘り解説を表示しています。' : ''
      readingMode.hidden = false
      renderDeepDive(false)
    } catch (error) { if (revision === deepRevision) deepStatus.textContent = errorText(error) }
  }
  readingMode.addEventListener('click',() => renderDeepDive(readingMode.getAttribute('aria-pressed') !== 'true'))
  deepBody.addEventListener('click',event => {
    const link = event.target.closest('a[href]')
    if (!link) return
    event.preventDefault()
    window.asv.openExternal(link.href).catch(error => { deepStatus.textContent = errorText(error) })
  })
  const resources = [ [get('community-open'),get('community-panel'),refreshCommunity], [get('deep-open'),deepPanel,refreshDeepDive] ]
  for (const [trigger,panel] of resources) trigger.addEventListener('click',() => {
    const opening = panel.hidden
    for (const [button,section,refresh] of resources) {
      const active = opening && section === panel
      section.hidden = !active
      button.setAttribute('aria-expanded',String(active))
      void refresh()
    }
  })
  window.addEventListener('asv:problem',event => {
    const serial = event.detail?.question?.serial || ''
    if (problem === serial) return
    problem = serial
    void refreshDeepDive()
    void refreshCommunity()
  })
  window.addEventListener('asv:qa-changed',event => {
    if (event.detail === problem) void refreshCommunity()
  })
  function showCodeForm() {
    const email = get('school-email').value.trim().toLowerCase()
    const waiting = !!info.otpEmail && info.otpEmail === email && !info.connected
    get('school-code-form').hidden = !waiting
    if (!waiting) get('school-code').value = ''
    get('school-code-destination').textContent = waiting ? email + ' に送信した最新のコードを入力してください。' : ''
    get('school-code-send').textContent = waiting ? '確認コードを再送する' : '確認コードをメールで受け取る'
  }
  get('school-email').addEventListener('input',showCodeForm)
  get('school-code-request').addEventListener('submit',async event => {
    event.preventDefault()
    get('school-code').value = ''
    if (await action('schoolSendCode',{email:get('school-email').value}) && !get('school-code-form').hidden) get('school-code').focus()
  })
  get('school-code-form').addEventListener('submit',async event => {
    event.preventDefault()
    const field = get('school-code'), code = field.value
    field.value = ''
    const ok = await action('schoolVerifyCode',{email:get('school-email').value,code,remember:get('school-remember').checked})
    if (!ok && !get('school-code-form').hidden) field.focus()
  })
  get('school-password-form').addEventListener('submit', async event => {
    event.preventDefault()
    if (!get('school-email').reportValidity()) return
    const field = get('school-password'), password = field.value
    field.value = ''
    await action('schoolLogin',{email:get('school-email').value,password,remember:get('school-remember').checked})
  })
  get('school-provider').addEventListener('change', async event => {
    if (!await action('provider',{id:event.target.value})) get('school-provider').value = provider
  })
  get('settings-open').addEventListener('click',() => { if (info.connected || info.personalSettingsAvailable) void action('schoolRefresh',{}) })
  get('school-sharing-open').onclick = () => present('school')
  get('personal-sharing-open').onclick = () => present('personal')
  get('school-signout').onclick = () => action('schoolLogout',{})
  get('school-verify').onclick = () => action('schoolRefresh',{})
  get('sharing-save').onclick = async () => {
    if (submitted) return
    submitted = true; get('sharing-save').disabled = true
    const personal = selectedSource === 'personal'
    const consent = get('school-auto-consent').checked
    const settings = personal ? {source:'personal',mode:get('sharing-mode').value}
      : {source:'school',mode:consent ? 'auto' : 'off',schoolAutoConsent:consent}
    settings.webShare = settings.mode === 'auto' || (settings.mode === 'review' && !get('sharing-web').disabled && get('sharing-web').checked)
    try { if (await action('schoolSettings',settings,'sharing-status')) dialog.close() }
    finally { submitted = false; get('sharing-save').disabled = false }
  }
  get('sharing-close').onclick = () => dialog.close()
  return {
    showState, present,
    openSettings() {
      if (!get('settings').open) get('settings-open').click()
      const focus = provider === 'personal' && info.personalSettingsAvailable ? get('personal-sharing-open')
        : get(info.connected ? 'school-sharing-open' : 'school-email')
      const target = focus.disabled ? get('school-verify') : focus
      target.focus()
    },
    async initialize() {
      await action('state',{})
      if (info.connected || info.personalSettingsAvailable) await action('schoolRefresh',{})
    }
  }
}
