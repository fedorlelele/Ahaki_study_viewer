import { mountSchool, displaySharing, readingField } from './school-ui.mjs'
import { renderMarkdown, spokenMarkdown } from './chat-markdown.mjs'

const efforts = { auto:'自動', none: 'なし', minimal: '最小', low: '低', medium: '中', high: '高', xhigh: '非常に高い', max: '最大' }
const blank = { accounts: [], activeAccountId: null, signedIn: false, canAsk: false, busy: false,
  models: [], modelId: null, effort: null, loadingModels: false, modelError: '', status: '', answeringProblemId: null }

export function shouldSendOnEnter(event, composing) {
  return event.key === 'Enter' && !event.shiftKey && !event.ctrlKey && !event.altKey && !event.metaKey &&
    !composing && !event.isComposing && event.keyCode !== 229 && !event.repeat
}

function errorMessage(error) {
  return String(error?.message || error || '操作を完了できませんでした。').replace(/^Error invoking remote method '[^']+': (?:Error: )?/, '')
}

// Preserve the reader's selection and focused links as new Markdown arrives.
// A later delimiter can also change the type of an earlier node (e.g. a table header).
function updateAnswerNodes(parent, rendered) {
  const old = Array.from(parent.childNodes)
  const next = Array.from(rendered.childNodes)
  for (const [index, node] of next.entries()) {
    const previous = old[index]
    if (!previous) parent.append(node)
    else if (!previous.isEqualNode(node)) {
      if (previous.nodeType === 3 && node.nodeType === 3 && node.data.startsWith(previous.data)) {
        previous.appendData(node.data.slice(previous.data.length))
      } else if (previous.nodeType === 1 && previous.cloneNode(false).isEqualNode(node.cloneNode(false))) {
        updateAnswerNodes(previous, node)
      } else previous.replaceWith(node)
    }
  }
  for (const removed of old.slice(next.length)) removed.remove()
}

// The main process owns tokens, conversations and in-flight requests. This view keeps
// unsent text in memory and displays only the current question and registration.
export function mountChat(window, panel, api) {
  const document = window.document
  panel.innerHTML = `
    <header class="chat-head">
      <h2 id="chat-title">AIに質問</h2>
      <button id="chat-settings-open" type="button" aria-haspopup="dialog" aria-controls="chat-options" aria-label="チャット設定">設定</button>
      <button id="chat-close" type="button" aria-label="チャットを閉じて問題に戻る"><span class="chat-close-wide">閉じる</span><span class="chat-close-narrow">問題に戻る</span></button>
    </header>
    <dialog id="chat-options" aria-labelledby="chat-options-title">
      <div class="dialog-header"><h2 id="chat-options-title">チャット設定</h2>
        <button type="button" id="chat-options-close">閉じる</button></div>
      <div class="chat-session">
        <label id="chat-provider-row">質問に使うAI<select id="chat-provider"><option value="personal">個人のChatGPT</option><option value="school">学校のAI</option></select></label>
        <button id="chat-school-settings" type="button">学校アカウント・Q&amp;A設定</button>
        <button id="chat-display-settings" type="button">文字サイズ・表示設定</button>
        <details id="chat-account"><summary>アカウント</summary>
          <label id="chat-account-row">接続先<select id="chat-account-select"></select></label>
          <div class="chat-actions"><button id="chat-add" type="button">別のアカウントを追加</button>
            <button id="chat-signout" type="button">サインアウト</button></div>
        </details>
        <p id="chat-school-model" tabindex="0" hidden></p>
        <details id="chat-models" hidden><summary id="chat-model-summary">モデルとエフォート</summary>
          <label>回答モデル<select id="chat-model-select"></select></label>
          <label id="chat-effort-row">エフォート（推論の強さ）<select id="chat-effort-select"></select></label>
          <p id="chat-effort-fixed" hidden>このモデルではエフォートを選択できません。</p>
          <p id="chat-model-error" role="status"></p>
          <button id="chat-model-refresh" type="button">モデル一覧を更新</button>
        </details>
        <button id="chat-usage" type="button" class="chat-text-button">ChatGPTの利用状況を確認</button>
        <p id="chat-prompt-help">Enterで質問を送信、Shift＋Enterで改行</p>
      </div>
    </dialog>
    <dialog id="chat-reading" aria-labelledby="chat-reading-title">
      <div class="dialog-header"><h2 id="chat-reading-title">回答</h2><button id="chat-reading-close" type="button">閉じる</button></div>
    </dialog>
    <section id="chat-transcript" tabindex="0" aria-label="この問題の会話">
      <p id="chat-question-id"></p>
      <div id="chat-login"><p>個人のChatGPTで質問するにはログインしてください。学校メールを使う方はチャット設定からログインできます。</p>
        <button id="chat-signin" type="button">Continue with ChatGPT</button></div>
      <div id="chat-welcome" hidden><p>このアプリの質問はChatGPTプランの利用量に含まれます。</p>
        <button id="chat-welcome-ok" type="button">確認</button></div>
      <button id="chat-cancel-login" type="button" hidden>接続処理を中止</button>
      <p id="chat-state-message" role="status"></p>
      <p id="chat-privacy">送信すると、問題文・選択肢・正答・解説と、この問題の会話をOpenAIに送ります。</p>
      <div id="chat-turns"></div>
    </section>
    <div class="chat-composer">
      <div class="chat-submit-row">
        <textarea id="chat-prompt" rows="1" aria-label="質問を入力" placeholder="質問を入力" aria-describedby="chat-prompt-help"></textarea>
        <button id="chat-send" type="button">送信</button><button id="chat-interrupt" type="button" hidden>中止</button>
      </div>
      <button id="chat-stop-speech" type="button" hidden>読み上げを停止</button>
      <p id="chat-notice" role="status"></p>
    </div>`
  const get = id => panel.querySelector('#chat-' + id)
  const prompt = get('prompt')
  const announce = (message, screenReaderOnly = false) => {
    const notice = get('notice')
    notice.classList.toggle('visually-hidden', screenReaderOnly)
    notice.textContent = message
  }
  const emit = (type, detail) => window.dispatchEvent(new window.CustomEvent(type, { detail }))
  const invoke = (name, payload = {}) => api.chat.invoke(name, payload)
  let snapshot = blank, question = null, context = '', initialized = false, expanded = false
  let composing = false, currentKey, historyGeneration = 0, stateVersion = 0, catalogAccount = null
  let activeHistory = null, sendingKey = null, pendingSignIn = null
  const drafts = new Map()
  const key = id => JSON.stringify([snapshot.threadScope ?? snapshot.activeAccountId, snapshot.signedIn, id])
  const account = () => snapshot.signedIn ? snapshot.activeAccountId : null
  const followBottom = () => {
    const region = get('transcript')
    return region.scrollHeight - region.scrollTop - region.clientHeight <= 32
  }
  const scrollLatest = () => { const region = get('transcript'); region.scrollTop = region.scrollHeight }
  function scrollToAnswer(view) {
    const region = get('transcript')
    region.scrollTop += view.article.querySelector('.chat-response').getBoundingClientRect().top - region.getBoundingClientRect().top - 8
  }
  const stopReading = () => {
    if (!get('stop-speech').hidden) {
      emit('asv:stop')
      get('stop-speech').hidden = true
    }
  }

  function options(select, choices, selected) {
    const old = Array.from(select.options)
    if (old.length !== choices.length || old.some((opt, i) => opt.value !== choices[i][0] || opt.textContent !== choices[i][1])) {
      select.replaceChildren(...choices.map(([value, title]) => new window.Option(title, value)))
    }
    select.value = selected ?? ''
  }

  function updateButtons() {
    get('send').hidden = !!snapshot.answeringProblemId
    get('send').disabled = !snapshot.canAsk || !question || !prompt.value.trim() || snapshot.busy || sendingKey !== null
    get('interrupt').hidden = !snapshot.answeringProblemId
    if (snapshot.answeringProblemId) {
      get('interrupt').setAttribute('aria-label', `${snapshot.answeringProblemId} の回答を中止`)
    }
  }

  function showState(next) {
    if (!next || !Array.isArray(next.accounts)) return
    const oldAccount = account(), previous = snapshot
    snapshot = next
    initialized = true
    if (oldAccount !== account()) catalogAccount = null
    schoolUI?.showState(next)
    const isSchool = next.provider === 'school'
    get('title').textContent = isSchool ? '学校AI' : 'ChatGPT'
    options(get('provider'), (next.school?.eligible || isSchool) ? [['school','学校のAI'],['personal','個人のChatGPT']] : [['personal','個人のChatGPT']], isSchool ? 'school' : 'personal')
    get('provider').disabled = next.busy || !(next.school?.eligible || isSchool)
    get('account').hidden = isSchool || !next.accounts.length
    get('account-row').hidden = !next.accounts.length
    options(get('account-select'), next.accounts.map(profile => [profile.id, profile.label]), next.activeAccountId)
    get('account-select').disabled = next.busy
    get('add').disabled = next.busy
    get('signout').hidden = !next.signedIn
    get('signout').disabled = next.busy
    get('login').hidden = isSchool || next.canAsk
    get('signin').disabled = next.busy
    get('welcome').hidden = !next.planWelcome
    get('usage').hidden = isSchool || (!next.canAsk && !next.usageLimitReached)
    get('usage').textContent = next.canAsk ? 'プラン使用中' : '利用状況'
    get('usage').setAttribute('aria-label', 'ChatGPTのプラン利用状況を確認')
    get('usage').title = 'ChatGPTの利用状況を確認'
    get('cancel-login').hidden = next.school?.busy || !next.busy || !!next.answeringProblemId
    get('state-message').textContent = isSchool && next.school?.eligible && !next.canAsk ? '設定でQ&Aの自動登録とWeb版を含む公開に同意すると学校のAIを利用できます。' : next.status || ''
    get('models').hidden = !next.canAsk || isSchool
    get('school-model').hidden = !isSchool || !next.modelId
    get('school-model').textContent = isSchool && next.modelId
      ? '学校指定のモデル ' + next.modelId + '、エフォート ' + (efforts[next.effort] || next.effort || '自動') : ''
    const model = next.models.find(item => item.id === next.modelId)
    const effort = efforts[next.effort] || next.effort || '自動'
    const summary = model ? `${model.name}${model.efforts.length ? ' · ' + effort : ''}` :
      next.loadingModels ? 'モデルを読み込み中…' : next.modelError ? 'モデル一覧を確認' : 'モデルとエフォート'
    get('model-summary').textContent = summary
    get('model-summary').setAttribute('aria-label', 'モデルとエフォート　' + summary)
    options(get('model-select'), next.models.map(item => [item.id, item.name]), next.modelId)
    get('model-select').title = model?.name || '回答モデル'
    get('model-select').disabled = next.busy || next.loadingModels || !next.models.length
    get('effort-row').hidden = !model?.efforts.length
    get('effort-fixed').hidden = !model || !!model.efforts.length
    options(get('effort-select'), [['', '自動'], ...(model?.efforts || []).map(id => [id, efforts[id] || id])], next.effort)
    get('effort-select').disabled = next.busy || next.loadingModels
    get('model-error').textContent = next.modelError || ''
    get('model-refresh').disabled = next.busy || next.loadingModels
    get('model-refresh').textContent = next.modelError ? 'モデル一覧を再読み込み' : 'モデル一覧を更新'
    if (expanded) {
      switchThread()
      if (previous.school?.mode !== next.school?.mode || previous.school?.personalMode !== next.school?.personalMode || previous.school?.eligible !== next.school?.eligible) {
        for (const view of views.values()) showTurn(view.turn)
      }
      if (next.canAsk && catalogAccount !== account()) {
        catalogAccount = account()
        void act('models', { force: false })
      }
    }
    updateButtons()
  }

  async function act(name, payload = {}) {
    const version = stateVersion
    try {
      const next = await invoke(name, payload)
      if (version === stateVersion) showState(next)
      return true
    } catch (error) {
      announce(errorMessage(error))
      return false
    }
  }

  const views = new Map()
  function showTurn(turn) {
    let view = views.get(turn.id)
    if (!view) {
      const article = document.createElement('article')
      article.className = 'chat-turn'
      article.innerHTML = `<div class="chat-user"><h3>あなた</h3><p></p></div>
        <div class="chat-response"><h3>ChatGPT</h3><div class="chat-markdown"></div>
          <p class="chat-turn-status"></p><div class="chat-actions"></div><div class="chat-sharing"></div></div>`
      article.querySelector('.chat-user p').textContent = turn.question
      article.querySelector('.chat-response h3').textContent = snapshot.provider === 'school' ? '学校のAI' : 'ChatGPT'
      const reader = document.createElement('button')
      reader.type = 'button'
      reader.className = 'chat-read-answer'
      reader.textContent = '広く読む'
      reader.setAttribute('aria-label','回答を広く開いてカーソルで読む')
      reader.hidden = true
      article.querySelector('.chat-response h3').after(reader)
      reader.addEventListener('click', () => {
        const dialog = get('reading')
        const field = readingField(document,'AIの回答',spokenMarkdown(document,view.turn.answer))
        dialog.querySelector('textarea')?.remove()
        dialog.append(field)
        dialog.showModal()
        field.focus()
        field.setSelectionRange(0,0)
      })
      view = { article, reader, body: article.querySelector('.chat-markdown'), status: article.querySelector('.chat-turn-status'),
        buttons: article.querySelector('.chat-response .chat-actions'), turn: null }
      views.set(turn.id, view)
      get('turns').append(article)
    }
    const last = view.turn
    view.turn = turn
    view.reader.hidden = !turn.answer || turn.state === 'receiving'
    if (last?.answer !== turn.answer) updateAnswerNodes(view.body, renderMarkdown(document, turn.answer))
    if (last?.state !== turn.state) {
      view.status.textContent = turn.state === 'interrupted' ? turn.error || '回答を中止しました。' : turn.state === 'receiving' && !turn.answer ? '回答を作成中…' : ''
      view.buttons.replaceChildren()
      if (turn.state === 'complete' || turn.state === 'interrupted') {
        const button = document.createElement('button')
        button.type = 'button'
        if (turn.state === 'complete') {
          button.textContent = '回答を読み上げる'
          button.addEventListener('click', () => {
            emit('asv:read', { text: spokenMarkdown(document, view.turn.answer) })
            get('stop-speech').hidden = false
          })
        } else {
          button.textContent = '質問を入力欄に戻す'
          button.addEventListener('click', () => {
            if (prompt.value) { announce('入力欄に書きかけの質問があります。'); prompt.focus(); return }
            prompt.value = turn.question
            saveDraft()
            prompt.focus()
          })
        }
        view.buttons.append(button)
      }
    } else if (turn.state === 'receiving' && turn.answer) view.status.textContent = ''
    const sharingKey = JSON.stringify([turn.state,turn.sharing,snapshot.school?.eligible,snapshot.school?.mode])
    if (view.sharingKey !== sharingKey) {
      view.sharingKey = sharingKey
      const id = question?.serial
      displaySharing(document, view.article.querySelector('.chat-sharing'), {turn, state:snapshot,
        act:(name,args) => act(name,{...args,problemId:id})})
    }
  }

  async function switchThread(force = false) {
    const id = question?.serial
    const nextKey = key(id)
    if (nextKey === currentKey && !force) return
    if (currentKey !== nextKey) {
      if (get('reading').open) get('reading').close()
      stopReading()
      prompt.value = drafts.get(nextKey) || ''
      announce('')
    }
    currentKey = nextKey
    views.clear()
    get('turns').replaceChildren()
    get('privacy').hidden = false
    get('question-id').textContent = id || ''
    const generation = ++historyGeneration
    const received = new Map()
    activeHistory = received
    updateButtons()
    if (!id || !initialized || !snapshot.signedIn) { activeHistory = null; return }
    try {
      const history = await invoke('history', { problemId: id })
      if (generation !== historyGeneration) return
      const ordered = new Map(history.map(turn => [turn.id, turn]))
      for (const [id, turn] of received) ordered.set(id, turn)
      views.clear()
      get('turns').replaceChildren()
      for (const turn of ordered.values()) showTurn(turn)
      get('privacy').hidden = ordered.size > 0
      const latest = Array.from(views.values()).at(-1)
      if (latest?.turn.answer) scrollToAnswer(latest)
      else scrollLatest()
    } catch (error) {
      if (generation === historyGeneration) announce(errorMessage(error))
    } finally {
      if (generation === historyGeneration) activeHistory = null
    }
  }

  function saveDraft() {
    if (currentKey) {
      if (prompt.value) drafts.set(currentKey, prompt.value)
      else drafts.delete(currentKey)
    }
    updateButtons()
  }

  async function send() {
    if (!snapshot.canAsk) { announce(snapshot.provider === 'school' ? '学校アカウントとQ&Aの自動登録とWeb版を含む公開への同意を確認してください。' : '質問するにはChatGPTプランの利用を許可してください。'); return }
    if (!question || snapshot.busy || sendingKey !== null || !prompt.value.trim()) return
    const original = prompt.value
    const originalKey = currentKey
    sendingKey = originalKey
    updateButtons()
    stopReading()
    // Clear immediately so another problem/account can be opened while IPC is pending.
    prompt.value = ''
    saveDraft()
    const accepted = await act('send', { problemId: question.serial, context, prompt: original.trim() })
    if (!accepted && !drafts.has(originalKey)) {
      drafts.set(originalKey, original)
      if (currentKey === originalKey) prompt.value = original
    }
    sendingKey = null
    updateButtons()
  }

  function setProblem(detail) {
    if (!detail) return
    question = detail.question
    context = detail.context || ''
    if (expanded) void switchThread()
  }
  async function open(detail) {
    if (detail) setProblem(detail)
    panel.hidden = false
    expanded = true
    void switchThread()
    prompt.focus()
    if (!initialized) await act('state')
    else showState(snapshot)
    if (snapshot.school?.connected) void act('schoolRefresh')
  }
  function endView() {
    expanded = false
    activeHistory = null
    ++historyGeneration
    currentKey = undefined
    if (get('reading').open) get('reading').close()
    if (get('options').open) get('options').close()
    stopReading()
  }
  function close() {
    endView()
    emit('asv:close-chat')
  }
  async function signIn(newAccount) {
    if (pendingSignIn) return
    const from = !snapshot.signedIn && question ? { key: currentKey, id: question.serial } : null
    pendingSignIn = { from }
    try {
      if (await act('signIn', { newAccount }) && from && account()) {
        const originalDraft = drafts.get(from.key)
        const target = key(from.id)
        if (originalDraft && !drafts.has(target)) {
          drafts.set(target, originalDraft)
          drafts.delete(from.key)
          if (currentKey === target) prompt.value = originalDraft
          updateButtons()
        }
      }
    } finally { pendingSignIn = null }
  }

  const schoolUI = mountSchool(window,invoke,showState)
  api.chat.subscribe(event => {
    if (event.type === 'qaChanged') { emit('asv:qa-changed',event.problemId); return }
    if (event.type === 'state') { ++stateVersion; showState(event.state); return }
    if (event.type !== 'turn' || !expanded || event.accountId !== account() || event.problemId !== question?.serial) return
    const turn = event.turn
    const follow = followBottom()
    if (activeHistory) activeHistory.set(turn.id, turn)
    showTurn(turn)
    get('privacy').hidden = true
    if (follow) {
      if (turn.state === 'complete') {
        scrollToAnswer(views.get(turn.id))
      } else scrollLatest()
    }
    if (turn.state === 'complete' && !turn.sharing) announce('AIの回答を受信しました。', true)
    if (turn.state === 'interrupted') announce(turn.error || '回答を中止しました。')
  })
  window.addEventListener('asv:problem', event => setProblem(event.detail))
  window.addEventListener('asv:chat', event => void open(event.detail))
  window.addEventListener('asv:chat-closed', () => { if (expanded) endView() })
  get('provider').addEventListener('change', event => void act('provider',{id:event.target.value}))
  get('settings-open').addEventListener('click', () => get('options').showModal())
  get('options-close').addEventListener('click', () => get('options').close())
  get('display-settings').addEventListener('click', () => {
    get('options').close()
    document.getElementById('settings-open').click()
    document.getElementById('size').focus()
  })
  get('reading-close').addEventListener('click', () => get('reading').close())
  get('reading').addEventListener('close', () => get('reading').querySelector('textarea')?.remove())
  get('school-settings').addEventListener('click', () => {
    get('options').close()
    schoolUI?.openSettings()
  })
  get('close').addEventListener('click', close)
  get('signin').addEventListener('click', () => void signIn(false))
  get('add').addEventListener('click', () => void signIn(true))
  get('account-select').addEventListener('change', event => void act('selectAccount', { id: event.target.value }))
  get('signout').addEventListener('click', () => void act('signOut'))
  get('usage').addEventListener('click', () => void act('usage'))
  get('welcome-ok').addEventListener('click', () => void act('ackWelcome'))
  get('cancel-login').addEventListener('click', () => void act('cancel'))
  get('model-select').addEventListener('change', event => void act('selectModel', { id: event.target.value }))
  get('effort-select').addEventListener('change', event => void act('selectEffort', { effort: event.target.value || null }))
  get('model-refresh').addEventListener('click', () => void act('models', { force: true }))
  get('send').addEventListener('click', () => void send())
  get('interrupt').addEventListener('click', () => void act('cancel'))
  get('stop-speech').addEventListener('click', stopReading)
  prompt.addEventListener('input', saveDraft)
  prompt.addEventListener('compositionstart', () => { composing = true })
  prompt.addEventListener('compositionend', () => { composing = false })
  prompt.addEventListener('keydown', event => {
    if (event.defaultPrevented || !shouldSendOnEnter(event, composing)) return
    event.preventDefault()
    void send()
  })
  panel.addEventListener('keydown', event => {
    if (event.target.closest('dialog[open]')) return
    if (event.key === 'Escape' && !event.isComposing && !composing && event.target.tagName !== 'SELECT') {
      event.stopPropagation()
      event.preventDefault()
      close()
    }
  })
  get('turns').addEventListener('click', event => {
    const link = event.target.closest?.('a')
    if (!link) return
    event.preventDefault()
    void Promise.resolve(api.openExternal(link.href)).catch(error => announce(errorMessage(error)))
  })
  void schoolUI?.initialize()
  emit('asv:chat-ready')
}

if (typeof window !== 'undefined' && window.asv?.chat && document.getElementById('chat-panel')) {
  mountChat(window, document.getElementById('chat-panel'), window.asv)
}
