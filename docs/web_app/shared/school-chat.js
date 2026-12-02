/* School conversations and drafts live in this page and are cleared on account changes. */
(function () {
  "use strict";

  function mount({supabaseClient, apiBase}) {
    const api = window.AhakiSchoolAPI.create({supabaseClient, apiBase});
    const panel = document.createElement("aside");
    panel.id = "school-chat-panel";
    panel.className = "asv-school-chat";
    panel.hidden = true;
    panel.setAttribute("aria-labelledby", "sc-title");
    panel.innerHTML = `
      <div class="sc-bar">
        <div class="sc-bar-title"><h2 id="sc-title" tabindex="-1" aria-describedby="sc-serial">学校AI</h2><span class="sc-problem" id="sc-serial"></span></div>
        <div class="sc-bar-actions">
          <button type="button" data-act="reference" aria-controls="sc-reference" aria-expanded="false" hidden>問題</button>
          <button type="button" data-act="options" aria-expanded="false" aria-controls="sc-options"><span class="sc-menu-name">メニュー</span><span class="sc-menu-short">操作</span></button>
          <button type="button" data-act="close" aria-label="チャットを閉じて問題に戻る">閉じる</button>
        </div>
      </div>
      <div class="sc-content" role="region" aria-label="チャットの内容">
        <section class="sc-auth sc-stack" aria-label="学校アカウントでログイン" hidden>
          <p>確認済みの学校メール（@st.spec.ed.jp）で利用できます。</p>
          <form class="sc-stack" data-form="email">
            <label for="sc-email">学校メールアドレス</label>
            <input id="sc-email" type="email" autocomplete="email" required>
            <button type="submit">確認コードを送る</button>
          </form>
          <form class="sc-stack" data-form="code" hidden>
            <p class="sc-destination"></p>
            <label for="sc-code">メールの確認コード（数字6桁）</label>
            <input id="sc-code" inputmode="numeric" autocomplete="one-time-code" required>
            <div class="sc-buttons"><button type="submit">ログイン</button><button type="button" data-act="edit-email">送信先を変更・再送</button></div>
          </form>
        </section>
        <div class="sc-ineligible sc-stack" hidden>
          <p>このアカウントでは学校AIを利用できません。確認済みの学校メール（@st.spec.ed.jp）でログインしてください。</p>
          <button type="button" data-act="sign-out">現在のアカウントからログアウト</button>
        </div>
        <section id="sc-options" class="sc-stack" aria-label="チャットメニュー" hidden>
          <p class="sc-subject"></p>
          <div class="sc-buttons">
            <button type="button" data-act="read-answer" hidden>最新の回答を読む</button>
            <button type="button" data-act="expand" aria-pressed="false">全画面で読む</button>
          </div>
          <p id="sc-keys">Enterで送信、Shift＋Enterで改行</p>
          <details class="sc-settings" hidden>
            <summary>Q&amp;Aの自動登録と公開範囲</summary>
            <form class="sc-stack" data-form="settings">
              <p>これからの質問と回答から、他の人の学習に役立つ内容を短いQ&amp;Aにまとめます。登録したQ&amp;Aは、Web版・Mac版・Windows版の「みんなのQ&amp;A」で、ログインしていない人も読めます。会話の全文や投稿者名は公開しません。</p>
              <label class="sc-checkbox"><input type="checkbox" id="sc-consent"><span>Q&amp;Aの自動登録とWeb版・Mac版・Windows版での公開に同意して、学校AIを使う</span></label>
              <p class="sc-help">以前デスクトップ版だけへの公開を選んだ方は、ここで改めて同意してください。過去のQ&amp;Aの掲載先はそのままです。この設定は3つの版で共通です。</p>
              <button type="submit">設定を保存</button>
            </form>
          </details>
        </section>
        <p class="sc-status" role="status" aria-live="polite" aria-atomic="true"></p>
        <button type="button" data-act="reload" hidden>利用資格を再確認</button>
        <div class="sc-history"></div>
      </div>
      <section id="sc-reference" aria-labelledby="sc-reference-title" tabindex="0" hidden>
        <h3 id="sc-reference-title" tabindex="-1">問題と選択肢</h3>
        <p class="sc-reference-text"></p>
      </section>
      <form class="sc-compose" data-form="send" hidden>
        <label class="sc-visually-hidden" for="sc-input">この問題について質問</label>
        <textarea id="sc-input" rows="1" placeholder="質問を入力" aria-describedby="sc-keys" maxlength="60000"></textarea>
        <button class="sc-primary" type="submit">送信</button>
      </form>`;
    document.body.appendChild(panel);
    const find = selector => panel.querySelector(selector);
    const form = name => find('[data-form="' + name + '"]');
    const action = name => find('[data-act="' + name + '"]');
    const input = find("#sc-input"), consent = find("#sc-consent");
    const content = find(".sc-content"), options = find("#sc-options");
    const status = find(".sc-status"), history = find(".sc-history"), settings = find(".sc-settings");
    const mobile = window.matchMedia?.("(max-width: 800px), (max-height: 500px) and (pointer: coarse)");
    const threads = new Map();
    const inerted = new Set();
    let userId = "", userKnown = false, authVersion = 0, profileVersion = 0;
    let profile = null, profileError = "", loading = false, saving = false;
    let accountRequest = new AbortController(), current = null, opener = null;
    let otpEmail = "", authBusy = false, authNotice = "", settingsNotice = "";
    let optionsOpen = false, wide = false, conversationScroll = 0;
    let readingQuestion = false, chatScroll = 0, questionScroll = 0;

    const allowed = () => profile?.eligible && profile.mode === "auto" &&
      profile.school_auto_consent === true && profile.school_web === true && !!profile.school_revision;
    const unsaved = () => profile?.eligible && consent.checked !== !!allowed();
    function thread() {
      if (!current) return null;
      if (!threads.has(current.serial)) threads.set(current.serial, {draft:"", turns:[], pending:false, notice:""});
      return threads.get(current.serial);
    }
    function sharingChanged(serial) {
      window.dispatchEvent(new CustomEvent("asv:question-qa-changed", {detail:{serial}}));
    }
    function make(tag, text, className) {
      const element = document.createElement(tag);
      if (text) element.textContent = text;
      if (className) element.className = className;
      return element;
    }
    function itemButton(label, handler) {
      const button = make("button", label);
      button.type = "button";
      button.addEventListener("click", handler);
      return button;
    }
    function presentPublication(block, turn, owner, serial) {
      const candidate = turn.candidate;
      if (!candidate || candidate.status === "none") return;
      const section = make("div", "", "sc-publication");
      if (candidate.status === "published" && candidate.item) {
        const details = make("details");
        details.append(make("summary","登録されたQ&Aを見る"));
        const item = candidate.item;
        details.append(make("strong","質問"), make("p",item.question), make("strong","回答"), make("p",item.answer));
        details.append(make("p",item.web_share ? "Web版・Mac版・Windows版のみんなのQ&Aに登録しました。" : "Mac版・Windows版のみんなのQ&Aに登録しました。"));
        details.append(itemButton("このQ&Aを取り下げる", () => {
          if (window.confirm("このQ&Aをすべての掲載先から取り下げますか？")) changeCandidate(turn,owner,serial,true);
        }));
        section.append(details);
      } else if (candidate.status === "error") {
        section.append(make("p","回答を受け取りましたが、Q&Aの登録処理を完了できませんでした。"));
        if (turn.receipt) section.append(itemButton("Q&Aの登録処理を再試行", () => changeCandidate(turn,owner,serial,false)));
      } else if (candidate.status === "withdrawn") {
        section.append(make("p","このQ&Aを取り下げました。"));
      }
      if (turn.publicationNotice) section.append(make("p",turn.publicationNotice));
      const button = section.querySelector("button");
      if (button) button.disabled = !!turn.updating;
      block.append(section);
    }
    function renderHistory() {
      const focusTurn = history.contains(document.activeElement) ? document.activeElement.closest(".sc-turn")?.dataset.turn : "";
      history.replaceChildren();
      const t = thread();
      if (!userId || !t) return;
      for (const turn of t.turns) {
        const block = make("article", "", "sc-turn");
        block.dataset.turn = turn.id;
        const question = make("div", "", "sc-question");
        question.append(make("h3","あなたの質問"), make("p",turn.prompt));
        block.append(question);
        if (turn.answer) {
          const response = make("div", "", "sc-response");
          const answer = make("div", "", "markdown-body");
          if (window.AhakiMarkdown) window.AhakiMarkdown.render(answer, turn.answer);
          else answer.textContent = turn.answer;
          const heading = make("h3","学校AIの回答");
          heading.tabIndex = -1;
          response.append(heading,answer);
          block.append(response);
          presentPublication(block,turn,userId,current.serial);
        }
        history.append(block);
        if (focusTurn === turn.id) block.querySelector(".sc-response h3")?.focus({preventScroll:true});
      }
    }
    function renderControls(resetDraft = false) {
      if (panel.hidden) return;
      const t = thread();
      content.hidden = readingQuestion;
      find("#sc-reference").hidden = !readingQuestion;
      action("reference").hidden = !mobile?.matches || !current?.questionText;
      action("reference").textContent = readingQuestion ? "会話" : "問題";
      action("reference").setAttribute("aria-label", readingQuestion ? "会話に戻る" : "問題と選択肢を読む");
      action("reference").setAttribute("aria-expanded", String(readingQuestion));
      action("options").hidden = readingQuestion;
      options.hidden = !optionsOpen;
      action("options").setAttribute("aria-expanded", String(optionsOpen));
      history.hidden = optionsOpen;
      content.tabIndex = !optionsOpen && t?.turns.length ? 0 : -1;
      find(".sc-auth").hidden = optionsOpen || !userKnown || !!userId || !apiBase || !supabaseClient;
      form("email").hidden = !!otpEmail; form("code").hidden = !otpEmail;
      for (const field of find(".sc-auth").querySelectorAll("input,button")) field.disabled = authBusy;
      find(".sc-destination").textContent = otpEmail ? otpEmail + " に確認コードを送りました。" : "";
      find(".sc-ineligible").hidden = optionsOpen || !userId || profile?.eligible !== false;
      settings.hidden = !userId || !profile?.eligible;
      form("send").hidden = readingQuestion || optionsOpen || !allowed();
      if (resetDraft) input.value = t?.draft || "";
      consent.disabled = saving;
      form("settings").querySelector("button").disabled = saving || !unsaved();
      action("reload").hidden = !profileError;
      action("read-answer").hidden = !t?.turns.some(turn => turn.answer);
      form("send").querySelector("[type=submit]").disabled = !allowed() || !!t?.pending || loading || saving || unsaved() || !input.value.trim();
      const notice = !apiBase || !supabaseClient ? "学校AIの接続設定を確認できません。" :
        (!userKnown || loading) ? "学校アカウントを確認しています…" :
        profileError || authNotice || (saving ? "設定を保存しています…" : unsaved() ? "登録設定を変更しました。送信前に設定を保存してください。" : settingsNotice) ||
        (t?.pending ? "学校AIが回答を作成しています…" : t?.notice) || "";
      status.classList.toggle("sc-visually-hidden", !optionsOpen && (
        notice === "学校AIの回答を受け取りました。" || notice === "自動登録の設定を保存しました。学校AIに質問できます。"));
      if (status.textContent !== notice) status.textContent = notice;
    }
    function setProfile(value, openSettings = false) {
      profile = value;
      consent.checked = !!allowed();
      if (openSettings || !consent.checked) {
        settings.open = !!profile?.eligible;
        if (settings.open) optionsOpen = true;
      }
    }
    async function refresh() {
      if (!userId || !apiBase || !supabaseClient || saving) return;
      const generation = ++profileVersion, owner = userId;
      loading = true; profileError = ""; renderControls();
      try {
        const next = await api.profile(owner, accountRequest.signal);
        if (generation === profileVersion && owner === userId) setProfile(next);
      } catch (error) {
        if (generation === profileVersion && owner === userId) {
          setProfile(null);
          profileError = error.message || "学校AIの利用資格を確認できません。";
        }
      } finally {
        if (generation === profileVersion) { loading = false; renderControls(); }
      }
    }
    function setUser(session) {
      const next = session?.user?.is_anonymous ? "" : session?.user?.id || "";
      if (userKnown && next === userId) return;
      ++authVersion; ++profileVersion;
      accountRequest.abort();
      accountRequest = new AbortController();
      userKnown = true; userId = next; threads.clear(); profile = null; profileError = "";
      authNotice = ""; settingsNotice = ""; loading = false; saving = false; authBusy = false; otpEmail = "";
      form("email").reset(); form("code").reset(); input.value = ""; settings.open = false; optionsOpen = false; conversationScroll = 0;
      renderHistory(); renderControls(true);
      if (next && !panel.hidden) {
        // Supabase releases its auth lock after the notification callback returns.
        setTimeout(() => { if (userId === next && !panel.hidden) refresh(); }, 0);
      }
    }
    if (supabaseClient) {
      const initial = authVersion;
      supabaseClient.auth.onAuthStateChange((_event,session) => setUser(session));
      supabaseClient.auth.getSession().then(({data}) => {
        if (initial === authVersion) setUser(data?.session);
      }).catch(() => { if (initial === authVersion) setUser(null); });
    } else setUser(null);

    async function changeCandidate(turn, owner, serial, withdraw) {
      if (turn.updating || userId !== owner) return;
      const epoch = authVersion;
      turn.updating = true; turn.publicationNotice = "";
      renderHistory();
      try {
        let result;
        if (withdraw) {
          result = await api.withdraw(owner,turn.candidate.item.id,accountRequest.signal);
          if (result.status !== "none") throw new Error("Q&Aの取り下げを確認できませんでした。");
          result = {status:"withdrawn"};
        } else {
          result = await api.retryCandidate(owner,{serial,context:turn.context,prompt:turn.prompt,answer:turn.answer,
            receipt:turn.receipt,webRevision:turn.webRevision,turnId:turn.id}, accountRequest.signal);
        }
        if (authVersion !== epoch) return;
        turn.candidate = result;
        if (withdraw || result.status === "published") sharingChanged(serial);
      } catch (error) { if (authVersion === epoch) turn.publicationNotice = error.message; }
      finally {
        turn.updating = false;
        if (current?.serial === serial && userId === owner && authVersion === epoch) renderHistory();
      }
    }
    function updateTriggers() {
      document.querySelectorAll("[data-school-chat-serial]").forEach(button => {
        button.setAttribute("aria-expanded", String(!panel.hidden && button.dataset.schoolChatSerial === current?.serial));
      });
    }
    function syncViewport() {
      const view = window.visualViewport;
      if (panel.hidden || !mobile?.matches || !view || Math.abs(view.scale - 1) > 0.01) {
        panel.style.removeProperty("--sc-view-height");
        panel.style.removeProperty("--sc-view-top");
        return;
      }
      // The mobile keyboard can cover the layout viewport while only the visual viewport shrinks.
      panel.style.setProperty("--sc-view-height", view.height + "px");
      panel.style.setProperty("--sc-view-top", view.offsetTop + "px");
    }
    window.visualViewport?.addEventListener("resize", syncViewport);
    window.visualViewport?.addEventListener("scroll", syncViewport);
    function layout() {
      if (!mobile?.matches && readingQuestion) toggleQuestion(false);
      syncViewport();
      const modal = !panel.hidden && (wide || !!mobile?.matches);
      document.body.classList.toggle("asv-school-chat-wide", !panel.hidden && wide);
      action("expand").hidden = !!mobile?.matches;
      action("expand").setAttribute("aria-pressed", String(wide));
      action("expand").textContent = wide ? "サイドバーに戻す" : "全画面で読む";
      if (modal) {
        panel.setAttribute("role","dialog"); panel.setAttribute("aria-modal","true");
        for (const sibling of document.body.children) {
          if (sibling !== panel && !sibling.inert && !["SCRIPT","STYLE","LINK"].includes(sibling.tagName)) {
            sibling.inert = true; inerted.add(sibling);
          }
        }
      } else {
        panel.removeAttribute("role"); panel.removeAttribute("aria-modal");
        for (const element of inerted) element.inert = false;
        inerted.clear();
      }
      renderControls();
    }
    function close(restoreFocus = true) {
      if (panel.hidden) return;
      panel.hidden = true; document.body.classList.remove("asv-school-chat-open"); layout(); updateTriggers();
      if (restoreFocus) {
        const fresh = Array.from(document.querySelectorAll("[data-school-chat-serial]")).find(el => el.dataset.schoolChatSerial === current?.serial);
        (opener?.isConnected ? opener : fresh || document.querySelector("main"))?.focus();
      }
      opener = null; current = null;
    }
    function open(question, trigger) {
      if (!question?.serial || !question.context) return;
      current = question; opener = trigger; settingsNotice = ""; authNotice = ""; profileError = "";
      optionsOpen = !!profile?.eligible && !allowed(); conversationScroll = 0;
      readingQuestion = false; questionScroll = 0;
      find(".sc-reference-text").textContent = question.questionText || "";
      panel.hidden = false; document.body.classList.add("asv-school-chat-open");
      find(".sc-problem").textContent = question.serial;
      find(".sc-subject").textContent = [question.serial,question.subject].filter(Boolean).join("　");
      layout(); updateTriggers(); renderHistory(); renderControls(true);
      find("#sc-title").focus();
      if (!optionsOpen && thread().turns.length) revealLatestAnswer();
      else content.scrollTop = 0;
      if (userId && !saving) refresh();
    }
    function toggleQuestion(show) {
      if (show) chatScroll = content.scrollTop;
      else questionScroll = find("#sc-reference").scrollTop;
      readingQuestion = show;
      renderControls();
      if (show) {
        find("#sc-reference").scrollTop = questionScroll;
        find("#sc-reference-title").focus({preventScroll:true});
      } else {
        content.scrollTop = chatScroll;
        (mobile?.matches ? action("reference") : find("#sc-title")).focus({preventScroll:true});
      }
    }
    action("reference").addEventListener("click", () => toggleQuestion(!readingQuestion));
    mobile?.addEventListener("change",layout);
    action("close").addEventListener("click",() => close());
    action("reload").addEventListener("click",refresh);
    function revealLatestAnswer(focus = false) {
      const last = Array.from(history.querySelectorAll(".sc-response h3")).at(-1);
      if (!last) return;
      if (focus) last.focus({preventScroll:true});
      content.scrollTop += last.getBoundingClientRect().top - content.getBoundingClientRect().top;
    }
    function showOptions(open) {
      if (open) conversationScroll = content.scrollTop;
      optionsOpen = open;
      renderControls();
      content.scrollTop = open ? 0 : conversationScroll;
    }
    action("options").addEventListener("click", () => showOptions(!optionsOpen));
    action("read-answer").addEventListener("click", () => {
      showOptions(false);
      revealLatestAnswer(true);
    });
    action("expand").addEventListener("click", () => {
      wide = !wide;
      layout();
      showOptions(false);
      if (history.querySelector(".sc-response")) revealLatestAnswer(true);
      else find("#sc-title").focus();
    });
    panel.addEventListener("keydown",event => {
      if (event.isComposing || event.keyCode === 229) return;
      if (event.key === "Escape") {
        event.preventDefault();
        if (readingQuestion) toggleQuestion(false);
        else close();
        return;
      }
      if (event.key !== "Tab" || panel.getAttribute("aria-modal") !== "true") return;
      const stops = Array.from(panel.querySelectorAll('button,input,textarea,summary,a[href],[tabindex="0"]')).filter(el =>
        !el.disabled && !el.closest("[hidden]") && (!el.closest("details:not([open])") || el.tagName === "SUMMARY"));
      const last = stops.at(-1);
      if (event.shiftKey && [stops[0], find("#sc-title")].includes(document.activeElement)) { event.preventDefault(); last?.focus(); }
      else if (!event.shiftKey && document.activeElement === last) { event.preventDefault(); stops[0]?.focus(); }
    });

    consent.addEventListener("change", () => renderControls());
    form("settings").addEventListener("submit",async event => {
      event.preventDefault();
      if (!userId || !profile?.eligible || saving || !unsaved()) return;
      ++profileVersion;
      const owner = userId, epoch = authVersion, accepted = consent.checked;
      loading = false; saving = true; settingsNotice = ""; renderControls();
      try {
        const result = await api.setConsent(owner,accepted,accountRequest.signal);
        if (epoch !== authVersion) return;
        setProfile({...profile,...result});
        settingsNotice = accepted ? "自動登録の設定を保存しました。学校AIに質問できます。" : "学校AIの利用を停止しました。";
        settings.open = !accepted;
        optionsOpen = !accepted;
      } catch (error) { if (epoch === authVersion) settingsNotice = error.message; }
      finally { if (epoch === authVersion) { saving = false; renderControls(); if (accepted && allowed() && !panel.hidden) input.focus(); } }
    });
    form("email").addEventListener("submit",async event => {
      event.preventDefault();
      const email = find("#sc-email").value.trim().toLowerCase();
      if (authBusy || userId) return;
      if (!/^[^@\s]+@st\.spec\.ed\.jp$/.test(email)) { authNotice = "@st.spec.ed.jp の学校メールアドレスを入力してください。"; renderControls(); return; }
      const epoch = authVersion;
      authBusy = true; authNotice = "確認コードを送っています…"; renderControls();
      try {
        const {error} = await supabaseClient.auth.signInWithOtp({email,options:{shouldCreateUser:true}});
        if (error) throw error;
        if (epoch !== authVersion) return;
        otpEmail = email; authNotice = "";
      } catch { if (epoch === authVersion) authNotice = "コードを送れませんでした。メールアドレスを確認し、時間をおいて再送してください。"; }
      finally { if (epoch === authVersion) { authBusy = false; renderControls(); if (otpEmail && !panel.hidden) find("#sc-code").focus(); } }
    });
    action("edit-email").addEventListener("click",() => {
      otpEmail = ""; authNotice = ""; form("code").reset(); renderControls(); find("#sc-email").focus();
    });
    form("code").addEventListener("submit",async event => {
      event.preventDefault();
      if (authBusy || !otpEmail || userId) return;
      const token = find("#sc-code").value.normalize("NFKC").trim();
      if (!/^\d{6}$/.test(token)) { authNotice = "メールの確認コードを6桁の数字で入力してください。"; renderControls(); return; }
      const epoch = authVersion;
      authBusy = true; authNotice = "確認コードを照合しています…"; renderControls();
      try {
        const {data,error} = await supabaseClient.auth.verifyOtp({email:otpEmail,token,type:"email"});
        if (error || !data?.session?.user?.id) throw new Error();
        if (epoch === authVersion) setUser(data.session);
      } catch { if (epoch === authVersion) authNotice = "ログインできませんでした。最新の確認コードを入力するか、再送してください。"; }
      finally { if (epoch === authVersion) { authBusy = false; renderControls(); } }
    });
    action("sign-out").addEventListener("click",async () => {
      try {
        const {error} = await supabaseClient.auth.signOut({scope:"local"});
        if (error) throw error;
        setUser(null);
      } catch { authNotice = "ログアウトできませんでした。もう一度お試しください。"; renderControls(); }
    });
    input.addEventListener("input", () => { if (current) thread().draft = input.value; renderControls(); });
    let composing = false;
    input.addEventListener("compositionstart",() => { composing = true; });
    input.addEventListener("compositionend",() => { composing = false; });
    input.addEventListener("keydown",event => {
      if (event.key !== "Enter" || event.shiftKey || event.isComposing || composing || event.keyCode === 229) return;
      event.preventDefault();
      if (!event.repeat) form("send").requestSubmit();
    });
    form("send").addEventListener("submit",async event => {
      event.preventDefault();
      const prompt = input.value.trim(), t = thread();
      if (!prompt || !allowed() || !current || !t || t.pending || readingQuestion || optionsOpen || saving || loading || unsaved()) return;
      const owner = userId, epoch = authVersion, {serial,context} = current;
      const messages = [];
      for (const previous of t.turns.slice(-31)) {
        if (previous.answer) messages.push({role:"user",content:previous.prompt},{role:"assistant",content:previous.answer});
      }
      messages.push({role:"user",content:prompt});
      const turn = {id:crypto.randomUUID(),context,prompt,webRevision:profile.school_revision};
      t.pending = true; t.turns.push(turn); t.draft = ""; t.notice = ""; settingsNotice = "";
      renderHistory(); renderControls(true);
      if (mobile?.matches && form("send").contains(document.activeElement)) content.focus({preventScroll:true});
      content.scrollTop = content.scrollHeight;
      try {
        const result = await api.send(owner,{serial,context,messages,webRevision:turn.webRevision,turnId:turn.id},accountRequest.signal);
        if (epoch !== authVersion) return;
        Object.assign(turn,{answer:result.answer,receipt:result.receipt,candidate:result.candidate});
        if (turn.candidate?.status === "published") sharingChanged(serial);
        t.notice = "学校AIの回答を受け取りました。";
      } catch (error) {
        if (epoch !== authVersion) return;
        t.turns.pop(); if (!t.draft) t.draft = prompt;
        t.notice = error.message || "回答を取得できませんでした。";
        if (error.code === "school_auto_consent_required") { setProfile(null); await refresh(); }
      } finally {
        t.pending = false;
        if (epoch === authVersion && current?.serial === serial) {
          const follow = !panel.hidden && !readingQuestion && !optionsOpen && content.scrollHeight - content.scrollTop - content.clientHeight < 8;
          const readingPosition = content.scrollTop;
          renderHistory(); renderControls(true);
          if (follow && turn.answer) revealLatestAnswer();
          else content.scrollTop = readingPosition;
        }
      }
    });
    return {open,close,isOpen: serial => !panel.hidden && current?.serial === serial};
  }
  window.AhakiSchoolChat = {mount};
})();
