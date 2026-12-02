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
        <div><h2 id="sc-title" tabindex="-1">学校AIに質問</h2><p class="sc-problem"></p></div>
        <button type="button" data-act="close" aria-label="チャットを閉じて問題に戻る">閉じる</button>
      </div>
      <div class="sc-content">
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
        <details class="sc-settings" hidden>
          <summary>Q&amp;Aの自動登録と公開範囲</summary>
          <form class="sc-stack" data-form="settings">
            <p>学校AIを使うと、やり取りから学習に役立つ短いQ&amp;Aを自動登録します。登録した内容は、ログインしていない人もMac版・Windows版で読めます。公開するのは短い質問と回答です。氏名や会話全文は公開しません。</p>
            <label class="sc-checkbox"><input type="checkbox" id="sc-consent"><span>自動登録に同意して学校AIを使う</span></label>
            <label class="sc-checkbox"><input type="checkbox" id="sc-web"><span>Web版の「みんなのQ&amp;A」にも掲載する</span></label>
            <p class="sc-help">Web掲載を選ぶと、これから質問して登録されるQ&amp;Aを、ログインしていない人もWeb版で読めます。学校AIの設定はデスクトップ版と共通です。</p>
            <button type="submit">設定を保存</button>
          </form>
        </details>
        <p class="sc-status" role="status" aria-live="polite" aria-atomic="true"></p>
        <button type="button" data-act="reload" hidden>利用資格を再確認</button>
        <div class="sc-history" role="region" aria-label="この問題の会話"></div>
      </div>
      <form class="sc-compose" data-form="send" hidden>
        <label for="sc-input">この問題について質問</label>
        <textarea id="sc-input" rows="2" aria-describedby="sc-keys" maxlength="60000"></textarea>
        <div class="sc-buttons"><small id="sc-keys">Enterで送信、Shift＋Enterで改行</small><button class="sc-primary" type="submit">送信</button></div>
        <button type="button" data-act="read-answer" hidden>最新の回答を読む</button>
      </form>`;
    document.body.appendChild(panel);
    const find = selector => panel.querySelector(selector);
    const form = name => find('[data-form="' + name + '"]');
    const action = name => find('[data-act="' + name + '"]');
    const input = find("#sc-input"), consent = find("#sc-consent"), web = find("#sc-web");
    const status = find(".sc-status"), history = find(".sc-history"), settings = find(".sc-settings");
    const mobile = window.matchMedia?.("(max-width: 800px)");
    const threads = new Map();
    const inerted = new Set();
    let userId = "", userKnown = false, authVersion = 0, profileVersion = 0;
    let profile = null, profileError = "", loading = false, saving = false;
    let accountRequest = new AbortController(), current = null, opener = null;
    let otpEmail = "", authBusy = false, authNotice = "", settingsNotice = "";

    const allowed = () => profile?.eligible && profile.school_auto_consent === true && profile.mode === "auto";
    const unsaved = () => profile?.eligible && (consent.checked !== !!allowed() ||
      web.checked !== Boolean(allowed() && profile.school_web));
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
        section.append(make("p",item.web_share ? "Web版・Mac版・Windows版のみんなのQ&Aに登録しました。" : "Mac版・Windows版のみんなのQ&Aに登録しました。"),details);
        section.append(itemButton("このQ&Aを取り下げる", () => {
          if (window.confirm("このQ&Aをすべての掲載先から取り下げますか？")) changeCandidate(turn,owner,serial,true);
        }));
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
      find(".sc-auth").hidden = !userKnown || !!userId || !apiBase || !supabaseClient;
      form("email").hidden = !!otpEmail; form("code").hidden = !otpEmail;
      for (const field of find(".sc-auth").querySelectorAll("input,button")) field.disabled = authBusy;
      find(".sc-destination").textContent = otpEmail ? otpEmail + " に確認コードを送りました。" : "";
      find(".sc-ineligible").hidden = !userId || profile?.eligible !== false;
      settings.hidden = !userId || !profile?.eligible;
      form("send").hidden = !allowed();
      if (resetDraft) input.value = t?.draft || "";
      consent.disabled = saving; web.disabled = saving || !consent.checked;
      form("settings").querySelector("button").disabled = saving;
      action("reload").hidden = !profileError;
      action("read-answer").hidden = !t?.turns.some(turn => turn.answer);
      form("send").querySelector("[type=submit]").disabled = !allowed() || !!t?.pending || loading || saving || unsaved() || !input.value.trim();
      status.textContent = !apiBase || !supabaseClient ? "学校AIの接続設定を確認できません。" :
        (!userKnown || loading) ? "学校アカウントを確認しています…" :
        profileError || authNotice || (saving ? "設定を保存しています…" : unsaved() ? "登録設定を変更しました。送信前に設定を保存してください。" : settingsNotice) ||
        (t?.pending ? "学校AIが回答を作成しています…" : t?.notice) || "";
    }
    function setProfile(value, openSettings = false) {
      profile = value;
      consent.checked = !!allowed();
      web.checked = consent.checked && profile.school_web === true;
      if (openSettings || !consent.checked) settings.open = !!profile?.eligible;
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
      form("email").reset(); form("code").reset(); input.value = ""; settings.open = false;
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
    function layout() {
      const narrow = !panel.hidden && !!mobile?.matches;
      if (narrow) {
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
      panel.hidden = false; document.body.classList.add("asv-school-chat-open");
      find(".sc-problem").textContent = [question.serial,question.subject].filter(Boolean).join("　");
      layout(); updateTriggers(); renderHistory(); renderControls(true);
      find("#sc-title").focus();
      if (thread().turns.length) history.lastElementChild?.querySelector("h3")?.scrollIntoView?.({block:"nearest"});
      else find(".sc-content").scrollTop = 0;
      if (userId && !saving) refresh();
    }
    mobile?.addEventListener("change",layout);
    action("close").addEventListener("click",() => close());
    action("reload").addEventListener("click",refresh);
    action("read-answer").addEventListener("click",() => {
      const headings = history.querySelectorAll(".sc-response h3");
      headings[headings.length - 1]?.focus();
    });
    panel.addEventListener("keydown",event => {
      if (event.isComposing || event.keyCode === 229) return;
      if (event.key === "Escape") { event.preventDefault(); close(); return; }
      if (event.key !== "Tab" || !mobile?.matches) return;
      const stops = Array.from(panel.querySelectorAll('button,input,textarea,summary,a[href],[tabindex="0"]')).filter(el =>
        !el.disabled && !el.closest("[hidden]") && (!el.closest("details:not([open])") || el.tagName === "SUMMARY"));
      const last = stops.at(-1);
      if (event.shiftKey && [stops[0], find("#sc-title")].includes(document.activeElement)) { event.preventDefault(); last?.focus(); }
      else if (!event.shiftKey && document.activeElement === last) { event.preventDefault(); stops[0]?.focus(); }
    });

    consent.addEventListener("change", () => { if (!consent.checked) web.checked = false; renderControls(); });
    web.addEventListener("change",() => renderControls());
    form("settings").addEventListener("submit",async event => {
      event.preventDefault();
      if (!userId || !profile?.eligible || saving) return;
      ++profileVersion;
      const owner = userId, epoch = authVersion, accepted = consent.checked, publishOnWeb = accepted && web.checked;
      loading = false; saving = true; settingsNotice = ""; renderControls();
      try {
        const result = await api.setConsent(owner,accepted,publishOnWeb,accountRequest.signal);
        if (epoch !== authVersion) return;
        setProfile({...profile,...result});
        settingsNotice = accepted ? "自動登録の設定を保存しました。学校AIに質問できます。" : "学校AIの利用を停止しました。";
        settings.open = !accepted;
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
      if (!prompt || !allowed() || !current || !t || t.pending || saving || loading || unsaved()) return;
      const owner = userId, epoch = authVersion, {serial,context} = current;
      const messages = [];
      for (const previous of t.turns.slice(-31)) {
        if (previous.answer) messages.push({role:"user",content:previous.prompt},{role:"assistant",content:previous.answer});
      }
      messages.push({role:"user",content:prompt});
      const turn = {id:crypto.randomUUID(),context,prompt,webRevision:profile.school_web === true ? profile.school_revision : null};
      t.pending = true; t.turns.push(turn); t.draft = ""; t.notice = ""; settingsNotice = "";
      renderHistory(); renderControls(true);
      history.lastElementChild?.querySelector("h3")?.scrollIntoView?.({block:"nearest"});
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
        if (epoch === authVersion && current?.serial === serial) { renderHistory(); renderControls(true); }
      }
    });
    return {open,close,isOpen: serial => !panel.hidden && current?.serial === serial};
  }
  window.AhakiSchoolChat = {mount};
})();
