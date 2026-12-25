window.AsvFeedbackInbox = function({base}) {
  const {categories, sources, normalizeSerial} = window.AsvFeedback;
  const states = {new:"新着",reviewing:"対応中",resolved:"対応済み",closed:"見送り"};
  const roles = {guest:"ゲスト",unapproved:"未承認",student:"生徒",teacher:"教師",admin:"管理者",unknown:"不明"};
  const el = id => document.getElementById(id);
  const panel = el("feedbackInbox"), list = el("feedbackList"), filters = el("feedbackFilters");
  const status = el("feedbackStatus"), more = el("feedbackMore");
  const control = name => filters.elements.namedItem(name);
  const make = (tag, text, className) => {
    const node = document.createElement(tag);
    if (text != null) node.textContent = text;
    if (className) node.className = className;
    return node;
  };
  function options(select, choices) {
    for (const [id,value] of Object.entries(choices)) select.add(new Option(value,id));
  }
  options(control("category"), categories);
  options(control("source"), sources);
  options(control("status"),states);
  function counts(data) {
    el("feedbackCounts").textContent = data ? "新着 " + data.new_count + "件　未完了 " + data.active_count + "件" : "";
  }
  function clearPrivateRows() {
    epoch++;
    list.replaceChildren();
    filters.reset();
    more.hidden = true;
    counts(null);
    status.textContent = "ログイン状態と閲覧権限を確認してください。";
  }
  let session, viewer, epoch = 0, lastId, query;
  async function api(path, body) {
    const active = epoch;
    if (!base || !session?.access_token) throw new Error("接続設定とログインを確認してください。");
    const response = await fetch(base.replace(/\/$/,"") + "/admin/feedback" + path, {
      cache:"no-store",redirect:"error",
      method:body ? "POST" : "GET",
      headers:{Authorization:"Bearer " + session.access_token,...(body ? {"Content-Type":"application/json"} : {})},
      body:body ? JSON.stringify(body) : undefined
    });
    const data = await response.json().catch(() => null);
    if (epoch === active && [401,403].includes(response.status)) clearPrivateRows();
    if (!response.ok || !data) throw new Error(data?.message || "受信箱に接続できません。");
    return data;
  }
  function render(item, version) {
    const card = make("article",null,"feedback-item");
    const title = make("h3","#" + item.id + "　" + categories[item.category]);
    const state = make("span",states[item.status],"feedback-state");
    state.dataset.status = item.status;
    const heading = make("div",null,"feedback-heading");
    heading.append(state, title);
    if (item.serial) {
      const link = make("a",item.serial + " を開く");
      link.href = "./index.html?q=" + encodeURIComponent(item.serial);
      link.target = "_blank";
      link.rel = "noopener noreferrer";
      link.setAttribute("aria-label", item.serial + " を新しいタブで開く");
      heading.append(link);
    }
    const info = [new Date(item.created_at).toLocaleString("ja-JP"),sources[item.source],roles[item.reporter_role]];
    if (item.tag) info.push("タグ「" + item.tag + "」");
    card.append(heading, make("p", info.join("　"),"feedback-meta"));
    card.append(make("p",item.message,"feedback-message"));
    if (item.source === "legacy") {
      card.append(make("p","旧フォームから取り込みました。受信箱での変更は旧提案や問題本文には反映されません。","feedback-meta"));
    }
    const form = make("form",null,"feedback-triage");
    form.setAttribute("aria-label","受付番号 " + item.id + " の対応");
    const label = make("label","対応状況 ");
    const select = make("select");
    options(select,states);
    select.value = item.status;
    label.append(select);
    form.append(label);
    const save = make("button","保存");
    save.type = "submit";
    const note = make("span");
    note.setAttribute("role","status");
    form.append(save,note);
    form.onchange = () => { note.textContent = "未保存"; };
    form.onsubmit = async event => {
      event.preventDefault();
      if (save.disabled || epoch !== version) return;
      const update = {id:item.id,revision:item.revision,status:select.value};
      for (const input of form.elements) input.disabled = true;
      note.textContent = "保存中…";
      try {
        const result = await api("",update);
        if (epoch !== version) return;
        if (!result.ok) throw new Error("保存結果を確認できませんでした。");
        item.revision++;
        state.textContent = states[update.status];
        state.dataset.status = update.status;
        note.textContent = "保存しました。";
        if (result.summary) counts(result.summary);
      } catch (err) {
        if (epoch === version) note.textContent = "保存できませんでした。" + err.message;
      } finally {
        for (const input of form.elements) input.disabled = false;
        if (epoch === version && document.activeElement === document.body) save.focus();
      }
    };
    card.append(form);
    return card;
  }
  async function load(append = false) {
    if (!viewer || (append && more.disabled)) return;
    if (!append) {
      epoch++;
      lastId = null;
      more.hidden = true;
      list.replaceChildren();
      control("serial").value = normalizeSerial(control("serial").value);
      query = new URLSearchParams(new FormData(filters));
    }
    const version = epoch;
    const params = new URLSearchParams(query);
    if (append) params.set("before",lastId);
    more.disabled = true;
    status.textContent = "取得中…";
    try {
      const page = await api("?" + params);
      if (version !== epoch) return;
      if (!Array.isArray(page.items)) throw new Error("一覧の形式を確認できません。");
      const cards = page.items.map(item => render(item,version));
      list.append(...cards);
      lastId = page.items.at(-1)?.id;
      more.hidden = !page.has_more || !lastId;
      counts(page.summary);
      status.textContent = list.childElementCount ?
        list.childElementCount + "件を表示中。保存後は「一覧を更新」で絞り込みを反映します。" : "条件に合う投稿はありません。";
      if (page.archiveWarning) status.textContent += " 旧フォームの最新状況を取得できませんでした。";
      if (append && cards.length) {
        const heading = cards[0].querySelector("h3");
        heading.tabIndex = -1;
        heading.focus();
      }
    } catch (err) {
      if (version === epoch) status.textContent = "取得できませんでした。" + err.message;
    } finally {
      if (version === epoch) more.disabled = false;
    }
  }
  filters.onsubmit = event => { event.preventDefault(); load(); };
  more.onclick = () => load(true);
  function setSession(next) {
    const id = next?.user?.app_metadata?.role === "admin" && next.access_token ? next.user.id : null;
    session = id ? next : null;
    if (id === viewer) return;
    viewer = id;
    clearPrivateRows();
    status.textContent = "";
    panel.hidden = !id;
    if (id) {
      load();
      if (location.hash === "#feedbackInbox") el("feedbackHeading").focus();
    }
  }
  return {setSession};
};
