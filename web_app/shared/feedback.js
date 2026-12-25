// One dialog for the Web views and the sandboxed Windows renderer. Electron
// supplies its own transport, so it never needs network or session access here.
(() => {
  "use strict";
  const categories = {
    request:"機能の要望・改善案", bug:"不具合・使いにくさ", question:"問題文・症例文・選択肢",
    answer:"正答", explanation:"解説", deep_dive:"深掘り解説", tag:"タグ・タグ辞書",
    subtopic:"小項目", materials:"Q&A・練習問題・川柳", other:"その他"
  };
  const sources = {web:"Web",simple:"かんたんビュー",tag_lab:"タグ学習ラボ",print:"プリント作成",mac:"Mac",windows:"Windows",legacy:"旧フォーム"};
  const needsSerial = ["question","answer","explanation","deep_dive","subtopic"];
  const normalizeSerial = value => value.normalize("NFKC").trim().toUpperCase()
    .replace(/^([AB])(\d{2})(\d{3})$/, "$1$2-$3");

  async function sendWeb(client, payload) {
    const base = String(window.AI_API_BASE || window.ADMIN_API_BASE || "").replace(/\/$/, "");
    if (!base) throw new Error("送信先を確認できません。管理者にお知らせください。");
    const headers = {"Content-Type":"application/json"};
    if (client) {
      const {data, error} = await client.auth.getSession();
      if (error || (data?.session && !data.session.access_token)) throw new Error("ログイン状態を確認してください。");
      if (data?.session) headers.Authorization = "Bearer " + data.session.access_token;
    }
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 25000);
    try {
      const response = await fetch(base + "/feedback", {method:"POST",headers,body:JSON.stringify(payload),
        signal:controller.signal,redirect:"error",credentials:"omit",referrerPolicy:"no-referrer"});
      const result = await response.json().catch(() => null);
      if (!response.ok) throw new Error(result?.message || "送信先から受付結果を取得できません。");
      return result;
    } finally { clearTimeout(timer); }
  }

  function create({source, client, exists, send = data => sendWeb(client, data)}) {
    function open(trigger, {serial = "", tag = "", category = tag ? "tag" : serial ? "question" : "request"} = {}) {
      if (document.getElementById("asv-feedback-dialog")) return;
      const dialog = document.createElement("dialog");
      dialog.id = "asv-feedback-dialog";
      dialog.setAttribute("aria-labelledby","asv-feedback-heading");
      dialog.setAttribute("aria-describedby","asv-feedback-help");
      dialog.innerHTML = `
        <h2 id="asv-feedback-heading">フィードバックを送る</h2>
        <p id="asv-feedback-help">ログインなしでも送れます。</p>
        <form novalidate autocomplete="off">
          <label>カテゴリー<select name="category" autofocus></select></label>
          <label><span id="asv-serial-label"></span>
            <input name="serial" type="text" placeholder="例　A01-001" maxlength="12" spellcheck="false">
          </label>
          <label id="asv-tag-label">タグ名<input name="tag" type="text" maxlength="100"></label>
          <label>内容（必須）<textarea name="message" rows="4" required maxlength="2000"></textarea></label>
          <div class="asv-counter"></div>
          <p class="asv-privacy">管理者に届きます。氏名やメールアドレスなどの個人情報は書かないでください。</p>
          <div role="alert" tabindex="-1"></div>
        </form>
        <div role="status" tabindex="-1"></div>
        <div class="asv-actions"><button type="button" class="asv-cancel">キャンセル</button>
          <button type="button" class="asv-submit">送信する</button></div>`;
      const find = selector => dialog.querySelector(selector);
      const form = find("form");
      const field = name => form.elements.namedItem(name);
      const cancel = find(".asv-cancel"), submit = find(".asv-submit");
      const status = find('[role="status"]'), error = find('[role="alert"]');
      let lastBody, requestId, busy = false;
      for (const [value, title] of Object.entries(categories)) field("category").add(new Option(title,value));
      field("category").value = category;
      field("serial").value = serial;
      field("tag").value = tag;
      function describe() {
        const kind = field("category").value;
        const required = needsSerial.includes(kind);
        field("serial").required = required;
        find("#asv-serial-label").textContent = "問題番号" + (required ? "（必須）" :
          kind === "tag" ? "（番号かタグ名のどちらかは必須）" : "（任意）");
        find("#asv-tag-label").hidden = kind !== "tag";
        field("message").placeholder = kind === "request" ? "どんな場面で、何ができると便利ですか？" :
          kind === "bug" ? "どんな操作で、何が起きましたか？" : "気になった箇所や、修正案があればお書きください。";
      }
      function count() { find(".asv-counter").textContent = field("message").value.length + " / 2,000"; }
      describe();
      count();
      field("category").addEventListener("change", describe);
      field("message").addEventListener("input", count);
      dialog.addEventListener("click", e => e.stopPropagation());
      dialog.addEventListener("keydown", e => e.stopPropagation());
      dialog.addEventListener("cancel", e => { if (busy) e.preventDefault(); });
      dialog.addEventListener("close", () => {
        dialog.remove();
        if (trigger?.isConnected) trigger.focus({preventScroll:true});
        else document.querySelector('button[data-feedback="general"]')?.focus({preventScroll:true});
      });
      cancel.onclick = () => dialog.close();
      function problem(text, target) {
        error.textContent = text;
        if (target) target.setAttribute("aria-invalid","true");
        (target || error).focus();
      }
      function setBusy(value) {
        busy = value;
        for (const control of dialog.querySelectorAll("input,select,textarea,button")) control.disabled = value;
        status.textContent = value ? "送信しています…" : "";
      }
      async function submitForm(event) {
        event.preventDefault();
        if (busy || form.hidden) return;
        error.textContent = "";
        form.querySelectorAll("[aria-invalid]").forEach(el => el.removeAttribute("aria-invalid"));
        const category = field("category").value;
        const serial = normalizeSerial(field("serial").value);
        field("serial").value = serial;
        const tag = category === "tag" ? field("tag").value.trim() : "";
        const message = field("message").value.trim();
        if (serial && (!/^[AB]\d{2}-\d{3}$/.test(serial) || exists?.(serial) === false))
          return problem("問題番号を確認してください。例　A01-001",field("serial"));
        if (!serial && needsSerial.includes(category)) return problem("対象の問題番号を入力してください。",field("serial"));
        if (!serial && !tag && category === "tag") return problem("問題番号かタグ名を入力してください。",field("tag"));
        if (!message || message.length > 2000) return problem("内容を1〜2,000文字で入力してください。",field("message"));
        const data = {source, category, serial:serial || null, tag:tag || null, message};
        const body = JSON.stringify(data);
        setBusy(true);
        try {
          if (lastBody !== body) {
            requestId = crypto.randomUUID();
            lastBody = body;
          }
          const receipt = await send({...data,request_id:requestId});
          if (!receipt?.ok || !Number.isSafeInteger(receipt.id) || receipt.id < 1)
            throw new Error(receipt?.message || "受付結果を確認できません。もう一度送信してください。");
          setBusy(false);
          form.hidden = true;
          submit.hidden = true;
          cancel.textContent = "閉じる";
          find("#asv-feedback-help").hidden = true;
          status.textContent = "送信しました。受付番号 " + receipt.id + "。ご協力ありがとうございます。";
          status.focus();
        } catch (err) {
          setBusy(false);
          const reason = err?.name === "Error" && err.message ? err.message : "通信状態を確認してください。";
          problem("受付を確認できませんでした。" + reason + " 入力内容を残しています。");
        }
      }
      submit.onclick = submitForm;
      form.onsubmit = submitForm;
      document.body.append(dialog);
      dialog.showModal();
      field("category").focus();
    }
    return {open};
  }
  function mountWeb(options) {
    const form = create(options);
    document.addEventListener("click", event => {
      const button = event.target.closest?.("button[data-feedback]");
      if (!button) return;
      const context = options.context?.(button) || {};
      form.open(button, {...context, ...button.dataset});
    });
  }
  window.AsvFeedback = {create,mountWeb,categories,sources,normalizeSerial};
})();
