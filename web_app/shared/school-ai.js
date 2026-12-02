(function (root) {
  "use strict";

  function failure(message, code, status) {
    return Object.assign(new Error(message), {code, status});
  }

  function create({supabaseClient, apiBase, fetchImpl = (...args) => root.fetch(...args)}) {
    const base = String(apiBase || "").replace(/\/+$/, "");

    async function sessionFor(userId) {
      const result = await supabaseClient?.auth.getSession();
      const session = result?.data?.session;
      if (!userId || !session?.access_token || session.user?.id !== userId || session.user.is_anonymous) {
        throw failure("学校アカウントのログイン状態を確認してください。", "unauthorized", 401);
      }
      return session;
    }

    async function request(userId, path, body, signal) {
      if (!base) throw failure("学校のAIの接続先が設定されていません。", "not_configured", 503);
      const session = await sessionFor(userId);
      const controller = new AbortController();
      const cancel = () => controller.abort();
      if (signal?.aborted) cancel();
      else signal?.addEventListener("abort", cancel, {once:true});
      const timeout = setTimeout(cancel, path === "chat" || path === "candidate" ? 250000 : 30000);
      try {
        const headers = {Accept:"application/json", Authorization:"Bearer " + session.access_token};
        if (body) headers["Content-Type"] = "application/json";
        const response = await fetchImpl(base + "/desktop-ai/" + path, {
          method:body ? "POST" : "GET", headers, body:body ? JSON.stringify(body) : undefined,
          signal:controller.signal, credentials:"omit", cache:"no-store", redirect:"error"
        });
        const data = await response.json().catch(() => null);
        if (!response.ok) {
          throw failure(data?.message || "学校のAIに接続できませんでした。", data?.code || "request_failed", response.status);
        }
        if (!data || typeof data !== "object") throw failure("学校のAIからの応答を確認できませんでした。", "invalid_response", 502);
        await sessionFor(userId);
        return data;
      } finally {
        clearTimeout(timeout);
        signal?.removeEventListener("abort", cancel);
      }
    }

    return {
      async profile(userId, signal) {
        const data = await request(userId, "session", undefined, signal);
        if (data.user_id !== userId || typeof data.eligible !== "boolean") {
          throw failure("学校アカウントの利用資格を確認できませんでした。", "invalid_profile", 403);
        }
        return data;
      },
      setConsent(userId, accepted, webShare, signal) {
        return request(userId, "settings", {source:"school", mode:accepted ? "auto" : "off",
          school_auto_consent:accepted === true, web_share:accepted === true && webShare === true}, signal);
      },
      async send(userId, {serial,context,messages,webRevision,turnId}, signal) {
        const data = await request(userId, "chat", {serial,context,messages,turn_id:turnId,
          school_auto_consent:true, web_share_revision:webRevision || null}, signal);
        if (typeof data.answer !== "string" || !data.answer.trim()) {
          throw failure("学校のAIの回答を読み込めませんでした。", "invalid_response", 502);
        }
        return data;
      },
      retryCandidate(userId, {serial,context,prompt,answer,turnId,receipt,webRevision}, signal) {
        return request(userId, "candidate", {source:"school", serial,context,prompt,answer,receipt,
          turn_id:turnId, web_share_revision:webRevision || null}, signal);
      },
      withdraw(userId, itemId, signal) {
        return request(userId, "decision", {id:itemId,action:"withdraw"}, signal);
      }
    };
  }

  root.AhakiSchoolAPI = Object.freeze({create});
})(globalThis);
