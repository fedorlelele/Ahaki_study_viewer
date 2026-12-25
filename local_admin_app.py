import argparse
import json
import hmac
import secrets
import os
import re
import sqlite3
from datetime import datetime
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse, quote
from urllib.request import Request, urlopen
from urllib.error import URLError, HTTPError

from scripts.deep_dive_metadata import ensure_deep_dive_metadata_schema, metadata_select_columns
from scripts.explanation_metadata import (
    STATUS_AI_FACT_CHECKED,
    STATUS_TEACHER_APPROVED,
    STATUS_TEACHER_EDITED,
    build_explanation_source,
    derive_explanation_metadata,
    ensure_explanation_metadata_schema,
    insert_explanation,
)


HTML_PAGE = """<!doctype html>
<html lang="ja">
  <head>
    <meta charset="utf-8" />
    <title>Ahaki Admin</title>
    <style>
      body { font-family: ui-sans-serif, system-ui, -apple-system, Segoe UI, sans-serif; margin: 24px; }
      label { display: block; margin: 12px 0 6px; }
      input[type="text"] { width: 100%; padding: 8px; }
      input[type="number"] { width: 120px; padding: 6px; }
      button { padding: 8px 16px; margin-top: 12px; }
      .row { margin-top: 16px; }
      .result { margin-top: 20px; }
      .tabs { display: flex; flex-wrap: wrap; gap: 8px; margin: 16px 0 20px; }
      .preview-card { margin-bottom: 12px; }
      .tab { padding: 8px 12px; border: 1px solid #bbb; background: #fff; cursor: pointer; border-radius: 8px; }
      .tab.active { background: #1a73e8; color: #fff; border-color: #1a73e8; }
      .import-tabs { display: flex; flex-wrap: wrap; gap: 8px; margin: 12px 0 16px; }
      .import-tab { padding: 6px 10px; border: 1px solid #bbb; background: #fff; cursor: pointer; border-radius: 6px; }
      .import-tab.active { background: #1a73e8; color: #fff; border-color: #1a73e8; }
      .section[hidden] { display: none; }
      .section { margin-top: 28px; padding-top: 8px; border-top: 1px solid #ddd; }
      .report-panel { margin-top: 16px; padding-top: 8px; border-top: 1px dashed #ccc; }
      .download { margin-right: 12px; }
      .note { color: #555; font-size: 0.9em; }
      pre { background: #f6f6f6; padding: 8px; white-space: pre-wrap; }
    </style>
  </head>
  <body>
    <h1>ローカル管理画面</h1>
    <p class="note">解説・タグ・小項目のプロンプト生成/インポート/進捗確認をまとめて行います。</p>
    <div class="row">
      <button id="importClipboard">クリップボードからインポート</button>
      <button id="runBackup">SQLiteをバックアップ</button>
      <span id="clipboardImportResult" class="note"></span>
      <span id="backupResult" class="note"></span>
    </div>

    <div class="tabs" role="tablist" aria-label="管理タブ">
      <button class="tab active" data-target="prompts" role="tab" aria-selected="true">プロンプト</button>
      <button class="tab" data-target="imports" role="tab">インポート</button>
      <button class="tab" data-target="edits" role="tab">旧編集提案</button>
      <button class="tab" data-target="reports" role="tab">旧報告一覧</button>
      <button class="tab" data-target="cloud" role="tab">クラウド集計</button>
      <button class="tab" data-target="preview" role="tab">検索・プレビュー</button>
      <button class="tab" data-target="missing" role="tab">未設定一覧</button>
      <button class="tab" data-target="build" role="tab">ファイル生成</button>
      <button class="tab" data-target="progress" role="tab">進捗</button>
      <button class="tab" data-target="history" role="tab">履歴</button>
    </div>

    <div class="section" data-section="prompts">
    <label>対象シリアル（カンマ区切り / 範囲: B33-131..B33-180）</label>
    <input id="serials" type="text" placeholder="A09-001,A09-002 / B33-131..B33-180" />
    <div class="row">
      <label>件数（未指定時の上限）</label>
      <input id="limit" type="number" value="50" min="1" />
      <label><input id="unannotated" type="checkbox" checked /> 未設定のみ（解説・タグ・小項目が空）</label>
    </div>

    <div class="row">
      <label>試験種別</label>
      <select id="examType">
        <option value="">指定なし</option>
        <option value="A">A（あん摩マッサージ指圧師）</option>
        <option value="B">B（はり師・きゆう師）</option>
      </select>
      <label>回数</label>
      <input id="examSession" type="number" min="1" placeholder="例: 33" />
      <label>科目</label>
      <select id="subjectFilter"><option value="">指定なし</option></select>
    </div>

    <div class="row">
      <label><input type="radio" name="orderMode" value="new" checked /> 新しい順（A33/B33 → A01/B01）</label>
      <label><input type="radio" name="orderMode" value="old" /> 古い順（A01/B01 → A33/B33）</label>
    </div>

    <div class="row">
      <label><input type="radio" name="outputMode" value="download" /> ダウンロード</label>
      <label><input type="radio" name="outputMode" value="clipboard" checked /> クリップボード</label>
    </div>

    <div class="row">
      <label><input type="checkbox" id="promptExplain" checked /> 解説</label>
      <label><input type="checkbox" id="promptTag" checked /> タグ</label>
      <label><input type="checkbox" id="promptSubtopic" checked /> 小項目</label>
    </div>

    <button id="generate">プロンプト生成</button>

    <div class="result" id="result"></div>
    </div>

    <div class="section" data-section="imports" hidden>
      <h2>インポート</h2>
      <p class="note">解説・タグ・小項目のJSONLをアップロードしてSQLiteに取り込みます。</p>

      <div class="import-tabs" role="tablist" aria-label="インポートタブ">
        <button class="import-tab active" data-import-target="import-files" role="tab">ファイル</button>
        <button class="import-tab" data-import-target="import-bulk" role="tab">フォルダ</button>
        <button class="import-tab" data-import-target="import-downloads" role="tab">ダウンロード</button>
        <button class="import-tab" data-import-target="import-paste" role="tab">貼り付け</button>
      </div>

      <div class="section" data-import-section="import-files">
        <label>解説JSONL</label>
        <input id="explanationsFile" type="file" accept=".jsonl" />
        <div>
          <label>解説バージョン（空欄で自動）</label>
          <input id="explanationVersion" type="number" min="1" placeholder="auto" />
          <label>解説インポート方式</label>
          <select id="explanationMode">
            <option value="append">追記</option>
            <option value="skip">既存があればスキップ</option>
            <option value="replace">既存を置き換え</option>
          </select>
        </div>
        <button id="importExplanations">解説をインポート</button>

        <label>タグJSONL</label>
        <input id="tagsFile" type="file" accept=".jsonl" />
        <div>
          <label>タグインポート方式</label>
          <select id="tagMode">
            <option value="append">追記</option>
            <option value="skip">既存があればスキップ</option>
            <option value="replace">既存を置き換え</option>
          </select>
        </div>
        <button id="importTags">タグをインポート</button>

        <label>小項目JSONL</label>
        <input id="subtopicsFile" type="file" accept=".jsonl" />
        <div>
          <label>小項目インポート方式</label>
          <select id="subtopicMode">
            <option value="append">追記</option>
            <option value="skip">既存があればスキップ</option>
            <option value="replace">既存を置き換え</option>
          </select>
        </div>
        <button id="importSubtopics">小項目をインポート</button>

        <label>解説・タグ・小項目 同時JSONL</label>
        <input id="combinedFile" type="file" accept=".jsonl" />
        <p class="note">上記のインポート方式が適用されます。</p>
        <button id="importCombined">同時JSONLをインポート</button>
      </div>

      <div class="section" data-import-section="import-bulk" hidden>
        <label>一括インポート（フォルダ指定）</label>
        <input id="bulkFolder" type="file" webkitdirectory directory multiple />
        <button id="bulkImport">フォルダ内を一括インポート</button>
      </div>

      <div class="section" data-import-section="import-downloads" hidden>
        <button id="importDownloads">ダウンロードフォルダから一括インポート</button>
      </div>

      <div class="section" data-import-section="import-paste" hidden>
        <p class="note">出力を貼り付けてインポートできます（内容を自動判別）。</p>
        <label>JSONLを貼り付け</label>
        <textarea id="jsonlPaste" rows="8" style="width: 100%;"></textarea>
        <div class="row">
          <button id="importPaste">貼り付けをインポート</button>
        </div>
      </div>

      <div class="result" id="importResult"></div>
    </div>

    <div class="section" data-section="progress" hidden>
      <h2>進捗レポート</h2>
      <button id="loadProgress">進捗を表示</button>
      <div id="progressResult"></div>
      <h3>タグ辞書状況</h3>
      <button id="loadTagDictStatus">タグ辞書状況を表示</button>
      <button id="resolveTagDictMerge">結合待ちを解消</button>
      <div id="tagDictMergeResult" class="note"></div>
      <div id="tagDictResult"></div>
      <h3>タグ説明一覧</h3>
      <div class="row">
        <input id="tagDictQuery" type="text" placeholder="タグ名・説明文で検索（任意）" />
        <input id="tagDictLimit" type="number" min="1" max="2000" value="200" />
        <button id="loadTagDictItems">タグ説明を表示</button>
      </div>
      <div id="tagDictItemsResult"></div>
    </div>

    <div class="section" data-section="build" hidden>
      <h2>ファイル生成</h2>
      <p class="note">WebUI表示用のJSONや学習用セットをまとめて生成します（更新情報も反映されます）。</p>
      <button id="buildWeb">Web表示用ファイルを生成</button>
      <button id="buildAll">一括生成（Web/学習/進捗）</button>
      <div class="row">
        <label>Supabase差分の同期（updated_at 以降）</label>
        <input id="syncSince" type="text" placeholder="例: 2026-01-12T00:00:00Z" />
        <button id="syncOverrides">Supabase差分をSQLiteに同期</button>
        <button id="syncDeepDive">深掘り解説をSQLiteに同期</button>
        <button id="syncDeepDiveToSupabase">深掘り解説をSupabaseに同期</button>
        <button id="syncQa">Q&AをSQLiteに同期</button>
        <button id="syncTagViews">タグ閲覧数をSQLiteに同期</button>
      </div>
      <pre id="buildResult"></pre>
    </div>

    <div class="section" data-section="history" hidden>
      <h2>履歴（最新20件）</h2>
      <button id="loadHistory">履歴を表示</button>
      <div id="historyResult"></div>
    </div>

    <div class="section" data-section="preview" hidden>
      <h2>検索・プレビュー</h2>
      <label>シリアルまたはキーワード</label>
      <input id="previewQuery" type="text" placeholder="A09-001 / キーワード" />
      <button id="runPreview">検索</button>
      <div id="previewResult"></div>
    </div>

    <div class="section" data-section="missing" hidden>
      <h2>未設定一覧</h2>
      <label><input type="checkbox" id="missingExplanations" checked /> 解説なし</label>
      <label><input type="checkbox" id="missingTags" checked /> タグなし</label>
      <label><input type="checkbox" id="missingSubtopics" checked /> 小項目なし</label>
      <button id="loadMissing">一覧表示</button>
      <button id="downloadMissingCsv">CSVダウンロード</button>
      <div id="missingResult"></div>
    </div>

    <div class="section" data-section="reports" hidden>
      <h2>旧報告一覧</h2>
      <p>Web・Mac・Windows版の新しい投稿は、<a href="https://fedorlelele.github.io/Ahaki_study_viewer/web_app/admin.html#feedbackInbox" target="_blank" rel="noopener noreferrer">Web管理画面のフィードバック受信箱</a>で確認できます。</p>
      <p class="note">Supabaseのfeedbackを参照します（SUPABASE_URL / SUPABASE_SERVICE_KEY が必要）。</p>
      <button id="loadReports">報告を表示</button>
      <div class="report-panel">
        <strong>プロンプト対象にセットする条件</strong>
        <div class="note">ここで選んだ種別の報告だけが「プロンプト対象にセット」に反映されます。</div>
        <div class="row">
          <label><input type="checkbox" id="reportExplain" checked /> 解説</label>
          <label><input type="checkbox" id="reportTag" checked /> タグ</label>
          <label><input type="checkbox" id="reportSubtopic" checked /> 小項目</label>
        </div>
        <button id="useReports">報告をプロンプト対象にセット</button>
      </div>
      <div class="report-panel">
        <strong>消去する報告フラグ</strong>
        <div class="note">表のチェックボックスを選択してから消去します。</div>
      <div class="row">
        <button id="checkAllReports">全てチェック</button>
        <button id="uncheckAllReports">全て解除</button>
      </div>
      <button id="clearReports">チェックした報告フラグを消去</button>
      </div>
      <div id="reportResult"></div>
    </div>

    <div class="section" data-section="edits" hidden>
      <h2>旧編集提案</h2>
      <p>Web・Mac・Windows版の新しい投稿は、<a href="https://fedorlelele.github.io/Ahaki_study_viewer/web_app/admin.html#feedbackInbox" target="_blank" rel="noopener noreferrer">Web管理画面のフィードバック受信箱</a>で確認できます。</p>
      <p class="note">Supabaseのedit_requestsを参照します（SUPABASE_URL / SUPABASE_SERVICE_KEY が必要）。</p>
      <button id="loadEditRequests">編集提案を表示</button>
      <div class="row">
        <button id="applyEditRequests">SQLiteに反映</button>
        <button id="dismissEditRequests">却下（ステータス更新）</button>
      </div>
      <div id="editRequestResult"></div>
    </div>
    <div class="section" data-section="cloud" hidden>
      <h2>クラウド集計</h2>
      <p class="note">Supabaseの集計を表示します。環境変数 SUPABASE_URL と SUPABASE_SERVICE_KEY が必要です。</p>
      <label>取得件数（最大）</label>
      <input id="cloudLimit" type="number" value="1000" min="1" />
      <div class="row">
        <button id="loadCloudFeedback">旧報告一覧を表示</button>
        <button id="loadCloudAnswers">正答率集計を表示</button>
      </div>
      <div id="cloudFeedbackResult"></div>
      <div id="cloudAnswersResult"></div>
    </div>

    <script>
      // The token is embedded only in this same-origin, non-cacheable page.
      const adminToken = "__AHAKI_ADMIN_TOKEN__";
      const originalFetch = window.fetch.bind(window);
      window.fetch = (input, options = {}) => {
        const url = new URL(input instanceof Request ? input.url : String(input), location.href);
        if (url.origin === location.origin && url.pathname.startsWith("/api/")) {
          const headers = new Headers(options.headers || (input instanceof Request ? input.headers : undefined));
          headers.set("X-Ahaki-Admin-Token", adminToken);
          options = { ...options, headers };
        }
        return originalFetch(input, options);
      };
      function downloadText(filename, text) {
        const blob = new Blob([text], { type: "text/plain;charset=utf-8" });
        const url = URL.createObjectURL(blob);
        const a = document.createElement("a");
        a.href = url;
        a.download = filename;
        document.body.appendChild(a);
        a.click();
        a.remove();
        URL.revokeObjectURL(url);
      }

      function getSelectedPromptKinds() {
        const kinds = [];
        if (document.getElementById("promptExplain").checked) kinds.push("explanation");
        if (document.getElementById("promptTag").checked) kinds.push("tag");
        if (document.getElementById("promptSubtopic").checked) kinds.push("subtopic");
        return kinds;
      }

      document.getElementById("generate").addEventListener("click", async () => {
        const serials = document.getElementById("serials").value.trim();
        const limit = document.getElementById("limit").value;
        const unannotated = document.getElementById("unannotated").checked ? "1" : "0";
        const orderMode = document.querySelector("input[name='orderMode']:checked").value;
        const outputMode = document.querySelector("input[name='outputMode']:checked").value;
        const examType = document.getElementById("examType").value;
        const examSession = document.getElementById("examSession").value;
        const subjectFilter = document.getElementById("subjectFilter").value.trim();
        const promptKinds = getSelectedPromptKinds();
        if (!promptKinds.length) {
          document.getElementById("result").textContent = "プロンプト種別を選択してください。";
          return;
        }
        const params = new URLSearchParams();
        if (serials) params.set("serials", serials);
        params.set("limit", limit);
        params.set("unannotated", unannotated);
        params.set("order", orderMode);
        if (examType) params.set("exam_type", examType);
        if (examSession) params.set("exam_session", examSession);
        if (subjectFilter) params.set("subject", subjectFilter);
        params.set("kinds", promptKinds.join(","));

        const result = document.getElementById("result");
        result.textContent = "生成中...";
        const resp = await fetch("/api/prompts?" + params.toString());
        if (!resp.ok) {
          result.textContent = "エラー: " + resp.status;
          return;
        }
        const data = await resp.json();
        if (!data.count) {
          result.textContent = "対象の問題が見つかりませんでした。";
          return;
        }

        result.innerHTML = "";

        const info = document.createElement("div");
        info.textContent = "対象問題数: " + data.count;
        result.appendChild(info);

        const btns = document.createElement("div");
        btns.className = "row";

        if (outputMode === "download") {
          if (data.explanations.enabled) {
            const explainBtn = document.createElement("button");
            explainBtn.textContent = "解説プロンプトをダウンロード";
            explainBtn.className = "download";
            explainBtn.onclick = () => downloadText(data.explanations.filename, data.explanations.text);
            btns.appendChild(explainBtn);
          }

          if (data.tags.enabled) {
            const tagBtn = document.createElement("button");
            tagBtn.textContent = "タグプロンプトをダウンロード";
            tagBtn.className = "download";
            tagBtn.onclick = () => downloadText(data.tags.filename, data.tags.text);
            btns.appendChild(tagBtn);
          }

          if (data.subtopics.enabled) {
            const subBtn = document.createElement("button");
            subBtn.textContent = "小項目プロンプトをダウンロード";
            subBtn.className = "download";
            subBtn.onclick = () => downloadText(data.subtopics.filename, data.subtopics.text);
            btns.appendChild(subBtn);
          }

          const combinedBtn = document.createElement("button");
          combinedBtn.textContent = "解説・タグ・小項目プロンプトをダウンロード";
          combinedBtn.className = "download";
          combinedBtn.onclick = () => downloadText(data.combined.filename, data.combined.text);
          btns.appendChild(combinedBtn);
        } else {
          if (data.explanations.enabled) {
            const explainBtn = document.createElement("button");
            explainBtn.textContent = "解説プロンプトをコピー";
            explainBtn.className = "download";
            explainBtn.onclick = () => copyToClipboard(data.explanations.text);
            btns.appendChild(explainBtn);
          }

          if (data.tags.enabled) {
            const tagBtn = document.createElement("button");
            tagBtn.textContent = "タグプロンプトをコピー";
            tagBtn.className = "download";
            tagBtn.onclick = () => copyToClipboard(data.tags.text);
            btns.appendChild(tagBtn);
          }

          if (data.subtopics.enabled) {
            const subBtn = document.createElement("button");
            subBtn.textContent = "小項目プロンプトをコピー";
            subBtn.className = "download";
            subBtn.onclick = () => copyToClipboard(data.subtopics.text);
            btns.appendChild(subBtn);
          }

          const combinedBtn = document.createElement("button");
          combinedBtn.textContent = "解説・タグ・小項目プロンプトをコピー";
          combinedBtn.className = "download";
          combinedBtn.onclick = () => copyToClipboard(data.combined.text);
          btns.appendChild(combinedBtn);
        }

        result.appendChild(btns);
      });

      async function uploadFile(endpoint, file) {
        const form = new FormData();
        form.append("file", file);
        const resp = await fetch(endpoint, { method: "POST", body: form });
        if (!resp.ok) {
          throw new Error("エラー: " + resp.status);
        }
        return resp.json();
      }

      async function uploadText(endpoint, payload) {
        const resp = await fetch(endpoint, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(payload),
        });
        if (!resp.ok) {
          throw new Error("エラー: " + resp.status);
        }
        return resp.json();
      }

      async function importFile(endpoint, fileInputId) {
        const fileInput = document.getElementById(fileInputId);
        const result = document.getElementById("importResult");
        if (!fileInput.files.length) {
          result.textContent = "ファイルを選択してください。";
          return;
        }
        result.textContent = "インポート中...";
        const data = await uploadFile(endpoint, fileInput.files[0]);
        result.textContent = data.message || "完了しました。";
      }

      document.getElementById("importExplanations").addEventListener("click", () => {
        const mode = document.getElementById("explanationMode").value;
        const version = document.getElementById("explanationVersion").value;
        const versionParam = version ? "&version=" + version : "&version=auto";
        importFile("/api/import/explanations?mode=" + mode + versionParam, "explanationsFile");
      });
      document.getElementById("importTags").addEventListener("click", () => {
        const mode = document.getElementById("tagMode").value;
        importFile("/api/import/tags?mode=" + mode, "tagsFile");
      });
      document.getElementById("importSubtopics").addEventListener("click", () => {
        const mode = document.getElementById("subtopicMode").value;
        importFile("/api/import/subtopics?mode=" + mode, "subtopicsFile");
      });

      document.getElementById("importCombined").addEventListener("click", () => {
        const modeExp = document.getElementById("explanationMode").value;
        const modeTag = document.getElementById("tagMode").value;
        const modeSub = document.getElementById("subtopicMode").value;
        const version = document.getElementById("explanationVersion").value;
        const versionParam = version ? "&version=" + version : "&version=auto";
        importFile(
          "/api/import/combined?modeExp=" + modeExp + versionParam + "&modeTag=" + modeTag + "&modeSub=" + modeSub,
          "combinedFile"
        );
      });

      function detectJsonlKind(text) {
        const lines = text.split("\\n").map(line => line.trim()).filter(line => line);
        let kind = "";
        for (const line of lines) {
          let obj = null;
          try {
            obj = JSON.parse(line);
          } catch (err) {
            return { kind: "", error: "JSONLの形式が正しくありません。" };
          }
          if (!obj || typeof obj !== "object") {
            return { kind: "", error: "JSONLの形式が正しくありません。" };
          }
          const hasExplanation = "explanation" in obj;
          const hasTags = "tags" in obj;
          const hasSubtopics = "subtopics" in obj;
          if (hasExplanation && hasTags && hasSubtopics) {
            if (kind && kind !== "combined") {
              return { kind: "", error: "複数種別が混在しています。" };
            }
            kind = "combined";
            continue;
          }
          if (hasExplanation && !hasTags && !hasSubtopics) {
            if (kind && kind !== "explanation") {
              return { kind: "", error: "複数種別が混在しています。" };
            }
            kind = "explanation";
            continue;
          }
          if (hasTags && !hasExplanation && !hasSubtopics) {
            if (kind && kind !== "tag") {
              return { kind: "", error: "複数種別が混在しています。" };
            }
            kind = "tag";
            continue;
          }
          if (hasSubtopics && !hasExplanation && !hasTags) {
            if (kind && kind !== "subtopic") {
              return { kind: "", error: "複数種別が混在しています。" };
            }
            kind = "subtopic";
            continue;
          }
          return { kind: "", error: "種別を判別できませんでした。" };
        }
        return { kind: kind, error: "" };
      }

      async function importJsonlText(text, resultElement, onDone) {
        const detected = detectJsonlKind(text);
        if (!detected.kind) {
          resultElement.textContent = detected.error;
          return;
        }
        resultElement.textContent = "インポート中...";
        if (detected.kind === "explanation") {
          const mode = document.getElementById("explanationMode").value;
          const version = document.getElementById("explanationVersion").value;
          const payload = { text: text, mode: mode, version: version || "auto" };
          const data = await uploadText("/api/import/explanations_text", payload);
          resultElement.textContent = data.message || "完了しました。";
          if (onDone) onDone();
          return;
        }
        if (detected.kind === "tag") {
          const mode = document.getElementById("tagMode").value;
          const payload = { text: text, mode: mode };
          const data = await uploadText("/api/import/tags_text", payload);
          resultElement.textContent = data.message || "完了しました。";
          if (onDone) onDone();
          return;
        }
        if (detected.kind === "subtopic") {
          const mode = document.getElementById("subtopicMode").value;
          const payload = { text: text, mode: mode };
          const data = await uploadText("/api/import/subtopics_text", payload);
          resultElement.textContent = data.message || "完了しました。";
          if (onDone) onDone();
          return;
        }
        if (detected.kind === "combined") {
          const modeExp = document.getElementById("explanationMode").value;
          const modeTag = document.getElementById("tagMode").value;
          const modeSub = document.getElementById("subtopicMode").value;
          const version = document.getElementById("explanationVersion").value;
          const payload = {
            text: text,
            modeExp: modeExp,
            modeTag: modeTag,
            modeSub: modeSub,
            version: version || "auto",
          };
          const data = await uploadText("/api/import/combined_text", payload);
          resultElement.textContent = data.message || "完了しました。";
          if (onDone) onDone();
          return;
        }
        resultElement.textContent = "種別を判別できませんでした。";
      }

      document.getElementById("importPaste").addEventListener("click", async () => {
        const textArea = document.getElementById("jsonlPaste");
        const text = textArea.value.trim();
        if (!text) {
          document.getElementById("importResult").textContent = "貼り付け内容が空です。";
          return;
        }
        await importJsonlText(text, document.getElementById("importResult"), () => {
          textArea.value = "";
        });
      });

      document.getElementById("importClipboard").addEventListener("click", async () => {
        const result = document.getElementById("clipboardImportResult");
        result.textContent = "クリップボードを読み取り中...";
        try {
          const text = await navigator.clipboard.readText();
          if (!text.trim()) {
            result.textContent = "クリップボードが空です。";
            return;
          }
          await importJsonlText(text, result);
        } catch (err) {
          result.textContent = "クリップボードを読み取れませんでした。";
        }
      });

      document.getElementById("runBackup").addEventListener("click", async () => {
        const result = document.getElementById("backupResult");
        result.textContent = "バックアップ中...";
        try {
          const resp = await fetch("/api/backup", { method: "POST" });
          const data = await resp.json();
          result.textContent = data.message || "完了しました。";
        } catch (err) {
          result.textContent = "バックアップに失敗しました。";
        }
      });

      document.getElementById("bulkImport").addEventListener("click", async () => {
        const folderInput = document.getElementById("bulkFolder");
        const result = document.getElementById("importResult");
        if (!folderInput.files.length) {
          result.textContent = "フォルダを選択してください。";
          return;
        }
        const files = Array.from(folderInput.files);
        const fileMap = {};
        files.forEach(file => {
          fileMap[file.name] = file;
        });
        result.textContent = "一括インポート中...";
        const modeExp = document.getElementById("explanationMode").value;
        const version = document.getElementById("explanationVersion").value;
        const versionParam = version ? "&version=" + version : "&version=auto";
        const modeTag = document.getElementById("tagMode").value;
        const modeSub = document.getElementById("subtopicMode").value;
        const combinedFile = fileMap["explanations_tags_subtopics_batch_filled.jsonl"];
        if (combinedFile) {
          const combinedRes = await uploadFile(
            "/api/import/combined?modeExp=" + modeExp + versionParam + "&modeTag=" + modeTag + "&modeSub=" + modeSub,
            combinedFile
          );
          result.textContent = combinedRes.message || "完了しました。";
          return;
        }
        const expFile = fileMap["explanations_batch_filled.jsonl"];
        const tagFile = fileMap["tags_batch_filled.jsonl"];
        const subFile = fileMap["subtopics_batch_filled.jsonl"];
        const missing = [];
        if (!expFile) missing.push("explanations_batch_filled.jsonl");
        if (!tagFile) missing.push("tags_batch_filled.jsonl");
        if (!subFile) missing.push("subtopics_batch_filled.jsonl");
        if (missing.length) {
          result.textContent = "不足ファイル: " + missing.join(", ");
          return;
        }
        const expRes = await uploadFile("/api/import/explanations?mode=" + modeExp + versionParam, expFile);
        const tagRes = await uploadFile("/api/import/tags?mode=" + modeTag, tagFile);
        const subRes = await uploadFile("/api/import/subtopics?mode=" + modeSub, subFile);
        result.textContent = [expRes.message, tagRes.message, subRes.message].join(" / ");
      });

      document.getElementById("importDownloads").addEventListener("click", async () => {
        const result = document.getElementById("importResult");
        result.textContent = "ダウンロードフォルダからインポート中...";
        const modeExp = document.getElementById("explanationMode").value;
        const version = document.getElementById("explanationVersion").value;
        const versionParam = version ? "&version=" + version : "&version=auto";
        const modeTag = document.getElementById("tagMode").value;
        const modeSub = document.getElementById("subtopicMode").value;
        const resp = await fetch(
          "/api/import/downloads?modeExp=" + modeExp + versionParam + "&modeTag=" + modeTag + "&modeSub=" + modeSub,
          { method: "POST" }
        );
        const data = await resp.json();
        result.textContent = data.message || "完了しました。";
      });

      async function loadSubjects() {
        const resp = await fetch("/api/subjects");
        const data = await resp.json();
        const select = document.getElementById("subjectFilter");
        data.forEach(name => {
          const opt = document.createElement("option");
          opt.value = name;
          opt.textContent = name;
          select.appendChild(opt);
        });
      }

      loadSubjects();

      document.getElementById("loadProgress").addEventListener("click", async () => {
        const resp = await fetch("/api/progress");
        const data = await resp.json();
        document.getElementById("progressResult").innerHTML = renderProgress(data);
      });

      document.getElementById("loadTagDictStatus").addEventListener("click", async () => {
        const resp = await fetch("/api/tag_dictionary_status");
        const data = await resp.json();
        document.getElementById("tagDictResult").innerHTML = renderTagDictionaryStatus(data);
      });

      document.getElementById("resolveTagDictMerge").addEventListener("click", async () => {
        const resultEl = document.getElementById("tagDictMergeResult");
        resultEl.textContent = "実行中...";
        const resp = await fetch("/api/tag_dictionary_resolve_merge", { method: "POST" });
        const data = await resp.json();
        resultEl.textContent = data.message || "完了しました。";
        const statusResp = await fetch("/api/tag_dictionary_status");
        const statusData = await statusResp.json();
        document.getElementById("tagDictResult").innerHTML = renderTagDictionaryStatus(statusData);
      });

      document.getElementById("loadTagDictItems").addEventListener("click", async () => {
        const q = document.getElementById("tagDictQuery").value.trim();
        const limit = document.getElementById("tagDictLimit").value || "200";
        const endpoint = "/api/tag_dictionary_items?q=" + encodeURIComponent(q) + "&limit=" + encodeURIComponent(limit);
        const resp = await fetch(endpoint);
        const data = await resp.json();
        document.getElementById("tagDictItemsResult").innerHTML = renderTagDictionaryItems(data);
      });

      document.getElementById("buildWeb").addEventListener("click", async () => {
        const result = document.getElementById("buildResult");
        result.textContent = "生成中...";
        const resp = await fetch("/api/build/web", { method: "POST" });
        const data = await resp.json();
        result.textContent = data.message || "完了しました。";
      });

      document.getElementById("buildAll").addEventListener("click", async () => {
        const result = document.getElementById("buildResult");
        result.textContent = "生成中...";
        const resp = await fetch("/api/build/all", { method: "POST" });
        const data = await resp.json();
        result.textContent = data.message || "完了しました。";
      });

      document.getElementById("syncOverrides").addEventListener("click", async () => {
        const result = document.getElementById("buildResult");
        const since = document.getElementById("syncSince").value.trim();
        result.textContent = "同期中...";
        const endpoint = since
          ? "/api/sync/overrides?since=" + encodeURIComponent(since)
          : "/api/sync/overrides";
        const resp = await fetch(endpoint, { method: "POST" });
        const data = await resp.json();
        result.textContent = data.message || "完了しました。";
      });

      document.getElementById("syncDeepDive").addEventListener("click", async () => {
        const result = document.getElementById("buildResult");
        const since = document.getElementById("syncSince").value.trim();
        result.textContent = "同期中...";
        const endpoint = since
          ? "/api/sync/deep_dive?since=" + encodeURIComponent(since)
          : "/api/sync/deep_dive";
        const resp = await fetch(endpoint, { method: "POST" });
        const data = await resp.json();
        result.textContent = data.message || "完了しました。";
      });

      document.getElementById("syncDeepDiveToSupabase").addEventListener("click", async () => {
        const result = document.getElementById("buildResult");
        const since = document.getElementById("syncSince").value.trim();
        result.textContent = "同期中...";
        const endpoint = since
          ? "/api/sync/deep_dive_to_supabase?since=" + encodeURIComponent(since)
          : "/api/sync/deep_dive_to_supabase";
        const resp = await fetch(endpoint, { method: "POST" });
        const data = await resp.json();
        result.textContent = data.message || "完了しました。";
      });

      document.getElementById("syncQa").addEventListener("click", async () => {
        const result = document.getElementById("buildResult");
        const since = document.getElementById("syncSince").value.trim();
        result.textContent = "同期中...";
        const endpoint = since
          ? "/api/sync/question_qa?since=" + encodeURIComponent(since)
          : "/api/sync/question_qa";
        const resp = await fetch(endpoint, { method: "POST" });
        const data = await resp.json();
        result.textContent = data.message || "完了しました。";
      });

      document.getElementById("syncTagViews").addEventListener("click", async () => {
        const result = document.getElementById("buildResult");
        const since = document.getElementById("syncSince").value.trim();
        result.textContent = "同期中...";
        const endpoint = since
          ? "/api/sync/tag_views?since=" + encodeURIComponent(since)
          : "/api/sync/tag_views";
        const resp = await fetch(endpoint, { method: "POST" });
        const data = await resp.json();
        result.textContent = data.message || "完了しました。";
      });

      document.getElementById("loadHistory").addEventListener("click", async () => {
        const resp = await fetch("/api/history");
        const data = await resp.json();
        document.getElementById("historyResult").innerHTML = renderHistory(data);
      });

      function copyToClipboard(text) {
        if (navigator.clipboard && navigator.clipboard.writeText) {
          navigator.clipboard.writeText(text);
          return;
        }
        const textarea = document.createElement("textarea");
        textarea.value = text;
        document.body.appendChild(textarea);
        textarea.select();
        document.execCommand("copy");
        textarea.remove();
      }

      document.getElementById("runPreview").addEventListener("click", async () => {
        const query = document.getElementById("previewQuery").value.trim();
        if (!query) {
          document.getElementById("previewResult").textContent = "検索語を入力してください。";
          return;
        }
        const resp = await fetch("/api/preview?q=" + encodeURIComponent(query));
        const data = await resp.json();
        document.getElementById("previewResult").innerHTML = renderPreview(data);
      });

      function getMissingParams() {
        const params = new URLSearchParams();
        if (document.getElementById("missingExplanations").checked) params.set("explanations", "1");
        if (document.getElementById("missingTags").checked) params.set("tags", "1");
        if (document.getElementById("missingSubtopics").checked) params.set("subtopics", "1");
        return params;
      }

      document.getElementById("loadMissing").addEventListener("click", async () => {
        const params = getMissingParams();
        const resp = await fetch("/api/missing?" + params.toString());
        const data = await resp.json();
        document.getElementById("missingResult").innerHTML = renderMissing(data);
      });

      document.getElementById("downloadMissingCsv").addEventListener("click", async () => {
        const params = getMissingParams();
        const resp = await fetch("/api/missing.csv?" + params.toString());
        const text = await resp.text();
        const blob = new Blob([text], { type: "text/csv;charset=utf-8" });
        const url = URL.createObjectURL(blob);
        const a = document.createElement("a");
        a.href = url;
        a.download = "missing_items.csv";
        document.body.appendChild(a);
        a.click();
        a.remove();
        URL.revokeObjectURL(url);
      });

      let reportItems = [];

      document.getElementById("loadReports").addEventListener("click", async () => {
        const resp = await fetch("/api/reports");
        const data = await resp.json();
        reportItems = data.items || [];
        document.getElementById("reportResult").innerHTML = renderReports(data);
      });

      let editItems = [];

      document.getElementById("loadEditRequests").addEventListener("click", async () => {
        const resp = await fetch("/api/edit_requests");
        const data = await resp.json();
        editItems = data.items || [];
        document.getElementById("editRequestResult").innerHTML = renderEditRequests(data);
      });

      document.getElementById("applyEditRequests").addEventListener("click", async () => {
        const selected = collectSelectedEdits();
        if (!selected.length) {
          document.getElementById("editRequestResult").textContent = "対象を選択してください。";
          return;
        }
        const resp = await fetch("/api/edit_requests/apply", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ items: selected }),
        });
        const data = await resp.json();
        document.getElementById("editRequestResult").textContent = data.message || "完了しました。";
      });

      document.getElementById("dismissEditRequests").addEventListener("click", async () => {
        const selected = collectSelectedEdits();
        if (!selected.length) {
          document.getElementById("editRequestResult").textContent = "対象を選択してください。";
          return;
        }
        const resp = await fetch("/api/edit_requests/dismiss", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ items: selected }),
        });
        const data = await resp.json();
        document.getElementById("editRequestResult").textContent = data.message || "完了しました。";
      });

      function getSelectedReportKinds() {
        const kinds = [];
        if (document.getElementById("reportExplain").checked) kinds.push("explanation");
        if (document.getElementById("reportTag").checked) kinds.push("tag");
        if (document.getElementById("reportSubtopic").checked) kinds.push("subtopic");
        return kinds;
      }

      document.getElementById("useReports").addEventListener("click", () => {
        if (!reportItems.length) {
          document.getElementById("reportResult").textContent = "報告がありません。";
          return;
        }
        const kinds = getSelectedReportKinds();
        if (!kinds.length) {
          document.getElementById("reportResult").textContent = "対象種別を選択してください。";
          return;
        }
        const serialSet = new Set();
        reportItems.forEach(item => {
          if (kinds.includes("explanation") && item.explanation) serialSet.add(item.serial);
          if (kinds.includes("tag") && item.tag) serialSet.add(item.serial);
          if (kinds.includes("subtopic") && item.subtopic) serialSet.add(item.serial);
        });
        const serials = Array.from(serialSet);
        if (!serials.length) {
          document.getElementById("reportResult").textContent = "対象の報告がありません。";
          return;
        }
        document.getElementById("serials").value = serials.join(",");
        document.getElementById("unannotated").checked = false;
        document.getElementById("promptExplain").checked = kinds.includes("explanation");
        document.getElementById("promptTag").checked = kinds.includes("tag");
        document.getElementById("promptSubtopic").checked = kinds.includes("subtopic");
      });

      document.getElementById("clearReports").addEventListener("click", async () => {
        const selected = {};
        document.querySelectorAll("input[data-report]").forEach(input => {
          if (!input.checked) return;
          const serial = input.getAttribute("data-serial");
          const kind = input.getAttribute("data-kind");
          if (!selected[serial]) selected[serial] = [];
          selected[serial].push(kind);
        });
        const items = Object.keys(selected).map(serial => ({
          serial: serial,
          kinds: selected[serial],
        }));
        if (!items.length) {
          document.getElementById("reportResult").textContent = "消去するフラグを選択してください。";
          return;
        }
        const resp = await fetch("/api/reports/clear", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ items: items }),
        });
        const data = await resp.json();
        reportItems = [];
        document.getElementById("reportResult").textContent = data.message || "消去しました。";
      });

      document.getElementById("checkAllReports").addEventListener("click", () => {
        document.querySelectorAll("input[data-report]").forEach(input => {
          input.checked = true;
        });
      });

      document.getElementById("uncheckAllReports").addEventListener("click", () => {
        document.querySelectorAll("input[data-report]").forEach(input => {
          input.checked = false;
        });
      });

      document.getElementById("loadCloudFeedback").addEventListener("click", async () => {
        const limit = document.getElementById("cloudLimit").value || "1000";
        const resp = await fetch("/api/supabase/feedback?limit=" + encodeURIComponent(limit));
        const data = await resp.json();
        document.getElementById("cloudFeedbackResult").innerHTML = renderCloudFeedback(data);
      });

      document.getElementById("loadCloudAnswers").addEventListener("click", async () => {
        const limit = document.getElementById("cloudLimit").value || "1000";
        const resp = await fetch("/api/supabase/answers?limit=" + encodeURIComponent(limit));
        const data = await resp.json();
        document.getElementById("cloudAnswersResult").innerHTML = renderCloudAnswers(data);
      });

      function renderProgress(data) {
        if (!data || !data.total_questions) return "<div>データがありません。</div>";
        var rows = "";
        (data.by_subject || []).forEach(function(item) {
          rows += "<tr>" +
            "<td>" + item.subject + "</td>" +
            "<td>" + item.total_questions + "</td>" +
            "<td>" + item.explained + "</td>" +
            "<td>" + item.tagged + "</td>" +
            "<td>" + item.subtopic_assigned + "</td>" +
            "</tr>";
        });
        return "<div>全体: " + data.total_questions +
          " / 解説 " + data.explained +
          " / タグ " + data.tagged +
          " / 小項目 " + data.subtopic_assigned + "</div>" +
          "<table border='1' cellspacing='0' cellpadding='4'>" +
            "<thead><tr><th>科目</th><th>総数</th><th>解説</th><th>タグ</th><th>小項目</th></tr></thead>" +
            "<tbody>" + rows + "</tbody>" +
          "</table>";
      }

      function renderTagDictionaryStatus(data) {
        if (!data || typeof data.total_tags !== "number") return "<div>データがありません。</div>";
        var aliases = data.aliases || {};
        var merge = data.merge || {};
        var missing = Array.isArray(data.effective_missing_descriptions)
          ? data.effective_missing_descriptions
          : [];
        var rows = "";
        (data.by_subject || []).forEach(function(item) {
          rows += "<tr>" +
            "<td>" + item.subject + "</td>" +
            "<td>" + item.tag_count + "</td>" +
            "</tr>";
        });
        var missingHtml = missing.length
          ? "<div style='margin-top:8px;'>生成が必要なタグ（結合後・先頭30件）: " + missing.join(", ") + "</div>"
          : "<div style='margin-top:8px;'>説明未作成タグ: なし</div>";
        return "<div>全タグ: " + data.total_tags +
          " / 説明完了: " + data.described_tags +
          " / 完了率: " + data.described_percent + "%</div>" +
          "<div>生成対象（結合後）: " + (data.effective_total_tags || 0) +
          " / 説明完了: " + (data.effective_described_tags || 0) +
          " / 残り必要生成: " + (data.effective_remaining_required || 0) +
          " / 結合で除外: " + (data.effective_excluded_by_alias || 0) + "</div>" +
          "<div>同義語: 承認済み " + (aliases.approved || 0) +
          " / 未承認 " + (aliases.pending || 0) +
          " / 結合待ち " + (merge.pending || 0) +
          " / 結合済み目安 " + (merge.done || 0) + "</div>" +
          "<table border='1' cellspacing='0' cellpadding='4' style='margin-top:8px;'>" +
            "<thead><tr><th>科目</th><th>タグ出現数</th></tr></thead>" +
            "<tbody>" + rows + "</tbody>" +
          "</table>" +
          missingHtml;
      }

      function renderTagDictionaryItems(data) {
        if (!data || !data.items) return "<div>データがありません。</div>";
        if (!data.items.length) return "<div>該当するタグ説明がありません。</div>";
        var rows = "";
        data.items.forEach(function(item) {
          var aliases = (item.aliases || []).join(", ");
          rows += "<tr>" +
            "<td>" + escapeHtml(item.tag) + "</td>" +
            "<td><details><summary>" + escapeHtml(item.description).slice(0, 80) + "</summary><div>" + escapeHtml(item.description) + "</div></details></td>" +
            "<td>" + escapeHtml(aliases || "(なし)") + "</td>" +
            "<td>" + item.related_question_count + "</td>" +
            "<td>" + escapeHtml(item.source_model || "") + "</td>" +
            "<td>" + escapeHtml(item.updated_at || "") + "</td>" +
            "</tr>";
        });
        return "<div>件数: " + data.count + "</div>" +
          "<table border='1' cellspacing='0' cellpadding='4'>" +
            "<thead><tr><th>タグ</th><th>説明</th><th>同義語</th><th>関連問題数</th><th>生成モデル</th><th>更新日時</th></tr></thead>" +
            "<tbody>" + rows + "</tbody>" +
          "</table>";
      }

      function renderHistory(data) {
        if (!data || !data.length) return "<div>履歴がありません。</div>";
        var rows = "";
        data.forEach(function(item) {
          rows += "<tr>" +
            "<td>" + item.type + "</td>" +
            "<td>" + item.serial + "</td>" +
            "<td><details><summary>" + escapeHtml(item.text).slice(0, 120) + "</summary>" +
            "<div>" + escapeHtml(item.text) + "</div></details></td>" +
            "</tr>";
        });
        return "<table border='1' cellspacing='0' cellpadding='4'>" +
          "<thead><tr><th>種別</th><th>シリアル</th><th>内容</th></tr></thead>" +
          "<tbody>" + rows + "</tbody>" +
          "</table>";
      }

      function renderPreview(data) {
        if (!data || !data.length) return "<div>該当なし</div>";
        var out = "";
        data.forEach(function(item) {
          var expHtml = "";
          if (item.explanations && item.explanations.length) {
            item.explanations.forEach(function(exp) {
              var label = exp.version ? "v" + exp.version : "";
              expHtml += "<div><strong>" + label + "</strong> " +
                escapeHtml(exp.body || "") + "</div>";
            });
          } else {
            expHtml = "<div>(未登録)</div>";
          }

          out += "<div class='preview-card'>" +
            "<div><strong>" + item.serial + "</strong> / " + item.subject + "</div>" +
            "<div>" + escapeHtml(item.stem) + "</div>" +
            "<div>解説:</div>" +
            "<div>" + expHtml + "</div>" +
            "<div>タグ: " + (item.tags.join(", ") || "(なし)") + "</div>" +
            "<div>小項目: " + (item.subtopics.join(", ") || "(なし)") + "</div>" +
          "</div>";
        });
        return out;
      }

      function renderMissing(data) {
        if (!data || !data.length) return "<div>該当なし</div>";
        var rows = "";
        data.forEach(function(item) {
          rows += "<tr>" +
            "<td>" + item.serial + "</td>" +
            "<td>" + (item.subject || "") + "</td>" +
            "<td>" + escapeHtml(item.stem).slice(0, 120) + "</td>" +
            "</tr>";
        });
        return "<table border='1' cellspacing='0' cellpadding='4'>" +
          "<thead><tr><th>シリアル</th><th>科目</th><th>問題文</th></tr></thead>" +
          "<tbody>" + rows + "</tbody>" +
          "</table>";
      }

      function renderReports(data) {
        if (!data || !data.items || !data.items.length) {
          if (data && data.message) {
            return "<div>" + data.message + "</div>";
          }
          return "<div>報告がありません。</div>";
        }
        var rows = "";
        data.items.forEach(function(item) {
          var explainBox = item.explanation
            ? "<input type='checkbox' data-report='1' data-serial='" + item.serial +
              "' data-kind='explanation' checked />"
            : "-";
          var tagBox = item.tag
            ? "<input type='checkbox' data-report='1' data-serial='" + item.serial +
              "' data-kind='tag' checked />"
            : "-";
          var subBox = item.subtopic
            ? "<input type='checkbox' data-report='1' data-serial='" + item.serial +
              "' data-kind='subtopic' checked />"
            : "-";
          rows += "<tr>" +
            "<td>" + item.serial + "</td>" +
            "<td>" + explainBox + "</td>" +
            "<td>" + tagBox + "</td>" +
            "<td>" + subBox + "</td>" +
            "<td>" + item.reported_at + "</td>" +
            "</tr>";
        });
        return "<div>件数: " + data.count + "</div>" +
          "<table border='1' cellspacing='0' cellpadding='4'>" +
            "<thead><tr><th>シリアル</th><th>解説</th><th>タグ</th><th>小項目</th><th>日時</th></tr></thead>" +
            "<tbody>" + rows + "</tbody>" +
          "</table>";
      }

      function collectSelectedEdits() {
        const selected = [];
        document.querySelectorAll("input[data-edit-id]").forEach(input => {
          if (!input.checked) return;
          selected.push({
            id: input.getAttribute("data-edit-id"),
            serial: input.getAttribute("data-edit-serial"),
            kind: input.getAttribute("data-edit-kind"),
          });
        });
        return selected;
      }

      function renderEditRequests(data) {
        if (!data || !data.items || !data.items.length) {
          if (data && data.message) {
            return "<div>" + data.message + "</div>";
          }
          return "<div>編集提案がありません。</div>";
        }
        function formatEditKind(kind) {
          if (kind === "explanation_edit") return "解説";
          if (kind === "explanation_confirm") return "解説（承認）";
          if (kind === "tags_edit") return "タグ";
          if (kind === "subtopics_edit") return "小項目";
          return kind || "";
        }
        function renderEditPayload(item) {
          var payload = item.payload || {};
          var kind = item.kind || "";
          if (kind === "explanation_edit") {
            var body = String(payload.body || "").trim();
            if (!body) return "<span>解説本文なし</span>";
            return "<details><summary>解説本文</summary><pre>" + escapeHtml(body) + "</pre></details>";
          }
          if (kind === "explanation_confirm") {
            return "<span>AI解説を承認</span>";
          }
          if (kind === "tags_edit" || kind === "subtopics_edit") {
            var add = (payload.add || []).map(String).filter(Boolean);
            var remove = (payload.remove || []).map(String).filter(Boolean);
            var html = "";
            if (add.length) html += "<div>追加: " + escapeHtml(add.join(", ")) + "</div>";
            if (remove.length) html += "<div>削除: " + escapeHtml(remove.join(", ")) + "</div>";
            if (!html) html = "<span>変更なし</span>";
            return html;
          }
          return "<details><summary>内容</summary><pre>" + escapeHtml(JSON.stringify(payload || {}, null, 2)) + "</pre></details>";
        }
        var rows = "";
        data.items.forEach(function(item) {
          rows += "<tr>" +
            "<td><input type='checkbox' data-edit-id='" + item.id +
            "' data-edit-serial='" + item.serial + "' data-edit-kind='" + item.kind + "' /></td>" +
            "<td>" + item.serial + "</td>" +
            "<td>" + formatEditKind(item.kind) + "</td>" +
            "<td>" + escapeHtml(item.note || "") + "</td>" +
            "<td>" + renderEditPayload(item) + "</td>" +
            "<td>" + (item.created_email || "") + "</td>" +
            "<td>" + item.created_at + "</td>" +
            "</tr>";
        });
        return "<div>件数: " + data.count + "</div>" +
          "<table border='1' cellspacing='0' cellpadding='4'>" +
            "<thead><tr><th>選択</th><th>シリアル</th><th>種別</th><th>コメント</th><th>内容</th><th>作成者</th><th>日時</th></tr></thead>" +
            "<tbody>" + rows + "</tbody>" +
          "</table>";
      }

      function collectSelectedTeacherRequests() {
        const selected = [];
        document.querySelectorAll("input[data-teacher-id]").forEach(input => {
          if (!input.checked) return;
          selected.push({
            id: input.getAttribute("data-teacher-id"),
            user_id: input.getAttribute("data-teacher-user"),
            email: input.getAttribute("data-teacher-email")
          });
        });
        return selected;
      }

      function renderTeacherRequests(data) {
        if (!data || !data.items || !data.items.length) {
          if (data && data.message) {
            return "<div>" + data.message + "</div>";
          }
          return "<div>申請がありません。</div>";
        }
        var rows = "";
        data.items.forEach(function(item) {
          rows += "<tr>" +
            "<td><input type='checkbox' data-teacher-id='" + item.id +
            "' data-teacher-user='" + escapeHtml(item.user_id || "") +
            "' data-teacher-email='" + escapeHtml(item.email || "") + "' /></td>" +
            "<td>" + escapeHtml(item.email || "") + "</td>" +
            "<td>" + escapeHtml(item.user_id || "") + "</td>" +
            "<td>" + escapeHtml(item.note || "") + "</td>" +
            "<td>" + escapeHtml(item.status || "") + "</td>" +
            "<td>" + (item.created_at || "") + "</td>" +
            "</tr>";
        });
        return "<div>件数: " + data.count + "</div>" +
          "<table border='1' cellspacing='0' cellpadding='4'>" +
            "<thead><tr><th>選択</th><th>メール</th><th>ユーザーID</th><th>メモ</th><th>ステータス</th><th>日時</th></tr></thead>" +
            "<tbody>" + rows + "</tbody>" +
          "</table>";
      }

      function renderCloudFeedback(data) {
        if (!data || !data.ok) return "<div>" + (data && data.message ? data.message : "取得に失敗しました。") + "</div>";
        if (!data.items || !data.items.length) return "<div>報告がありません。</div>";
        var rows = "";
        data.items.forEach(function(item) {
          rows += "<tr>" +
            "<td>" + item.serial + "</td>" +
            "<td>" + item.explanation_count + "</td>" +
            "<td>" + item.tag_count + "</td>" +
            "<td>" + item.subtopic_count + "</td>" +
            "<td>" + item.total + "</td>" +
            "<td>" + item.last_reported_at + "</td>" +
            "</tr>";
        });
        var commentsHtml = "";
        if (data.comments && data.comments.length) {
          var commentRows = "";
          data.comments.forEach(function(item) {
            commentRows += "<tr>" +
              "<td>" + item.serial + "</td>" +
              "<td>" + item.kind + "</td>" +
              "<td><details><summary>" + escapeHtml(item.comment).slice(0, 80) + "</summary>" +
              "<div>" + escapeHtml(item.comment) + "</div></details></td>" +
              "<td>" + item.created_at + "</td>" +
              "</tr>";
          });
          commentsHtml = "<div style='margin-top: 12px;'>コメント一覧</div>" +
            "<table border='1' cellspacing='0' cellpadding='4'>" +
              "<thead><tr><th>シリアル</th><th>種別</th><th>コメント</th><th>日時</th></tr></thead>" +
              "<tbody>" + commentRows + "</tbody>" +
            "</table>";
        }
        return "<div>件数: " + data.count + "</div>" +
          "<table border='1' cellspacing='0' cellpadding='4'>" +
            "<thead><tr><th>シリアル</th><th>解説</th><th>タグ</th><th>小項目</th><th>合計</th><th>最新日時</th></tr></thead>" +
            "<tbody>" + rows + "</tbody>" +
          "</table>" +
          commentsHtml;
      }

      function renderCloudAnswers(data) {
        if (!data || !data.ok) return "<div>" + (data && data.message ? data.message : "取得に失敗しました。") + "</div>";
        if (!data.items || !data.items.length) return "<div>回答データがありません。</div>";
        var rows = "";
        data.items.forEach(function(item) {
          rows += "<tr>" +
            "<td>" + item.serial + "</td>" +
            "<td>" + item.total + "</td>" +
            "<td>" + item.correct + "</td>" +
            "<td>" + item.accuracy + "%</td>" +
            "<td>" + item.last_answer_at + "</td>" +
            "</tr>";
        });
        return "<div>件数: " + data.count + "</div>" +
          "<table border='1' cellspacing='0' cellpadding='4'>" +
            "<thead><tr><th>シリアル</th><th>回答数</th><th>正解数</th><th>正答率</th><th>最新日時</th></tr></thead>" +
            "<tbody>" + rows + "</tbody>" +
          "</table>";
      }

      function escapeHtml(text) {
        return String(text || "")
          .replace(/&/g, "&amp;")
          .replace(/</g, "&lt;")
          .replace(/>/g, "&gt;")
          .replace(/\"/g, "&quot;");
      }

      document.querySelectorAll(".tab").forEach(tab => {
        tab.addEventListener("click", () => {
          document.querySelectorAll(".tab").forEach(t => {
            t.classList.remove("active");
            t.setAttribute("aria-selected", "false");
          });
          tab.classList.add("active");
          tab.setAttribute("aria-selected", "true");
          const target = tab.getAttribute("data-target");
          document.querySelectorAll(".section").forEach(section => {
            section.hidden = section.getAttribute("data-section") !== target;
          });
        });
      });

      document.querySelectorAll(".import-tab").forEach(tab => {
        tab.addEventListener("click", () => {
          document.querySelectorAll(".import-tab").forEach(t => {
            t.classList.remove("active");
            t.setAttribute("aria-selected", "false");
          });
          tab.classList.add("active");
          tab.setAttribute("aria-selected", "true");
          const target = tab.getAttribute("data-import-target");
          document.querySelectorAll("[data-import-section]").forEach(section => {
            section.hidden = section.getAttribute("data-import-section") !== target;
          });
        });
      });
    </script>
  </body>
</html>
"""


def _env_first(names, default=""):
    for name in names:
        value = (os.environ.get(name) or "").strip()
        if value:
            return value
    return default


def _env_first_int(names, default):
    for name in names:
        value = (os.environ.get(name) or "").strip()
        if not value:
            continue
        try:
            return int(value)
        except ValueError:
            continue
    return default


def load_env_file(path):
    if not path.exists() or not path.is_file():
        return
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return
    for raw_line in lines:
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        if not key:
            continue
        value = value.strip()
        if value and len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        elif " #" in value:
            value = value.split(" #", 1)[0].strip()
        os.environ.setdefault(key, value)


def load_environment():
    repo_root = Path(__file__).resolve().parent
    env_candidates = [Path.cwd() / ".env", repo_root / ".env"]
    seen = set()
    for env_path in env_candidates:
        key = str(env_path.resolve())
        if key in seen:
            continue
        seen.add(key)
        load_env_file(env_path)


def parse_args():
    parser = argparse.ArgumentParser(description="Local admin server.")
    parser.add_argument(
        "--db",
        default=_env_first(["AHAKI_ADMIN_DB", "AHAKI_DB"], "output/ahaki.sqlite"),
        help="Path to SQLite database.",
    )
    parser.add_argument(
        "--host",
        default=_env_first(["AHAKI_ADMIN_HOST", "AHAKI_HOST"], "127.0.0.1"),
        help="Host to bind.",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=_env_first_int(["AHAKI_ADMIN_PORT", "AHAKI_PORT"], 8000),
        help="Port to bind.",
    )
    parser.add_argument(
        "--subtopics",
        default=_env_first(
            ["AHAKI_ADMIN_SUBTOPICS", "AHAKI_SUBTOPICS"],
            "config/subtopics_catalog.json",
        ),
        help="Path to subtopics catalog JSON.",
    )
    parser.add_argument(
        "--prompt-sample",
        default=_env_first(
            ["AHAKI_ADMIN_PROMPT_SAMPLE", "AHAKI_PROMPT_SAMPLE"],
            "resources/custum_prompt_sample.txt",
        ),
        help="Path to explanation prompt sample text.",
    )
    parser.add_argument(
        "--downloads",
        default=_env_first(
            ["AHAKI_ADMIN_DOWNLOADS", "AHAKI_DOWNLOADS"],
            "/Users/nishitani/Downloads",
        ),
        help="Downloads directory for batch import.",
    )
    return parser.parse_args()


def normalize_digits(text):
    if text is None:
        return ""
    return str(text).translate(str.maketrans("０１２３４５６７８９", "0123456789"))


def parse_answer_meta(answer_text, answer_index, answer_indices_json, answer_none):
    answer_none_flag = bool(answer_none)
    indices = []
    if answer_indices_json:
        try:
            data = json.loads(answer_indices_json)
            if isinstance(data, list):
                indices = [int(x) for x in data if str(x).isdigit()]
        except (json.JSONDecodeError, TypeError, ValueError):
            indices = []
    if not indices and answer_text:
        normalized = normalize_digits(answer_text)
        if "なし" in normalized:
            answer_none_flag = True
        elif "すべて" in normalized:
            indices = [1, 2, 3, 4]
        else:
            digits = re.findall(r"[1-4]", normalized)
            indices = sorted({int(d) for d in digits})
    if not indices and answer_index:
        try:
            indices = [int(answer_index)]
        except (TypeError, ValueError):
            indices = []
    if answer_none_flag:
        indices = []
    return indices, answer_none_flag


def question_columns(conn):
    return {row[1] for row in conn.execute("PRAGMA table_info(questions)").fetchall()}


def build_explanation_prompt(sample_text, jsonl_text):
    return (
        f"{sample_text.strip()}\n\n"
        "【指示】\n"
        "以下は【国家試験問題】のデータである。質問は不要で、そのまま解説を作成する。\n"
        "出力はJSONLのみとし、各行のexplanationを埋め、他のキーは変更しない。\n"
        "回答は画面表示ではなく、JSONLファイルとして保存して返す。\n"
        "ファイル名は explanations_batch_filled.jsonl とする。\n"
        "だ・である調で簡潔に、長くなりすぎない説明にする。\n"
        "書き方・文章量は【サンプルJSONL】に合わせる。\n"
        "解説は、対象の問題とその問題から考えられる類題に回答できる知識を端的に説明する。\n"
        "ただし、【国家試験問題】の科目内の文脈で必要とされる解説を行う。\n\n"
        "【国家試験問題(JSONL)】\n"
        f"{jsonl_text}\n"
    )


def build_tag_prompt(jsonl_text):
    return (
        "以下のJSONLを読み取り、各行のtagsに重要語句の配列を入れてください。\n"
        "対象は問題文と選択肢から抽出される医学・制度・概念・疾患・検査・解剖・症候など。\n"
        "1問につき3〜7個、重複や表記ゆれを避け、短い名詞で出力する。\n"
        "出力はJSONLのみで、tags以外のキーは変更しない。\n"
        "回答は画面表示ではなく、JSONLファイルとして保存して返す。\n"
        "ファイル名は tags_batch_filled.jsonl とする。\n\n"
        "【国家試験問題(JSONL)】\n"
        f"{jsonl_text}\n"
    )


def build_subtopic_prompt(jsonl_text):
    return (
        "以下のJSONLを読み取り、各行のsubtopicsに該当する小項目を配列で入れてください。\n"
        "候補はcandidate_subtopicsから選び、1問につき1〜3個に絞る。\n"
        "出力はJSONLのみで、subtopics以外のキーは変更しない。\n"
        "回答は画面表示ではなく、JSONLファイルとして保存して返す。\n"
        "ファイル名は subtopics_batch_filled.jsonl とする。\n\n"
        "【国家試験問題(JSONL)】\n"
        f"{jsonl_text}\n"
    )

def build_combined_prompt(sample_text, jsonl_text):
    return (
        f"{sample_text.strip()}\n\n"
        "【指示】\n"
        "以下は【国家試験問題】のデータである。質問は不要で、そのまま解説・タグ・小項目を作成する。\n"
        "出力はJSONLのみとし、各行のexplanation/tags/subtopicsを埋め、他のキーは変更しない。\n"
        "回答は画面表示ではなく、JSONLファイルとして保存して返す。\n"
        "ファイル名は explanations_tags_subtopics_batch_filled.jsonl とする。\n"
        "解説はだ・である調で簡潔に、長くなりすぎない説明にする。\n"
        "書き方・文章量は【サンプルJSONL】に合わせる。\n"
        "解説は、対象の問題とその問題から考えられる類題に回答できる知識を端的に説明する。\n"
        "ただし、【国家試験問題】の科目内の文脈で必要とされる解説を行う。\n"
        "tagsは問題文と選択肢から抽出される医学・制度・概念・疾患・検査・解剖・症候など。\n"
        "1問につき3〜7個、重複や表記ゆれを避け、短い名詞で出力する。\n"
        "subtopicsはcandidate_subtopicsから選び、1問につき1〜3個に絞る。\n\n"
        "【国家試験問題(JSONL)】\n"
        f"{jsonl_text}\n"
    )

def expand_serials(serials_text):
    serials = []
    for chunk in [s.strip() for s in serials_text.split(",") if s.strip()]:
        if ".." in chunk:
            start, end = [p.strip() for p in chunk.split("..", 1)]
            match_start = re.match(r"^([AB])(\d{2})-(\d{3})$", start)
            match_end = re.match(r"^([AB])(\d{2})-(\d{3})$", end)
            if not match_start or not match_end:
                continue
            if match_start.group(1) != match_end.group(1) or match_start.group(2) != match_end.group(2):
                continue
            prefix = f"{match_start.group(1)}{match_start.group(2)}-"
            start_num = int(match_start.group(3))
            end_num = int(match_end.group(3))
            if start_num > end_num:
                start_num, end_num = end_num, start_num
            for num in range(start_num, end_num + 1):
                serials.append(f"{prefix}{num:03}")
        else:
            serials.append(chunk)
    return serials


def select_questions(
    conn,
    serials,
    limit,
    unannotated,
    order_mode,
    exam_type,
    exam_session,
    subject,
    kinds,
):
    order_sql = "ORDER BY q.serial"
    if order_mode == "new":
        order_sql = "ORDER BY q.exam_session DESC, q.serial DESC"
    where = []
    params = []
    if serials:
        serial_list = expand_serials(serials)
        placeholders = ",".join("?" for _ in serial_list)
        where.append(f"q.serial IN ({placeholders})")
        params.extend(serial_list)
    if exam_type:
        where.append("q.exam_type_code = ?")
        params.append(exam_type)
    if exam_session:
        where.append("q.exam_session = ?")
        params.append(int(exam_session))
    if subject:
        where.append("s.name = ?")
        params.append(subject)

    if unannotated:
        kinds_set = set(kinds or ["explanation", "tag", "subtopic"])
        if "explanation" in kinds_set:
            where.append(
                "NOT EXISTS (SELECT 1 FROM explanations e WHERE e.question_id = q.id)"
            )
        if "tag" in kinds_set:
            where.append(
                "NOT EXISTS (SELECT 1 FROM question_tags qt WHERE qt.question_id = q.id)"
            )
        if "subtopic" in kinds_set:
            where.append(
                "NOT EXISTS (SELECT 1 FROM question_subtopics qs WHERE qs.question_id = q.id)"
            )
    where_sql = " AND ".join(where) if where else "1=1"
    columns = question_columns(conn)
    select_fields = [
        "q.id",
        "q.serial",
        "s.name AS subject",
        "q.case_text",
        "q.stem",
        "q.choices_json",
        "q.answer_index",
        "q.answer_text",
        "q.answer_indices_json" if "answer_indices_json" in columns else "NULL AS answer_indices_json",
        "q.answer_none" if "answer_none" in columns else "0 AS answer_none",
    ]
    select_clause = ",\n                ".join(select_fields)
    query = f"""
            SELECT
                {select_clause}
            FROM questions q
            LEFT JOIN subjects s ON q.subject_id = s.id
            WHERE {where_sql}
            {order_sql}
            LIMIT ?
        """
    params.append(limit)
    return conn.execute(query, params).fetchall()


def build_jsonl(records, subtopic_catalog):
    explanation_rows = []
    tag_rows = []
    subtopic_rows = []
    combined_rows = []

    for row in records:
        (
            _,
            serial,
            subject,
            case_text,
            stem,
            choices_json,
            answer_index,
            answer_text,
            answer_indices_json,
            answer_none,
        ) = row
        choices = json.loads(choices_json)
        answer_indices, answer_none_flag = parse_answer_meta(
            answer_text, answer_index, answer_indices_json, answer_none
        )

        explanation_rows.append(
            {
                "serial": serial,
                "subject": subject,
                "case_text": case_text,
                "stem": stem,
                "choices": choices,
                "answer_index": answer_index,
                "answer_indices": answer_indices,
                "answer_none": answer_none_flag,
                "answer_text": answer_text,
                "explanation": "",
                "source": "llm",
            }
        )
        tag_rows.append(
            {
                "serial": serial,
                "subject": subject,
                "case_text": case_text,
                "stem": stem,
                "choices": choices,
                "answer_index": answer_index,
                "answer_indices": answer_indices,
                "answer_none": answer_none_flag,
                "answer_text": answer_text,
                "tags": [],
                "source": "llm",
            }
        )
        subtopic_rows.append(
            {
                "serial": serial,
                "subject": subject,
                "case_text": case_text,
                "stem": stem,
                "choices": choices,
                "answer_index": answer_index,
                "answer_indices": answer_indices,
                "answer_none": answer_none_flag,
                "answer_text": answer_text,
                "candidate_subtopics": subtopic_catalog.get(subject, []),
                "subtopics": [],
                "source": "llm",
            }
        )
        combined_rows.append(
            {
                "serial": serial,
                "subject": subject,
                "case_text": case_text,
                "stem": stem,
                "choices": choices,
                "answer_index": answer_index,
                "answer_indices": answer_indices,
                "answer_none": answer_none_flag,
                "answer_text": answer_text,
                "explanation": "",
                "tags": [],
                "candidate_subtopics": subtopic_catalog.get(subject, []),
                "subtopics": [],
                "source": "llm",
            }
        )

    def to_jsonl(rows):
        return "\n".join(json.dumps(r, ensure_ascii=False) for r in rows)

    return (
        to_jsonl(explanation_rows),
        to_jsonl(tag_rows),
        to_jsonl(subtopic_rows),
        to_jsonl(combined_rows),
    )


class Handler(BaseHTTPRequestHandler):
    def _set_cors(self):
        # No cross-origin grants: the local admin UI and API share one origin.
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Content-Security-Policy", "frame-ancestors 'none'; base-uri 'none'")

    def _require_local_request(self, token_required=True):
        server = getattr(self, "server", None)
        host = self.headers.get("Host", "")
        try:
            parsed_host = urlparse("http://" + host)
            valid_host = (
                server is not None
                and parsed_host.hostname in server.allowed_hosts
                and (parsed_host.port or 80) == server.server_port
                and not parsed_host.username and not parsed_host.password
                and parsed_host.netloc == host
                and not parsed_host.path and not parsed_host.query and not parsed_host.fragment
            )
        except (ValueError, AttributeError):
            valid_host = False
        origin = self.headers.get("Origin")
        if not valid_host or (origin is not None and origin != "http://" + host):
            self._send_json({"error": "同じローカル管理画面から操作してください。"}, 403)
            return False
        if token_required:
            expected = getattr(server, "admin_token", "")
            actual = self.headers.get("X-Ahaki-Admin-Token", "")
            if not expected or not hmac.compare_digest(str(actual), str(expected)):
                self._send_json({"error": "管理画面を再読み込みしてから操作してください。"}, 403)
                return False
        return True

    def _send_json(self, payload, status=200):
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self._set_cors()
        self.end_headers()
        self.wfile.write(json.dumps(payload, ensure_ascii=False).encode("utf-8"))

    def _read_json(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length).decode("utf-8", errors="replace")
        if not body:
            return {}
        try:
            value = json.loads(body)
        except json.JSONDecodeError as exc:
            raise ValueError("JSONを解析できません。") from exc
        if not isinstance(value, dict):
            raise ValueError("JSONオブジェクトが必要です。")
        return value

    def _read_multipart_file(self):
        content_type = self.headers.get("Content-Type", "")
        if "multipart/form-data" not in content_type:
            return None
        boundary = content_type.split("boundary=")[-1]
        if not boundary:
            return None
        boundary_bytes = ("--" + boundary).encode("utf-8")
        data = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        parts = data.split(boundary_bytes)
        for part in parts:
            if b"Content-Disposition" not in part:
                continue
            if b'name=\"file\"' not in part:
                continue
            header_end = part.find(b"\r\n\r\n")
            if header_end == -1:
                continue
            body = part[header_end + 4 :]
            if body.endswith(b"\r\n"):
                body = body[:-2]
            return body.decode("utf-8", errors="replace")
        return None

    def do_GET(self):
        parsed = urlparse(self.path)
        if not self._require_local_request(token_required=parsed.path != "/"):
            return
        if parsed.path == "/":
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self._set_cors()
            self.end_headers()
            self.wfile.write(HTML_PAGE.replace("__AHAKI_ADMIN_TOKEN__", self.server.admin_token).encode("utf-8"))
            return

        if parsed.path == "/api/prompts":
            params = parse_qs(parsed.query)
            serials = params.get("serials", [""])[0]
            limit = int(params.get("limit", ["10"])[0])
            unannotated = params.get("unannotated", ["1"])[0] == "1"
            order_mode = params.get("order", ["new"])[0]
            exam_type = params.get("exam_type", [""])[0]
            exam_session = params.get("exam_session", [""])[0]
            subject = params.get("subject", [""])[0]
            kinds_raw = params.get("kinds", [""])[0]
            kinds = [k.strip() for k in kinds_raw.split(",") if k.strip()] or [
                "explanation",
                "tag",
                "subtopic",
            ]

            conn = sqlite3.connect(self.server.db_path)
            records = select_questions(
                conn,
                serials,
                limit,
                unannotated,
                order_mode,
                exam_type,
                exam_session,
                subject,
                kinds,
            )
            conn.close()

            if not records:
                self._send_json({"count": 0})
                return

            exp_jsonl, tag_jsonl, sub_jsonl, combined_jsonl = build_jsonl(
                records, self.server.subtopic_catalog
            )

            exp_enabled = "explanation" in kinds
            tag_enabled = "tag" in kinds
            sub_enabled = "subtopic" in kinds

            exp_prompt = (
                build_explanation_prompt(self.server.prompt_sample, exp_jsonl)
                if exp_enabled
                else ""
            )
            tag_prompt = build_tag_prompt(tag_jsonl) if tag_enabled else ""
            sub_prompt = build_subtopic_prompt(sub_jsonl) if sub_enabled else ""
            combined_prompt = build_combined_prompt(
                self.server.prompt_sample, combined_jsonl
            )

            payload = {
                "count": len(records),
                "explanations": {
                    "filename": "explanations_batch_prompt.txt",
                    "text": exp_prompt,
                    "enabled": exp_enabled,
                },
                "tags": {
                    "filename": "tags_batch_prompt.txt",
                    "text": tag_prompt,
                    "enabled": tag_enabled,
                },
                "subtopics": {
                    "filename": "subtopics_batch_prompt.txt",
                    "text": sub_prompt,
                    "enabled": sub_enabled,
                },
                "combined": {
                    "filename": "explanations_tags_subtopics_batch_prompt.txt",
                    "text": combined_prompt,
                    "enabled": True,
                },
            }
            self._send_json(payload)
            return
        if parsed.path == "/api/progress":
            payload = build_progress(self.server.db_path)
            self._send_json(payload)
            return
        if parsed.path == "/api/tag_dictionary_status":
            payload = build_tag_dictionary_status(self.server.db_path)
            self._send_json(payload)
            return
        if parsed.path == "/api/tag_dictionary_items":
            params = parse_qs(parsed.query)
            query = (params.get("q", [""])[0] or "").strip()
            try:
                limit = int(params.get("limit", ["200"])[0] or 200)
            except ValueError:
                limit = 200
            payload = build_tag_dictionary_items(self.server.db_path, query, limit)
            self._send_json(payload)
            return
        if parsed.path == "/api/history":
            payload = build_history(self.server.db_path)
            self._send_json(payload)
            return
        if parsed.path == "/api/preview":
            params = parse_qs(parsed.query)
            query = params.get("q", [""])[0]
            payload = build_preview(self.server.db_path, query)
            self._send_json(payload)
            return
        if parsed.path == "/api/subjects":
            payload = load_subjects(self.server.db_path)
            self._send_json(payload)
            return
        if parsed.path == "/api/missing":
            params = parse_qs(parsed.query)
            payload = build_missing(self.server.db_path, params)
            self._send_json(payload)
            return
        if parsed.path == "/api/missing.csv":
            params = parse_qs(parsed.query)
            csv_text = build_missing_csv(self.server.db_path, params)
            self.send_response(200)
            self.send_header("Content-Type", "text/csv; charset=utf-8")
            self._set_cors()
            self.end_headers()
            self.wfile.write(csv_text.encode("utf-8"))
            return
        if parsed.path == "/api/report":
            self._send_json({"error": "POSTが必要です。"}, 405)
            return

        if parsed.path == "/api/reports":
            params = parse_qs(parsed.query)
            limit = int(params.get("limit", ["2000"])[0] or 2000)
            payload = list_reports_supabase(limit)
            self._send_json(payload)
            return
        if parsed.path == "/api/edit_requests":
            params = parse_qs(parsed.query)
            limit = int(params.get("limit", ["2000"])[0] or 2000)
            payload = list_edit_requests_supabase(limit)
            self._send_json(payload)
            return
        if parsed.path == "/api/supabase/feedback":
            params = parse_qs(parsed.query)
            limit = int(params.get("limit", ["1000"])[0] or 1000)
            payload = build_supabase_feedback(limit)
            self._send_json(payload)
            return
        if parsed.path == "/api/supabase/answers":
            params = parse_qs(parsed.query)
            limit = int(params.get("limit", ["1000"])[0] or 1000)
            payload = build_supabase_answers(limit)
            self._send_json(payload)
            return
        if parsed.path == "/api/admin/users":
            params = parse_qs(parsed.query)
            limit = int(params.get("limit", ["200"])[0] or 200)
            page = int(params.get("page", ["1"])[0] or 1)
            payload = list_admin_users(limit, page)
            self._send_json(payload)
            return
        if parsed.path == "/api/admin/role_changes":
            params = parse_qs(parsed.query)
            limit = int(params.get("limit", ["200"])[0] or 200)
            payload = list_role_changes(limit)
            self._send_json(payload)
            return

        self.send_response(404)
        self.end_headers()

    def do_POST(self):
        if not self._require_local_request():
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            content_type = self.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
            if length < 0 or length > 50 * 1024 * 1024:
                self._send_json({"error": "リクエストサイズが不正です。"}, 413)
                return
            if length and content_type != "application/json" and not (
                content_type == "multipart/form-data" and urlparse(self.path).path.startswith("/api/import/")
            ):
                self._send_json({"error": "JSON形式で送信してください。"}, 415)
                return
            self._handle_post()
        except (ValueError, sqlite3.IntegrityError) as exc:
            self._send_json({"error": str(exc)}, 400)

    def _handle_post(self):
        parsed = urlparse(self.path)
        if parsed.path == "/api/report":
            payload = self._read_json()
            self._send_json(add_report_supabase(payload.get("serial", ""), payload.get("kind", ""), payload.get("comment", "")))
            return
        if parsed.path == "/api/reports/clear":
            payload = self._read_json()
            items = payload.get("items", [])
            result = clear_reports_supabase(items)
            self._send_json(result)
            return
        if parsed.path == "/api/edit_requests/apply":
            payload = self._read_json()
            items = payload.get("items", [])
            result = apply_edit_requests(self.server.db_path, items)
            self._send_json(result)
            return
        if parsed.path == "/api/edit_requests/dismiss":
            payload = self._read_json()
            items = payload.get("items", [])
            result = update_edit_request_status(items, "dismissed")
            self._send_json(result)
            return
        if parsed.path == "/api/backup":
            message = run_backup(self.server.repo_root)
            self._send_json({"message": message})
            return
        if parsed.path == "/api/admin/role":
            payload = self._read_json()
            user_id = payload.get("user_id", "")
            role = payload.get("role", "")
            actor = None  # Local token authenticates this session, not a Supabase user UUID.
            result = set_admin_role(user_id, role, actor)
            self._send_json(result)
            return
        if parsed.path == "/api/admin/disable":
            payload = self._read_json()
            user_id = payload.get("user_id", "")
            disabled = bool(payload.get("disabled"))
            note = payload.get("note", "")
            actor = None  # Local token authenticates this session, not a Supabase user UUID.
            result = set_user_disabled(user_id, disabled, note, actor)
            self._send_json(result)
            return
        parsed = urlparse(self.path)
        if parsed.path == "/api/import/explanations_text":
            payload = self._read_json()
            text = (payload.get("text") or "").strip()
            if not text:
                self._send_json({"message": "貼り付け内容が空です。"}, status=400)
                return
            mode = payload.get("mode") or "append"
            version_raw = payload.get("version") or "auto"
            version = None if version_raw == "auto" else int(version_raw)
            inserted = import_explanations(self.server.db_path, text, mode, version)
            web_message = run_build_web(self.server.repo_root)
            self._send_json(
                {"message": f"解説を {inserted} 件インポートしました。 / {web_message}"}
            )
            return
        if parsed.path == "/api/import/tags_text":
            payload = self._read_json()
            text = (payload.get("text") or "").strip()
            if not text:
                self._send_json({"message": "貼り付け内容が空です。"}, status=400)
                return
            mode = payload.get("mode") or "append"
            inserted = import_tags(self.server.db_path, text, mode)
            web_message = run_build_web(self.server.repo_root)
            self._send_json(
                {"message": f"タグを {inserted} 件インポートしました。 / {web_message}"}
            )
            return
        if parsed.path == "/api/import/subtopics_text":
            payload = self._read_json()
            text = (payload.get("text") or "").strip()
            if not text:
                self._send_json({"message": "貼り付け内容が空です。"}, status=400)
                return
            mode = payload.get("mode") or "append"
            inserted = import_subtopics(self.server.db_path, text, mode)
            web_message = run_build_web(self.server.repo_root)
            self._send_json(
                {"message": f"小項目を {inserted} 件インポートしました。 / {web_message}"}
            )
            return
        if parsed.path == "/api/import/combined_text":
            payload = self._read_json()
            text = (payload.get("text") or "").strip()
            if not text:
                self._send_json({"message": "貼り付け内容が空です。"}, status=400)
                return
            mode_exp = payload.get("modeExp") or "append"
            mode_tag = payload.get("modeTag") or "append"
            mode_sub = payload.get("modeSub") or "append"
            version_raw = payload.get("version") or "auto"
            version = None if version_raw == "auto" else int(version_raw)
            counts = import_combined(
                self.server.db_path, text, mode_exp, version, mode_tag, mode_sub
            )
            web_message = run_build_web(self.server.repo_root)
            self._send_json(
                {
                    "message": (
                        "同時インポート: 解説 {explanations} 件 / タグ {tags} 件 / 小項目 {subtopics} 件"
                        " / {web}"
                    ).format(
                        explanations=counts["explanations"],
                        tags=counts["tags"],
                        subtopics=counts["subtopics"],
                        web=web_message,
                    )
                }
            )
            return
        if parsed.path == "/api/import/explanations":
            content = self._read_multipart_file()
            if not content:
                self._send_json({"message": "ファイルを読み取れませんでした。"}, status=400)
                return
            params = parse_qs(parsed.query)
            mode = params.get("mode", ["append"])[0]
            version_raw = params.get("version", ["auto"])[0]
            version = None if version_raw == "auto" else int(version_raw)
            inserted = import_explanations(self.server.db_path, content, mode, version)
            web_message = run_build_web(self.server.repo_root)
            self._send_json(
                {"message": f"解説を {inserted} 件インポートしました。 / {web_message}"}
            )
            return

        if parsed.path == "/api/import/tags":
            content = self._read_multipart_file()
            if not content:
                self._send_json({"message": "ファイルを読み取れませんでした。"}, status=400)
                return
            params = parse_qs(parsed.query)
            mode = params.get("mode", ["append"])[0]
            inserted = import_tags(self.server.db_path, content, mode)
            web_message = run_build_web(self.server.repo_root)
            self._send_json(
                {"message": f"タグを {inserted} 件インポートしました。 / {web_message}"}
            )
            return

        if parsed.path == "/api/import/subtopics":
            content = self._read_multipart_file()
            if not content:
                self._send_json({"message": "ファイルを読み取れませんでした。"}, status=400)
                return
            params = parse_qs(parsed.query)
            mode = params.get("mode", ["append"])[0]
            inserted = import_subtopics(self.server.db_path, content, mode)
            web_message = run_build_web(self.server.repo_root)
            self._send_json(
                {"message": f"小項目を {inserted} 件インポートしました。 / {web_message}"}
            )
            return
        if parsed.path == "/api/import/combined":
            content = self._read_multipart_file()
            if not content:
                self._send_json({"message": "ファイルを読み取れませんでした。"}, status=400)
                return
            params = parse_qs(parsed.query)
            mode_exp = params.get("modeExp", ["append"])[0]
            mode_tag = params.get("modeTag", ["append"])[0]
            mode_sub = params.get("modeSub", ["append"])[0]
            version_raw = params.get("version", ["auto"])[0]
            version = None if version_raw == "auto" else int(version_raw)
            counts = import_combined(
                self.server.db_path, content, mode_exp, version, mode_tag, mode_sub
            )
            web_message = run_build_web(self.server.repo_root)
            self._send_json(
                {
                    "message": (
                        "同時インポート: 解説 {explanations} 件 / タグ {tags} 件 / 小項目 {subtopics} 件"
                        " / {web}"
                    ).format(
                        explanations=counts["explanations"],
                        tags=counts["tags"],
                        subtopics=counts["subtopics"],
                        web=web_message,
                    )
                }
            )
            return

        if parsed.path == "/api/build/web":
            message = run_build_web(self.server.repo_root)
            self._send_json({"message": message})
            return

        if parsed.path == "/api/build/all":
            message = run_build_all(self.server.repo_root)
            self._send_json({"message": message})
            return
        if parsed.path == "/api/tag_dictionary_resolve_merge":
            result = resolve_tag_dictionary_merge(self.server.db_path)
            web_message = run_build_web(self.server.repo_root)
            self._send_json({"message": f"{result['message']} / {web_message}"})
            return
        if parsed.path == "/api/sync/overrides":
            params = parse_qs(parsed.query)
            since = (params.get("since", [""])[0] or "").strip()
            result = sync_supabase_overrides(self.server.db_path, since)
            self._send_json(result)
            return
        if parsed.path == "/api/sync/deep_dive":
            params = parse_qs(parsed.query)
            since = (params.get("since", [""])[0] or "").strip()
            result = sync_supabase_deep_dive(self.server.db_path, since)
            self._send_json(result)
            return
        if parsed.path == "/api/sync/deep_dive_to_supabase":
            params = parse_qs(parsed.query)
            since = (params.get("since", [""])[0] or "").strip()
            try:
                batch_size = int((params.get("batch_size", ["200"])[0] or "200").strip())
            except ValueError:
                batch_size = 200
            try:
                limit = int((params.get("limit", ["0"])[0] or "0").strip())
            except ValueError:
                limit = 0
            result = sync_local_deep_dive_to_supabase(
                self.server.db_path, since, batch_size=batch_size, limit=limit
            )
            self._send_json(result)
            return
        if parsed.path == "/api/sync/question_qa":
            params = parse_qs(parsed.query)
            since = (params.get("since", [""])[0] or "").strip()
            result = sync_supabase_question_qa(self.server.db_path, since)
            self._send_json(result)
            return
        if parsed.path == "/api/sync/tag_views":
            params = parse_qs(parsed.query)
            since = (params.get("since", [""])[0] or "").strip()
            result = sync_supabase_tag_views(self.server.db_path, since)
            self._send_json(result)
            return

        if parsed.path == "/api/import/downloads":
            params = parse_qs(parsed.query)
            mode_exp = params.get("modeExp", ["append"])[0]
            version_raw = params.get("version", ["auto"])[0]
            version = None if version_raw == "auto" else int(version_raw)
            mode_tag = params.get("modeTag", ["append"])[0]
            mode_sub = params.get("modeSub", ["append"])[0]
            message = import_from_downloads(
                self.server.db_path,
                self.server.downloads_dir,
                mode_exp,
                version,
                mode_tag,
                mode_sub,
            )
            web_message = run_build_web(self.server.repo_root)
            self._send_json({"message": f"{message} / {web_message}"})
            return
        self.send_response(404)
        self.end_headers()

    def do_OPTIONS(self):
        if not self._require_local_request(token_required=False):
            return
        self.send_response(204)
        self._set_cors()
        self.end_headers()



def _source_specifies_explanation_model(source):
    value = str(source or "").strip()
    return bool(value) and value not in {
        "llm", "ai", "ai_fact_checked", "llm_checked", "teacher", "human", "llm_teacher", "ai_teacher"
    }


def import_explanations(db_path, jsonl_text, mode, version):
    conn = sqlite3.connect(db_path)
    ensure_explanation_metadata_schema(conn)
    cursor = conn.cursor()
    inserted = 0
    for line in jsonl_text.splitlines():
        line = line.strip()
        if not line:
            continue
        record = json.loads(line)
        serial = record.get("serial")
        explanation = record.get("explanation", "").strip()
        meta = derive_explanation_metadata(
            record.get("source"),
            record.get("model_name"),
            record.get("review_status"),
        )
        if not serial or not explanation:
            continue
        row = cursor.execute(
            "SELECT id FROM questions WHERE serial = ?",
            (serial,),
        ).fetchone()
        if not row:
            continue
        question_id = row[0]
        if (meta["review_status"] in {STATUS_AI_FACT_CHECKED, STATUS_TEACHER_APPROVED, STATUS_TEACHER_EDITED}
                and not record.get("model_name")
                and not _source_specifies_explanation_model(record.get("source"))):
            prior = cursor.execute(
                "SELECT model_name FROM explanations WHERE question_id=? ORDER BY version DESC, id DESC LIMIT 1",
                (question_id,),
            ).fetchone()
            if prior and prior[0]:
                meta["model_name"] = prior[0]
        source = build_explanation_source(
            meta["model_name"], meta["review_status"], fallback_source=record.get("source") or ""
        )
        if mode == "skip":
            exists = cursor.execute(
                "SELECT 1 FROM explanations WHERE question_id = ? LIMIT 1",
                (question_id,),
            ).fetchone()
            if exists:
                continue
        latest = cursor.execute(
            """
            SELECT body, source, model_name, review_status FROM explanations
            WHERE question_id = ?
            ORDER BY version DESC, id DESC LIMIT 1
            """,
            (question_id,),
        ).fetchone()
        if latest and latest[0].strip() == explanation:
            previous_meta = derive_explanation_metadata(latest[1], latest[2], latest[3])
            if previous_meta["model_name"] == meta["model_name"] and previous_meta["review_status"] == meta["review_status"]:
                continue
        if mode == "replace":
            cursor.execute("DELETE FROM explanations WHERE question_id = ?", (question_id,))
        if version is None:
            row = cursor.execute(
                "SELECT MAX(version) FROM explanations WHERE question_id = ?",
                (question_id,),
            ).fetchone()
            next_version = (row[0] or 0) + 1
        else:
            next_version = version
        insert_explanation(
            cursor,
            question_id,
            explanation,
            next_version,
            source,
            meta["model_name"],
            meta["review_status"],
        )
        clear_feedback_flag(conn, serial, "explanation")
        clear_supabase_feedback(serial, "explanation")
        inserted += 1
    if inserted:
        add_explanation_update(conn, inserted)
    conn.commit()
    conn.close()
    return inserted


def import_tags(db_path, jsonl_text, mode):
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    inserted = 0
    for line in jsonl_text.splitlines():
        line = line.strip()
        if not line:
            continue
        record = json.loads(line)
        serial = record.get("serial")
        tags = record.get("tags", [])
        if not serial or not tags:
            continue
        row = cursor.execute(
            "SELECT id FROM questions WHERE serial = ?",
            (serial,),
        ).fetchone()
        if not row:
            continue
        question_id = row[0]
        if mode == "skip":
            exists = cursor.execute(
                "SELECT 1 FROM question_tags WHERE question_id = ? LIMIT 1",
                (question_id,),
            ).fetchone()
            if exists:
                continue
        if mode == "replace":
            cursor.execute("DELETE FROM question_tags WHERE question_id = ?", (question_id,))
        updated = False
        for tag in tags:
            tag_label = " ".join(str(tag).split()).strip()
            if not tag_label:
                continue
            cursor.execute(
                "INSERT OR IGNORE INTO tags(label) VALUES (?)",
                (tag_label,),
            )
            tag_id = cursor.execute(
                "SELECT id FROM tags WHERE label = ?",
                (tag_label,),
            ).fetchone()[0]
            cursor.execute(
                """
                INSERT OR IGNORE INTO question_tags(question_id, tag_id, source)
                VALUES (?, ?, ?)
                """,
                (question_id, tag_id, "llm"),
            )
            inserted += 1
            updated = True
        if updated or mode == "replace":
            clear_feedback_flag(conn, serial, "tag")
            clear_supabase_feedback(serial, "tag")
    conn.commit()
    conn.close()
    return inserted


def import_subtopics(db_path, jsonl_text, mode):
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    inserted = 0
    for line in jsonl_text.splitlines():
        line = line.strip()
        if not line:
            continue
        record = json.loads(line)
        serial = record.get("serial")
        subtopics = record.get("subtopics", [])
        if not serial or not subtopics:
            continue
        row = cursor.execute(
            "SELECT id FROM questions WHERE serial = ?",
            (serial,),
        ).fetchone()
        if not row:
            continue
        question_id = row[0]
        if mode == "skip":
            exists = cursor.execute(
                "SELECT 1 FROM question_subtopics WHERE question_id = ? LIMIT 1",
                (question_id,),
            ).fetchone()
            if exists:
                continue
        if mode == "replace":
            cursor.execute("DELETE FROM question_subtopics WHERE question_id = ?", (question_id,))
        updated = False
        for item in subtopics:
            name = " ".join(str(item).split()).strip()
            if not name:
                continue
            cursor.execute(
                "INSERT OR IGNORE INTO subtopics(name) VALUES (?)",
                (name,),
            )
            subtopic_id = cursor.execute(
                "SELECT id FROM subtopics WHERE name = ?",
                (name,),
            ).fetchone()[0]
            cursor.execute(
                """
                INSERT OR IGNORE INTO question_subtopics(question_id, subtopic_id)
                VALUES (?, ?)
                """,
                (question_id, subtopic_id),
            )
            inserted += 1
            updated = True
        if updated or mode == "replace":
            clear_feedback_flag(conn, serial, "subtopic")
            clear_supabase_feedback(serial, "subtopic")
    conn.commit()
    conn.close()
    return inserted


def import_combined(db_path, jsonl_text, mode_exp, version, mode_tag, mode_sub):
    conn = sqlite3.connect(db_path)
    ensure_explanation_metadata_schema(conn)
    cursor = conn.cursor()
    counts = {"explanations": 0, "tags": 0, "subtopics": 0}
    for line in jsonl_text.splitlines():
        line = line.strip()
        if not line:
            continue
        record = json.loads(line)
        serial = record.get("serial")
        if not serial:
            continue
        row = cursor.execute(
            "SELECT id FROM questions WHERE serial = ?",
            (serial,),
        ).fetchone()
        if not row:
            continue
        question_id = row[0]

        explanation = str(record.get("explanation", "")).strip()
        if explanation:
            meta = derive_explanation_metadata(
                record.get("source"),
                record.get("model_name"),
                record.get("review_status"),
            )
            source = record.get("source") or build_explanation_source(
                meta["model_name"],
                meta["review_status"],
            )
            latest = cursor.execute(
                """
                SELECT body FROM explanations
                WHERE question_id = ?
                ORDER BY id DESC LIMIT 1
                """,
                (question_id,),
            ).fetchone()
            is_same = latest and latest[0].strip() == explanation
            if mode_exp == "skip":
                exists = cursor.execute(
                    "SELECT 1 FROM explanations WHERE question_id = ? LIMIT 1",
                    (question_id,),
                ).fetchone()
                if not exists and not is_same:
                    next_version = version
                    if version is None:
                        row = cursor.execute(
                            "SELECT MAX(version) FROM explanations WHERE question_id = ?",
                            (question_id,),
                        ).fetchone()
                        next_version = (row[0] or 0) + 1
                    insert_explanation(
                        cursor,
                        question_id,
                        explanation,
                        next_version,
                        source,
                        meta["model_name"],
                        meta["review_status"],
                    )
                    counts["explanations"] += 1
                    clear_feedback_flag(conn, serial, "explanation")
                    clear_supabase_feedback(serial, "explanation")
            else:
                if not is_same:
                    if mode_exp == "replace":
                        cursor.execute(
                            "DELETE FROM explanations WHERE question_id = ?",
                            (question_id,),
                        )
                    next_version = version
                    if version is None:
                        row = cursor.execute(
                            "SELECT MAX(version) FROM explanations WHERE question_id = ?",
                            (question_id,),
                        ).fetchone()
                        next_version = (row[0] or 0) + 1
                    insert_explanation(
                        cursor,
                        question_id,
                        explanation,
                        next_version,
                        source,
                        meta["model_name"],
                        meta["review_status"],
                    )
                    counts["explanations"] += 1
                    clear_feedback_flag(conn, serial, "explanation")
                    clear_supabase_feedback(serial, "explanation")

        tags = record.get("tags", [])
        if tags:
            if mode_tag == "skip":
                exists = cursor.execute(
                    "SELECT 1 FROM question_tags WHERE question_id = ? LIMIT 1",
                    (question_id,),
                ).fetchone()
                if not exists:
                    for tag in tags:
                        tag_label = " ".join(str(tag).split()).strip()
                        if not tag_label:
                            continue
                        cursor.execute(
                            "INSERT OR IGNORE INTO tags(label) VALUES (?)",
                            (tag_label,),
                        )
                        tag_id = cursor.execute(
                            "SELECT id FROM tags WHERE label = ?",
                            (tag_label,),
                        ).fetchone()[0]
                        cursor.execute(
                            """
                            INSERT OR IGNORE INTO question_tags(question_id, tag_id, source)
                            VALUES (?, ?, ?)
                            """,
                            (question_id, tag_id, "llm"),
                        )
                        counts["tags"] += 1
                    clear_feedback_flag(conn, serial, "tag")
                    clear_supabase_feedback(serial, "tag")
            else:
                if mode_tag == "replace":
                    cursor.execute(
                        "DELETE FROM question_tags WHERE question_id = ?",
                        (question_id,),
                    )
                updated = False
                for tag in tags:
                    tag_label = " ".join(str(tag).split()).strip()
                    if not tag_label:
                        continue
                    cursor.execute(
                        "INSERT OR IGNORE INTO tags(label) VALUES (?)",
                        (tag_label,),
                    )
                    tag_id = cursor.execute(
                        "SELECT id FROM tags WHERE label = ?",
                        (tag_label,),
                    ).fetchone()[0]
                    cursor.execute(
                        """
                        INSERT OR IGNORE INTO question_tags(question_id, tag_id, source)
                        VALUES (?, ?, ?)
                        """,
                        (question_id, tag_id, "llm"),
                    )
                    counts["tags"] += 1
                    updated = True
                if updated or mode_tag == "replace":
                    clear_feedback_flag(conn, serial, "tag")
                    clear_supabase_feedback(serial, "tag")

        subtopics = record.get("subtopics", [])
        if subtopics:
            if mode_sub == "skip":
                exists = cursor.execute(
                    "SELECT 1 FROM question_subtopics WHERE question_id = ? LIMIT 1",
                    (question_id,),
                ).fetchone()
                if not exists:
                    for item in subtopics:
                        name = " ".join(str(item).split()).strip()
                        if not name:
                            continue
                        cursor.execute(
                            "INSERT OR IGNORE INTO subtopics(name) VALUES (?)",
                            (name,),
                        )
                        subtopic_id = cursor.execute(
                            "SELECT id FROM subtopics WHERE name = ?",
                            (name,),
                        ).fetchone()[0]
                        cursor.execute(
                            """
                            INSERT OR IGNORE INTO question_subtopics(question_id, subtopic_id)
                            VALUES (?, ?)
                            """,
                            (question_id, subtopic_id),
                        )
                        counts["subtopics"] += 1
                    clear_feedback_flag(conn, serial, "subtopic")
                    clear_supabase_feedback(serial, "subtopic")
            else:
                if mode_sub == "replace":
                    cursor.execute(
                        "DELETE FROM question_subtopics WHERE question_id = ?",
                        (question_id,),
                    )
                updated = False
                for item in subtopics:
                    name = " ".join(str(item).split()).strip()
                    if not name:
                        continue
                    cursor.execute(
                        "INSERT OR IGNORE INTO subtopics(name) VALUES (?)",
                        (name,),
                    )
                    subtopic_id = cursor.execute(
                        "SELECT id FROM subtopics WHERE name = ?",
                        (name,),
                    ).fetchone()[0]
                    cursor.execute(
                        """
                        INSERT OR IGNORE INTO question_subtopics(question_id, subtopic_id)
                        VALUES (?, ?)
                        """,
                        (question_id, subtopic_id),
                    )
                    counts["subtopics"] += 1
                    updated = True
                if updated or mode_sub == "replace":
                    clear_feedback_flag(conn, serial, "subtopic")
                    clear_supabase_feedback(serial, "subtopic")

    if counts["explanations"]:
        add_explanation_update(conn, counts["explanations"])
    conn.commit()
    conn.close()
    return counts


def build_progress(db_path):
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    total_questions = cursor.execute("SELECT COUNT(*) FROM questions").fetchone()[0]
    explained = cursor.execute(
        "SELECT COUNT(DISTINCT question_id) FROM explanations"
    ).fetchone()[0]
    tagged = cursor.execute(
        "SELECT COUNT(DISTINCT question_id) FROM question_tags"
    ).fetchone()[0]
    subtopic_assigned = cursor.execute(
        "SELECT COUNT(DISTINCT question_id) FROM question_subtopics"
    ).fetchone()[0]

    subjects = cursor.execute("SELECT id, name FROM subjects ORDER BY name").fetchall()
    subject_rows = []
    for subject_id, name in subjects:
        subject_total = cursor.execute(
            "SELECT COUNT(*) FROM questions WHERE subject_id = ?",
            (subject_id,),
        ).fetchone()[0]
        subject_explained = cursor.execute(
            """
            SELECT COUNT(DISTINCT q.id)
            FROM questions q
            JOIN explanations e ON e.question_id = q.id
            WHERE q.subject_id = ?
            """,
            (subject_id,),
        ).fetchone()[0]
        subject_tagged = cursor.execute(
            """
            SELECT COUNT(DISTINCT q.id)
            FROM questions q
            JOIN question_tags qt ON qt.question_id = q.id
            WHERE q.subject_id = ?
            """,
            (subject_id,),
        ).fetchone()[0]
        subject_subtopics = cursor.execute(
            """
            SELECT COUNT(DISTINCT q.id)
            FROM questions q
            JOIN question_subtopics qs ON qs.question_id = q.id
            WHERE q.subject_id = ?
            """,
            (subject_id,),
        ).fetchone()[0]
        subject_rows.append(
            {
                "subject": name,
                "total_questions": subject_total,
                "explained": subject_explained,
                "tagged": subject_tagged,
                "subtopic_assigned": subject_subtopics,
            }
        )
    conn.close()
    return {
        "total_questions": total_questions,
        "explained": explained,
        "tagged": tagged,
        "subtopic_assigned": subtopic_assigned,
        "by_subject": subject_rows,
    }


def build_tag_dictionary_status(db_path):
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    full_tags = set()
    tags_by_subject = {}

    tag_rows = cursor.execute(
        """
        SELECT t.label, s.name
        FROM question_tags qt
        JOIN tags t ON t.id = qt.tag_id
        JOIN questions q ON q.id = qt.question_id
        LEFT JOIN subjects s ON s.id = q.subject_id
        """
    ).fetchall()
    for label, subject in tag_rows:
        tag = " ".join(str(label or "").split()).strip()
        if not tag:
            continue
        full_tags.add(tag)
        if subject:
            tags_by_subject.setdefault(subject, set()).add(tag)

    try:
        dd_rows = cursor.execute(
            "SELECT tags_json FROM deep_dive_explanations WHERE tags_json IS NOT NULL AND tags_json != ''"
        ).fetchall()
    except sqlite3.OperationalError:
        dd_rows = []
    for (tags_json,) in dd_rows:
        try:
            values = json.loads(tags_json or "[]")
        except json.JSONDecodeError:
            values = []
        for value in values:
            tag = " ".join(str(value or "").split()).strip()
            if tag:
                full_tags.add(tag)

    try:
        description_rows = cursor.execute(
            "SELECT canonical_label, description FROM tag_descriptions"
        ).fetchall()
    except sqlite3.OperationalError:
        description_rows = []
    description_map = {
        " ".join(str(label or "").split()).strip(): " ".join(str(desc or "").split()).strip()
        for label, desc in description_rows
    }

    described = sum(1 for tag in full_tags if description_map.get(tag))
    total_tags = len(full_tags)
    described_percent = round((described * 100.0 / total_tags), 1) if total_tags else 0.0

    try:
        alias_rows = cursor.execute(
            "SELECT alias, canonical_label, approved FROM tag_aliases"
        ).fetchall()
    except sqlite3.OperationalError:
        alias_rows = []

    approved = 0
    pending = 0
    approved_merge_total = 0
    approved_alias_map = {}
    for alias, canonical, approved_flag in alias_rows:
        alias_label = " ".join(str(alias or "").split()).strip()
        canonical_label = " ".join(str(canonical or "").split()).strip()
        if int(approved_flag or 0) == 1:
            approved += 1
            if alias_label and canonical_label and alias_label != canonical_label:
                approved_merge_total += 1
                approved_alias_map[alias_label] = canonical_label
        else:
            pending += 1

    tag_label_rows = cursor.execute("SELECT label FROM tags").fetchall()
    current_tag_labels = {" ".join(str(row[0] or "").split()).strip() for row in tag_label_rows}
    merge_pending = 0
    for alias, canonical, approved_flag in alias_rows:
        if int(approved_flag or 0) != 1:
            continue
        alias_label = " ".join(str(alias or "").split()).strip()
        canonical_label = " ".join(str(canonical or "").split()).strip()
        if not alias_label or not canonical_label or alias_label == canonical_label:
            continue
        if alias_label in current_tag_labels and canonical_label in current_tag_labels:
            merge_pending += 1
    merge_done = max(0, approved_merge_total - merge_pending)

    def resolve_canonical(label):
        current = " ".join(str(label or "").split()).strip()
        visited = set()
        while current and current in approved_alias_map and current not in visited:
            visited.add(current)
            nxt = " ".join(str(approved_alias_map.get(current) or "").split()).strip()
            if not nxt or nxt == current:
                break
            current = nxt
        return current

    effective_target_tags = set()
    for tag in full_tags:
        canonical = resolve_canonical(tag)
        if canonical:
            effective_target_tags.add(canonical)

    effective_total_tags = len(effective_target_tags)
    effective_described_tags = sum(1 for tag in effective_target_tags if description_map.get(tag))
    effective_described_percent = (
        round((effective_described_tags * 100.0 / effective_total_tags), 1)
        if effective_total_tags
        else 0.0
    )
    effective_remaining_required = max(0, effective_total_tags - effective_described_tags)
    effective_excluded_by_alias = max(0, total_tags - effective_total_tags)
    effective_missing_descriptions = sorted(
        [tag for tag in effective_target_tags if not description_map.get(tag)]
    )[:30]

    missing_descriptions = sorted([tag for tag in full_tags if not description_map.get(tag)])[:30]

    by_subject = []
    for subject, tags in sorted(tags_by_subject.items(), key=lambda x: x[0]):
        by_subject.append({"subject": subject, "tag_count": len(tags)})

    conn.close()
    return {
        "total_tags": total_tags,
        "described_tags": described,
        "described_percent": described_percent,
        "aliases": {"approved": approved, "pending": pending},
        "merge": {"pending": merge_pending, "done": merge_done},
        "missing_descriptions": missing_descriptions,
        "effective_total_tags": effective_total_tags,
        "effective_described_tags": effective_described_tags,
        "effective_described_percent": effective_described_percent,
        "effective_remaining_required": effective_remaining_required,
        "effective_excluded_by_alias": effective_excluded_by_alias,
        "effective_missing_descriptions": effective_missing_descriptions,
        "by_subject": by_subject,
    }


def build_tag_dictionary_items(db_path, query, limit):
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    limit_value = max(1, min(int(limit or 200), 2000))
    like_query = f"%{query}%" if query else ""

    try:
        if like_query:
            rows = cursor.execute(
                """
                SELECT canonical_label, description, source_model, updated_at
                FROM tag_descriptions
                WHERE canonical_label LIKE ? OR description LIKE ?
                ORDER BY updated_at DESC, canonical_label
                LIMIT ?
                """,
                (like_query, like_query, limit_value),
            ).fetchall()
        else:
            rows = cursor.execute(
                """
                SELECT canonical_label, description, source_model, updated_at
                FROM tag_descriptions
                ORDER BY updated_at DESC, canonical_label
                LIMIT ?
                """,
                (limit_value,),
            ).fetchall()
    except sqlite3.OperationalError:
        conn.close()
        return {"count": 0, "items": []}

    alias_map = {}
    try:
        alias_rows = cursor.execute(
            """
            SELECT alias, canonical_label, approved
            FROM tag_aliases
            """
        ).fetchall()
    except sqlite3.OperationalError:
        alias_rows = []
    for alias, canonical_label, approved in alias_rows:
        if int(approved or 0) != 1:
            continue
        alias_label = " ".join(str(alias or "").split()).strip()
        canonical = " ".join(str(canonical_label or "").split()).strip()
        if not alias_label or not canonical:
            continue
        alias_map.setdefault(canonical, []).append(alias_label)

    usage_rows = cursor.execute(
        """
        SELECT t.label, COUNT(DISTINCT qt.question_id)
        FROM question_tags qt
        JOIN tags t ON t.id = qt.tag_id
        GROUP BY t.label
        """
    ).fetchall()
    usage_map = {
        " ".join(str(label or "").split()).strip(): int(count or 0)
        for label, count in usage_rows
    }

    items = []
    for canonical_label, description, source_model, updated_at in rows:
        canonical = " ".join(str(canonical_label or "").split()).strip()
        aliases = sorted(alias_map.get(canonical, []))
        related_count = usage_map.get(canonical, 0)
        for alias in aliases:
            related_count += usage_map.get(alias, 0)
        items.append(
            {
                "tag": canonical,
                "description": str(description or ""),
                "aliases": aliases,
                "related_question_count": related_count,
                "source_model": str(source_model or ""),
                "updated_at": str(updated_at or ""),
            }
        )
    conn.close()
    return {"count": len(items), "items": items}


def build_history(db_path):
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    history = []
    expl = cursor.execute(
        """
        SELECT e.id, q.serial, e.body
        FROM explanations e
        JOIN questions q ON q.id = e.question_id
        ORDER BY e.id DESC
        LIMIT 20
        """
    ).fetchall()
    for row in expl:
        history.append({"type": "explanation", "id": row[0], "serial": row[1], "text": row[2]})
    tags = cursor.execute(
        """
        SELECT qt.question_id, q.serial, t.label
        FROM question_tags qt
        JOIN questions q ON q.id = qt.question_id
        JOIN tags t ON t.id = qt.tag_id
        ORDER BY qt.rowid DESC
        LIMIT 20
        """
    ).fetchall()
    for row in tags:
        history.append({"type": "tag", "serial": row[1], "text": row[2]})
    subs = cursor.execute(
        """
        SELECT qs.question_id, q.serial, st.name
        FROM question_subtopics qs
        JOIN questions q ON q.id = qs.question_id
        JOIN subtopics st ON st.id = qs.subtopic_id
        ORDER BY qs.rowid DESC
        LIMIT 20
        """
    ).fetchall()
    for row in subs:
        history.append({"type": "subtopic", "serial": row[1], "text": row[2]})
    conn.close()
    return history[:20]


def build_preview(db_path, query):
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    if not query:
        conn.close()
        return []

    rows = cursor.execute(
        """
        SELECT q.id, q.serial, s.name, q.stem, q.choices_json, q.answer_index
        FROM questions q
        LEFT JOIN subjects s ON s.id = q.subject_id
        WHERE q.serial = ?
           OR q.stem LIKE ?
        ORDER BY q.serial
        LIMIT 20
        """,
        (query, f"%{query}%"),
    ).fetchall()

    results = []
    for row in rows:
        qid, serial, subject, stem, choices_json, answer_index = row
        explanations = cursor.execute(
            """
            SELECT body, version
            FROM explanations
            WHERE question_id = ?
            ORDER BY version DESC, id DESC
            LIMIT 3
            """,
            (qid,),
        ).fetchall()
        tags = cursor.execute(
            """
            SELECT t.label
            FROM question_tags qt
            JOIN tags t ON t.id = qt.tag_id
            WHERE qt.question_id = ?
            ORDER BY t.label
            """,
            (qid,),
        ).fetchall()
        subtopics = cursor.execute(
            """
            SELECT st.name
            FROM question_subtopics qs
            JOIN subtopics st ON st.id = qs.subtopic_id
            WHERE qs.question_id = ?
            ORDER BY st.name
            """,
            (qid,),
        ).fetchall()

        results.append(
            {
                "serial": serial,
                "subject": subject,
                "stem": stem,
                "choices": json.loads(choices_json),
                "answer_index": answer_index,
                "explanations": [{"body": e[0], "version": e[1]} for e in explanations],
                "tags": [t[0] for t in tags],
                "subtopics": [s[0] for s in subtopics],
            }
        )

    conn.close()
    return results


def build_missing(db_path, params):
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    where_clauses = []
    if params.get("explanations"):
        where_clauses.append("NOT EXISTS (SELECT 1 FROM explanations e WHERE e.question_id = q.id)")
    if params.get("tags"):
        where_clauses.append("NOT EXISTS (SELECT 1 FROM question_tags qt WHERE qt.question_id = q.id)")
    if params.get("subtopics"):
        where_clauses.append("NOT EXISTS (SELECT 1 FROM question_subtopics qs WHERE qs.question_id = q.id)")
    if not where_clauses:
        conn.close()
        return []
    where_sql = " AND ".join(where_clauses)
    rows = cursor.execute(
        f"""
        SELECT q.serial, s.name, q.stem
        FROM questions q
        LEFT JOIN subjects s ON s.id = q.subject_id
        WHERE {where_sql}
        ORDER BY q.serial
        LIMIT 200
        """
    ).fetchall()
    conn.close()
    return [
        {"serial": row[0], "subject": row[1], "stem": row[2]}
        for row in rows
    ]


def build_missing_csv(db_path, params):
    rows = build_missing(db_path, params)
    lines = ["serial,subject,stem"]
    for row in rows:
        serial = row["serial"]
        subject = (row["subject"] or "").replace("\"", "\"\"")
        stem = (row["stem"] or "").replace("\"", "\"\"")
        lines.append(f"\"{serial}\",\"{subject}\",\"{stem}\"")
    return "\n".join(lines)


def load_subjects(db_path):
    conn = sqlite3.connect(db_path)
    rows = conn.execute("SELECT name FROM subjects ORDER BY name").fetchall()
    conn.close()
    return [row[0] for row in rows]


def import_from_downloads(db_path, downloads_dir, mode_exp, version, mode_tag, mode_sub):
    from pathlib import Path

    downloads = Path(downloads_dir)
    if not downloads.exists():
        return f"ダウンロードフォルダが見つかりません: {downloads_dir}"

    combined_files = sorted(
        downloads.glob("explanations_tags_subtopics_batch_filled*.jsonl")
    )
    exp_files = sorted(downloads.glob("explanations_batch_filled*.jsonl"))
    tag_files = sorted(downloads.glob("tags_batch_filled*.jsonl"))
    sub_files = sorted(downloads.glob("subtopics_batch_filled*.jsonl"))

    messages = []
    if combined_files:
        for path in combined_files:
            text = path.read_text(encoding="utf-8")
            counts = import_combined(db_path, text, mode_exp, version, mode_tag, mode_sub)
            messages.append(
                f"{path.name}: 解説 {counts['explanations']} 件 / タグ {counts['tags']} 件 / 小項目 {counts['subtopics']} 件"
            )
            path.unlink()
    if exp_files:
        for path in exp_files:
            text = path.read_text(encoding="utf-8")
            inserted = import_explanations(db_path, text, mode_exp, version)
            messages.append(f"{path.name}: 解説 {inserted} 件")
            path.unlink()
    if tag_files:
        for path in tag_files:
            text = path.read_text(encoding="utf-8")
            inserted = import_tags(db_path, text, mode_tag)
            messages.append(f"{path.name}: タグ {inserted} 件")
            path.unlink()
    if sub_files:
        for path in sub_files:
            text = path.read_text(encoding="utf-8")
            inserted = import_subtopics(db_path, text, mode_sub)
            messages.append(f"{path.name}: 小項目 {inserted} 件")
            path.unlink()

    if not messages:
        return "対象ファイルが見つかりませんでした。"
    return " / ".join(messages)


def ensure_feedback_table(db_path):
    conn = sqlite3.connect(db_path)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS feedback_reports (
            serial TEXT PRIMARY KEY,
            explain INTEGER DEFAULT 0,
            tag INTEGER DEFAULT 0,
            subtopic INTEGER DEFAULT 0,
            reported_at TEXT NOT NULL
        )
        """
    )
    cols = [row[1] for row in conn.execute("PRAGMA table_info(feedback_reports)").fetchall()]
    if "explain" not in cols:
        conn.execute("ALTER TABLE feedback_reports ADD COLUMN explain INTEGER DEFAULT 0")
    if "tag" not in cols:
        conn.execute("ALTER TABLE feedback_reports ADD COLUMN tag INTEGER DEFAULT 0")
    if "subtopic" not in cols:
        conn.execute("ALTER TABLE feedback_reports ADD COLUMN subtopic INTEGER DEFAULT 0")
    conn.commit()
    conn.close()


def ensure_update_log_table_db(db_path):
    conn = sqlite3.connect(db_path)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS explanation_update_log (
            date TEXT PRIMARY KEY,
            count INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    conn.commit()
    conn.close()


def ensure_tag_dictionary_tables(db_path):
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS tag_descriptions (
            canonical_label TEXT PRIMARY KEY,
            description TEXT NOT NULL DEFAULT '',
            source_model TEXT DEFAULT '',
            updated_at TEXT DEFAULT ''
        );

        CREATE TABLE IF NOT EXISTS tag_aliases (
            alias TEXT PRIMARY KEY,
            canonical_label TEXT NOT NULL,
            confidence REAL DEFAULT 0.0,
            approved INTEGER NOT NULL DEFAULT 1,
            source_model TEXT DEFAULT '',
            updated_at TEXT DEFAULT ''
        );

        CREATE TABLE IF NOT EXISTS tag_view_stats (
            tag_label TEXT PRIMARY KEY,
            view_count INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT DEFAULT ''
        );

        CREATE INDEX IF NOT EXISTS idx_tag_aliases_canonical
            ON tag_aliases(canonical_label);
        """
    )
    conn.commit()
    conn.close()


def clean_tag_label(value):
    return " ".join(str(value or "").split()).strip()


def resolve_alias_label(label, alias_map):
    current = clean_tag_label(label)
    seen = set()
    while current and current in alias_map and current not in seen:
        seen.add(current)
        nxt = clean_tag_label(alias_map.get(current))
        if not nxt or nxt == current:
            break
        current = nxt
    return current


def canonicalize_tag_list(values, alias_map):
    result = []
    seen = set()
    for value in values:
        raw = clean_tag_label(value)
        if not raw:
            continue
        canonical = resolve_alias_label(raw, alias_map) if alias_map else raw
        if not canonical or canonical in seen:
            continue
        seen.add(canonical)
        result.append(canonical)
    return result


def compute_merge_pending_count(conn):
    tag_rows = conn.execute("SELECT label FROM tags").fetchall()
    current_tags = {clean_tag_label(row[0]) for row in tag_rows}
    alias_rows = conn.execute(
        "SELECT alias, canonical_label, approved FROM tag_aliases"
    ).fetchall()
    pending = 0
    for alias, canonical, approved in alias_rows:
        if int(approved or 0) != 1:
            continue
        alias_label = clean_tag_label(alias)
        canonical_label = clean_tag_label(canonical)
        if not alias_label or not canonical_label or alias_label == canonical_label:
            continue
        if alias_label in current_tags and canonical_label in current_tags:
            pending += 1
    return pending


def choose_component_root(component, usage_map, described_set):
    labels = sorted(component)
    labels.sort(
        key=lambda label: (
            -int(label in described_set),
            -int(usage_map.get(label, 0)),
            len(label),
            label,
        )
    )
    return labels[0] if labels else ""


def rebuild_approved_aliases(conn):
    rows = conn.execute(
        "SELECT alias, canonical_label, approved FROM tag_aliases"
    ).fetchall()
    approved_pairs = []
    for alias, canonical, approved in rows:
        if int(approved or 0) != 1:
            continue
        alias_label = clean_tag_label(alias)
        canonical_label = clean_tag_label(canonical)
        if not alias_label or not canonical_label or alias_label == canonical_label:
            continue
        approved_pairs.append((alias_label, canonical_label))
    if not approved_pairs:
        return {}, 0, 0

    usage_rows = conn.execute(
        """
        SELECT t.label, COUNT(*)
        FROM question_tags qt
        JOIN tags t ON t.id = qt.tag_id
        GROUP BY t.label
        """
    ).fetchall()
    usage_map = {clean_tag_label(label): int(count or 0) for label, count in usage_rows}

    try:
        described_rows = conn.execute(
            "SELECT canonical_label FROM tag_descriptions WHERE TRIM(description) != ''"
        ).fetchall()
    except sqlite3.OperationalError:
        described_rows = []
    described_set = {clean_tag_label(row[0]) for row in described_rows}

    neighbors = {}
    for alias_label, canonical_label in approved_pairs:
        neighbors.setdefault(alias_label, set()).add(canonical_label)
        neighbors.setdefault(canonical_label, set()).add(alias_label)

    visited = set()
    alias_map = {}
    component_count = 0
    for start in sorted(neighbors.keys()):
        if start in visited:
            continue
        stack = [start]
        component = set()
        while stack:
            node = stack.pop()
            if node in visited:
                continue
            visited.add(node)
            component.add(node)
            for nxt in neighbors.get(node, set()):
                if nxt not in visited:
                    stack.append(nxt)
        if not component:
            continue
        component_count += 1
        root = choose_component_root(component, usage_map, described_set)
        for label in component:
            if label == root:
                continue
            alias_map[label] = root

    now = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
    conn.execute("DELETE FROM tag_aliases WHERE approved = 1")
    for alias_label in sorted(alias_map.keys()):
        canonical_label = alias_map[alias_label]
        conn.execute(
            """
            INSERT INTO tag_aliases(alias, canonical_label, confidence, approved, source_model, updated_at)
            VALUES (?, ?, ?, 1, ?, ?)
            ON CONFLICT(alias) DO UPDATE SET
              canonical_label = excluded.canonical_label,
              confidence = excluded.confidence,
              approved = excluded.approved,
              source_model = excluded.source_model,
              updated_at = excluded.updated_at
            """,
            (alias_label, canonical_label, 0.9, "alias_normalize", now),
        )
    return alias_map, len(approved_pairs), component_count


def backfill_canonical_descriptions(conn, alias_map):
    if not alias_map:
        return 0
    try:
        rows = conn.execute(
            "SELECT canonical_label, description FROM tag_descriptions"
        ).fetchall()
    except sqlite3.OperationalError:
        return 0
    description_map = {
        clean_tag_label(label): str(description or "").strip()
        for label, description in rows
        if clean_tag_label(label)
    }
    now = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
    updated = 0
    candidates = {}
    for alias_label, canonical_label in alias_map.items():
        alias_description = description_map.get(alias_label, "")
        canonical_description = description_map.get(canonical_label, "")
        if canonical_description or not alias_description:
            continue
        prev = candidates.get(canonical_label, "")
        if len(alias_description) > len(prev):
            candidates[canonical_label] = alias_description
    for canonical_label, description in candidates.items():
        conn.execute(
            """
            INSERT INTO tag_descriptions(canonical_label, description, source_model, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(canonical_label) DO UPDATE SET
              description = excluded.description,
              source_model = excluded.source_model,
              updated_at = excluded.updated_at
            """,
            (canonical_label, description, "alias_backfill", now),
        )
        updated += 1
    return updated


def apply_alias_merge_to_questions(conn, alias_map):
    moved = 0
    deleted_tags = 0
    for alias_label in sorted(alias_map.keys()):
        canonical_label = resolve_alias_label(alias_map.get(alias_label), alias_map)
        if not alias_label or not canonical_label or alias_label == canonical_label:
            continue
        alias_row = conn.execute(
            "SELECT id FROM tags WHERE label = ?",
            (alias_label,),
        ).fetchone()
        if not alias_row:
            continue
        canonical_row = conn.execute(
            "SELECT id FROM tags WHERE label = ?",
            (canonical_label,),
        ).fetchone()
        if not canonical_row:
            conn.execute("INSERT OR IGNORE INTO tags(label) VALUES (?)", (canonical_label,))
            canonical_row = conn.execute(
                "SELECT id FROM tags WHERE label = ?",
                (canonical_label,),
            ).fetchone()
        alias_id = int(alias_row[0])
        canonical_id = int(canonical_row[0])
        if alias_id == canonical_id:
            continue
        question_rows = conn.execute(
            "SELECT DISTINCT question_id FROM question_tags WHERE tag_id = ?",
            (alias_id,),
        ).fetchall()
        for (question_id,) in question_rows:
            before = conn.execute(
                """
                SELECT 1 FROM question_tags
                WHERE question_id = ? AND tag_id = ? AND source = 'alias_merge'
                """,
                (question_id, canonical_id),
            ).fetchone()
            conn.execute(
                """
                INSERT OR IGNORE INTO question_tags(question_id, tag_id, source)
                VALUES (?, ?, ?)
                """,
                (question_id, canonical_id, "alias_merge"),
            )
            if before is None:
                moved += 1
        conn.execute("DELETE FROM question_tags WHERE tag_id = ?", (alias_id,))
        conn.execute("DELETE FROM tags WHERE id = ?", (alias_id,))
        deleted_tags += 1
    return moved, deleted_tags


def apply_alias_merge_to_deep_dive(conn, alias_map):
    if not alias_map:
        return 0
    try:
        rows = conn.execute(
            """
            SELECT serial, tags_json
            FROM deep_dive_explanations
            WHERE tags_json IS NOT NULL AND tags_json != ''
            """
        ).fetchall()
    except sqlite3.OperationalError:
        rows = []
    updated = 0
    for serial, tags_json in rows:
        try:
            raw_tags = json.loads(tags_json or "[]")
        except json.JSONDecodeError:
            raw_tags = []
        before = canonicalize_tag_list(raw_tags, {})
        after = canonicalize_tag_list(raw_tags, alias_map)
        if after == before:
            continue
        conn.execute(
            "UPDATE deep_dive_explanations SET tags_json = ? WHERE serial = ?",
            (json.dumps(after, ensure_ascii=False), serial),
        )
        updated += 1
    return updated


def resolve_tag_dictionary_merge(db_path):
    conn = sqlite3.connect(db_path)
    pending_before = compute_merge_pending_count(conn)
    alias_map, approved_pairs, component_count = rebuild_approved_aliases(conn)
    descriptions_backfilled = backfill_canonical_descriptions(conn, alias_map)
    moved, deleted_tags = apply_alias_merge_to_questions(conn, alias_map)
    deep_dive_updated = apply_alias_merge_to_deep_dive(conn, alias_map)
    pending_after = compute_merge_pending_count(conn)
    conn.commit()
    conn.close()
    message = (
        "結合待ち解消を実行しました: "
        f"結合待ち {pending_before} -> {pending_after} / "
        f"同義語ペア {approved_pairs} / グループ {component_count} / "
        f"移動リンク {moved} / 削除タグ {deleted_tags} / "
        f"深掘りタグ更新 {deep_dive_updated} / "
        f"説明補完 {descriptions_backfilled}"
    )
    return {"message": message}


def add_explanation_update(conn, count):
    if count <= 0:
        return
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS explanation_update_log (
            date TEXT PRIMARY KEY,
            count INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    today = datetime.now().strftime("%Y-%m-%d")
    conn.execute(
        """
        INSERT INTO explanation_update_log(date, count)
        VALUES (?, ?)
        ON CONFLICT(date) DO UPDATE SET count = count + excluded.count
        """,
        (today, count),
    )


def add_report(db_path, serial, kind):
    if not serial:
        return "シリアルが指定されていません。"
    if kind not in {"explanation", "tag", "subtopic"}:
        return "種別が指定されていません。"
    conn = sqlite3.connect(db_path)
    row = conn.execute(
        "SELECT explain, tag, subtopic FROM feedback_reports WHERE serial = ?",
        (serial,),
    ).fetchone()
    explain, tag, subtopic = row if row else (0, 0, 0)
    if kind == "explanation":
        explain = 1
    elif kind == "tag":
        tag = 1
    elif kind == "subtopic":
        subtopic = 1
    conn.execute(
        """
        INSERT INTO feedback_reports(serial, explain, tag, subtopic, reported_at)
        VALUES (?, ?, ?, ?, datetime('now'))
        ON CONFLICT(serial) DO UPDATE SET
            explain = excluded.explain,
            tag = excluded.tag,
            subtopic = excluded.subtopic,
            reported_at = excluded.reported_at
        """,
        (serial, explain, tag, subtopic),
    )
    conn.commit()
    conn.close()
    return f"報告しました: {serial} ({kind})"


def list_reports(db_path):
    conn = sqlite3.connect(db_path)
    rows = conn.execute(
        """
        SELECT serial, explain, tag, subtopic, reported_at
        FROM feedback_reports
        ORDER BY reported_at DESC
        """
    ).fetchall()
    conn.close()
    return {
        "count": len(rows),
        "serials": [row[0] for row in rows],
        "items": [
            {
                "serial": row[0],
                "explanation": row[1],
                "tag": row[2],
                "subtopic": row[3],
                "reported_at": row[4],
            }
            for row in rows
        ],
    }


def clear_reports(db_path, items):
    conn = sqlite3.connect(db_path)
    if not items:
        conn.close()
        return "消去対象がありません。"
    for item in items:
        serial = item.get("serial")
        kinds = item.get("kinds", [])
        if not serial or not kinds:
            continue
        updates = []
        if "explanation" in kinds:
            updates.append("explain = 0")
        if "tag" in kinds:
            updates.append("tag = 0")
        if "subtopic" in kinds:
            updates.append("subtopic = 0")
        if not updates:
            continue
        conn.execute(
            f"UPDATE feedback_reports SET {', '.join(updates)} WHERE serial = ?",
            (serial,),
        )
        conn.execute(
            "DELETE FROM feedback_reports WHERE serial = ? AND explain = 0 AND tag = 0 AND subtopic = 0",
            (serial,),
        )
    conn.commit()
    conn.close()
    return "選択した報告フラグを消去しました。"


def clear_feedback_flag(conn, serial, kind):
    field = {"explanation": "explain", "tag": "tag", "subtopic": "subtopic"}.get(kind)
    if not field:
        return
    conn.execute(
        f"UPDATE feedback_reports SET {field} = 0 WHERE serial = ?",
        (serial,),
    )
    conn.execute(
        "DELETE FROM feedback_reports WHERE serial = ? AND explain = 0 AND tag = 0 AND subtopic = 0",
        (serial,),
    )


def supabase_config():
    url = (os.environ.get("SUPABASE_URL") or "").strip().rstrip("/")
    key = (
        os.environ.get("SUPABASE_SERVICE_KEY")
        or os.environ.get("SUPABASE_SERVICE_ROLE_KEY")
        or ""
    ).strip()
    if not url or not key:
        return None
    return {"url": url, "key": key}


def fetch_supabase_rows(table, select, limit):
    cfg = supabase_config()
    if not cfg:
        return None, "SUPABASE_URL と SUPABASE_SERVICE_KEY を設定してください。"
    endpoint = (
        f"{cfg['url']}/rest/v1/{table}"
        f"?select={quote(select)}&order=created_at.desc&limit={limit}"
    )
    req = Request(
        endpoint,
        headers={
            "apikey": cfg["key"],
            "Authorization": f"Bearer {cfg['key']}",
            "Accept": "application/json",
        },
    )
    try:
        with urlopen(req, timeout=10) as resp:
            data = resp.read().decode("utf-8")
        return json.loads(data), ""
    except URLError as exc:
        return None, f"Supabase接続に失敗しました: {exc}"


def supabase_request(method, table, query, body=None):
    cfg = supabase_config()
    if not cfg:
        return None, "SUPABASE_URL と SUPABASE_SERVICE_KEY を設定してください。"
    endpoint = f"{cfg['url']}/rest/v1/{table}{query}"
    headers = {
        "apikey": cfg["key"],
        "Authorization": f"Bearer {cfg['key']}",
        "Accept": "application/json",
    }
    data = None
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
        headers["Prefer"] = "return=minimal"
    req = Request(endpoint, data=data, headers=headers, method=method)
    try:
        with urlopen(req, timeout=10) as resp:
            payload = resp.read().decode("utf-8")
        return payload, ""
    except URLError as exc:
        return None, f"Supabase接続に失敗しました: {exc}"


def supabase_admin_request(method, path, body=None):
    cfg = supabase_config()
    if not cfg:
        return None, "SUPABASE_URL と SUPABASE_SERVICE_KEY を設定してください。"
    endpoint = f"{cfg['url']}/auth/v1/admin/{path}"
    headers = {
        "apikey": cfg["key"],
        "Authorization": f"Bearer {cfg['key']}",
        "Accept": "application/json",
    }
    data = None
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = Request(endpoint, data=data, headers=headers, method=method)
    try:
        with urlopen(req, timeout=10) as resp:
            payload = resp.read().decode("utf-8")
        return payload, ""
    except HTTPError as exc:
        detail = ""
        try:
            detail = exc.read().decode("utf-8")
        except Exception:
            detail = ""
        message = f"Supabase接続に失敗しました: {exc}"
        if detail:
            message = f"{message} / {detail}"
        return None, message
    except URLError as exc:
        return None, f"Supabase接続に失敗しました: {exc}"


def fetch_supabase_overrides(since=None, limit=500):
    cfg = supabase_config()
    if not cfg:
        return None, "SUPABASE_URL と SUPABASE_SERVICE_KEY を設定してください。"
    select = (
        "serial,explanation,explanation_source,tags,subtopics,case_text,stem,choices,"
        "answer_indices,answer_index,answer_none,updated_at"
    )
    offset = 0
    rows = []
    while True:
        query = (
            f"?select={quote(select)}&order=updated_at.asc&limit={limit}"
            f"&offset={offset}"
        )
        if since:
            query += f"&updated_at=gte.{quote(since)}"
        payload, error = supabase_request("GET", "question_overrides", query)
        if error:
            return None, error
        batch = json.loads(payload) if payload else []
        if not batch:
            break
        rows.extend(batch)
        if len(batch) < limit:
            break
        offset += limit
    return rows, ""


def fetch_supabase_deep_dive(since=None, limit=500):
    cfg = supabase_config()
    if not cfg:
        return None, "SUPABASE_URL と SUPABASE_SERVICE_KEY を設定してください。"
    select = "serial,explanation,tags,updated_at,created_by,model_name,review_status"
    offset = 0
    rows = []
    while True:
        query = (
            f"?select={quote(select)}&order=updated_at.asc&limit={limit}"
            f"&offset={offset}"
        )
        if since:
            query += f"&updated_at=gte.{quote(since)}"
        payload, error = supabase_request("GET", "deep_dive_explanations", query)
        if error:
            return None, error
        batch = json.loads(payload) if payload else []
        if not batch:
            break
        rows.extend(batch)
        if len(batch) < limit:
            break
        offset += limit
    return rows, ""


def fetch_supabase_question_qa(since=None, limit=500):
    cfg = supabase_config()
    if not cfg:
        return None, "SUPABASE_URL と SUPABASE_SERVICE_KEY を設定してください。"
    select = "id,serial,question,answer,status,view_count,like_count,created_by,created_at"
    offset = 0
    rows = []
    while True:
        query = (
            f"?select={quote(select)}&order=created_at.asc&limit={limit}"
            f"&offset={offset}&status=eq.ok"
        )
        if since:
            query += f"&created_at=gte.{quote(since)}"
        payload, error = supabase_request("GET", "question_qa", query)
        if error:
            return None, error
        batch = json.loads(payload) if payload else []
        if not batch:
            break
        rows.extend(batch)
        if len(batch) < limit:
            break
        offset += limit
    return rows, ""


def fetch_supabase_tag_view_stats(since=None, limit=500):
    cfg = supabase_config()
    if not cfg:
        return None, "SUPABASE_URL と SUPABASE_SERVICE_KEY を設定してください。"
    select = "tag,view_count,updated_at"
    offset = 0
    rows = []
    while True:
        query = (
            f"?select={quote(select)}&order=updated_at.asc&limit={limit}"
            f"&offset={offset}"
        )
        if since:
            query += f"&updated_at=gte.{quote(since)}"
        payload, error = supabase_request("GET", "tag_view_stats", query)
        if error:
            return None, error
        batch = json.loads(payload) if payload else []
        if not batch:
            break
        rows.extend(batch)
        if len(batch) < limit:
            break
        offset += limit
    return rows, ""


def mark_supabase_overrides_synced(serials, synced_at):
    if not serials:
        return "", ""
    cfg = supabase_config()
    if not cfg:
        return "", "SUPABASE_URL と SUPABASE_SERVICE_KEY を設定してください。"
    chunk_size = 100
    for i in range(0, len(serials), chunk_size):
        chunk = serials[i : i + chunk_size]
        serial_list = ",".join([f'"{s}"' for s in chunk])
        query = f"?serial=in.({serial_list})"
        payload, error = supabase_request(
            "PATCH",
            "question_overrides",
            query,
            {"synced_at": synced_at},
        )
        if error:
            return payload, error
    return "", ""


def build_supabase_feedback(limit):
    rows, error = fetch_supabase_rows(
        "feedback", "serial,kind,comment,created_at", limit
    )
    if error:
        return {"ok": False, "message": error, "items": []}
    if not rows:
        return {"ok": True, "count": 0, "items": []}
    summary = {}
    comments = []
    for row in rows:
        serial = row.get("serial")
        kind = row.get("kind")
        created = row.get("created_at") or ""
        comment = (row.get("comment") or "").strip()
        if not serial or not kind:
            continue
        item = summary.get(serial)
        if not item:
            item = {
                "serial": serial,
                "explanation_count": 0,
                "tag_count": 0,
                "subtopic_count": 0,
                "total": 0,
                "last_reported_at": created,
            }
            summary[serial] = item
        if kind == "explanation":
            item["explanation_count"] += 1
        elif kind == "tag":
            item["tag_count"] += 1
        elif kind == "subtopic":
            item["subtopic_count"] += 1
        item["total"] += 1
        if created and created > item["last_reported_at"]:
            item["last_reported_at"] = created
        if comment:
            comments.append(
                {
                    "serial": serial,
                    "kind": kind,
                    "comment": comment,
                    "created_at": created,
                }
            )
    items = sorted(summary.values(), key=lambda x: (-x["total"], x["serial"]))
    comments = sorted(comments, key=lambda x: x["created_at"], reverse=True)
    return {
        "ok": True,
        "count": len(items),
        "items": items,
        "comments": comments,
    }


def build_supabase_answers(limit):
    rows, error = fetch_supabase_rows(
        "answers", "serial,is_correct,selected_index,created_at", limit
    )
    if error:
        return {"ok": False, "message": error, "items": []}
    if not rows:
        return {"ok": True, "count": 0, "items": []}
    summary = {}
    for row in rows:
        serial = row.get("serial")
        if not serial:
            continue
        created = row.get("created_at") or ""
        item = summary.get(serial)
        if not item:
            item = {
                "serial": serial,
                "total": 0,
                "correct": 0,
                "accuracy": 0.0,
                "last_answer_at": created,
            }
            summary[serial] = item
        item["total"] += 1
        if row.get("is_correct"):
            item["correct"] += 1
        if created and created > item["last_answer_at"]:
            item["last_answer_at"] = created
    for item in summary.values():
        if item["total"]:
            item["accuracy"] = round(item["correct"] * 100.0 / item["total"], 1)
    items = sorted(summary.values(), key=lambda x: (-x["total"], x["serial"]))
    return {"ok": True, "count": len(items), "items": items}



def _parse_override_updated_at(value, serial):
    try:
        if not isinstance(value, str) or not value.strip():
            raise ValueError()
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError()
        return parsed
    except (ValueError, TypeError) as exc:
        raise ValueError(f"{serial}: 訂正の更新日時が不正です。タイムゾーン付きの日時が必要です。") from exc


def sync_supabase_overrides(db_path, since):
    rows, error = fetch_supabase_overrides(since or None)
    if error:
        return {"message": error, "counts": {}}
    if not rows:
        return {"message": "Supabase差分はありません。", "counts": {}}
    validated_rows = [
        (row, _parse_override_updated_at(row.get("updated_at"), row["serial"]))
        for row in rows if row.get("serial")
    ]
    conn = sqlite3.connect(db_path)
    try:
        ensure_explanation_metadata_schema(conn)
        conn.execute("CREATE TABLE IF NOT EXISTS question_override_sync (serial TEXT PRIMARY KEY, override_updated_at TEXT NOT NULL)")
        cursor = conn.cursor()
        counts = {
            "explanations": 0,
            "tags": 0,
            "subtopics": 0,
            "case_text": 0,
            "stem": 0,
            "choices": 0,
            "answers": 0,
            "missing": 0,
        }
        synced_serials = []
        for row, incoming_time in validated_rows:
            serial = row.get("serial")
            if not serial:
                continue
            qrow = cursor.execute(
                "SELECT id FROM questions WHERE serial = ?",
                (serial,),
            ).fetchone()
            if not qrow:
                counts["missing"] += 1
                continue
            question_id = qrow[0]
            override_updated_at = row.get("updated_at") or ""
            prior_sync = cursor.execute("SELECT override_updated_at FROM question_override_sync WHERE serial=?", (serial,)).fetchone()
            if prior_sync and incoming_time <= _parse_override_updated_at(prior_sync[0], serial):
                continue
            exp = row.get("explanation")
            exp_source = row.get("explanation_source") or ""
            if exp is not None or exp_source:
                if apply_override_explanation(cursor, question_id, exp, exp_source):
                    counts["explanations"] += 1
            if "tags" in row:
                if apply_override_tags(cursor, question_id, row.get("tags")):
                    counts["tags"] += 1
            if "subtopics" in row:
                if apply_override_subtopics(cursor, question_id, row.get("subtopics")):
                    counts["subtopics"] += 1
            question_updates = apply_override_question_fields(cursor, question_id, row)
            counts["case_text"] += 1 if question_updates.get("case_text") else 0
            counts["stem"] += 1 if question_updates.get("stem") else 0
            counts["choices"] += 1 if question_updates.get("choices") else 0
            counts["answers"] += 1 if question_updates.get("answers") else 0
            if override_updated_at:
                cursor.execute("INSERT INTO question_override_sync(serial, override_updated_at) VALUES(?,?) ON CONFLICT(serial) DO UPDATE SET override_updated_at=excluded.override_updated_at", (serial, override_updated_at))
            synced_serials.append(serial)
        add_explanation_update(conn, counts["explanations"])
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return {
        "message": "Supabase差分をSQLiteへ同期しました。公開状態は変更していません。",
        "counts": counts,
        "since": since or "",
    }


def sync_supabase_deep_dive(db_path, since):
    rows, error = fetch_supabase_deep_dive(since or None)
    if error:
        return {"message": error, "counts": {}}
    if not rows:
        return {"message": "深掘り解説の差分はありません。", "counts": {}}
    conn = sqlite3.connect(db_path)
    ensure_deep_dive_metadata_schema(conn)
    cursor = conn.cursor()
    inserted = 0
    updated = 0
    for row in rows:
        serial = row.get("serial") or ""
        if not serial:
            continue
        explanation = row.get("explanation") or ""
        tags_json = json.dumps(row.get("tags") or [], ensure_ascii=False)
        updated_at = row.get("updated_at") or ""
        created_by = row.get("created_by") or ""
        cursor.execute(
            """
            INSERT INTO deep_dive_explanations
              (serial, explanation, tags_json, updated_at, created_by, model_name, review_status)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(serial) DO UPDATE SET
              explanation=excluded.explanation,
              tags_json=excluded.tags_json,
              updated_at=excluded.updated_at,
              created_by=excluded.created_by,
              model_name=excluded.model_name,
              review_status=excluded.review_status
            """,
            (serial, explanation, tags_json, updated_at, created_by,
             row.get("model_name") or "", row.get("review_status") or "ai"),
        )
        if cursor.rowcount == 1:
            inserted += 1
        else:
            updated += 1
    conn.commit()
    conn.close()
    return {
        "message": f"深掘り解説を同期しました。新規 {inserted} 件 / 更新 {updated} 件",
        "counts": {"inserted": inserted, "updated": updated},
        "since": since or "",
    }


def normalize_uuid_or_none(value):
    text = str(value or "").strip()
    if not text:
        return None
    if re.fullmatch(
        r"[0-9a-fA-F]{8}-"
        r"[0-9a-fA-F]{4}-"
        r"[1-5][0-9a-fA-F]{3}-"
        r"[89abAB][0-9a-fA-F]{3}-"
        r"[0-9a-fA-F]{12}",
        text,
    ):
        return text.lower()
    return None


def load_local_deep_dive_rows(db_path, since="", limit=0):
    conn = sqlite3.connect(db_path)
    try:
        exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='deep_dive_explanations' LIMIT 1"
        ).fetchone()
        if not exists:
            return []
        columns = {
            row[1]
            for row in conn.execute("PRAGMA table_info(deep_dive_explanations)").fetchall()
        }
        has_created_by = "created_by" in columns
        select_cols = "serial, explanation, tags_json, updated_at"
        if has_created_by:
            select_cols += ", created_by"
        select_cols += ", " + metadata_select_columns(columns)
        query = f"SELECT {select_cols} FROM deep_dive_explanations"
        params = []
        where = []
        if since:
            where.append("updated_at >= ?")
            params.append(since)
        if where:
            query += " WHERE " + " AND ".join(where)
        query += " ORDER BY updated_at ASC, serial ASC"
        if limit and limit > 0:
            query += " LIMIT ?"
            params.append(limit)
        rows = conn.execute(query, params).fetchall()
        result = []
        for row in rows:
            serial = str(row[0] or "").strip()
            if not serial:
                continue
            explanation = str(row[1] or "")
            tags_raw = row[2] or "[]"
            try:
                tags = json.loads(tags_raw)
                if not isinstance(tags, list):
                    tags = []
            except json.JSONDecodeError:
                tags = []
            updated_at = str(row[3] or "").strip()
            if not updated_at:
                updated_at = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
            created_by = None
            if has_created_by and len(row) > 4:
                created_by = normalize_uuid_or_none(row[4])
            metadata = {name: value for name, value in zip(("model_name", "review_status"), row[-2:]) if value}
            result.append(
                {
                    "serial": serial,
                    "explanation": explanation,
                    "tags": tags,
                    "updated_at": updated_at,
                    "created_by": created_by,
                    **metadata,
                }
            )
        return result
    finally:
        conn.close()


def upsert_supabase_deep_dive_batch(batch):
    cfg = supabase_config()
    if not cfg:
        return "", "SUPABASE_URL と SUPABASE_SERVICE_KEY を設定してください。"
    endpoint = f"{cfg['url']}/rest/v1/deep_dive_explanations?on_conflict=serial"
    headers = {
        "apikey": cfg["key"],
        "Authorization": f"Bearer {cfg['key']}",
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Prefer": "resolution=merge-duplicates,return=minimal",
    }
    req = Request(
        endpoint,
        data=json.dumps(batch, ensure_ascii=False).encode("utf-8"),
        headers=headers,
        method="POST",
    )
    try:
        with urlopen(req, timeout=20):
            pass
        return "ok", ""
    except HTTPError as exc:
        detail = ""
        try:
            detail = exc.read().decode("utf-8")
        except Exception:
            detail = ""
        message = f"Supabase接続に失敗しました: {exc}"
        if detail:
            message = f"{message} / {detail}"
        return "", message
    except URLError as exc:
        return "", f"Supabase接続に失敗しました: {exc}"


def sync_local_deep_dive_to_supabase(db_path, since, batch_size=200, limit=0):
    if batch_size <= 0:
        batch_size = 200
    rows = load_local_deep_dive_rows(db_path, since or "", limit=limit)
    if not rows:
        return {"message": "SQLite側に同期対象の深掘り解説はありません。", "counts": {}}
    sent = 0
    batch_total = (len(rows) + batch_size - 1) // batch_size
    for batch_idx, start in enumerate(range(0, len(rows), batch_size), start=1):
        batch = rows[start : start + batch_size]
        _, error = upsert_supabase_deep_dive_batch(batch)
        if error:
            return {
                "message": (
                    f"{batch_idx}/{batch_total} バッチで失敗しました。"
                    f" 途中まで {sent} 件同期済み。詳細: {error}"
                ),
                "counts": {
                    "targets": len(rows),
                    "uploaded": sent,
                    "failed_batch": batch_idx,
                    "batch_total": batch_total,
                },
                "since": since or "",
            }
        sent += len(batch)
    return {
        "message": (
            f"深掘り解説をSupabaseへ同期しました。"
            f" 対象 {len(rows)} 件 / 同期 {sent} 件（{batch_total} バッチ）"
        ),
        "counts": {
            "targets": len(rows),
            "uploaded": sent,
            "batches": batch_total,
        },
        "since": since or "",
    }


def sync_supabase_question_qa(db_path, since):
    rows, error = fetch_supabase_question_qa(since or None)
    if error:
        return {"message": error, "counts": {}}
    if not rows:
        return {"message": "Q&Aの差分はありません。", "counts": {}}
    conn = sqlite3.connect(db_path)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS question_qa (
          id INTEGER PRIMARY KEY,
          serial TEXT,
          question TEXT,
          answer TEXT,
          status TEXT,
          view_count INTEGER,
          like_count INTEGER,
          created_by TEXT,
          created_at TEXT
        )
        """
    )
    cursor = conn.cursor()
    inserted = 0
    updated = 0
    for row in rows:
        qa_id = row.get("id")
        if qa_id is None:
            continue
        cursor.execute(
            """
            INSERT INTO question_qa
              (id, serial, question, answer, status, view_count, like_count, created_by, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
              serial=excluded.serial,
              question=excluded.question,
              answer=excluded.answer,
              status=excluded.status,
              view_count=excluded.view_count,
              like_count=excluded.like_count,
              created_by=excluded.created_by,
              created_at=excluded.created_at
            """,
            (
                qa_id,
                row.get("serial") or "",
                row.get("question") or "",
                row.get("answer") or "",
                row.get("status") or "",
                int(row.get("view_count") or 0),
                int(row.get("like_count") or 0),
                row.get("created_by") or "",
                row.get("created_at") or "",
            ),
        )
        if cursor.rowcount == 1:
            inserted += 1
        else:
            updated += 1
    conn.commit()
    conn.close()
    return {
        "message": f"Q&Aを同期しました。新規 {inserted} 件 / 更新 {updated} 件",
        "counts": {"inserted": inserted, "updated": updated},
        "since": since or "",
    }


def sync_supabase_tag_views(db_path, since):
    rows, error = fetch_supabase_tag_view_stats(since or None)
    if error:
        return {"message": error, "counts": {}}
    if not rows:
        return {"message": "タグ閲覧数の差分はありません。", "counts": {}}
    conn = sqlite3.connect(db_path)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS tag_view_stats (
          tag_label TEXT PRIMARY KEY,
          view_count INTEGER NOT NULL DEFAULT 0,
          updated_at TEXT DEFAULT ''
        )
        """
    )
    cursor = conn.cursor()
    inserted = 0
    updated = 0
    for row in rows:
        tag_label = " ".join(str(row.get("tag") or "").split()).strip()
        if not tag_label:
            continue
        view_count = int(row.get("view_count") or 0)
        updated_at = row.get("updated_at") or ""
        existed = cursor.execute(
            "SELECT 1 FROM tag_view_stats WHERE tag_label = ? LIMIT 1",
            (tag_label,),
        ).fetchone()
        cursor.execute(
            """
            INSERT INTO tag_view_stats(tag_label, view_count, updated_at)
            VALUES (?, ?, ?)
            ON CONFLICT(tag_label) DO UPDATE SET
              view_count=excluded.view_count,
              updated_at=excluded.updated_at
            """,
            (tag_label, view_count, updated_at),
        )
        if existed:
            updated += 1
        else:
            inserted += 1
    conn.commit()
    conn.close()
    return {
        "message": f"タグ閲覧数を同期しました。新規 {inserted} 件 / 更新 {updated} 件",
        "counts": {"inserted": inserted, "updated": updated},
        "since": since or "",
    }


def apply_override_explanation(cursor, question_id, body, source):
    latest = cursor.execute(
        """
        SELECT body, source, version, model_name, review_status
        FROM explanations
        WHERE question_id = ?
        ORDER BY version DESC, id DESC
        LIMIT 1
        """,
        (question_id,),
    ).fetchone()
    latest_body, latest_source, latest_version, latest_model, latest_status = (
        latest if latest else ("", "", 0, "", "")
    )
    if body is None:
        if not latest:
            return False
        body = latest_body
    if not isinstance(body, str):
        raise ValueError("解説の訂正は文字列で指定してください。")
    if source:
        meta = derive_explanation_metadata(source)
        if (meta["review_status"] in {STATUS_AI_FACT_CHECKED, STATUS_TEACHER_APPROVED, STATUS_TEACHER_EDITED}
                and latest_model and not _source_specifies_explanation_model(source)):
            meta["model_name"] = latest_model
    else:
        meta = derive_explanation_metadata(latest_source, latest_model, latest_status)
        if body != latest_body:
            meta["review_status"] = STATUS_TEACHER_EDITED
    src = build_explanation_source(meta["model_name"], meta["review_status"], fallback_source=source or latest_source)
    if (
        latest_body == body
        and (latest_source or "") == (src or "")
        and (latest_model or "") == meta["model_name"]
        and (latest_status or "") == meta["review_status"]
    ):
        return False
    next_version = (latest_version or 0) + 1
    insert_explanation(
        cursor,
        question_id,
        body,
        next_version,
        src,
        meta["model_name"],
        meta["review_status"],
    )
    return True


def apply_override_tags(cursor, question_id, tags):
    if tags is None:
        return False
    cursor.execute("DELETE FROM question_tags WHERE question_id = ?", (question_id,))
    updated = False
    for tag in tags:
        label = " ".join(str(tag).split()).strip()
        if not label:
            continue
        cursor.execute("INSERT OR IGNORE INTO tags(label) VALUES (?)", (label,))
        tag_id = cursor.execute(
            "SELECT id FROM tags WHERE label = ?",
            (label,),
        ).fetchone()[0]
        cursor.execute(
            """
            INSERT OR IGNORE INTO question_tags(question_id, tag_id, source)
            VALUES (?, ?, ?)
            """,
            (question_id, tag_id, "override"),
        )
        updated = True
    return updated or tags == []


def apply_override_subtopics(cursor, question_id, subtopics):
    if subtopics is None:
        return False
    cursor.execute(
        "DELETE FROM question_subtopics WHERE question_id = ?",
        (question_id,),
    )
    updated = False
    for item in subtopics:
        name = " ".join(str(item).split()).strip()
        if not name:
            continue
        cursor.execute("INSERT OR IGNORE INTO subtopics(name) VALUES (?)", (name,))
        subtopic_id = cursor.execute(
            "SELECT id FROM subtopics WHERE name = ?",
            (name,),
        ).fetchone()[0]
        cursor.execute(
            """
            INSERT OR IGNORE INTO question_subtopics(question_id, subtopic_id)
            VALUES (?, ?)
            """,
            (question_id, subtopic_id),
        )
        updated = True
    return updated or subtopics == []


def apply_override_question_fields(cursor, question_id, row):
    updated = {"case_text": False, "stem": False, "choices": False, "answers": False}
    if "case_text" in row and row.get("case_text") is not None:
        cursor.execute(
            "UPDATE questions SET case_text = ? WHERE id = ?",
            (row.get("case_text"), question_id),
        )
        updated["case_text"] = True
    if "stem" in row and row.get("stem") is not None:
        cursor.execute(
            "UPDATE questions SET stem = ? WHERE id = ?",
            (row.get("stem"), question_id),
        )
        updated["stem"] = True
    if "choices" in row and row.get("choices") is not None:
        choices = row.get("choices")
        if isinstance(choices, str):
            try:
                choices = json.loads(choices)
            except json.JSONDecodeError:
                choices = [choices]
        if not isinstance(choices, list):
            choices = [str(choices)]
        cursor.execute(
            "UPDATE questions SET choices_json = ? WHERE id = ?",
            (json.dumps(choices, ensure_ascii=False), question_id),
        )
        updated["choices"] = True
    answer_keys = (
        row.get("answer_indices") is not None
        or row.get("answer_index") is not None
        or row.get("answer_none") is True
    )
    if answer_keys:
        indices = row.get("answer_indices")
        if isinstance(indices, str):
            try:
                indices = json.loads(indices)
            except json.JSONDecodeError:
                indices = [indices]
        if indices is None:
            indices = []
        if not isinstance(indices, list):
            indices = [indices]
        normalized = []
        for item in indices:
            try:
                normalized.append(int(item))
            except (ValueError, TypeError):
                continue
        answer_none = bool(row.get("answer_none"))
        answer_index = row.get("answer_index")
        if answer_none:
            normalized = []
            answer_index = None
        elif normalized:
            answer_index = normalized[0]
        answer_label = "なし" if answer_none else "・".join(str(n) for n in normalized)
        answer_text = f"解答　{answer_label}" if answer_label else "解答　"
        cursor.execute(
            """
            UPDATE questions
            SET answer_index = ?, answer_indices_json = ?, answer_none = ?, answer_text = ?
            WHERE id = ?
            """,
            (
                answer_index,
                json.dumps(normalized, ensure_ascii=False),
                1 if answer_none else 0,
                answer_text,
                question_id,
            ),
        )
        updated["answers"] = True
    return updated


def list_reports_supabase(limit):
    rows, error = fetch_supabase_rows("feedback", "serial,kind,created_at", limit)
    if error:
        return {"count": 0, "serials": [], "items": [], "message": error}
    if not rows:
        return {"count": 0, "serials": [], "items": []}

    summary = {}
    for row in rows:
        serial = row.get("serial")
        kind = row.get("kind")
        created = row.get("created_at") or ""
        if not serial or not kind:
            continue
        item = summary.get(serial)
        if not item:
            item = {
                "serial": serial,
                "explanation": 0,
                "tag": 0,
                "subtopic": 0,
                "reported_at": created,
            }
            summary[serial] = item
        if kind == "explanation":
            item["explanation"] = 1
        elif kind == "tag":
            item["tag"] = 1
        elif kind == "subtopic":
            item["subtopic"] = 1
        if created and created > item["reported_at"]:
            item["reported_at"] = created

    items = sorted(summary.values(), key=lambda x: x["reported_at"], reverse=True)
    return {
        "count": len(items),
        "serials": [item["serial"] for item in items],
        "items": items,
    }


def list_edit_requests_supabase(limit):
    rows, error = fetch_supabase_rows(
        "edit_requests",
        "id,serial,kind,payload,note,status,created_at,created_by,created_email",
        limit,
    )
    if error:
        return {"count": 0, "items": [], "message": error}
    if not rows:
        return {"count": 0, "items": []}
    items = [row for row in rows if row.get("status") == "open"]
    return {"count": len(items), "items": items}


def list_admin_users(limit, page):
    payload, error = supabase_admin_request(
        "GET", f"users?page={page}&per_page={limit}"
    )
    if error:
        return {"ok": False, "message": error, "users": []}
    try:
        data = json.loads(payload or "{}")
    except json.JSONDecodeError:
        data = {}
    users = data.get("users", []) if isinstance(data, dict) else []
    flags = fetch_user_flags()
    items = []
    for user in users:
        if not isinstance(user, dict):
            continue
        uid = user.get("id") or ""
        role = (
            (user.get("app_metadata") or {}).get("role")
            or ""
        )
        items.append(
            {
                "id": uid,
                "email": user.get("email") or "",
                "role": role,
                "created_at": user.get("created_at") or "",
                "last_sign_in_at": user.get("last_sign_in_at") or "",
                "disabled": bool(flags.get(uid, {}).get("disabled")),
            }
        )
    return {"ok": True, "count": len(items), "users": items}


def fetch_user_flags():
    rows, error = fetch_supabase_rows(
        "user_flags", "user_id,disabled,note,updated_at", 10000
    )
    if error or not rows:
        return {}
    flags = {}
    for row in rows:
        uid = row.get("user_id") or ""
        if uid:
            flags[uid] = row
    return flags


def list_role_changes(limit):
    rows, error = fetch_supabase_rows(
        "role_changes",
        "id,target_user_id,before_role,after_role,changed_by,created_at",
        limit,
    )
    if error:
        return {"ok": False, "message": error, "items": []}
    return {"ok": True, "items": rows or []}


def set_admin_role(user_id, role, actor_id):
    if not user_id:
        return {"ok": False, "message": "user_id が必要です。"}
    role_value = role if role in ("student", "teacher", "admin") else ""
    before_role = ""
    payload, error = supabase_admin_request("GET", f"users/{quote(user_id)}")
    if not error and payload:
        try:
            data = json.loads(payload or "{}")
        except json.JSONDecodeError:
            data = {}
        before_role = (data.get("app_metadata") or {}).get("role") or ""
    _, update_error = supabase_admin_request(
        "PUT",
        f"users/{quote(user_id)}",
        {"app_metadata": {"role": role_value}},
    )
    if update_error:
        return {"ok": False, "message": update_error}
    now = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
    supabase_request(
        "POST",
        "role_changes",
        "",
        {
            "target_user_id": user_id,
            "before_role": before_role or None,
            "after_role": role_value or None,
            "changed_by": actor_id or None,
            "created_at": now,
        },
    )
    return {"ok": True, "message": "権限を更新しました。"}


def set_user_disabled(user_id, disabled, note, actor_id):
    if not user_id:
        return {"ok": False, "message": "user_id が必要です。"}
    query = f"?user_id=eq.{quote(user_id)}"
    supabase_request("DELETE", "user_flags", query)
    if not disabled:
        return {"ok": True, "message": "無効化を解除しました。"}
    now = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
    _, error = supabase_request(
        "POST",
        "user_flags",
        "",
        {
            "user_id": user_id,
            "disabled": True,
            "note": note or "",
            "updated_at": now,
            "updated_by": actor_id or None,
        },
    )
    if error:
        return {"ok": False, "message": error}
    return {"ok": True, "message": "無効化しました。"}


def update_edit_request_status(items, status):
    if not items:
        return {"message": "対象がありません。"}
    for item in items:
        edit_id = item.get("id")
        if not edit_id:
            continue
        query = f"?id=eq.{quote(str(edit_id))}"
        _, error = supabase_request(
            "PATCH",
            "edit_requests",
            query,
            {"status": status},
        )
        if error:
            return {"message": error}
    return {"message": f"{len(items)} 件を更新しました。"}


def apply_edit_requests(db_path, items):
    if not items:
        return {"message": "対象がありません。"}
    edits = []
    for item in items:
        edit_id = item.get("id")
        if not edit_id:
            continue
        query = f"?id=eq.{quote(str(edit_id))}"
        payload, error = supabase_request(
            "GET",
            "edit_requests",
            query + "&select=id,serial,kind,payload,note,status",
        )
        if error:
            return {"message": error}
        try:
            rows = json.loads(payload)
        except json.JSONDecodeError:
            rows = []
        edits.extend(rows)

    if not edits:
        return {"message": "対象の提案が見つかりません。"}

    conn = sqlite3.connect(db_path)
    ensure_explanation_metadata_schema(conn)
    cursor = conn.cursor()
    applied = 0
    explanation_added = 0
    for edit in edits:
        if edit.get("status") != "open":
            continue
        serial = edit.get("serial")
        kind = edit.get("kind")
        payload = edit.get("payload") or {}
        row = cursor.execute(
            "SELECT id FROM questions WHERE serial = ?",
            (serial,),
        ).fetchone()
        if not row:
            continue
        question_id = row[0]
        if kind == "explanation_edit":
            body = str(payload.get("body") or "").strip()
            if not body:
                continue
            row = cursor.execute(
                """
                SELECT body FROM explanations
                WHERE question_id = ?
                ORDER BY id DESC LIMIT 1
                """,
                (question_id,),
            ).fetchone()
            if row and row[0].strip() == body:
                continue
            row = cursor.execute(
                "SELECT MAX(version) FROM explanations WHERE question_id = ?",
                (question_id,),
            ).fetchone()
            next_version = (row[0] or 0) + 1
            insert_explanation(
                cursor,
                question_id,
                body,
                next_version,
                "human",
                review_status=STATUS_TEACHER_EDITED,
            )
            applied += 1
            explanation_added += 1
        elif kind == "explanation_confirm":
            row = cursor.execute(
                """
                SELECT body FROM explanations
                WHERE question_id = ?
                ORDER BY id DESC LIMIT 1
                """,
                (question_id,),
            ).fetchone()
            if not row:
                continue
            body = row[0]
            row = cursor.execute(
                "SELECT MAX(version) FROM explanations WHERE question_id = ?",
                (question_id,),
            ).fetchone()
            next_version = (row[0] or 0) + 1
            insert_explanation(
                cursor,
                question_id,
                body,
                next_version,
                "llm_checked",
                review_status=STATUS_TEACHER_APPROVED,
            )
            applied += 1
            explanation_added += 1
        elif kind == "tags_edit":
            add = payload.get("add") or []
            remove = payload.get("remove") or []
            for tag in remove:
                label = " ".join(str(tag).split()).strip()
                if not label:
                    continue
                row = cursor.execute(
                    "SELECT id FROM tags WHERE label = ?",
                    (label,),
                ).fetchone()
                if not row:
                    continue
                tag_id = row[0]
                cursor.execute(
                    "DELETE FROM question_tags WHERE question_id = ? AND tag_id = ?",
                    (question_id, tag_id),
                )
            for tag in add:
                label = " ".join(str(tag).split()).strip()
                if not label:
                    continue
                cursor.execute(
                    "INSERT OR IGNORE INTO tags(label) VALUES (?)",
                    (label,),
                )
                tag_id = cursor.execute(
                    "SELECT id FROM tags WHERE label = ?",
                    (label,),
                ).fetchone()[0]
                cursor.execute(
                    """
                    INSERT OR IGNORE INTO question_tags(question_id, tag_id, source)
                    VALUES (?, ?, ?)
                    """,
                    (question_id, tag_id, "human"),
                )
            applied += 1
        elif kind == "subtopics_edit":
            add = payload.get("add") or []
            remove = payload.get("remove") or []
            for item in remove:
                label = " ".join(str(item).split()).strip()
                if not label:
                    continue
                row = cursor.execute(
                    "SELECT id FROM subtopics WHERE name = ?",
                    (label,),
                ).fetchone()
                if not row:
                    continue
                sub_id = row[0]
                cursor.execute(
                    "DELETE FROM question_subtopics WHERE question_id = ? AND subtopic_id = ?",
                    (question_id, sub_id),
                )
            for item in add:
                label = " ".join(str(item).split()).strip()
                if not label:
                    continue
                cursor.execute(
                    "INSERT OR IGNORE INTO subtopics(name) VALUES (?)",
                    (label,),
                )
                sub_id = cursor.execute(
                    "SELECT id FROM subtopics WHERE name = ?",
                    (label,),
                ).fetchone()[0]
                cursor.execute(
                    """
                    INSERT OR IGNORE INTO question_subtopics(question_id, subtopic_id)
                    VALUES (?, ?)
                    """,
                    (question_id, sub_id),
                )
            applied += 1
        update_edit_request_status([{"id": edit.get("id")}], "applied")

    if explanation_added:
        add_explanation_update(conn, explanation_added)
    conn.commit()
    conn.close()
    web_message = run_build_web(Path(__file__).resolve().parent)
    return {"message": f"{applied} 件をSQLiteに反映しました。 / {web_message}"}


def add_report_supabase(serial, kind, comment=""):
    if not serial or kind not in {"explanation", "tag", "subtopic"}:
        return {"message": "報告に失敗しました。"}
    payload, error = supabase_request(
        "POST",
        "feedback",
        "",
        [{"serial": serial, "kind": kind, "comment": comment}],
    )
    if error:
        return {"message": error}
    return {"message": f"報告しました: {serial} ({kind})"}


def clear_reports_supabase(items):
    if not items:
        return {"message": "消去対象がありません。"}
    for item in items:
        serial = item.get("serial")
        kinds = item.get("kinds", [])
        if not serial or not kinds:
            continue
        for kind in kinds:
            if kind not in {"explanation", "tag", "subtopic"}:
                continue
            query = f"?serial=eq.{quote(serial)}&kind=eq.{quote(kind)}"
            _, error = supabase_request("DELETE", "feedback", query)
            if error:
                return {"message": error}
    return {"message": "選択した報告フラグを消去しました。"}


def clear_supabase_feedback(serial, kind):
    if kind not in {"explanation", "tag", "subtopic"}:
        return
    query = f"?serial=eq.{quote(serial)}&kind=eq.{quote(kind)}"
    supabase_request("DELETE", "feedback", query)


def run_command(repo_root, args):
    import subprocess
    import sys

    result = subprocess.run(
        [sys.executable, *args],
        cwd=repo_root,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        return f"失敗: {' '.join(args)}\n{result.stderr.strip()}"
    return f"完了: {' '.join(args)}"


def run_backup(repo_root):
    import subprocess

    script_path = Path(repo_root) / "scripts" / "backup_sqlite.sh"
    if not script_path.exists():
        return "失敗: scripts/backup_sqlite.sh が見つかりません。"
    result = subprocess.run(
        ["bash", str(script_path)],
        cwd=repo_root,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        return f"失敗: {result.stderr.strip()}"
    output = result.stdout.strip()
    return output or "完了しました。"


def run_build_web(repo_root):
    message = run_command(
        repo_root,
        [
            "scripts/generate_web_json.py",
            "--out",
            "output/web/questions.json",
            "--index-dir",
            "output/web/index",
        ],
    )
    return message


def run_build_all(repo_root):
    messages = []
    messages.append(run_build_web(repo_root))
    messages.append(
        run_command(
            repo_root,
            [
                "scripts/generate_study_sets.py",
                "--out",
                "output/study_sets.json",
            ],
        )
    )
    messages.append(
        run_command(
            repo_root,
            [
                "scripts/generate_progress_report.py",
                "--out",
                "output/progress_report.json",
            ],
        )
    )
    return " / ".join(messages)


def main():
    load_environment()
    args = parse_args()
    db_path = Path(args.db)
    catalog_path = Path(args.subtopics)
    prompt_sample_path = Path(args.prompt_sample)

    subtopic_catalog = {}
    if catalog_path.exists():
        subtopic_catalog = json.loads(catalog_path.read_text(encoding="utf-8"))

    prompt_sample = ""
    if prompt_sample_path.exists():
        prompt_sample = prompt_sample_path.read_text(encoding="utf-8")

    server = HTTPServer((args.host, args.port), Handler)
    server.allowed_hosts = {"localhost", "127.0.0.1", "::1", args.host}
    server.admin_token = secrets.token_urlsafe(32)
    server.db_path = db_path
    server.subtopic_catalog = subtopic_catalog
    server.prompt_sample = prompt_sample
    server.repo_root = Path(__file__).resolve().parent
    server.downloads_dir = args.downloads
    ensure_feedback_table(db_path)
    ensure_update_log_table_db(db_path)
    ensure_tag_dictionary_tables(db_path)

    print(f"Server running: http://{args.host}:{args.port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("Shutting down.")


if __name__ == "__main__":
    main()
