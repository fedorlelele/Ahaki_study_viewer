# Cloudflare Workers 管理API / Gemini中継

## フィードバック受信箱

Web・Mac・Windows共通の投稿、旧提案の取り込み、管理者の受信箱、Dots向け件数APIの設定は[導入と運用](FEEDBACK.md)を参照してください。公開前に専用のCloudflare D1で [feedback_d1.sql](sql/feedback_d1.sql) を実行し、Workerに `ASV_FEEDBACK` として接続します。

## Web・デスクトップ版の学校AIを有効にする

1. Supabase SQL Editorで `workers/sql/desktop_personal_auth.sql`、`workers/sql/desktop_ai.sql`、`workers/sql/desktop_ai_usage_report.sql`、`workers/sql/desktop_ai_budget.sql` の順に適用する。既存の初学者向け5件を表示するには従来の `workers/sql/question_beginner_qa_tables.sql` も必要。生徒の「みんなのQ&A」の候補・承認・取り下げは `desktop_ai_qa` で管理する。事前に用意した「やさしいQ&A」は `question_beginner_qa` から読む。
2. ASV専用のOpenAI APIプロジェクトを作り、このプロジェクトのキーを既存のASV Workerのシークレット `DESKTOP_OPENAI_KEY` に設定する。Web・Mac・Windowsは同じWorkerを参照する。設定するのはWorker側の1か所だけ。授業録音のキーとは分ける。
3. 学校メールの確認を有効にする。18歳未満の生徒については、利用に際して学校で保護者の同意を確認する。下記のメール配信設定を確認し、利用者が確認コードを学校メールで受け取れるようにする。
4. 既存のWorkerに `workers/worker.js` をデプロイし、新しいデスクトップ版を起動する。未ログインで「みんなのQ&A」を開き、事前作成分と利用者の質問が同じ一覧で読めることを確認する。テスト用の学校アカウントでは、自動登録への同意前と取り消し後に学校のAIで質問できないことを確認する。
5. 予算はWeb・Mac・Windows合算でUTCの暦月あたり **60 USD**。学校AIへの質問と、学校アカウントで認証した生徒の学校AI・個人ChatGPTの会話から学校が作るQ&A候補がこの枠を使う。個人ChatGPTでの回答、公開済みQ&Aの閲覧、別プロジェクトの授業録音には影響しない。

### 学校の利用資格

Supabase Authが確認したメールアドレスのドメインが `st.spec.ed.jp` と完全一致し、アカウントが有効なら、ASV上の役割を問わず自動承認する。生徒名簿の登録は不要。以前の名簿に行を追加・削除しても利用資格には影響しない。個別に利用を停止する場合は、既存のASVアカウント停止機能を使う。

「学校のAI」「個人のChatGPT」のQ&A設定はアカウントごとにそれぞれ保存する。学校AIの導入済み環境では、今回の同意の統合にSQL変更は不要。Worker、Web版、デスクトップ版の順に反映する。Web掲載と自動登録の両方に同意済みの人は設定を引き継げる。旧版でデスクトップだけの自動登録を選んだ人には、公開範囲を提示し、改めて同意を求める。

### 学校メールの確認コード

学校メールのログインには既存のSupabase Authを使用する。初回登録と登録済みのログインを扱うため、Authのメールプロバイダーで新規登録・メール確認を有効にし、OTPの桁数を6桁に設定する。学生宛てに送信できるカスタムSMTPまたは既存のSend Email Hookを使用する。Supabaseの標準メール配信ではプロジェクトチーム以外の宛先に送れない。[メールによるパスワードレス認証](https://supabase.com/docs/guides/auth/auth-email-passwordless)・[本番メールの設定](https://supabase.com/docs/guides/auth/auth-smtp)

Authのメールテンプレート **Confirm signup** と **Magic link or OTP** の両方で、既存のリンクや文面を残し、以下を本文に追加する。メールフックから独自の本文を送っている場合は、同じ目的のメッセージにコードを含める。Web版の登録確認、デスクトップ版での初回ログインと2回目以降のログインを導入時に確認する。[メールテンプレート](https://supabase.com/docs/guides/auth/auth-email-templates)

```html
<p>ASVデスクトップアプリでログインするときは、次の確認コードをアプリに入力してください。</p>
<p>確認コード　<strong>{{ .Token }}</strong></p>
```

「質問に使うAI」と「みんなのQ&Aへの登録方法」は利用者ごとの設定。前者は学校のAIと個人のChatGPTのどちらに質問するかを選ぶ。学校のAIを選んだ利用者は、Web・Mac・Windows版の全利用者に向けた学習用Q&Aの自動登録に同意して利用を開始する。個人のChatGPTでは、学校の在籍にかかわらず「自動登録」「その都度承認」「登録しない」を選べる。個人のChatGPTでも「自動登録」はWeb・Mac・Windows版に掲載する設定となる。「その都度承認」ではWebにも掲載するかを選べる。公開範囲の拡大は同意後に始めた新しいやり取りに適用する。

### 学校アカウントを使わない個人のChatGPTからの登録

本人のChatGPTプランで短いQ&Aを作成し、登録設定とともにASVへ送る。初めて共有を選ぶとき、WorkerはOpenAIが署名したIDトークンとASVの投稿専用鍵を結び付ける。OpenAIの公開鍵で署名・発行元・有効期間・対象クライアント・投稿専用鍵から導いたnonceを検証する。データベースには投稿者と鍵のハッシュを保存する。OpenAIのアクセス・更新トークンはASVに送らない。個人プランで生成した分は学校の利用額・利用人数の集計に含めない。

### 学校のモデルとエフォート

学校のAIには `gpt-6.2-sol` の標準サービスを使う。端末には `gpt-6.2-sol` と現在のエフォートを表示する。管理者は `DESKTOP_AI_DEFAULT_EFFORT` でエフォートを指定できる。初期値は `auto`。既存の `DESKTOP_AI_MODELS` は先頭のモデルとエフォートの許可リストを読む。モデルや料金を変更するときは、Workerと予算SQLの両方を更新する。個人のChatGPTでは本人がモデルとエフォートを選べる。

```json
[{"id":"gpt-6.2-sol","efforts":["auto","low","medium","high"]}]
```

### 月60ドルの予約と精算

学校APIの呼び出し前に、データベースが全員分の確定額と予約額を合計し、今回の最大額が残っている場合だけ予約する。質問1回の最大予約額は4.73288ドル、Q&A候補は4.64072ドル。最大入力922,000トークンと30分キャッシュ書き込みの長文料金で予約し、応答の利用明細で精算する。出力上限は推論を含めて8,192／2,048トークン。標準料金は100万トークンあたり通常入力2ドル、キャッシュ読み込み0.10ドル、30分書き込み2.50ドル、出力10ドル。入力が272,000トークンを超えた場合は全入力単価が2倍、出力単価が1.5倍になる。残額が予約額を下回るとその種類の受付を止める。[OpenAIのモデル仕様と料金](https://developers.openai.com/api/docs/models/gpt-6.2-sol)・[サービス階層の指定](https://developers.openai.com/api/reference/resources/responses/methods/create)

応答で利用量を確認できたら、途中で生成が終わった分も含めて実績額へ精算する。生成前に明確に拒否されたリクエストは予約を解放する。完了済みで利用量が不明なときは最大額を計上する。通信切断などで完了自体を確認できない場合は、請求明細と照合できるまで翌月以降も予約を引き継ぐ。UTCの月境界をまたぐ処理は両月に算入する。管理画面の概算額はトークン確認済みの利用分を表示する。

適用時には、以前の学校AIが `workers/worker.js`（コミット `c330a24`）の出力制限でASV専用キーを使用していたことを確認する。この版が `gpt-5.4-mini` で行った既存の質問は1回0.673728ドル、候補は0.618432ドルを開始残高に繰り入れる。旧版は価格階層を記録していなかったため、このモデルのFastモード単価（入力1.50ドル、出力9.00ドル／100万トークン）で全量を見積もる。終了時刻の記録がない行は、前月開始分も移行月の枠に含める。未知の旧モデルは1件60ドルを保留する。[OpenAIのFastモード料金](https://openai.com/api-fast-mode/)

初回移行時に、専用プロジェクトの履歴とASVの既存行を照合する。削除済みアカウントやこのWorkerを経由しない学校APIの費用があれば、確認額も独立した台帳行として加算してから学校AIを有効にする。管理者はSQL Editorで次の内訳を確認できる。旧利用分または未確認分を請求と照合できた場合は、台帳の対象行の `amount_usd` と `closed_at` に確認した利用額と最終処理時刻を設定する。並行予約との整合を保つため、手動精算も `begin`、`select pg_advisory_xact_lock(19750924, 6000)`、対象行の更新、`commit` の順に行う。学校APIの専用キーはこのWorkerだけで使用する。

```sql
select b.id, b.opened_at, b.closed_at, b.amount_usd, b.legacy, u.billing_state
from public.desktop_ai_budget_ledger b
left join public.desktop_ai_usage u using (id)
where b.closed_at is null
   or b.closed_at >= (date_trunc('month', now() at time zone 'UTC') at time zone 'UTC')
order by b.opened_at;
```

### 利用状況と掲載の管理

ASV Webの「管理画面を開く」→「デスクトップAIの利用状況」で、管理者本人が期間を指定して集計できる。各行には利用者のメールアドレス、学校のAIで完了した質問数、Q&A候補の作成数、入力・出力トークン数、学校負担の概算額を表示する。Q&A候補の作成数には個人のChatGPTから学校のAIで作成した分も含む。質問・回答の本文はレポートに含めない。

同じ集計は次のSQLでも取得できる。両端の日付を含み、対象期間はUTC。利用人数は期間内に学校APIの処理を完了した人数、質問数は学校チャットで完了した回答数。候補作成は別に数える。入力トークンにはキャッシュ済み入力が含まれる。費用は設定モデルの単価を使った推計で、請求の確定額はASV専用プロジェクトの利用明細で確認する。

```sql
select jsonb_pretty(public.desktop_ai_usage_report(date '2026-12-01', date '2026-12-31'));
```

同じ集計はASV管理者の認証付き `GET /admin/desktop_ai_usage?from=2026-12-01&to=2026-12-31` からも取得できる。日付を省略すると当月の初日から当日まで。公開済みQ&Aは、掲載者本人またはASV管理者が認証付き `POST /desktop-ai/decision` に `{"id":"対象Q&AのUUID","action":"withdraw"}` を送ると取り下げられる。

## 役割
- `/admin/*` : 管理API（権限管理・監査ログ）
- `/desktop-ai/*` はWeb・Mac・Windows共通の学校AIとQ&A登録API
- `/ai/*` は教材生成・TTS・公開教材の閲覧API
- `/analytics/*` : 学習/AI品質分析イベント収集・集計API
- `/progress/*` : ログインユーザーの学習進捗
- `/stats/answers` : 公開用の問題別回答統計

## 必要な環境変数
- `SUPABASE_URL`
- `SUPABASE_ANON_KEY`
- `SUPABASE_SERVICE_KEY`
- `GEMINI_API_KEY_FREE` (通常ユーザー向け)
- `GEMINI_API_KEY_PAID` (管理者向け・任意)
- `GEMINI_API_KEY` (`GEMINI_API_KEY_FREE` 未設定時の互換用)
- `GEMINI_MODEL_FREE` (任意)
- `GEMINI_MODEL_PAID` (任意)
- `GEMINI_MODEL` (任意・互換用)
- `RATE_LIMIT_PER_DAY` (任意)
- `RATE_LIMIT_PER_MIN` (任意)
- `PAID_RATE_LIMIT_PER_DAY` (任意。未設定時は `RATE_LIMIT_PER_DAY` を使用)
- `PAID_RATE_LIMIT_PER_MIN` (任意。未設定時は `RATE_LIMIT_PER_MIN` を使用)
- `AI_ADMIN_PAID_GENERATION` (任意。初期値のfallback)
- `GOOGLE_TTS_API_KEY` (任意。TTS利用時に必須)
- `GOOGLE_TTS_LANGUAGE_CODE` (任意。既定 `ja-JP`)
- `GOOGLE_TTS_VOICE_STANDARD` (任意。既定 `ja-JP-Neural2-B`)
- `GOOGLE_TTS_VOICE_HIGH` (任意。高音質ボイス)
- `TTS_MONTHLY_CHAR_LIMIT_STANDARD` (任意。通常音質の月間文字数上限)
- `TTS_MONTHLY_CHAR_LIMIT_HIGH` (任意。高音質の月間文字数上限)
- `TTS_MONTHLY_CHAR_LIMIT` (任意。上記未設定時の共通上限)
- `TTS_RATE_LIMIT_PER_DAY` / `TTS_RATE_LIMIT_PER_MIN` (任意。未設定時は対応する `RATE_LIMIT_*` を使用)

## 想定URL
- 管理API: `https://<worker>.workers.dev/admin/*`
- Gemini中継: `https://<worker>.workers.dev/ai/*`
- 分析API: `https://<worker>.workers.dev/analytics/*`
- API使用状況: `https://<worker>.workers.dev/admin/ai_usage?days=30`（adminのみ）

主なタグ学習API:

- `GET /ai/tag_deep_dive?tag=...`
- `POST /ai/tag_deep_dive`
- `GET /ai/tag_qa?tag=...`
- `POST /ai/tag_qa/view`
- `POST /ai/tag_qa/like`

主な問題別AI API:

- `GET /ai/question_beginner_qa?serial=...`
- `GET /ai/question_beginner_qa_batch?serials=A01-001,A01-002,...`
- `GET /ai/question_qa?serial=...`
- `GET /ai/question_qa_index`（事前生成教材・旧Web投稿・Web掲載同意済みQ&Aを集約）
- `GET /ai/practice_questions?serial=...`
- `POST /ai/practice_questions`（1回で5問生成して保存）
  - `question_type`: `mcq` (4択) / `tf` (○×) / `short` (一問一答)。未指定時は `mcq`。
- `POST /ai/practice_questions/helpful`
- `POST /ai/practice_questions/not_helpful`
- `GET /ai/question_senryu?serial=...`
- `POST /ai/question_senryu`（1回で3つ生成・各項目に解説付き）
- `POST /ai/question_senryu/helpful`
- `POST /ai/question_senryu/not_helpful`
- `GET /ai/question_senryu_ranking?days=30&limit=50`
- `GET /admin/practice_questions?days=30&serial=...`（teacher/admin向け評価一覧）
- `POST /admin/practice_questions/publish`（teacher/adminが個別/一括で公開・非公開）

### Web版の学校AIと「みんなのQ&A」

Webのサイドチャットは、ログイン中のASVのSupabaseアクセストークンをBearerとして送る。学校AIの利用資格、Web・Mac・Windows版への自動登録の同意、利用量の記録、月60ドルの予算はデスクトップ版と共通。

- `GET /desktop-ai/session` で学校の利用資格・同意済みの設定を取得する。
- `POST /desktop-ai/settings` で自動登録と全版掲載に対する一つの同意を保存する。既存の保存形式では `school_auto_consent` と `web_share` に同じ真偽値を送る。
- `POST /desktop-ai/chat` で問題ID・問題本文・同じ問題のチャット履歴と新しい質問、送信時の同意を表す `web_share_revision` を送る。学習用Q&A候補の作成と登録はWorkerが処理する。
- Webの問題別Q&Aには、事前生成教材、以前公開したWebの質問・回答、`GET /desktop-ai/qa?collection=web-community&serial=...` が返すWeb掲載同意済みの項目を表示する。旧Web投稿の閲覧・評価に既存のAPIを利用できる。

旧版の自由質問の送信先 `POST /ai/question_qa` と `POST /ai/tag_qa` は `410 Gone` を返す。従来の履歴はそのまま閲覧できる。この切り替えで追加のデータベース移行は不要。新規環境では上記の学校AIスキーマと、既存の履歴用の `workers/sql/migration_20260920_question_qa_model.sql` を適用する。

### 深掘り解説のモデル・検証ラベル（2026-09-23）

問題の深掘り解説は通常解説と同じ `model_name` / `review_status` を保持します。表示は「モデル名」「モデル名・AI検証済み」「モデル名・教師承認済み」「モデル名・教師編集済み」です。教師以上の編集モードで検証・承認の付与と取消、本文編集ができます。`POST /admin/deep_dive_review` は教師以上の認証と `expected_updated_at` を必須とし、古い本文への更新は `409` で拒否します。本文を編集すると `teacher_edited` になります。

適用順は `workers/sql/migration_20260923_deep_dive_metadata.sql` → Worker → Pages です。移行は既存分の空モデル欄を `Gemini 3 Flash` で補完し、本文・タグ・日時・記録済みのモデルと検証状態を保持します。既存分と新規生成分を自動で検証済みにはしません。新規生成では実際に応答したモデル（フォールバックを含む）を保存・返却します。

ローカルDBには `python3 -B scripts/deep_dive_metadata.py --apply --backup output/backups/before_deep_dive_metadata.sqlite` を適用します。既存のバックアップ名は再使用できません。CLI生成、Web JSONへの埋め込み、ローカル管理画面とCLIのSupabase同期もメタデータを引き継ぎます。クラウドでレビューした後はクラウド→ローカルの同期を先に行ってください。

主な分析API:

- `POST /analytics/collect`（匿名/ログイン問わずイベント送信）
- `POST /analytics/ai_feedback`（helpful / not_helpful フィードバック送信）
- `GET /analytics/overview?days=30`（admin）
- `GET /analytics/learning?days=30`（admin）
- `GET /analytics/ai_quality?days=30`（admin）
- `GET /analytics/content?days=30`（admin）

## WebUI側の設定
`web_app/config.js` に以下を追加:

```js
window.ADMIN_API_BASE = "https://<worker>.workers.dev";
window.AI_API_BASE = "https://<worker>.workers.dev";
```

## 注意
- admin APIはSupabase JWTが必須です（Bearer token）。
- 管理APIはteacher以上、権限変更はadminのみ許可されます。
- 分析機能を使う場合は以下SQLを Supabase SQL Editor で実行してください。
  - `workers/sql/ai_usage_logs.sql`
  - `workers/sql/analytics_events.sql`
  - `workers/sql/ai_feedback_events.sql`
- タグ学習機能を使う場合は `workers/sql/tag_study_tables.sql` を Supabase SQL Editor で実行してください。
- 初学者向けの事前生成Q&Aを使う場合は `workers/sql/question_beginner_qa_tables.sql` を Supabase SQL Editor で実行してください。
- 問題別の練習問題機能を使う場合は `workers/sql/practice_question_tables.sql` を Supabase SQL Editor で実行してください。
- 問題別の川柳機能を使う場合は `workers/sql/question_senryu_tables.sql` を Supabase SQL Editor で実行してください。
- teacher/admin が生成した練習問題は初期状態で非公開です（生成者本人のみ閲覧可）。
- 非公開/公開の切り替えは `POST /admin/practice_questions/publish` で個別・一括実行できます。


## 2026-09-06 の安全性変更

認可は Supabase の `app_metadata.role` のみを参照します。利用者が編集できる `user_metadata.role` は権限として扱いません。`user_flags.disabled = true` のアカウントはログインを伴う操作を拒否します。認証・停止状態・機能設定を取得できない場合も処理を止めます。

`analytics_events` と `ai_feedback_events` の生ログはブラウザから読めなくなります。管理者向けの分析は Worker 経由で取得してください。進捗更新・利用枠・回答統計の `worker_*` RPC は `service_role` 専用です。ブラウザへ service key を渡したり、クライアントロールへ RPC 実行権限を追加したりする必要はありません。

### 利用枠と既存設定

既存の API キー・モデル・上限環境変数は引き続き使えます。TTS の月間上限は音質別設定を優先し、未設定時は共通設定を使います。有効な設定値が未指定または `0` なら、従来どおり月間上限は無制限です。上限を使う場合は、`TTS_MONTHLY_CHAR_LIMIT` または音質別の変数に正の整数を設定してください。

Gemini と TTS は外部 API を呼ぶ前に、Supabase のトランザクション内で利用枠を予約します。上限超過は `429`、予約処理の障害・必要な migration の未適用は `503` とし、生成を止めます。上限を無効にした場合も予約処理は必要です。

- 日・分の利用回数、有料公開枠、TTS の音質別月間文字数を確認します。日・月の境界は UTC です。
- 生成に失敗した場合も予約は戻しません。応答が届かなかった場合の二重呼出を安全側に扱うため、成功ログの件数と残枠が一致しないことがあります。
- fallback model の呼出にも別の予約が必要です。
- TTS は SSML を含む送信文字数で予約します。
- 有料公開枠を有効にした時点以降の既存の有料利用も引き続き数えます。migration は旧利用ログを予約台帳へ移行し、再実行で二重計上しません。

### 進捗更新と回答統計

`POST /progress/answer` は既存の `serial`、`is_correct` に加え、`event_id` を受け付けます。1 回の回答につき 1 個の ID を作り、通信失敗後の再送では同じ ID を使ってください。`Idempotency-Key` ヘッダでも指定でき、両方ある場合は本文の `event_id` を優先します。

```json
{"serial":"A01-001","is_correct":true,"event_id":"同じ回答の再送で保持するID"}
```

ID は 160 文字以内です。同一ユーザー・同一 ID・同一内容の再送は回数を増やさず、保存済みの結果を返します。同じ ID に別の問題や正誤を指定すると `409` になります。ID を送らない旧クライアントも使えますが、再送の重複排除には同じ ID の送信が必要です。状態変更・ローカル履歴の取り込みも DB 内で更新し、既存の回答回数を上書きしません。

`GET /stats/answers?serials=A01-001,A01-002` は最大 200 問の統計を返します。

```json
{"ok":true,"items":[{"serial":"A01-001","total":12,"correct":9},{"serial":"A01-002","total":0,"correct":0}]}
```

統計は「同一問題・匿名利用者 ID・UTC 日ごとの最新回答」を 1 件として集計します。回答のない指定問題も 0 件で返します。DB 内で集計するため、生ログ取得の行数上限による欠落を避けられます。取得失敗時は `503` を返し、クライアントは未取得を 0 件として確定しないでください。

## 本番への適用順

2026-09-06 に本番 Supabase の安全性・回答統計・編集権限の移行と Worker 更新を実施しました。既存10表の非公開バックアップを取り、全既存行の保持、6つのRPCと非公開表の権限、旧利用履歴352件の引継ぎを確認しています。Worker は `b2ae4c31-c94d-4ad1-ab81-335d85a0da19` です。以下は再構築時の適用手順です。

1. AI/TTS の公開利用を一時停止し、管理者も新しい生成を止めます。進行中の生成がすべて完了してから移行します。旧 Worker の呼出がログ移行後に完了すると、予約台帳との間に計上漏れが生じるためです。
2. 対象 Supabase のバックアップを確保し、SQL Editor または管理用 DB 接続で次を順に適用します。各ファイルは再実行可能です。既存データの重複などで失敗した場合は原因を解消してから続けます。

   ```text
   workers/sql/progress_tables.sql
   workers/sql/ai_usage_logs.sql
   workers/sql/analytics_events.sql
   workers/sql/ai_feedback_events.sql
   workers/sql/migration_20260906_worker_safety.sql
   workers/sql/answer_stats.sql
   ```

   既存本番にある編集用 RLS の旧定義は、`workers/sql/migration_20260906_editor_roles.sql` も適用します。対象は `question_overrides` と `override_history` の確認済み 4 ポリシーです。変更前の定義が想定と異なる場合は停止し、公開読取や既存データは変更しません。新規環境には対象ポリシーがないため、この追加移行は適用しません。

3. 更新した `workers/worker.js` をデプロイします。先に Worker を更新すると、未作成の RPC に依存する進捗・生成・統計がエラーになります。
4. 更新した Pages を公開します。進捗の再送 ID と回答統計 API を使うため、Worker の更新後に公開します。
5. 認証・停止アカウントの拒否・進捗の同一 ID 再送・統計を確認してから、AI/TTS の公開設定を戻します。

本番反映前のローカル検証は、リポジトリのルートで `npm ci`、`npm test` を実行してください。Worker の外部 API はモックし、SQL は PGlite で検証します。本番の資格情報や課金 API はテストに使用しません。
