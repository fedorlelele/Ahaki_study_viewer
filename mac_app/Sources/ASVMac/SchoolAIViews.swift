import ASVChat
import SwiftUI

private let audience = "「みんなのQ&A」に登録した内容は、ログインしていない人を含め、Mac版・Windows版を使うすべての人が読めます。共有するのは短い質問と回答だけです。氏名や元の会話は掲載されません。"
private let webAudience = "Web掲載を選ぶと、これから質問して新しく登録するQ&Aは、ログインしていない人を含め、Web版・Mac版・Windows版のすべての利用者が読めます。過去のQ&Aの掲載先は変わりません。"

struct SchoolAccountControls: View {
    @EnvironmentObject private var school: SchoolAI
    @EnvironmentObject private var chat: StudyChat
    @EnvironmentObject private var settings: Preferences
    @State private var editingSource: SharingSource?

    private var personalButton: some View {
        Button("個人のChatGPTで質問したときの登録方法　" + (school.mode(for: .personal)?.title ?? "未設定") + "　変更…") {
            editingSource = .personal
        }
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            if let session = school.session {
                Text(verbatim: session.email).textSelection(.enabled)
                if school.eligible {
                    Text("みんなのQ&Aへの登録").accessibilityAddTraits(.isHeader)
                    Button("学校のAIの自動登録　" + (school.schoolReady ? "同意済み" : "未同意") + "　変更…") { editingSource = .school }
                    personalButton.disabled(school.profile?.settings.supportsPersonal != true)
                } else {
                    Button("学校の利用資格を確認") { Task { await school.reloadProfile() } }
                }
                Button("学校アカウントからログアウト") { school.signOut() }
            } else {
                SchoolLoginForm()
            }
            if school.usesExternalSharing, chat.canAsk {
                personalButton
            }
            if !school.status.isEmpty { Text(school.status).textSelection(.enabled) }
        }
        .disabled(chat.isBusy || school.changingAccount || school.answeringProblem != nil || school.savingMode)
        .sheet(item: $editingSource) { source in
            SharingSetup(source: source, school: school, settings: settings)
        }
        .onChange(of: school.status) { _, new in if !new.isEmpty { announce(new) } }
    }
}

struct SharingSetup: View {
    let source: SharingSource
    @ObservedObject var school: SchoolAI
    @ObservedObject var settings: Preferences
    @Environment(\.dismiss) private var dismiss
    @State private var choice = SharingMode.auto
    @State private var webShare = false
    @State private var acceptsSchool = false
    var body: some View {
        ScrollView {
            VStack(alignment: .leading, spacing: 14) {
                Text(source.title + "で質問したときの登録方法").font(settings.font(2, bold: true)).accessibilityAddTraits(.isHeader)
                Text(audience)
                if source == .school {
                    Text("学校のAIで質問すると、学習に役立つ疑問と回答を短くまとめ、「みんなのQ&A」に自動登録します。学校のAIを使うには、この自動登録への同意が必要です。")
                    Toggle("Q&Aの自動登録に同意して学校のAIを使う", isOn: $acceptsSchool)
                } else {
                    if school.usesExternalSharing {
                        Text("「自動登録」または「その都度ユーザーが承認」を選ぶと、個人のChatGPTプランで短いQ&A候補を作り、候補をASVに送ります。初回は共有用の接続を確認するため、必要に応じてChatGPTで再ログインし、本人確認情報をASVに送ります。")
                    } else {
                        Text("「自動登録」または「その都度ユーザーが承認」を選ぶと、今後ASVで個人のChatGPTに質問するたびに、その問題とその1往復の質問・回答を学校のAIに送り、共有候補を作ります。")
                    }
                    Picker("登録方法", selection: $choice) {
                        ForEach(SharingMode.allCases, id: \.self) { Text($0.title).tag($0) }
                    }.pickerStyle(.radioGroup)
                    Text("「自動登録」では候補をそのまま公開します。「その都度ユーザーが承認」では掲載文を確認し、承認した候補だけを公開します。「登録しない」を選ぶと候補を作らずに質問できます。")
                }
                if school.usesExternalSharing && source == .personal || school.settings(for: source)?.supportsWeb == true {
                    Toggle("Web版の「みんなのQ&A」にも掲載する", isOn: $webShare)
                        .toggleStyle(.checkbox)
                        .disabled(source == .school ? !acceptsSchool : choice == .off)
                    Text(webAudience)
                    Text("チェックを外すと、今後登録するQ&Aの掲載先はMac版とWindows版だけになります。")
                }
                if !school.status.isEmpty { Text(school.status) }
                HStack {
                    Button("あとで") { dismiss() }.keyboardShortcut(.cancelAction)
                    Button(source == .school && !acceptsSchool ? "学校のAIを使用しない" : "この設定で使う") {
                        Task {
                            let mode: SharingMode = source == .school ? (acceptsSchool ? .auto : .off) : choice
                            if await school.saveMode(mode, for: source, webShare: mode != .off && webShare) { dismiss() }
                        }
                    }.keyboardShortcut(.defaultAction)
                }.disabled(school.savingMode)
            }.frame(maxWidth: .infinity, alignment: .leading).padding(20)
        }.frame(minWidth: 420, idealWidth: 480, minHeight: 340, idealHeight: 450)
        .font(settings.font(-2)).lineSpacing(settings.spacing)
        .onAppear {
            choice = school.mode(for: source) ?? .auto
            acceptsSchool = source == .school && school.schoolReady
            webShare = (source == .personal || acceptsSchool) && school.settings(for: source)?.webShare(source) == true
        }
        .onChange(of: acceptsSchool) { _, next in if !next { webShare = false } }
        .onChange(of: choice) { _, next in if next == .off { webShare = false } }
    }
}

struct QuestionProviderPicker: View {
    @EnvironmentObject private var school: SchoolAI
    @EnvironmentObject private var chat: StudyChat

    var body: some View {
        let canChoose = school.eligible || (school.currentAccount != nil && school.profile == nil)
        VStack(alignment: .leading, spacing: 6) {
            Picker("質問に使うAI", selection: Binding(get: { school.useSchool }, set: { use in
                Task { await school.selectSchool(use) }
            })) {
                if canChoose { Text("学校のAI").tag(true) }
                Text("個人のChatGPT").tag(false)
            }
            if school.unsavedProvider {
                Button("この選択を再度保存") { Task { await school.selectSchool(school.useSchool) } }
            }
        }
        .disabled(!canChoose || school.changingProvider || school.changingAccount || chat.isBusy || school.answeringProblem != nil)
    }
}

struct SchoolModelInfo: View {
    @EnvironmentObject private var school: SchoolAI
    var body: some View {
        if let model = school.profile?.default_model {
            let effort = school.profile?.default_effort ?? "auto"
            Text("学校の回答モデル　" + model + "　エフォート　" + (effort == "auto" ? "自動" : effort))
                .fixedSize(horizontal: false, vertical: true)
        }
    }
}

struct TurnSharingView: View {
    let turn: ChatTurn
    @EnvironmentObject private var school: SchoolAI
    @State private var reviewing = false
    @State private var working = false
    @State private var error = ""

    private var candidateAnnouncement: String? {
        switch school.sharing[turn.id] {
        case .pending: return "みんなのQ&Aの登録候補があります。"
        case .published: return "みんなのQ&Aに登録しました。"
        default: return nil
        }
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 7) {
            switch school.sharing[turn.id] {
            case .some(.none): Text("このやり取りからのQ&A登録はありません。")
            case .working: ProgressView("Q&A候補を作成中").controlSize(.small)
            case .failed(let reason):
                Text(reason)
                Button("Q&A候補の作成を再試行") { makeCandidate() }
            case .pending(let item):
                Text("みんなのQ&Aへの登録候補").bold().accessibilityAddTraits(.isHeader)
                if item.web_share_revision != nil {
                    Text("承認すると、ログインしていない人を含め、Web版・Mac版・Windows版のすべての利用者がこのQ&Aを読めます。")
                } else {
                    Text(audience)
                }
                QAContent(item: item)
                HStack {
                    Button("この内容で登録する") { decide(item, "approve") }
                    Button("見送る") { decide(item, "dismiss") }
                }.disabled(working)
            case .published(let item):
                Text("みんなのQ&Aに登録しました。")
                DisclosureGroup("登録内容を見る", isExpanded: $reviewing) { QAContent(item: item) }
                    .disclosureGroupStyle(FullWidthDisclosureStyle())
            case nil:
                EmptyView()
            }
            if !error.isEmpty { Text(error) }
        }
        .onChange(of: candidateAnnouncement) { previous, next in
            if previous == nil, let next { announce(next) }
        }
    }

    private func makeCandidate() {
        Task { await school.makeCandidate(turn) }
    }

    private func decide(_ item: StudyQA, _ action: String) {
        working = true
        error = ""
        Task {
            defer { working = false }
            do {
                let result = try await school.decide(item, action: action, turn: turn.id)
                announce(result.announcement)
            } catch { self.error = error.localizedDescription; announce(self.error) }
        }
    }
}

struct QAContent: View {
    let item: StudyQA
    var collection: StudyQACollection = .community

    var body: some View {
        VStack(alignment: .leading, spacing: 10) {
            Text(collection.label).fontWeight(.medium)
            VStack(alignment: .leading, spacing: 4) {
                Text("質問").bold()
                Text(verbatim: item.question).bold().textSelection(.enabled)
            }
            .accessibilityElement(children: .combine)
            .accessibilityLabel(Text(verbatim: "質問。" + item.question))
            .accessibilityAddTraits(.isHeader)
            Divider().accessibilityHidden(true)
            VStack(alignment: .leading, spacing: 4) {
                Text("回答").bold()
                Text(verbatim: item.answer).textSelection(.enabled)
            }
            .accessibilityElement(children: .combine)
            .accessibilityLabel(Text(verbatim: "回答。" + item.answer))
        }
        .frame(maxWidth: .infinity, alignment: .leading).studyBoundary(inset: 8)
    }
}

struct PublicStudyQA: View {
    let serial: String
    @EnvironmentObject private var school: SchoolAI
    @State private var expanded = false
    @State private var items = [StudyQACollection: [StudyQA]]()
    @State private var loaded = false
    @State private var error = ""
    @State private var retry = 0
    @State private var withdrawing: StudyQA?
    @State private var isWithdrawing = false

    var body: some View {
        DisclosureGroup(isExpanded: $expanded) {
            VStack(alignment: .leading, spacing: 12) {
                if !error.isEmpty {
                    Text(error)
                    Button("再読み込み") { retry += 1 }
                }
                if !loaded {
                    ProgressView("Q&Aを読み込み中")
                } else if error.isEmpty && items.values.allSatisfy(\.isEmpty) {
                    Text("この問題にはまだQ&Aがありません。")
                }
                ForEach(StudyQACollection.allCases, id: \.self) { collection in
                    ForEach(items[collection] ?? []) { item in
                        VStack(alignment: .leading, spacing: 6) {
                            QAContent(item: item, collection: collection)
                            if collection == .community, item.can_withdraw == true || item.mine == true {
                                Button("このQ&Aを取り下げる") { withdrawing = item }.disabled(isWithdrawing)
                            }
                        }
                        .frame(maxWidth: .infinity, alignment: .leading)
                    }
                }
            }.padding(.vertical, 8)
        } label: { Text("みんなのQ&A") }
        .disclosureGroupStyle(FullWidthDisclosureStyle())
        .task(id: "\(expanded)-\(serial)-\(school.currentAccount ?? "")-\(school.publicRevision)-\(retry)") {
            guard expanded else { return }
            loaded = false
            items = [:]
            error = ""
            for collection in StudyQACollection.allCases {
                do {
                    let next = try await school.publicQA(serial, collection: collection)
                    try Task.checkCancellation()
                    items[collection] = next
                } catch {
                    guard !Task.isCancelled else { return }
                    self.error += (self.error.isEmpty ? "" : "\n") + collection.label + "のQ&Aを読み込めません。" + error.localizedDescription
                }
            }
            loaded = true
        }
        .alert("このQ&Aを取り下げますか？", isPresented: Binding(get: { withdrawing != nil }, set: { if !$0 { withdrawing = nil } }),
               presenting: withdrawing) { item in
            Button("キャンセル", role: .cancel) {}
            Button("取り下げる", role: .destructive) {
                isWithdrawing = true
                Task {
                    defer { isWithdrawing = false }
                    do {
                        let result = try await school.decide(item, action: "withdraw")
                        announce(result.announcement)
                    }
                    catch { self.error = error.localizedDescription }
                }
            }
        } message: { item in Text(verbatim: item.question) }
    }
}
