import ASVData
import ASVChat
import SwiftUI

private let publicAudience = "自動登録に同意すると、これからの質問から作った短いQ&Aを、ログインしていない人を含め、Web版・Mac版・Windows版のすべての利用者が読めます。氏名や元の会話は掲載しません。"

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
    @State private var reviewOnWeb = false
    @State private var acceptsSchool = false
    var body: some View {
        ScrollView {
            VStack(alignment: .leading, spacing: 14) {
                Text(source.title + "で質問したときの登録方法").font(settings.font(2, bold: true)).accessibilityAddTraits(.isHeader)
                Text(publicAudience)
                if source == .school {
                    Text("学校のAIで質問すると、学習に役立つ疑問と回答を短くまとめ、「みんなのQ&A」に自動登録します。学校のAIを使うには、この自動登録への同意が必要です。")
                    Toggle("Web版を含む「みんなのQ&A」への自動登録に同意して学校のAIを使う", isOn: $acceptsSchool)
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
                if source == .personal, choice == .review {
                    Toggle("その都度承認したQ&AをWeb版にも掲載する", isOn: $reviewOnWeb)
                        .toggleStyle(.checkbox)
                    Text(reviewOnWeb ? "承認したQ&AはWeb版・Mac版・Windows版のすべての利用者が読めます。" : "承認したQ&AはMac版・Windows版のすべての利用者が読めます。")
                }
                if !school.status.isEmpty { Text(school.status) }
                HStack {
                    Button("あとで") { dismiss() }.keyboardShortcut(.cancelAction)
                    Button(saveLabel) {
                        Task {
                            let mode: SharingMode = source == .school ? (acceptsSchool ? .auto : .off) : choice
                            if await school.saveMode(mode, for: source, reviewOnWeb: reviewOnWeb) { dismiss() }
                        }
                    }.keyboardShortcut(.defaultAction)
                }.disabled(school.savingMode)
            }.frame(maxWidth: .infinity, alignment: .leading).padding(20)
        }.frame(minWidth: 420, idealWidth: 480, minHeight: 340, idealHeight: 450)
        .font(settings.font(-2)).lineSpacing(settings.spacing)
        .onAppear {
            choice = school.mode(for: source) ?? .auto
            acceptsSchool = source == .school && school.schoolReady
            reviewOnWeb = source == .personal && choice == .review && school.settings(for: .personal)?.webShare(.personal) == true
        }
    }

    private var saveLabel: String {
        if source == .school { return acceptsSchool ? "同意して学校のAIを使う" : "学校のAIを使用しない" }
        return choice == .auto ? "Web版を含む自動登録に同意する" : "この設定で使う"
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
            case .some(.none): EmptyView()
            case .working: ProgressView("Q&A候補を作成中").controlSize(.small)
            case .failed(let reason):
                Text(reason)
                Button("Q&A候補の作成を再試行") { makeCandidate() }
            case .pending(let item):
                DisclosureGroup("みんなのQ&Aへの登録候補を確認", isExpanded: $reviewing) {
                    VStack(alignment: .leading, spacing: 7) {
                        if item.web_share_revision != nil {
                            Text("承認すると、ログインしていない人を含め、Web版・Mac版・Windows版のすべての利用者がこのQ&Aを読めます。")
                        } else {
                            Text("承認すると、ログインしていない人を含め、Mac版・Windows版のすべての利用者がこのQ&Aを読めます。")
                        }
                        QAContent(item: item)
                        HStack {
                            Button("この内容で登録する") { decide(item, "approve") }
                            Button("見送る") { decide(item, "dismiss") }
                        }.disabled(working)
                    }
                }
                .disclosureGroupStyle(FullWidthDisclosureStyle())
            case .published(let item):
                DisclosureGroup("みんなのQ&Aに登録済み", isExpanded: $reviewing) { QAContent(item: item) }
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
    @EnvironmentObject private var settings: Preferences

    @Environment(\.displayScale) private var displayScale

    // An inline image stays with the last line of the question and wraps as one unit.
    private var originBadge: Text {
        let fontSize = max(10, settings.size * 0.6)
        let caption = Text(verbatim: collection.badgeTitle).font(settings.family.font(size: fontSize))
        let badge = caption.foregroundStyle(.black)
            .padding(.horizontal, fontSize * 0.45).padding(.vertical, 1)
            .overlay { Capsule().strokeBorder(.black, lineWidth: settings.strongBorders ? 1.6 : 1) }
        let renderer = ImageRenderer(content: badge)
        renderer.scale = max(2, displayScale)
        guard let image = renderer.nsImage else { return caption }
        return Text(Image(nsImage: image).renderingMode(.template)).baselineOffset(-settings.size * 0.17)
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 5) {
            HStack(alignment: .firstTextBaseline, spacing: 6) {
                Text("質問").font(settings.family.font(size: max(12, settings.size * 0.7), bold: true)).fixedSize()
                Text("\(Text(verbatim: item.question).bold()) \(originBadge)")
                    .fixedSize(horizontal: false, vertical: true)
                    .textSelection(.enabled)
            }
            .accessibilityElement(children: .combine)
            .accessibilityLabel(Text(verbatim: "質問。" + item.question + "　出典。" + collection.label))
            .accessibilityAddTraits(.isHeader)
            Divider().accessibilityHidden(true)
            HStack(alignment: .firstTextBaseline, spacing: 6) {
                Text("回答").font(settings.family.font(size: max(12, settings.size * 0.7), bold: true)).fixedSize()
                Text(verbatim: item.answer).textSelection(.enabled)
            }
            .accessibilityElement(children: .combine)
            .accessibilityLabel(Text(verbatim: "回答。" + item.answer))
        }
        .frame(maxWidth: .infinity, alignment: .leading).studyBoundary(inset: 8)
    }
}

struct QuestionSupplements: View {
    let problem: ExamQuestion
    @EnvironmentObject private var settings: Preferences
    @State private var selected: Section?

    private enum Section: String {
        case qa = "みんなのQ&A"
        case deepDive = "深掘り解説"
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            HStack(spacing: 8) {
                button(.qa)
                button(.deepDive)
            }
            switch selected {
            case .qa: PublicStudyQA(serial: problem.id)
            case .deepDive: SavedDeepDive(problem: problem)
            case nil: EmptyView()
            }
        }
    }

    private func button(_ section: Section) -> some View {
        Button { selected = selected == section ? nil : section } label: {
            Text(section.rawValue)
                .font(settings.font(-3, bold: selected == section))
                .multilineTextAlignment(.center)
                .fixedSize(horizontal: false, vertical: true)
                .padding(.horizontal, 5).padding(.vertical, 4)
                .frame(maxWidth: .infinity, minHeight: 34)
                .contentShape(Rectangle())
        }
        .buttonStyle(StudyRowButtonStyle())
        .accessibilityValue(selected == section ? "展開中" : "折りたたみ中")
    }
}

private struct SavedDeepDive: View {
    let problem: ExamQuestion
    @EnvironmentObject private var study: StudySession
    @EnvironmentObject private var settings: Preferences
    @State private var explanation: StudyDeepDive?
    @State private var loading = true
    @State private var failed = false
    @State private var retry = 0

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            if failed {
                Text(explanation == nil ? "深掘り解説を読み込めませんでした。" : "このMacに保存した深掘り解説を表示しています。")
                Button("再読み込み") { retry += 1 }
            }
            if let explanation {
                Text("深掘り解説").font(settings.font(0, bold: true)).accessibilityAddTraits(.isHeader)
                ChatMarkdownView(text: explanation.explanation)
            } else if loading {
                ProgressView("深掘り解説を読み込み中")
            } else if !failed {
                Text("この問題にはまだ深掘り解説がありません。")
            }
        }
        .frame(maxWidth: .infinity, alignment: .leading)
        .task(id: retry) {
            explanation = study.savedDeepDive(for: problem)
            failed = false
            loading = true
            do {
                let result = try await study.refreshDeepDive(problem.id)
                try Task.checkCancellation()
                explanation = result
            } catch {
                guard !Task.isCancelled else { return }
                failed = true
            }
            loading = false
        }
    }
}

private struct PublicStudyQA: View {
    let serial: String
    @EnvironmentObject private var school: SchoolAI
    @State private var items = [StudyQA]()
    @State private var loaded = false
    @State private var error = ""
    @State private var retry = 0
    @State private var withdrawing: StudyQA?
    @State private var isWithdrawing = false

    var body: some View {
        VStack(alignment: .leading, spacing: 10) {
            if !error.isEmpty {
                Text(error)
                Button("再読み込み") { retry += 1 }
            }
            if !loaded {
                ProgressView("Q&Aを読み込み中")
            } else if error.isEmpty && items.isEmpty {
                Text("この問題にはまだQ&Aがありません。")
            }
            ForEach(items) { item in
                VStack(alignment: .leading, spacing: 5) {
                    QAContent(item: item, collection: item.source == "existing" ? .beginner : .community)
                    if item.source == "shared", item.can_withdraw == true || item.mine == true {
                        Button("このQ&Aを取り下げる") { withdrawing = item }.disabled(isWithdrawing)
                    }
                }
                .frame(maxWidth: .infinity, alignment: .leading)
            }
        }.padding(.vertical, 4)
        .task(id: "\(serial)-\(school.currentAccount ?? "")-\(school.publicRevision)-\(retry)") {
            loaded = false
            items = []
            error = ""
            var combined = [StudyQA]()
            for collection in StudyQACollection.allCases {
                do {
                    let next = try await school.publicQA(serial, collection: collection)
                    try Task.checkCancellation()
                    combined.append(contentsOf: next)
                } catch {
                    guard !Task.isCancelled else { return }
                    self.error += (self.error.isEmpty ? "" : "\n") + collection.label + "のQ&Aを読み込めません。" + error.localizedDescription
                }
            }
            items = StudyQA.newestFirst(combined)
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
