import ASVChat
import SwiftUI

private let audience = "登録したQ&Aは、ログインしていない人を含め、Mac版・Windows版を使うすべての人が読めます。共有するのは短い質問と回答だけです。氏名や元の会話は掲載されません。"

struct SchoolAccountControls: View {
    @EnvironmentObject private var school: SchoolAI
    @EnvironmentObject private var chat: StudyChat
    @State private var email = ""
    @State private var password = ""
    @State private var showMode = false

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            if let session = school.session {
                Text(verbatim: session.email).textSelection(.enabled)
                if school.eligible {
                    Text("やさしいQ&Aへの登録　" + (school.profile?.mode?.title ?? "未確認"))
                    Button("登録方法を変更…") { showMode = true }
                } else {
                    Button("学校の利用資格を確認") { Task { await school.reloadProfile() } }
                }
                Button("学校アカウントからログアウト") { school.signOut() }
            } else {
                Text("本校の生徒はASVの学校アカウントでログインすると、学校のAIを利用できます。")
                TextField("ASVのメールアドレス", text: $email).textContentType(.emailAddress)
                SecureField("ASVのパスワード", text: $password).textContentType(.password)
                Button(school.changingAccount ? "ログイン中…" : "学校アカウントでログイン") {
                    let entered = password
                    password = ""
                    Task { await school.signIn(email: email, password: entered) }
                }.disabled(email.isEmpty || password.isEmpty)
            }
            if !school.status.isEmpty { Text(school.status).textSelection(.enabled) }
        }
        .disabled(chat.isBusy || school.changingAccount || school.answeringProblem != nil || school.savingMode)
        .sheet(isPresented: $showMode) { SharingSetup() }
        .onChange(of: school.status) { _, new in if !new.isEmpty { announce(new) } }
    }
}

struct SharingSetup: View {
    @Environment(\.dismiss) private var dismiss
    @EnvironmentObject private var school: SchoolAI
    @EnvironmentObject private var settings: Preferences
    @State private var choice = SharingMode.auto
    var body: some View {
        ScrollView {
            VStack(alignment: .leading, spacing: 14) {
                Text("やさしいQ&Aへの登録").font(settings.font(2, bold: true)).accessibilityAddTraits(.isHeader)
                Text(audience)
                Text("学校のAIでは、役立つ疑問を会話から選んでQ&Aにまとめます。個人のChatGPTでは、あなたが選んだやり取りだけで候補を作り、毎回、全文を確認してから登録します。")
                Picker("登録方法", selection: $choice) {
                    ForEach(SharingMode.allCases, id: \.self) { Text($0.title).tag($0) }
                }.pickerStyle(.radioGroup)
                Text("「登録しない」を選んでもAIに質問できます。登録方法は設定から変更できます。")
                if !school.status.isEmpty { Text(school.status) }
                HStack {
                    Button("あとで") { dismiss() }.keyboardShortcut(.cancelAction)
                    Button("この設定で使う") {
                        Task {
                            await school.saveMode(choice)
                            if school.profile?.mode == choice { dismiss() }
                        }
                    }.keyboardShortcut(.defaultAction)
                }.disabled(school.savingMode)
            }.frame(maxWidth: .infinity, alignment: .leading).padding(20)
        }.frame(minWidth: 420, idealWidth: 480, minHeight: 340, idealHeight: 450)
        .font(settings.font(-2)).lineSpacing(settings.spacing)
        .onAppear { choice = school.profile?.mode ?? .auto }
    }
}

struct SchoolModelControl: View {
    @EnvironmentObject private var school: SchoolAI
    @State private var expanded = false
    var body: some View {
        DisclosureGroup(isExpanded: $expanded) {
            Picker("回答モデル", selection: Binding(get: { school.model }, set: school.selectModel)) {
                ForEach(school.profile?.models ?? []) { model in Text(verbatim: model.id).tag(model.id) }
            }
            Picker("エフォート", selection: $school.effort) {
                ForEach(school.profile?.models.first(where: { $0.id == school.model })?.efforts ?? [], id: \.self) {
                    Text($0 == "auto" ? "自動" : $0).tag($0)
                }
            }
        } label: { Text("モデルとエフォート　" + school.model) }
        .disclosureGroupStyle(FullWidthDisclosureStyle()).disabled(school.answeringProblem != nil)
    }
}

struct TurnSharingView: View {
    let turn: ChatTurn
    let serial: String
    let context: String
    let personal: Bool
    @EnvironmentObject private var school: SchoolAI
    @State private var reviewing = false
    @State private var working = false
    @State private var error = ""

    var body: some View {
        VStack(alignment: .leading, spacing: 7) {
            switch school.sharing[turn.id] {
            case .some(.none): Text("このやり取りからのQ&A登録はありません。")
            case .working: ProgressView("Q&A候補を作成中").controlSize(.small)
            case .failed(let reason):
                Text(reason)
                Button("Q&A候補の作成を再試行") { makeCandidate() }
            case .pending(let item):
                Text("やさしいQ&Aへの登録候補").bold().accessibilityAddTraits(.isHeader)
                Text(audience)
                QAContent(item: item)
                HStack {
                    Button("この内容で登録する") { decide(item, "approve") }
                    Button("見送る") { decide(item, "dismiss") }
                }.disabled(working)
            case .published(let item):
                Text("やさしいQ&Aに登録しました。")
                DisclosureGroup("登録内容を見る", isExpanded: $reviewing) { QAContent(item: item) }
                    .disclosureGroupStyle(FullWidthDisclosureStyle())
            case nil:
                if personal, school.personalShareable.contains(turn.id) {
                    Button("このやり取りを学校のAIに送り、Q&A候補を作る") { makeCandidate() }
                    Text("送るのはこの問題と、この1往復の質問・回答です。候補の全文を確認して承認したときだけ登録します。")
                }
            }
            if !error.isEmpty { Text(error) }
        }
    }

    private func makeCandidate() {
        Task {
            await school.makeCandidate(turn, serial: serial, context: context, personal: personal)
            if case .pending = school.sharing[turn.id] { announce("やさしいQ&Aの登録候補があります。") }
            if case .published = school.sharing[turn.id] { announce("やさしいQ&Aに登録しました。") }
        }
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

private struct QAContent: View {
    let item: StudyQA
    var body: some View {
        VStack(alignment: .leading, spacing: 5) {
            Text(verbatim: item.question).bold().textSelection(.enabled).accessibilityAddTraits(.isHeader)
            Text(verbatim: item.answer).textSelection(.enabled)
        }
    }
}

struct PublicStudyQA: View {
    let serial: String
    @EnvironmentObject private var school: SchoolAI
    @State private var expanded = false
    @State private var items = [StudyQA]()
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
                } else if !loaded {
                    ProgressView("Q&Aを読み込み中")
                } else if items.isEmpty {
                    Text("この問題にはまだQ&Aがありません。")
                }
                ForEach(items) { item in
                    QAContent(item: item)
                    if item.can_withdraw == true || item.mine == true, school.currentAccount != nil {
                        Button("このQ&Aを取り下げる") { withdrawing = item }.disabled(isWithdrawing)
                    }
                }
            }.padding(.vertical, 8)
        } label: { Text("やさしいQ&A") }
        .disclosureGroupStyle(FullWidthDisclosureStyle())
        .task(id: "\(expanded)-\(serial)-\(school.currentAccount ?? "")-\(school.publicRevision)-\(retry)") {
            guard expanded else { return }
            loaded = false
            items = []
            error = ""
            do {
                let next = try await school.publicQA(serial)
                try Task.checkCancellation()
                items = next
                loaded = true
            } catch { if !Task.isCancelled { self.error = error.localizedDescription } }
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
