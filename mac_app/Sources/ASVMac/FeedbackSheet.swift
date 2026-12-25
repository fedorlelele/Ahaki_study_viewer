import ASVData
import SwiftUI

struct FeedbackTarget: Identifiable {
    let id = UUID()
    let serial: String
}

struct FeedbackDraft: Equatable {
    static let categories = [
        ("request","機能の要望・改善案"), ("bug","不具合・使いにくさ"), ("question","問題文・症例文・選択肢"),
        ("answer","正答"), ("explanation","解説"), ("deep_dive","深掘り解説"), ("tag","タグ・タグ辞書"),
        ("subtopic","小項目"), ("materials","Q&A・練習問題・川柳"), ("other","その他")
    ]
    var category: String
    var serial: String
    var tag = ""
    var message = ""

    init(serial: String) {
        self.serial = serial
        category = serial.isEmpty ? "request" : "question"
    }
    var needsSerial: Bool {
        ["question","answer","explanation","deep_dive","subtopic"].contains(category)
    }
    var normalizedSerial: String {
        let text = serial.precomposedStringWithCompatibilityMapping.trimmingCharacters(in: .whitespacesAndNewlines).uppercased()
        return text.replacingOccurrences(of: "^([AB][0-9]{2})([0-9]{3})$", with: "$1-$2", options: .regularExpression)
    }
    var tagName: String { category == "tag" ? tag.trimmingCharacters(in: .whitespacesAndNewlines) : "" }
    var content: String { message.trimmingCharacters(in: .whitespacesAndNewlines) }
    func validationError(in bank: QuestionBank?) -> String? {
        let id = normalizedSerial
        if needsSerial && id.isEmpty { return "対象の問題番号を入力してください。" }
        if !id.isEmpty && (id.range(of: "^[AB][0-9]{2}-[0-9]{3}$", options: .regularExpression) == nil ||
             bank?.questions.contains(where: { $0.id == id }) == false) { return "問題番号を確認してください。例　A01-001" }
        if category == "tag" && id.isEmpty && tagName.isEmpty { return "問題番号かタグ名を入力してください。" }
        if tagName.utf16.count > 100 { return "タグ名は100文字以内で入力してください。" }
        if content.isEmpty || content.utf16.count > 2000 { return "内容を1〜2,000文字で入力してください。" }
        return nil
    }

    func payload(id: UUID) -> [String: Any] {
        var fields: [String: Any] = ["source":"mac", "request_id":id.uuidString.lowercased(),
                                     "category":category, "message":content]
        if !normalizedSerial.isEmpty { fields["serial"] = normalizedSerial }
        if !tagName.isEmpty { fields["tag"] = tagName }
        return fields
    }
}

struct FeedbackSheet: View {
    @Environment(\.dismiss) private var dismiss
    @EnvironmentObject private var settings: Preferences
    @EnvironmentObject private var school: SchoolAI
    @EnvironmentObject private var model: StudySession
    @State private var draft: FeedbackDraft
    @State private var lastDraft: FeedbackDraft?
    @State private var requestID = UUID()
    @State private var sending = false
    @State private var status = ""
    @State private var sent = false
    @AccessibilityFocusState private var statusFocused: Bool

    init(serial: String) { _draft = State(initialValue: FeedbackDraft(serial: serial)) }

    private var serialLabel: String {
        if draft.needsSerial { return "問題番号（必須）" }
        if draft.category == "tag" { return "問題番号（番号かタグ名のどちらかは必須）" }
        return "問題番号（任意）"
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 14) {
            Text("フィードバックを送る").font(settings.font(1, bold: true)).accessibilityAddTraits(.isHeader)
            if !sent {
                ScrollView {
                    VStack(alignment: .leading, spacing: 14) {
                        Picker("カテゴリー", selection: $draft.category) {
                            ForEach(FeedbackDraft.categories, id: \.0) { entry in Text(entry.1).tag(entry.0) }
                        }
                        Text(serialLabel)
                        TextField("例　A01-001", text: $draft.serial).accessibilityLabel(serialLabel)
                        if draft.category == "tag" {
                            Text("タグ名")
                            TextField("タグ名", text: $draft.tag)
                        }
                        Text("内容（必須）")
                        TextEditor(text: $draft.message).frame(minHeight: 120)
                            .overlay(RoundedRectangle(cornerRadius: 5).stroke(.secondary).allowsHitTesting(false))
                            .accessibilityLabel("内容（必須・2,000文字以内）")
                        Text("\(draft.message.utf16.count) / 2,000").font(settings.font(-5))
                        Text("Mac版から管理者に届きます。氏名やメールアドレスなどの個人情報は書かないでください。")
                            .font(settings.font(-4)).fixedSize(horizontal: false, vertical: true)
                    }.padding(5).disabled(sending)
                }
            }
            if !status.isEmpty {
                Text(status).fixedSize(horizontal: false, vertical: true)
                    .accessibilityFocused($statusFocused).textSelection(.enabled)
            }
            HStack {
                Spacer()
                Button(sent ? "閉じる" : "キャンセル") { dismiss() }.keyboardShortcut(.cancelAction)
                if !sent {
                    Button("送信する") { submit() }.buttonStyle(.borderedProminent)
                }
            }.disabled(sending)
        }
        .font(settings.font(-3)).padding(22).frame(width: 540, height: sent ? max(240, settings.size * 9) : 530)
        .interactiveDismissDisabled(sending)
    }

    private func submit() {
        guard !sending && !sent else { return }
        if let problem = draft.validationError(in: model.bank) {
            status = problem
            announce(problem)
            return
        }
        draft.serial = draft.normalizedSerial
        draft.message = draft.content
        draft.tag = draft.tagName
        if lastDraft != draft {
            requestID = UUID()
            lastDraft = draft
        }
        sending = true
        status = "送信しています…"
        Task { @MainActor in
            do {
                let number = try await school.submitFeedback(draft, id: requestID)
                sent = true
                status = "送信しました。受付番号 \(number)。ご協力ありがとうございます。"
            } catch {
                let hint = (error as? LocalizedError)?.errorDescription ?? "通信状態を確認して、もう一度送信してください。"
                status = "受付を確認できませんでした。\(hint) 入力内容を残しています。"
            }
            sending = false
            statusFocused = true
            announce(status)
        }
    }
}
