import ASVData
import SwiftUI

struct SubjectBrowseOption: Identifiable {
    let id: String
    let label: String
}

enum SubjectBrowseStep: Equatable {
    case subjects
    case subtopics(String)
    case exams(String, String?)

    var title: String {
        switch self {
        case .subjects: return "教科を選ぶ"
        case .subtopics: return "小項目を選ぶ"
        case .exams: return "試験を選ぶ"
        }
    }

    var path: String? {
        switch self {
        case .subjects: return nil
        case .subtopics(let subject): return subject
        case .exams(let subject, let subtopic): return subject + " › " + (subtopic ?? "すべての小項目")
        }
    }

    func options(in bank: QuestionBank) -> [SubjectBrowseOption] {
        switch self {
        case .subjects:
            return bank.subjects.map { SubjectBrowseOption(id: $0, label: $0) }
        case .subtopics(let subject):
            return [SubjectBrowseOption(id: "", label: "すべての小項目")] +
                bank.subtopics(for: subject).map { SubjectBrowseOption(id: $0, label: $0) }
        case .exams(let subject, let subtopic):
            let matching = bank.search("", subject: subject, subtopic: subtopic)
            let counts = matching.reduce(into: [String: Int]()) { $0[$1.examType, default: 0] += 1 }
            guard !matching.isEmpty else { return [] }
            let exams = bank.examTypes.compactMap { exam -> SubjectBrowseOption? in
                guard let count = counts[exam] else { return nil }
                let label: String
                switch exam {
                case "あん摩マッサージ指圧師": label = "あん摩（あん摩マッサージ指圧師）"
                case "はり師・きゆう師", "はり師・きゅう師": label = "鍼灸（はり師・きゅう師）"
                default: label = exam
                }
                return SubjectBrowseOption(id: exam, label: "\(label)　\(count)問")
            }
            if exams.count == 1 { return exams }
            return [SubjectBrowseOption(id: "", label: "すべての試験（\(matching.count)問）")] + exams
        }
    }
}

struct SubjectBrowser: View {
    @EnvironmentObject private var settings: Preferences
    @Environment(\.dismiss) private var dismiss
    @FocusState private var listFocused: Bool
    @AccessibilityFocusState private var listAccessibilityFocused: Bool
    @State private var step = SubjectBrowseStep.subjects
    @State private var selection: String?
    @State private var opening = false

    let bank: QuestionBank
    let open: (String, String?, String?) async -> Void

    var body: some View {
        let options = step.options(in: bank)
        VStack(alignment: .leading, spacing: 12) {
            Text(step.title).font(settings.font(3, bold: true)).accessibilityAddTraits(.isHeader)
            if let path = step.path {
                Text(path).font(settings.font(-3)).foregroundStyle(.secondary)
            }
            List(options, selection: $selection) { option in
                Text(option.label).font(settings.font()).padding(.vertical, 3).tag(option.id)
            }
            .studyBoundary()
            .accessibilityLabel(step.title)
            .focused($listFocused)
            .accessibilityFocused($listAccessibilityFocused)
            .contextMenu(forSelectionType: String.self) { _ in } primaryAction: { ids in
                if let id = ids.first { advance(id) }
            }
            HStack {
                Button("キャンセル") { dismiss() }.keyboardShortcut(.cancelAction)
                Spacer()
                if step != .subjects { Button("戻る", action: back) }
                Button {
                    if let selection { advance(selection) }
                } label: {
                    if case .exams = step { Text("問題を開く") } else { Text("次へ") }
                }
                .keyboardShortcut(.defaultAction)
                .disabled(!options.contains { $0.id == selection })
            }
            .font(settings.font(-4))
        }
        .padding(18)
        .frame(minWidth: 420, idealWidth: 490, minHeight: 320, idealHeight: 440)
        .disabled(opening)
        .task(id: step) {
            if !options.contains(where: { $0.id == selection }) { selection = options.first?.id }
            listFocused = true
            listAccessibilityFocused = true
        }
    }

    private func advance(_ id: String) {
        guard !opening else { return }
        switch step {
        case .subjects:
            selection = ""
            step = .subtopics(id)
        case .subtopics(let subject):
            selection = ""
            step = .exams(subject, id.isEmpty ? nil : id)
        case .exams(let subject, let subtopic):
            opening = true
            Task { @MainActor in
                await open(subject, subtopic, id.isEmpty ? nil : id)
                dismiss()
            }
        }
    }

    private func back() {
        switch step {
        case .subjects: break
        case .subtopics(let subject):
            selection = subject
            step = .subjects
        case .exams(let subject, let subtopic):
            selection = subtopic ?? ""
            step = .subtopics(subject)
        }
    }
}
