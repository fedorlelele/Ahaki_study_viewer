import AppKit
import ASVChat
import ASVUpdate
import SwiftUI

@main
@MainActor struct ASVMacApp: App {
    @StateObject private var study = StudySession()
    @StateObject private var settings = Preferences()
    @StateObject private var speech = Narrator()
    @StateObject private var personal: PersonalChatScope
    @StateObject private var school: SchoolAI
    @StateObject private var updates = UpdateController()

    init() {
        let school = SchoolAI()
        _school = StateObject(wrappedValue: school)
        _personal = StateObject(wrappedValue: PersonalChatScope(school: school))
    }

    var body: some Scene {
        Window("Ahaki Study Viewer", id: "study") {
            StudyWindow().environmentObject(study).environmentObject(settings).environmentObject(speech).environmentObject(personal.chat).environmentObject(school)
                .task { await school.restore() }
                .sheet(item: $school.setupSource) { source in
                    SharingSetup(source: source, school: school, settings: settings)
                }
                .environment(\.strongStudyBorders, settings.strongBorders)
                .frame(minWidth: 680, minHeight: 440)
        }
        .defaultSize(width: 1080, height: 740)
        .commands {
            CommandGroup(after: .appInfo) {
                Button("アップデートを確認…", action: updates.checkForUpdates)
                    .disabled(!updates.canCheckForUpdates)
            }
            StudyCommands(settings: settings)
        }
        Settings {
            PreferencesView().environmentObject(study).environmentObject(settings).environmentObject(personal.chat).environmentObject(school).environmentObject(speech)
                .environment(\.strongStudyBorders, settings.strongBorders)
        }
    }
}

private struct StudyCommands: Commands {
    @ObservedObject var settings: Preferences
    @FocusedValue(\.studyCommands) private var context

    var body: some Commands {
        CommandGroup(after: .toolbar) {
            ForEach(StudyAction.allCases.filter(\.isTextSizeAction)) { action in
                let larger = action == .largerText
                command(action, enabled: settings.canResizeText(larger: larger)) {
                    settings.resizeText(larger: larger)
                    announce("文字サイズ \(Int(settings.size))ポイント")
                }
            }
        }
        CommandGroup(after: .help) {
            Button("フィードバックを送る…") { context?.feedback() }.disabled(context == nil)
        }
        CommandMenu("学習") {
            ForEach(StudyAction.allCases.filter { !$0.isTextSizeAction }) { action in
                if [.previous, .choice1, .retry, .read, .ask].contains(action) { Divider() }
                command(action, enabled: context?.available(action) == true) { context?.run(action) }
            }
        }
    }

    @ViewBuilder
    private func command(_ action: StudyAction, enabled: Bool, perform: @escaping () -> Void) -> some View {
        let button = Button(action.title, action: perform).disabled(!enabled)
        let chord = settings.chord(action)
        if settings.shortcutsEnabled, let char = chord.key.first {
            button.keyboardShortcut(KeyEquivalent(char), modifiers: chord.modifier.flags)
        } else { button }
    }
}
