import SwiftUI

struct FullWidthDisclosureStyle: DisclosureGroupStyle {
    func makeBody(configuration: Configuration) -> some View {
        VStack(alignment: .leading, spacing: 6) {
            Button {
                configuration.isExpanded.toggle()
            } label: {
                HStack(spacing: 8) {
                    Image(systemName: configuration.isExpanded ? "chevron.down" : "chevron.forward")
                        .imageScale(.small).accessibilityHidden(true)
                    configuration.label
                        .lineLimit(nil)
                        .multilineTextAlignment(.leading)
                        .fixedSize(horizontal: false, vertical: true)
                }
                .padding(.horizontal, 8)
                .padding(.vertical, 4)
                .frame(maxWidth: .infinity, minHeight: 28, alignment: .leading)
                .contentShape(Rectangle())
            }
            .buttonStyle(StudyRowButtonStyle())
            .accessibilityValue(configuration.isExpanded ? Text("展開中") : Text("折りたたみ中"))

            if configuration.isExpanded { configuration.content }
        }
    }
}

struct StudyRowButtonStyle: ButtonStyle {
    @Environment(\.isFocused) private var focused
    func makeBody(configuration: Configuration) -> some View {
        configuration.label
            .background(configuration.isPressed ? Color.accentColor.opacity(0.18) : Color(nsColor: .controlBackgroundColor),
                        in: RoundedRectangle(cornerRadius: 8))
            .overlay(RoundedRectangle(cornerRadius: 8).strokeBorder(focused ? Color.accentColor : .secondary.opacity(0.6),
                                                                  lineWidth: focused ? 3 : 1).allowsHitTesting(false))
            .studyBoundary(radius: 8, focused: focused)
    }
}

private struct StrongStudyBorders: EnvironmentKey {
    static let defaultValue = false
}

extension EnvironmentValues {
    var strongStudyBorders: Bool {
        get { self[StrongStudyBorders.self] }
        set { self[StrongStudyBorders.self] = newValue }
    }
}

private struct StudyBoundary: ViewModifier {
    @Environment(\.strongStudyBorders) private var enabled
    let radius: CGFloat
    let inset: CGFloat
    let focused: Bool

    func body(content: Content) -> some View {
        content.padding(enabled ? inset : 0).overlay {
            if enabled {
                RoundedRectangle(cornerRadius: radius)
                    .strokeBorder(focused ? Color.accentColor : Color.primary.opacity(0.8), lineWidth: focused ? 3 : 2)
                    .allowsHitTesting(false)
                    .accessibilityHidden(true)
            }
        }
    }
}

extension View {
    func studyBoundary(radius: CGFloat = 5, inset: CGFloat = 0, focused: Bool = false) -> some View {
        modifier(StudyBoundary(radius: radius, inset: inset, focused: focused))
    }
}
