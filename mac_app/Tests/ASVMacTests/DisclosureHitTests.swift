import AppKit
import PDFKit
import SwiftUI
import XCTest
@testable import ASVMac

final class DisclosureHitTests: XCTestCase {
    @MainActor func testQARendersItsOriginThenQuestionThenAnswer() throws {
        _ = NSApplication.shared
        let item = StudyQA(id: "example", question: "例の設問", answer: "例の解答", source: "shared", mine: nil, can_withdraw: nil)
        let view = QAContent(item: item).frame(width: 340).environment(\.strongStudyBorders, true)
        let host = NSHostingView(rootView: view)
        let window = NSWindow(contentRect: NSRect(x: 0, y: 0, width: 340, height: 240), styleMask: [.borderless], backing: .buffered, defer: false)
        window.contentView = host
        window.orderBack(nil)
        defer { window.orderOut(nil) }
        host.layoutSubtreeIfNeeded()
        window.displayIfNeeded()
        let pdf = try XCTUnwrap(PDFDocument(data: host.dataWithPDF(inside: host.bounds)))
        let announcement = try XCTUnwrap(pdf.string)
        var remaining = announcement[...]
        for label in ["利用者の質問から生成", "質問", "例の設問", "回答", "例の解答"] {
            let range = try XCTUnwrap(remaining.range(of: label), "読み上げ要素: " + announcement)
            remaining = remaining[range.upperBound...]
        }
    }

    @MainActor func testClickingTheDisclosureIndicatorLabelAndTrailingSpace() throws {
        _ = NSApplication.shared
        var expanded = false
        let binding = Binding(get: { expanded }, set: { expanded = $0 })
        let view = DisclosureGroup("絞り込み", isExpanded: binding) {
            Text("フィルタ")
        }
        .disclosureGroupStyle(FullWidthDisclosureStyle())
        .environment(\.strongStudyBorders, true)
        .frame(width: 300, height: 120, alignment: .topLeading)

        let window = NSWindow(contentRect: NSRect(x: 0, y: 0, width: 300, height: 120),
                              styleMask: [.borderless], backing: .buffered, defer: false)
        window.contentView = NSHostingView(rootView: view)
        window.orderBack(nil)
        defer { window.orderOut(nil) }
        window.contentView?.layoutSubtreeIfNeeded()

        for x in [CGFloat(12), 48, 290] {
            let wasExpanded = expanded
            let point = NSPoint(x: x, y: 106)
            // Route real mouse events to this test window without moving the system pointer.
            func event(_ type: NSEvent.EventType) throws -> NSEvent {
                try XCTUnwrap(NSEvent.mouseEvent(with: type, location: point, modifierFlags: [],
                                                 timestamp: ProcessInfo.processInfo.systemUptime,
                                                 windowNumber: window.windowNumber, context: nil,
                                                 eventNumber: 0, clickCount: 1, pressure: 1))
            }
            NSApp.postEvent(try event(.leftMouseUp), atStart: true)
            window.sendEvent(try event(.leftMouseDown))
            if let up = NSApp.nextEvent(matching: .leftMouseUp, until: .distantPast,
                                        inMode: .default, dequeue: true) {
                window.sendEvent(up)
            }
            XCTAssertEqual(expanded, !wasExpanded, "クリック位置 x=\(x)")
        }
    }
}
