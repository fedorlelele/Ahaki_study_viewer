import ASVData
import AppKit
import PDFKit
import SwiftUI
import XCTest
@testable import ASVMac

final class DisclosureHitTests: XCTestCase {
    @MainActor func testQARendersItsOriginThenQuestionThenAnswer() throws {
        _ = NSApplication.shared
        let item = StudyQA(id: "example", question: "例の設問", answer: "例の解答", source: "shared", mine: nil, can_withdraw: nil)
        let settings = Preferences()
        let view = QAContent(item: item).font(settings.font()).frame(width: 340)
            .environmentObject(settings).environment(\.strongStudyBorders, true)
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
        for label in ["利用者の質問", "質問", "例の設問", "回答", "例の解答"] {
            let range = try XCTUnwrap(remaining.range(of: label), "読み上げ要素: " + announcement)
            remaining = remaining[range.upperBound...]
        }
    }

    @MainActor func testQALabelSizeAndAdjacentDeepDiveButtonsAtLargeText() throws {
        _ = NSApplication.shared
        let suite = "test.asv.qa.layout." + UUID().uuidString
        let defaults = try XCTUnwrap(UserDefaults(suiteName: suite))
        defer { defaults.removePersistentDomain(forName: suite) }
        let settings = Preferences(defaults: defaults)
        settings.size = 40
        let problem = try JSONDecoder().decode(ExamQuestion.self, from: Data("""
        {"serial":"A01-001","exam_type":"試験","exam_session":1,"subject":"科目","stem":"問","choices":["甲"],"answer_index":1}
        """.utf8))
        let item = StudyQA(id: "qa", question: "設問本文", answer: "解答本文", source: "existing", mine: nil, can_withdraw: nil)
        let view = VStack {
            QuestionSupplements(problem: problem)
            QAContent(item: item, collection: .beginner)
        }.frame(width: 520).font(settings.font()).environmentObject(settings)
        let host = NSHostingView(rootView: view)
        let window = NSWindow(contentRect: NSRect(x: 0, y: 0, width: 520, height: 430),
                              styleMask: [.borderless], backing: .buffered, defer: false)
        window.contentView = host
        window.orderBack(nil)
        defer { window.orderOut(nil) }
        host.layoutSubtreeIfNeeded()
        let pdf = try XCTUnwrap(PDFDocument(data: host.dataWithPDF(inside: host.bounds)))
        let page = try XCTUnwrap(pdf.page(at: 0))
        func rect(_ label: String) throws -> CGRect {
            try XCTUnwrap(pdf.findString(label, withOptions: []).first, label).bounds(for: page)
        }
        let qa = try rect("みんなのQ&A"), deepDive = try rect("深掘り解説")
        XCTAssertEqual(qa.midY, deepDive.midY, accuracy: 3)
        XCTAssertLessThan(qa.maxX, deepDive.minX)
        func pointSize(_ label: String) throws -> CGFloat {
            let selection = try XCTUnwrap(pdf.findString(label, withOptions: []).first, label)
            let font = try XCTUnwrap(selection.attributedString?.attribute(.font, at: 0, effectiveRange: nil) as? NSFont)
            return font.pointSize
        }
        XCTAssertLessThan(try pointSize("事前生成"), try pointSize("設問本文") * 0.8)
        XCTAssertLessThan(try pointSize("回答"), try pointSize("解答本文") * 0.85)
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
