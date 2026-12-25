import SwiftUI
import XCTest
@testable import ASVData
@testable import ASVMac

final class FeedbackTests: XCTestCase {
    @MainActor func testSheetLayoutAtNormalAndLargeText() throws {
        _ = NSApplication.shared
        let suite = "test.asv.feedback." + UUID().uuidString
        let defaults = try XCTUnwrap(UserDefaults(suiteName: suite))
        defer { defaults.removePersistentDomain(forName: suite) }
        let settings = Preferences(defaults: defaults)
        let school = SchoolAI(service: nil, load: { nil }, save: { _ in })
        let model = StudySession(directory: FileManager.default.temporaryDirectory.appendingPathComponent(suite))
        for (serial,size) in [("",20.0),("A01-001",40.0)] {
            settings.size = size
            let view = FeedbackSheet(serial: serial).environmentObject(settings)
                .environmentObject(model).environmentObject(school)
            let host = NSHostingView(rootView: view)
            host.frame = NSRect(x: 0, y: 0, width: 540, height: 530)
            host.layoutSubtreeIfNeeded()
            XCTAssertEqual(host.fittingSize.width, 540, accuracy: 1)
            XCTAssertEqual(host.fittingSize.height, 530, accuracy: 1)
        }
    }

    func testContextAndSerialValidation() throws {
        let bank = try QuestionBank.load(data: Data("""
        {"manifest":{"generated_at":"2026-12-25","total":1},"questions":[
        {"serial":"A01-001","exam_type":"試験","exam_session":1,"subject":"科目","stem":"問","choices":["甲"],"answer_index":1}]}
        """.utf8))
        var draft = FeedbackDraft(serial: "")
        XCTAssertEqual(draft.category, "request")
        XCTAssertNotNil(draft.validationError(in: bank))
        draft.message = "  改善案  "
        XCTAssertNil(draft.validationError(in: bank))
        draft.category = "tag"
        XCTAssertNotNil(draft.validationError(in: bank))
        draft.tag = "神経"
        XCTAssertNil(draft.validationError(in: bank))
        draft.category = "explanation"
        XCTAssertNotNil(draft.validationError(in: bank))
        draft.serial = "Ａ０１００１"
        XCTAssertEqual(draft.normalizedSerial, "A01-001")
        XCTAssertNil(draft.validationError(in: bank))
        XCTAssertNil(draft.payload(id: UUID())["tag"])
        draft.serial = "A01-002"
        XCTAssertNotNil(draft.validationError(in: bank))
        draft.serial = "a01-001"
        draft.message = String(repeating: "あ", count: 2001)
        XCTAssertNotNil(draft.validationError(in: bank))
    }

    @MainActor func testGuestAndSignedInReceipts() async throws {
        for signedIn in [false,true] {
            let url = URL(string:"https://asv.invalid")!
            let id = UUID()
            let service = StudyWebService(pages:url, database:url, publishableKey:"public", rules:url, aiWorker:url) { request in
                XCTAssertEqual(request.url?.absoluteString, "https://asv.invalid/feedback")
                XCTAssertEqual(request.httpMethod,"POST")
                XCTAssertEqual(request.value(forHTTPHeaderField:"Authorization"), signedIn ? "Bearer mock-access" : nil)
                XCTAssertNil(request.value(forHTTPHeaderField: "X-ASV-Personal-Key"))
                let data = try XCTUnwrap(request.httpBody)
                let payload = try XCTUnwrap(try JSONSerialization.jsonObject(with: data) as? [String:Any])
                XCTAssertEqual(Set(payload.keys),["request_id","serial","source","category","message"])
                XCTAssertEqual(payload["category"] as? String,"question")
                XCTAssertEqual(payload["request_id"] as? String,id.uuidString.lowercased())
                XCTAssertEqual(payload["source"] as? String,"mac")
                XCTAssertEqual(payload["message"] as? String,"修正してください")
                let response = HTTPURLResponse(url:url, statusCode:200, httpVersion:nil, headerFields:nil)!
                return (Data(#"{"ok":true,"id":21}"#.utf8),response)
            }
            let school = SchoolAI(service:service,load:{
                signedIn ? SchoolSession(userID:"test",email:"test@example.invalid",access:"mock-access",refresh:"mock-refresh",expires:Date().addingTimeInterval(3600)) : nil
            },save:{_ in XCTFail("Unexpected session write")})
            var draft = FeedbackDraft(serial:"A01-001")
            draft.message = " 修正してください "
            let receipt = try await school.submitFeedback(draft,id:id)
            XCTAssertEqual(receipt,21)
        }
    }

    @MainActor func testNoSuccessOnRejectedRequestOrMissingReceipt() async throws {
        for code in [200,403,429,503] {
            let url = URL(string:"https://asv.invalid")!
            let service = StudyWebService(pages:url, database:url, publishableKey:"public", rules:url, aiWorker:url) { _ in
                (Data(#"{"ok":true}"#.utf8),HTTPURLResponse(url:url,statusCode:code,httpVersion:nil,headerFields:nil)!)
            }
            let school = SchoolAI(service:service,load:{nil},save:{_ in})
            var draft = FeedbackDraft(serial:"")
            draft.message = "要望"
            do {
                _ = try await school.submitFeedback(draft,id:UUID())
                XCTFail("No receipt")
            } catch { XCTAssertFalse(error.localizedDescription.isEmpty) }
        }
    }
}
