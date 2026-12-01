import Foundation
import XCTest
import ASVData
@testable import ASVMac

final class QuestionBankTests: XCTestCase {
    private func row(_ serial: String = "A01-001") -> [String: Any] {
        ["serial": serial, "exam_type": "あん摩マッサージ指圧師", "exam_session": 1,
         "subject": "生理学", "case_text": "安静時", "stem": "該当するものを選べ。",
         "choices": ["心拍数", "呼吸数", "体温", "血圧"], "answer_index": 2,
         "tags": ["呼吸"], "subtopics": ["循環"]]
    }

    private func snapshot(_ rows: [[String: Any]], total: Int? = nil) throws -> Data {
        let payload: [String: Any] = [
            "manifest": ["total": total ?? rows.count, "generated_at": "2026-01-01"],
            "questions": rows,
        ]
        return try JSONSerialization.data(withJSONObject: payload)
    }

    private func load(_ rows: [[String: Any]], total: Int? = nil) throws -> QuestionBank {
        try QuestionBank.load(data: snapshot(rows, total: total))
    }

    func testNormalBookletAndMultipleAcceptedAnswers() throws {
        var question = row()
        question["answer_variants"] = ["default": [1, 3], "braille": [2, 4]]
        question["answer_notes"] = ["点字冊子は２と４", "複数正答"]
        let result = try XCTUnwrap(load([question]).questions.first)
        XCTAssertEqual(result.answerLabel, "1・3")
        XCTAssertEqual(result.answerNote, "複数正答")
        XCTAssertTrue(result.isCorrect(1))
        XCTAssertTrue(result.isCorrect(3))
        XCTAssertFalse(result.isCorrect(2))
        XCTAssertFalse(result.isCorrect(4))
    }

    func testExplicitNoAnswerGradesEveryValidChoiceCorrect() throws {
        var question = row()
        question.removeValue(forKey: "answer_index")
        question["answer_none"] = true
        let result = try XCTUnwrap(load([question]).questions.first)
        for number in 1...4 {
            XCTAssertTrue(result.isCorrect(number))
            XCTAssertTrue(result.feedback(for: number).hasPrefix("正解"))
        }
        XCTAssertFalse(result.isCorrect(0))
        XCTAssertFalse(result.isCorrect(5))
        question["answer_none"] = false
        XCTAssertThrowsError(try load([question]))
        question["answer_index"] = 5
        XCTAssertThrowsError(try load([question]))
    }

    func testFilterAndSearchFullwidthSerialTagsAndCaseText() throws {
        let first = row()
        var second = row("B02-003")
        second["exam_type"] = "はり師・きゆう師"
        second["exam_session"] = 2
        second["subject"] = "解剖学"
        second["tags"] = ["呼吸器"]
        let bank = try load([first, second])
        XCTAssertEqual(bank.search("Ａ０１００１、B2-3").map(\.id), ["A01-001", "B02-003"])
        XCTAssertEqual(bank.search("#呼吸 安静時 呼吸数").map(\.id), ["A01-001"])
        XCTAssertEqual(bank.search("循環", subject: "解剖学", examType: "はり師・きゆう師", session: 2).map(\.id), ["B02-003"])
        XCTAssertTrue(bank.search("", subject: "解剖学", session: 1).isEmpty)
        XCTAssertEqual(bank.questions.first?.answerIndices, [2])
    }

    func testIncompleteAndDuplicateSnapshotsAreRejected() {
        XCTAssertThrowsError(try load([row()], total: 2))
        XCTAssertThrowsError(try load([row(), row()]))
    }

    func testSubtopicsAndSharedURLsUseTheLocalBank() throws {
        var first = row()
        first["subtopics"] = ["体温", "循環", "循環"]
        var second = row("B02-003")
        second["subject"] = "解剖学"
        second["subtopics"] = ["循環器系"]
        var third = row("A09-001")
        third["subject"] = "その他"
        third.removeValue(forKey: "subtopics")
        let bank = try load([first, second, third])
        XCTAssertEqual(Set(bank.subtopics(for: nil)), ["体温", "循環", "循環器系"])
        XCTAssertEqual(bank.subtopics(for: "生理学"), ["体温", "循環"])
        XCTAssertEqual(bank.subtopics(for: "その他"), [])
        XCTAssertEqual(bank.search("", subtopic: "循環").map(\.id), ["A01-001"])
        XCTAssertTrue(bank.search("該当", subject: "解剖学", subtopic: "循環").isEmpty)
        XCTAssertEqual(bank.search("b2-3,A01-001").map(\.id), ["A01-001", "B02-003"])

        let url = "https://fedorlelele.github.io/Ahaki_study_viewer/web_app/?q="
        let shared = url + "b2-3%2C+A99-999%2C+B02-003%2C+A01-001\\&rseed=1"
        XCTAssertEqual(bank.search(shared).map(\.id), ["B02-003", "A01-001"])
        XCTAssertEqual(bank.search(shared, subtopic: "循環").map(\.id), ["A01-001"])
        XCTAssertTrue(bank.search(url + "A99-999").isEmpty)
        XCTAssertTrue(bank.search(url + "呼吸,A01-001").isEmpty)
        XCTAssertTrue(bank.search("https://example.org/?q=B02-003,A01-001").isEmpty)
    }

    @MainActor func testSubjectBrowserBuildsScopedListsAndOpensFirstMatchingQuestion() async throws {
        let massageExam = "あん摩マッサージ指圧師", acupunctureExam = "はり師・きゆう師"
        var acupuncture = row("B01-001")
        acupuncture["exam_type"] = acupunctureExam
        acupuncture["subtopics"] = ["体温", "循環"]
        var unclassified = row("A02-001")
        unclassified["subject"] = "解剖学"
        unclassified.removeValue(forKey: "subtopics")
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: directory) }
        try snapshot([row(), acupuncture, row("A01-002"), unclassified]).write(to: directory.appendingPathComponent("questions.json"))
        let model = StudySession(directory: directory)
        await model.load()
        let bank = try XCTUnwrap(model.bank)
        XCTAssertEqual(SubjectBrowseStep.subjects.options(in: bank).map(\.id), ["生理学", "解剖学"])
        XCTAssertEqual(SubjectBrowseStep.subtopics("生理学").options(in: bank).map(\.id), ["", "体温", "循環"])
        XCTAssertEqual(SubjectBrowseStep.subtopics("解剖学").options(in: bank).map(\.id), [""])
        let exams = SubjectBrowseStep.exams("生理学", "体温").options(in: bank)
        XCTAssertEqual(exams.map(\.id), [acupunctureExam])
        XCTAssertTrue(try XCTUnwrap(exams.first).label.contains("鍼灸"))
        XCTAssertEqual(SubjectBrowseStep.exams("生理学", "循環").options(in: bank).map(\.id), ["", massageExam, acupunctureExam])

        model.query = "https://fedorlelele.github.io/Ahaki_study_viewer/web_app/?q=A01-002"
        model.session = 1
        await model.search()
        XCTAssertEqual(model.current?.id, "A01-002")
        await model.openSubject("生理学", subtopic: "循環", examType: massageExam)
        XCTAssertEqual(model.query, "")
        XCTAssertNil(model.session)
        XCTAssertEqual(model.results.map(\.id), ["A01-001", "A01-002"])
        XCTAssertEqual(model.current?.id, "A01-001")
        model.move(1)
        await model.openSubject("生理学", subtopic: "循環", examType: massageExam)
        XCTAssertEqual(model.current?.id, "A01-001")
        await model.openSubject("生理学", subtopic: nil, examType: nil)
        XCTAssertEqual(model.results.map(\.id), ["A01-001", "B01-001", "A01-002"])
        await model.openSubject("解剖学", subtopic: nil, examType: nil)
        XCTAssertEqual(model.current?.id, "A02-001")
        model.query = "https://fedorlelele.github.io/Ahaki_study_viewer/web_app/?q=B01-001,A01-001"
        await model.search()
        XCTAssertEqual(model.results.map(\.id), ["B01-001", "A01-001"])
    }

    @MainActor func testPastingTheSharedExamOpensFirstQuestionAndNavigatesInExactOrder() async throws {
        let ids = ["A01-047", "A17-040", "A18-043", "A23-037", "A25-032", "A34-023", "A08-045", "A11-047",
                   "A18-040", "A20-040", "A26-030", "A28-031", "A02-045", "A09-047", "A14-042", "A15-040",
                   "A22-040", "A07-046", "A16-039", "A19-037", "A27-034", "A12-045", "A13-046", "A21-041"]
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: directory) }
        var extra = row("B02-003")
        extra["subject"] = "解剖学"
        extra["subtopics"] = ["骨"]
        try snapshot(ids.reversed().map { row($0) } + [extra]).write(to: directory.appendingPathComponent("questions.json"))
        let model = StudySession(directory: directory)
        await model.load()
        model.subtopic = "骨"
        model.subject = "解剖学"
        XCTAssertEqual(model.subtopic, "骨")
        model.subject = "生理学"
        XCTAssertNil(model.subtopic)
        model.subtopic = "循環"
        model.examType = "あん摩マッサージ指圧師"
        model.session = 1
        model.selectedID = ids[12]
        model.query = "該当"
        await model.search()
        XCTAssertEqual(model.selectedID, ids[12])
        XCTAssertEqual(model.subtopic, "循環")
        model.query = "https://fedorlelele.github.io/Ahaki_study_viewer/web_app/?q="
            + ids.joined(separator: "%2C") + "&rseed=2868542852"
        await model.search()
        XCTAssertEqual(model.results.map(\.id), ids)
        XCTAssertNil(model.subject)
        XCTAssertNil(model.subtopic)
        XCTAssertNil(model.examType)
        XCTAssertNil(model.session)
        XCTAssertEqual(model.current?.id, ids.first)
        XCTAssertFalse(model.canMove(-1))
        for id in ids.dropFirst() {
            model.move(1)
            XCTAssertEqual(model.current?.id, id)
        }
        XCTAssertFalse(model.canMove(1))
        await model.search()
        XCTAssertEqual(model.current?.id, ids.last)
        model.move(-1)
        XCTAssertEqual(model.current?.id, "A13-046")
    }
}
