@testable import ASVChat
import ASVData
@testable import ASVMac
import XCTest

private actor SchoolWorkerFixture {
    var candidates: [String] = []
    var mode: String?
    var approvalCount = 0
    var decisionStatus = "published"
    func simulateDecision(_ status: String) { decisionStatus = status }
    var publicBearer: String?
    var denyPublicBearer = false
    func disableMember() { denyPublicBearer = true }

    func handle(_ request: URLRequest) throws -> (Data, HTTPURLResponse) {
        let url = try XCTUnwrap(request.url)
        let body = try request.httpBody.map { try JSONSerialization.jsonObject(with: $0) as? [String: Any] } ?? [:]
        let payload: [String: Any]
        let item = ["id": "Q1", "question": "短い質問", "answer": "短い回答"]
        switch url.path {
        case "/auth/v1/token":
            XCTAssertEqual(request.value(forHTTPHeaderField: "apikey"), "public-key")
            XCTAssertEqual(body?["password"] as? String, "example")
            payload = ["access_token": "student-token", "refresh_token": "test-refresh", "expires_in": 3600,
                       "user": ["id": "student", "email": "student@st.spec.ed.jp"]]
        case "/desktop-ai/session":
            XCTAssertEqual(request.value(forHTTPHeaderField: "Authorization"), "Bearer student-token")
            payload = ["user_id": "student", "email": "student@st.spec.ed.jp", "eligible": true, "mode": mode as Any,
                       "models": [["id": "model-a", "efforts": ["auto", "low"]]], "default_model": "model-a",
                       "default_effort": "auto"]
        case "/desktop-ai/chat":
            let history = try XCTUnwrap(body?["messages"] as? [[String: String]])
            XCTAssertEqual(history.last?["role"], "user")
            XCTAssertEqual(body?["model"] as? String, "model-a")
            payload = ["answer": "学校の回答", "receipt": "receipt"]
        case "/desktop-ai/settings":
            mode = try XCTUnwrap(body?["mode"] as? String)
            payload = ["mode": mode!]
        case "/desktop-ai/candidate":
            let source = try XCTUnwrap(body?["source"] as? String)
            candidates.append(source)
            if source == "personal" { XCTAssertEqual(body?["personal_opt_in"] as? Bool, true) }
            else { XCTAssertEqual(body?["receipt"] as? String, "receipt") }
            payload = ["status": source == "school" && mode == "auto" ? "published" : "pending", "item": item]
        case "/desktop-ai/decision":
            XCTAssertEqual(body?["id"] as? String, "Q1")
            if body?["action"] as? String == "approve" { approvalCount += 1 }
            payload = ["status": decisionStatus]
        case "/desktop-ai/qa":
            publicBearer = request.value(forHTTPHeaderField: "Authorization")
            if denyPublicBearer, publicBearer != nil {
                return (Data("{}".utf8), HTTPURLResponse(url: url, statusCode: 403, httpVersion: nil, headerFields: nil)!)
            }
            XCTAssertEqual(URLComponents(url: url, resolvingAgainstBaseURL: false)?.queryItems?.first?.value, "A01-001")
            payload = ["items": [item]]
        default: throw URLError(.badURL)
        }
        return (try JSONSerialization.data(withJSONObject: payload),
                HTTPURLResponse(url: url, statusCode: 200, httpVersion: nil, headerFields: nil)!)
    }
}

@MainActor final class SchoolAITests: XCTestCase {
    private func setup() -> (SchoolAI, SchoolWorkerFixture) {
        let fixture = SchoolWorkerFixture()
        let service = StudyWebService(pages: URL(string: "https://pages.invalid")!,
                                      database: URL(string: "https://db.invalid/rest/v1")!, publishableKey: "public-key",
                                      rules: URL(fileURLWithPath: "/unused"), aiWorker: URL(string: "https://worker.invalid")!) {
            try await fixture.handle($0)
        }
        return (SchoolAI(service: service, load: { nil }, save: { _ in }), fixture)
    }

    func testStudentDefaultAndRegistrationRequiresAcknowledgement() async throws {
        let (school, worker) = setup()
        await school.signIn(email: "student@st.spec.ed.jp", password: "example")
        XCTAssertTrue(school.useSchool)
        XCTAssertTrue(school.showSetup)
        XCTAssertFalse(school.canShare)
        let serial = "A01-001"
        school.setDraft("どうして？", serial)
        school.send(serial, context: "本文")
        for _ in 0..<300 where school.answeringProblem != nil { try await Task.sleep(for: .milliseconds(5)) }
        XCTAssertEqual(school.turns(serial).last?.answer, "学校の回答")
        let initialSources = await worker.candidates
        XCTAssertEqual(initialSources, [])
        await school.saveMode(.auto)
        XCTAssertFalse(school.showSetup)
        school.setDraft("もう一つ", serial)
        school.send(serial, context: "本文")
        for _ in 0..<300 where school.publicRevision == 0 { try await Task.sleep(for: .milliseconds(5)) }
        let sources = await worker.candidates
        XCTAssertEqual(sources, ["school"])
        school.signOut()
        XCTAssertTrue(school.turns(serial).isEmpty)
        XCTAssertFalse(school.useSchool)
        XCTAssertFalse(school.canShare)
    }

    func testPersonalChatRequiresExplicitExtractionAndSeparateApprovalEvenInAutoMode() async throws {
        let (school, worker) = setup()
        await school.signIn(email: "student@st.spec.ed.jp", password: "example")
        await school.saveMode(.auto)
        school.selectSchool(false)
        var turn = ChatTurn(question: "個人の質問")
        turn.answer = "個人の回答"
        turn.state = .complete
        school.allowPersonalCandidate(turn.id)
        let before = await worker.candidates
        XCTAssertEqual(before, [])
        await school.makeCandidate(turn, serial: "A01-001", context: "本文", personal: true)
        guard case let .pending(item) = school.sharing[turn.id] else { return XCTFail("候補の承認が必要") }
        let approvalsBefore = await worker.approvalCount
        XCTAssertEqual(approvalsBefore, 0)
        try await school.decide(item, action: "approve", turn: turn.id)
        let approvalsAfter = await worker.approvalCount
        XCTAssertEqual(approvalsAfter, 1)
        await school.saveMode(.off)
        XCTAssertFalse(school.canShare)
        await school.makeCandidate(turn, serial: "A01-001", context: "本文", personal: true)
        let sources = await worker.candidates
        XCTAssertEqual(sources, ["personal"])
    }

    func testApprovalAnnouncementReflectsPublicationOnServer() async throws {
        let (school, worker) = setup()
        await school.signIn(email: "student@st.spec.ed.jp", password: "example")
        let turn = UUID()
        let item = StudyQA(id: "Q1", question: "疑問", answer: "回答", source: "shared", mine: true, can_withdraw: true)
        await worker.simulateDecision("none")
        let prevented = try await school.decide(item, action: "approve", turn: turn)
        XCTAssertEqual(prevented.announcement, "このQ&Aは公開されていません。")
        guard case .some(.none) = school.sharing[turn] else { return XCTFail("公開禁止") }
        await worker.simulateDecision("published")
        let alreadyShared = try await school.decide(item, action: "dismiss", turn: turn)
        XCTAssertEqual(alreadyShared.announcement, "このQ&Aは公開されています。")
        guard case .published = school.sharing[turn] else { return XCTFail("別端末で公開済み") }
    }

    func testPersonalLoginVaultAndTranscriptFollowASVUser() async throws {
        XCTAssertEqual(ChatKeychain.accountName(schoolAccount: nil), "connections.v1")
        XCTAssertNotEqual(ChatKeychain.accountName(schoolAccount: "alice"), ChatKeychain.accountName(schoolAccount: "bob"))
        let (school, _) = setup()
        var signedIn = ChatProfile(clientID: "personal-a")
        signedIn.tokens = OAuthTokens(access: "fixture", refresh: nil, idToken: nil,
                                      scopes: [OpenAIConnection.sharingScope], expires: .distantFuture)
        var previous = ChatVault()
        previous.save(signedIn)
        previous.save(ChatProfile(clientID: "personal-b"))
        previous.activeID = signedIn.clientID
        var vaults = ["connections.v1": previous]
        let scope = PersonalChatScope(school: school) { owner in
            let key = ChatKeychain.accountName(schoolAccount: owner)
            return StudyChat(loadVault: { vaults[key] ?? .init() }, saveVault: { vaults[key] = $0 },
                             inferenceSession: .shared)
        }
        let guest = scope.chat
        XCTAssertTrue(guest.canAsk)
        guest.setDraft("個人アカウントでの下書き", for: "A01-001")
        await school.signIn(email: "student@st.spec.ed.jp", password: "example")
        XCTAssertFalse(scope.chat === guest)
        XCTAssertFalse(scope.chat.canAsk)
        XCTAssertTrue(scope.chat.accounts.isEmpty)
        // Even an old UI callback cannot write to the retired OAuth vault.
        guest.selectAccount(id: "personal-b")
        XCTAssertEqual(vaults["connections.v1"]?.activeID, "personal-a")
        XCTAssertTrue(scope.chat.draft(for: "A01-001").isEmpty)
        let student = scope.chat
        student.setDraft("生徒の下書き", for: "A01-001")
        school.signOut()
        XCTAssertFalse(scope.chat === student)
        XCTAssertTrue(scope.chat.canAsk)
        XCTAssertTrue(scope.chat.draft(for: "A01-001").isEmpty)
    }

    func testMemberWithDisabledSessionCanReadPublicQA() async throws {
        let (school, worker) = setup()
        await school.signIn(email: "student@st.spec.ed.jp", password: "example")
        await worker.disableMember()
        let items = try await school.publicQA("A01-001")
        XCTAssertEqual(items.first?.answer, "短い回答")
        let bearer = await worker.publicBearer
        XCTAssertNil(bearer)
    }

    func testLongSchoolHistoryKeepsRecentCompletePairs() throws {
        var turns = (0..<70).map { index -> ChatTurn in
            var turn = ChatTurn(question: "問" + String(index))
            turn.answer = "答" + String(index)
            turn.state = .complete
            return turn
        }
        turns.append(ChatTurn(question: "未完了"))
        let messages = try SchoolAI.chatMessages(turns, question: "最後")
        XCTAssertEqual(messages.count, 63)
        XCTAssertEqual(messages.first?["content"], "問39")
        XCTAssertEqual(messages.last?["content"], "最後")
        XCTAssertThrowsError(try SchoolAI.chatMessages([], question: String(repeating: "長", count: 60001)))
    }

    func testGuestReadsQAWithoutToken() async throws {
        let (school, worker) = setup()
        let items = try await school.publicQA("A01-001")
        XCTAssertEqual(items.map(\.question), ["短い質問"])
        let bearer = await worker.publicBearer
        XCTAssertNil(bearer)
    }
}
