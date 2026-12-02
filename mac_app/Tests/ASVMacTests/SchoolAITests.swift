@testable import ASVChat
import ASVData
@testable import ASVMac
import SwiftUI
import XCTest

private actor SchoolWorkerFixture {
    var candidates: [String] = []
    var externalUploads = 0
    var externalActivations = 0
    var schoolConsent = false
    var mode: String?
    var personalMode: String?
    var personalRevision: UUID?
    var schoolRevision: UUID?
    var schoolWeb: Bool?
    var personalWeb: Bool?
    var chatWeb: [String?] = []
    var answer = "学校の回答"
    var holdAnswer = false
    var resumeAnswer: CheckedContinuation<Void, Never>?
    func setAnswer(_ value: String, hold: Bool = false) { answer = value; holdAnswer = hold }
    func deliverAnswer() { holdAnswer = false; resumeAnswer?.resume(); resumeAnswer = nil }
    var candidateWeb: [String?] = []
    var decisionWeb: [String?] = []
    var legacy = false
    func useLegacyWorker() { legacy = true }
    var provider = "school"
    var eligible = true
    var codeEmails: [String] = []
    var receivedCodes: [String] = []
    var refreshes = 0

    func configureAccount(_ provider: String = "school", eligible: Bool = true) {
        self.provider = provider
        self.eligible = eligible
    }

    func authReply(expires: Int = 3600, refresh: String = "test-refresh") -> [String: Any] {
        ["access_token": "student-token", "refresh_token": refresh, "expires_in": expires,
         "user": ["id": "student", "email": "student@st.spec.ed.jp"]]
    }

    func previousSchoolAuto(web: Bool?) {
        mode = "auto"; schoolConsent = true; schoolWeb = web; schoolRevision = UUID()
    }

    func previousPersonalAuto(web: Bool?) {
        setPersonalMode("auto"); personalWeb = web
    }

    func setPersonalMode(_ mode: String) {
        if personalMode != mode { personalRevision = UUID() }
        personalMode = mode
    }

    var settings: [String: Any] {
        if legacy { return ["mode": mode as Any] }
        return ["school_auto_consent": schoolConsent, "mode": mode as Any, "personal_mode": personalMode as Any,
                "personal_revision": personalRevision?.uuidString.lowercased() as Any, "school_web": schoolWeb as Any,
                "personal_web": personalWeb as Any, "school_revision": schoolRevision?.uuidString.lowercased() as Any]
    }
    var approvalCount = 0
    var decisionStatus = "published"
    func simulateDecision(_ status: String) { decisionStatus = status }
    var publicPersonalKey: String?
    var publicBearer: String?
    var denyPublicBearer = false
    func disableMember() { denyPublicBearer = true }

    func handle(_ request: URLRequest) async throws -> (Data, HTTPURLResponse) {
        let url = try XCTUnwrap(request.url)
        let body = try request.httpBody.map { try JSONSerialization.jsonObject(with: $0) as? [String: Any] } ?? [:]
        let payload: [String: Any]
        let item = ["id": "Q1", "question": "短い質問", "answer": "短い回答"]
        switch url.path {
        case "/auth/v1/otp":
            XCTAssertEqual(request.value(forHTTPHeaderField: "apikey"), "public-key")
            XCTAssertTrue(body?["create_user"] as? Bool == true)
            codeEmails.append(try XCTUnwrap(body?["email"] as? String))
            return (Data(), HTTPURLResponse(url: url, statusCode: 200, httpVersion: nil, headerFields: nil)!)
        case "/auth/v1/verify":
            XCTAssertEqual(request.value(forHTTPHeaderField: "apikey"), "public-key")
            XCTAssertEqual(body?["email"] as? String, codeEmails.last)
            XCTAssertEqual(body?["type"] as? String, "email")
            let code = try XCTUnwrap(body?["token"] as? String)
            receivedCodes.append(code)
            if code != "012345" {
                return (Data(#"{"error_code":"otp_expired","msg":"Token has expired"}"#.utf8),
                        HTTPURLResponse(url: url, statusCode: 403, httpVersion: nil, headerFields: nil)!)
            }
            payload = authReply(expires: 10)
        case "/auth/v1/token":
            XCTAssertEqual(request.value(forHTTPHeaderField: "apikey"), "public-key")
            if url.query == "grant_type=refresh_token" {
                XCTAssertEqual(body?["refresh_token"] as? String, "test-refresh")
                refreshes += 1
                payload = authReply(refresh: "rotated-refresh")
            } else {
                XCTAssertEqual(body?["password"] as? String, "example")
                payload = authReply()
            }
        case "/desktop-ai/personal/activate":
            XCTAssertNil(request.value(forHTTPHeaderField: "Authorization"))
            XCTAssertNotNil(request.value(forHTTPHeaderField: "X-ASV-Personal-Key"))
            XCTAssertEqual(Set(body?.keys.map { $0 } ?? []), ["id_token", "client_id"])
            XCTAssertEqual(body?["client_id"] as? String, "personal-fixture")
            externalActivations += 1
            payload = ["ok": true]
        case "/desktop-ai/personal/session", "/desktop-ai/personal/settings":
            XCTAssertNil(request.value(forHTTPHeaderField: "Authorization"))
            XCTAssertNotNil(request.value(forHTTPHeaderField: "X-ASV-Personal-Key"))
            if url.path.hasSuffix("/settings") {
                setPersonalMode(try XCTUnwrap(body?["personal_mode"] as? String))
                let web = try XCTUnwrap(body?["web_share"] as? Bool)
                if web != personalWeb { personalWeb = web; personalRevision = UUID() }
            }
            payload = ["personal_mode": personalMode as Any, "personal_web": personalWeb as Any,
                       "personal_revision": personalRevision?.uuidString as Any]
        case "/desktop-ai/personal/candidate":
            XCTAssertNil(request.value(forHTTPHeaderField: "Authorization"))
            XCTAssertNotNil(request.value(forHTTPHeaderField: "X-ASV-Personal-Key"))
            XCTAssertNil(body?["prompt"])
            XCTAssertNil(body?["context"])
            XCTAssertEqual(body?["question"] as? String, "学習用の疑問")
            XCTAssertEqual(body?["answer"] as? String, "学習用の回答")
            XCTAssertEqual(body?["personal_revision"] as? String, personalRevision?.uuidString.lowercased())
            externalUploads += 1
            var submitted = item
            submitted["web_share_revision"] = body?["web_share_revision"] as? String
            payload = ["status": personalMode == "auto" ? "published" : "pending", "item": submitted]
        case "/desktop-ai/personal/decision":
            if body?["id"] as? String == "school-owned" {
                return (Data("{}".utf8), HTTPURLResponse(url: url, statusCode: 404, httpVersion: nil, headerFields: nil)!)
            }
            XCTAssertNil(request.value(forHTTPHeaderField: "Authorization"))
            XCTAssertNotNil(request.value(forHTTPHeaderField: "X-ASV-Personal-Key"))
            payload = ["status": body?["action"] as? String == "approve" ? "published" : "none"]
        case "/desktop-ai/session":
            XCTAssertEqual(request.value(forHTTPHeaderField: "Authorization"), "Bearer student-token")
            var profile = settings.merging(["user_id": "student", "email": "student@st.spec.ed.jp", "eligible": eligible,
                      "models": [["id": "model-a", "efforts": ["auto", "low"]]], "default_model": "model-a",
                      "default_effort": "auto"]) { _, fresh in fresh }
            if !legacy { profile["preferred_provider"] = provider }
            payload = profile
        case "/desktop-ai/provider":
            provider = try XCTUnwrap(body?["provider"] as? String)
            payload = ["preferred_provider": provider]
        case "/desktop-ai/chat":
            if holdAnswer { await withCheckedContinuation { resumeAnswer = $0 } }
            chatWeb.append(body?["web_share_revision"] as? String)
            let history = try XCTUnwrap(body?["messages"] as? [[String: String]])
            XCTAssertEqual(history.last?["role"], "user")
            XCTAssertNil(body?["model"])
            XCTAssertNil(body?["effort"])
            XCTAssertTrue(schoolConsent)
            XCTAssertEqual(schoolWeb, true)
            XCTAssertEqual(body?["web_share_revision"] as? String, schoolRevision?.uuidString.lowercased())
            XCTAssertEqual(body?["school_auto_consent"] as? Bool, true)
            candidates.append("school")
            var published = item
            published["web_share_revision"] = body?["web_share_revision"] as? String
            payload = ["answer": answer, "receipt": "receipt", "candidate": ["status": "published", "item": published]]
        case "/desktop-ai/settings":
            let webShare = body?["web_share"] as? Bool
            if body?["source"] as? String == "personal" {
                XCTAssertFalse(legacy)
                XCTAssertNil(body?["mode"])
                setPersonalMode(try XCTUnwrap(body?["personal_mode"] as? String))
                if let webShare, personalWeb != webShare { personalWeb = webShare; personalRevision = UUID() }
            } else {
                let next = try XCTUnwrap(body?["mode"] as? String)
                if next != mode || (webShare != nil && webShare != schoolWeb) { schoolRevision = UUID() }
                schoolConsent = try XCTUnwrap(body?["school_auto_consent"] as? Bool)
                mode = next
                if let webShare { schoolWeb = webShare }
            }
            payload = settings
        case "/desktop-ai/candidate":
            let revision = body?["web_share_revision"] as? String
            candidateWeb.append(revision)
            let source = try XCTUnwrap(body?["source"] as? String)
            candidates.append(source)
            if source == "personal" {
                XCTAssertNil(body?["personal_opt_in"])
                XCTAssertEqual((body?["personal_revision"] as? String)?.lowercased(), personalRevision?.uuidString.lowercased())
            }
            else { XCTAssertEqual(body?["receipt"] as? String, "receipt") }
            var candidate = item
            candidate["web_share_revision"] = revision
            payload = ["status": (source == "school" ? mode : personalMode) == "auto" ? "published" : "pending", "item": candidate]
        case "/desktop-ai/decision":
            decisionWeb.append(body?["web_share_revision"] as? String)
            XCTAssertTrue(["Q1", "school-owned"].contains(body?["id"] as? String ?? ""))
            if body?["action"] as? String == "approve" { approvalCount += 1 }
            payload = ["status": decisionStatus]
        case "/desktop-ai/qa":
            publicPersonalKey = request.value(forHTTPHeaderField: "X-ASV-Personal-Key")
            publicBearer = request.value(forHTTPHeaderField: "Authorization")
            if denyPublicBearer, publicBearer != nil {
                return (Data("{}".utf8), HTTPURLResponse(url: url, statusCode: 403, httpVersion: nil, headerFields: nil)!)
            }
            let query = try XCTUnwrap(URLComponents(url: url, resolvingAgainstBaseURL: false)?.queryItems)
            XCTAssertEqual(query.first { $0.name == "serial" }?.value, "A01-001")
            let collection = try XCTUnwrap(query.first { $0.name == "collection" }?.value)
            let beginner = (1...5).map { ["id": "existing-\($0)", "question": "教材の質問\($0)", "answer": "教材の回答", "source": "existing"] }
            let shared: [[String: Any]] = [["id": "Q1", "question": "短い質問", "answer": "短い回答",
                                           "source": "shared", "can_withdraw": publicBearer != nil]]
            switch collection {
            case "beginner": payload = ["items": legacy ? beginner + shared : beginner]
            case "community": payload = ["items": legacy ? beginner + shared : shared]
            default: throw URLError(.badURL)
            }
        default: throw URLError(.badURL)
        }
        return (try JSONSerialization.data(withJSONObject: payload),
                HTTPURLResponse(url: url, statusCode: 200, httpVersion: nil, headerFields: nil)!)
    }
}

@MainActor final class SchoolAITests: XCTestCase {
    private func setup(load: () throws -> SchoolSession? = { nil }, save: @escaping (SchoolSession?) throws -> Void = { _ in }) -> (SchoolAI, SchoolWorkerFixture) {
        let fixture = SchoolWorkerFixture()
        let service = StudyWebService(pages: URL(string: "https://pages.invalid")!,
                                      database: URL(string: "https://db.invalid/rest/v1")!, publishableKey: "public-key",
                                      rules: URL(fileURLWithPath: "/unused"), aiWorker: URL(string: "https://worker.invalid")!) {
            try await fixture.handle($0)
        }
        return (SchoolAI(service: service, load: load, save: save), fixture)
    }

    func testSharingSetupRendersAfterFirstSchoolLoginWithoutAnEnvironmentObject() async throws {
        let (school, _) = setup()
        await school.requestCode(to: "student@st.spec.ed.jp")
        await school.verifyCode("012345", remember: false)
        let firstSource = try XCTUnwrap(school.setupSource)
        XCTAssertEqual(firstSource, .school)

        _ = NSApplication.shared
        let defaults = try XCTUnwrap(UserDefaults(suiteName: UUID().uuidString))
        let settings = Preferences(defaults: defaults)
        for source in [firstSource, .personal] {
            let view = NSHostingView(rootView: SharingSetup(source: source, school: school, settings: settings))
            view.frame = NSRect(x: 0, y: 0, width: 480, height: 450)
            view.layoutSubtreeIfNeeded()
            XCTAssertGreaterThanOrEqual(view.fittingSize.width, 420)
            XCTAssertGreaterThanOrEqual(view.fittingSize.height, 340)
        }
    }

    func testSidebarReservesRoomForLargeTextAndShowsTheStartOfANewLongAnswer() async throws {
        _ = NSApplication.shared
        let (school, worker) = setup()
        await school.signIn(email: "student@st.spec.ed.jp", password: "example")
        await school.saveMode(.auto, for: .school)
        await worker.setAnswer(Array(repeating: "ここから続く長い回答です。", count: 80).joined(separator: "\n\n"))
        var account = ChatProfile(clientID: "layout")
        account.tokens = OAuthTokens(access: "fixture", refresh: nil, idToken: nil,
                                     scopes: [OpenAIConnection.sharingScope], expires: .distantFuture)
        var vault = ChatVault()
        vault.save(account)
        let chat = StudyChat(loadVault: { vault }, saveVault: { _ in }, inferenceSession: .shared)
        let problem = try JSONDecoder().decode(ExamQuestion.self, from: Data(
            #"{"serial":"A01-001","exam_type":"A","exam_session":1,"subject":"生理学","stem":"問題","choices":["選択肢"],"answer_index":1}"#.utf8))
        let settings = Preferences(defaults: try XCTUnwrap(UserDefaults(suiteName: UUID().uuidString)))
        let speech = Narrator()
        func scrollViews(_ root: NSView) -> [NSScrollView] {
            root.subviews.flatMap { child in
                (child as? NSScrollView).map { [$0] } ?? scrollViews(child)
            }
        }
        for (size, spacing, width, height) in [(20.0, 5.0, 380.0, 640.0), (40, 18, 358, 440)] {
            settings.size = size
            settings.spacing = spacing
            for useSchool in [false, true] {
                await school.selectSchool(useSchool)
                let view = StudyChatSidebar(problem: problem, focusRequest: 0, close: {})
                    .environmentObject(school).environmentObject(chat).environmentObject(settings).environmentObject(speech)
                    .frame(width: width, height: height)
                let host = NSHostingView(rootView: view)
                let window = NSWindow(contentRect: NSRect(x: 0, y: 0, width: width, height: height),
                                      styleMask: [.borderless], backing: .buffered, defer: false)
                window.contentView = host
                window.orderBack(nil)
                defer { window.orderOut(nil) }
                host.layoutSubtreeIfNeeded()
                let scrolls = scrollViews(host)
                let transcript = try XCTUnwrap(scrolls.first { !($0.documentView is PromptTextView) })
                let editor = try XCTUnwrap(scrolls.first { $0.documentView is PromptTextView })
                XCTAssertGreaterThanOrEqual(transcript.contentSize.height, height * 0.67)
                XCTAssertGreaterThan(editor.contentSize.width, size * 4)
                if useSchool && size == 40 {
                    school.setDraft("理由を教えてください", problem.id)
                    school.send(problem.id, context: "本文")
                    for _ in 0..<100 where school.turns(problem.id).last?.state != .complete {
                        try await Task.sleep(for: .milliseconds(10))
                    }
                    host.layoutSubtreeIfNeeded()
                    try await Task.sleep(for: .milliseconds(120))
                    XCTAssertGreaterThan(transcript.documentView?.frame.height ?? 0, transcript.contentSize.height * 3)
                    XCTAssertLessThan(transcript.contentView.bounds.minY, transcript.contentSize.height)

                    // Read the earlier answer while a second response is pending.
                    await worker.setAnswer("続きの回答", hold: true)
                    school.setDraft("続けて質問", problem.id)
                    school.send(problem.id, context: "本文")
                    for _ in 0..<30 where transcript.contentView.bounds.minY < transcript.contentSize.height {
                        try await Task.sleep(for: .milliseconds(5))
                    }
                    XCTAssertGreaterThan(transcript.contentView.bounds.minY, transcript.contentSize.height)
                    let wheel = try XCTUnwrap(CGEvent(scrollWheelEvent2Source: nil, units: .pixel,
                                                       wheelCount: 1, wheel1: 18_000, wheel2: 0, wheel3: 0))
                    transcript.scrollWheel(with: try XCTUnwrap(NSEvent(cgEvent: wheel)))
                    for _ in 0..<100 where transcript.contentView.bounds.minY > transcript.contentSize.height {
                        try await Task.sleep(for: .milliseconds(10))
                    }
                    XCTAssertLessThan(transcript.contentView.bounds.minY, transcript.contentSize.height, "前の回答へスクロール可能")
                    await worker.deliverAnswer()
                    for _ in 0..<160 where school.turns(problem.id).last?.state != .complete {
                        try await Task.sleep(for: .milliseconds(5))
                    }
                    XCTAssertEqual(school.turns(problem.id).last?.answer, "続きの回答")
                    host.layoutSubtreeIfNeeded()
                    try await Task.sleep(for: .milliseconds(50))
                    XCTAssertLessThan(transcript.contentView.bounds.minY, transcript.contentSize.height)
                }
                print("Chat layout: provider=\(useSchool ? "school" : "personal") font=\(size) pane=\(width)x\(height) transcript=\(transcript.contentSize) top=\(transcript.contentView.bounds.minY)")
            }
        }
    }

    func testEmailCodeBindsAddressAndKeepsSessionInMemoryThroughRefresh() async {
        var saved: [SchoolSession?] = []
        let (school, worker) = setup(save: { saved.append($0) })
        await school.requestCode(to: "student@other.st.spec.ed.jp")
        await school.requestCode(to: "student@st.spec.ed.jp.example")
        XCTAssertNil(school.codeDestination)
        await school.requestCode(to: " Student@ST.SPEC.ED.JP ")
        XCTAssertEqual(school.codeDestination, "student@st.spec.ed.jp")
        await school.verifyCode("123456", remember: false)
        XCTAssertNil(school.session)
        XCTAssertTrue(school.status.contains("再送"))
        await school.requestCode(to: "student@st.spec.ed.jp")
        await school.verifyCode("０１２３４５", remember: false)
        XCTAssertEqual(school.session?.refresh, "rotated-refresh")
        XCTAssertNil(school.codeDestination)
        XCTAssertTrue(school.eligible)
        let emails = await worker.codeEmails, codes = await worker.receivedCodes
        XCTAssertEqual(emails, ["student@st.spec.ed.jp", "student@st.spec.ed.jp"])
        XCTAssertEqual(codes, ["123456", "012345"])
        school.signOut()
        XCTAssertTrue(saved.compactMap { $0 }.isEmpty)
        XCTAssertNil(school.session)
    }

    func testRememberedCodeSessionRestoresAndLogOutClearsKeychain() async {
        var stored: SchoolSession?
        let (school, _) = setup(save: { stored = $0 })
        await school.requestCode(to: "student@st.spec.ed.jp")
        school.cancelCode()
        await school.verifyCode("012345", remember: true)
        XCTAssertNil(stored)
        await school.requestCode(to: "student@st.spec.ed.jp")
        await school.verifyCode("012345", remember: true)
        XCTAssertEqual(stored?.refresh, "rotated-refresh")
        let (restored, _) = setup(load: { stored }, save: { stored = $0 })
        await restored.restore()
        XCTAssertTrue(restored.eligible)
        restored.signOut()
        XCTAssertNil(stored)
        XCTAssertNil(restored.session)
    }

    func testSchoolProviderSelectionPersistsSeparatelyFromSharingAndModelSettings() async {
        let (school, worker) = setup()
        await worker.configureAccount("personal")
        await school.signIn(email: "student@st.spec.ed.jp", password: "example")
        XCTAssertFalse(school.useSchool)
        XCTAssertEqual(school.profile?.default_model, "model-a")
        XCTAssertEqual(school.profile?.default_effort, "auto")
        await school.selectSchool(true)
        let persisted = await worker.provider
        XCTAssertEqual(persisted, "school")
        XCTAssertNil(school.profile?.settings.school)
        await worker.configureAccount("personal")
        await school.saveMode(.auto, for: .school)
        school.setDraft("質問", "A01-001")
        school.send("A01-001", context: "問題")
        for _ in 0..<300 where school.answeringProblem != nil { try? await Task.sleep(for: .milliseconds(5)) }
        XCTAssertEqual(school.turns("A01-001").last?.state, .complete)
        await school.reloadProfile()
        XCTAssertFalse(school.useSchool)
        await worker.configureAccount("school", eligible: false)
        await school.reloadProfile()
        await school.selectSchool(true)
        XCTAssertFalse(school.useSchool)
    }

    func testStudentDefaultAndRegistrationRequiresAcknowledgement() async throws {
        let (school, worker) = setup()
        await school.signIn(email: "student@st.spec.ed.jp", password: "example")
        XCTAssertTrue(school.useSchool)
        XCTAssertEqual(school.setupSource, .school)
        XCTAssertFalse(school.canShare(.school))
        let serial = "A01-001"
        school.setDraft("どうして？", serial)
        school.send(serial, context: "本文")
        for _ in 0..<300 where school.answeringProblem != nil { try await Task.sleep(for: .milliseconds(5)) }
        XCTAssertTrue(school.turns(serial).isEmpty)
        XCTAssertEqual(school.draft(serial), "どうして？")
        let initialSources = await worker.candidates
        XCTAssertEqual(initialSources, [])
        await school.saveMode(.auto, for: .school)
        XCTAssertNil(school.setupSource)
        school.setDraft("もう一つ", serial)
        school.send(serial, context: "本文")
        for _ in 0..<300 where school.publicRevision == 0 { try await Task.sleep(for: .milliseconds(5)) }
        let sources = await worker.candidates
        XCTAssertEqual(sources, ["school"])
        school.signOut()
        XCTAssertTrue(school.turns(serial).isEmpty)
        XCTAssertFalse(school.useSchool)
        XCTAssertFalse(school.canShare(.school))
    }

    private func completedTurn() -> ChatTurn {
        var turn = ChatTurn(question: "個人の質問")
        turn.answer = "個人の回答"
        turn.state = .complete
        return turn
    }

    func testOldSchoolAutoRequiresWebAgreementAndNewQuestionsCarryItsRevision() async throws {
        for legacyWeb: Bool? in [nil, false, true] {
            let (school, worker) = setup()
            await worker.previousSchoolAuto(web: legacyWeb)
            await school.signIn(email: "student@st.spec.ed.jp", password: "example")
            XCTAssertEqual(school.schoolReady, legacyWeb == true)
            let serial = "A01-001"
            school.setDraft("問題について", serial)
            if legacyWeb != true {
                XCTAssertEqual(school.setupSource, .school)
                school.send(serial, context: "本文")
                XCTAssertTrue(school.turns(serial).isEmpty)
                let rejected = await school.saveMode(.review, for: .school)
                XCTAssertFalse(rejected)
                let saved = await school.saveMode(.auto, for: .school)
                XCTAssertTrue(saved)
            }
            school.send(serial, context: "本文")
            for _ in 0..<300 where school.answeringProblem != nil { try await Task.sleep(for: .milliseconds(5)) }
            let id = try XCTUnwrap(school.turns(serial).last?.id)
            guard case .published(let item) = school.sharing[id] else { return XCTFail("回答と一緒に登録結果を表示") }
            let revision = try XCTUnwrap(school.profile?.settings.webRevision(.school))
            XCTAssertEqual(item.web_share_revision, revision)
            let chats = await worker.chatWeb, candidates = await worker.candidateWeb
            XCTAssertEqual(chats, [revision.uuidString.lowercased()])
            XCTAssertTrue(candidates.isEmpty, "回答後の候補生成が二重にならない")
            let stopped = await school.saveMode(.off, for: .school)
            XCTAssertTrue(stopped)
            XCTAssertFalse(school.schoolReady)
        }
    }

    func testPersonalAutoDoesNotShareUntilWebConsentIsConfirmed() async throws {
        for legacyWeb: Bool? in [nil, false, true] {
            let (school, worker) = setup()
            await worker.configureAccount("personal")
            await worker.previousPersonalAuto(web: legacyWeb)
            await school.signIn(email: "student@st.spec.ed.jp", password: "example")
            XCTAssertEqual(school.canShare(.personal), legacyWeb == true)
            if legacyWeb != true {
                XCTAssertNil(school.personalCompletion(serial: "A01-001", context: "本文"))
                XCTAssertEqual(school.setupSource, .personal)
                let saved = await school.saveMode(.auto, for: .personal)
                XCTAssertTrue(saved)
            }
            XCTAssertNotNil(school.profile?.settings.webRevision(.personal))
        }
    }

    func testPersonalWebConsentIsCapturedAtSendAndIsIndependentOfSchool() async throws {
        let (school, worker) = setup()
        await school.signIn(email: "student@st.spec.ed.jp", password: "example")
        await school.saveMode(.auto, for: .school)
        await school.saveMode(.review, for: .personal, reviewOnWeb: false)
        let earlier = try XCTUnwrap(school.personalCompletion(serial: "A01-001", context: "本文"))
        await school.saveMode(.review, for: .personal, reviewOnWeb: true)
        earlier(completedTurn())

        let completion = try XCTUnwrap(school.personalCompletion(serial: "A01-001", context: "本文"))
        let turn = completedTurn()
        completion(turn)
        for _ in 0..<300 {
            if case .pending = school.sharing[turn.id] { break }
            try await Task.sleep(for: .milliseconds(5))
        }
        let revision = try XCTUnwrap(school.profile?.settings.webRevision(.personal))
        let published = await worker.candidateWeb
        XCTAssertEqual(published, [revision.uuidString.lowercased()])
        XCTAssertEqual(school.profile?.settings.webShare(.school), true)
        XCTAssertNotNil(school.profile?.settings.webRevision(.school))
        await school.saveMode(.review, for: .personal, reviewOnWeb: false)
        XCTAssertNil(school.profile?.settings.webRevision(.personal))
    }

    func testPersonalAutoAndReviewUseIndependentConfirmedSettings() async throws {
        let (school, worker) = setup()
        await school.signIn(email: "student@st.spec.ed.jp", password: "example")
        await school.saveMode(.off, for: .school)
        await school.selectSchool(false)
        XCTAssertEqual(school.setupSource, .personal)
        XCTAssertNil(school.personalCompletion(serial: "A01-001", context: "本文"))
        for mode in [SharingMode.review, .auto] {
            await school.saveMode(mode, for: .personal)
            XCTAssertEqual(school.profile?.settings.school, .off)
            let turn = completedTurn()
            let completion = try XCTUnwrap(school.personalCompletion(serial: "A01-001", context: "本文"))
            completion(turn)
            for _ in 0..<300 {
                if case .pending = school.sharing[turn.id] { break }
                if case .published = school.sharing[turn.id] { break }
                try await Task.sleep(for: .milliseconds(5))
            }
            if mode == .review {
                guard case let .pending(item) = school.sharing[turn.id] else { return XCTFail("全文の承認を待機") }
                try await school.decide(item, action: "approve", turn: turn.id)
            } else {
                guard case .published = school.sharing[turn.id] else { return XCTFail("自動登録") }
            }
        }
        let approvals = await worker.approvalCount
        XCTAssertEqual(approvals, 1)
        await school.saveMode(.off, for: .personal)
        XCTAssertNil(school.personalCompletion(serial: "A01-001", context: "本文"))
        let sources = await worker.candidates
        XCTAssertEqual(sources, ["personal", "personal"])
    }

    func testPersonalConsentNotInheritedOrRetroactivelyAppliedAcrossDevices() async throws {
        let (school, worker) = setup()
        await school.signIn(email: "student@st.spec.ed.jp", password: "example")
        await school.saveMode(.auto, for: .school)
        XCTAssertNil(school.personalCompletion(serial: "A01-001", context: "本文"))
        await school.saveMode(.review, for: .personal)
        let completion = try XCTUnwrap(school.personalCompletion(serial: "A01-001", context: "本文"))
        await worker.setPersonalMode("off")
        await worker.setPersonalMode("auto")
        let turn = completedTurn()
        completion(turn)
        for _ in 0..<300 {
            if case .some(.none) = school.sharing[turn.id] { break }
            try await Task.sleep(for: .milliseconds(5))
        }
        guard case .some(.none) = school.sharing[turn.id] else { return XCTFail("古い承認のやり取りを送らない") }
        XCTAssertEqual(school.profile?.settings.personal, .auto)
        let sources = await worker.candidates
        XCTAssertTrue(sources.isEmpty)
        XCTAssertTrue(school.canShare(.school))
    }

    func testOlderWorkerCannotChangeSchoolPreferencesWhenSettingPersonalMode() async {
        let (school, worker) = setup()
        await worker.useLegacyWorker()
        await school.signIn(email: "student@st.spec.ed.jp", password: "example")
        await school.saveMode(.review, for: .school)
        await school.saveMode(.auto, for: .personal)
        XCTAssertEqual(school.profile?.settings.supportsPersonal, false)
        XCTAssertNil(school.personalCompletion(serial: "A01-001", context: "本文"))
        let original = await worker.mode
        XCTAssertNil(original)
        XCTAssertFalse(school.schoolReady)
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

    func testChatGPTUserWithoutSchoolCanUseAllSharingModesAndUploadsOnlyAShortSummary() async throws {
        let (school, worker) = setup()
        let key = try OpenAIConnection.random()
        let claims: [String: Any] = ["nonce": OpenAIConnection.publicationNonce(for: key),
                                     "exp": Date().timeIntervalSince1970 + 3600]
        let idToken = "fixture." + (try JSONSerialization.data(withJSONObject: claims)).base64URL + ".fixture"
        var entry = ChatProfile(clientID: "personal-fixture")
        entry.tokens = OAuthTokens(access: "personal-test", refresh: nil, idToken: idToken,
                                   scopes: [OpenAIConnection.sharingScope], expires: .distantFuture)
        entry.pendingPublicationKey = key
        var vault = ChatVault(profiles: [entry], activeID: entry.clientID)
        let config = URLSessionConfiguration.ephemeral
        config.protocolClasses = [ChatFixtureTransport.self]
        let session = URLSession(configuration: config)
        defer { session.invalidateAndCancel() }
        let scope = PersonalChatScope(school: school) { _ in
            StudyChat(loadVault: { vault }, saveVault: { vault = $0 }, inferenceSession: session)
        }
        XCTAssertTrue(scope.chat.canAsk)
        XCTAssertNil(school.currentAccount)
        let off = await school.saveMode(.off, for: .personal, reviewOnWeb: false)
        XCTAssertTrue(off)
        XCTAssertNil(school.personalCompletion(serial: "A01-001", context: "問題"))
        let beforeSharing = await worker.externalActivations
        XCTAssertEqual(beforeSharing, 0)
        let reviewing = await school.saveMode(.review, for: .personal, reviewOnWeb: true)
        XCTAssertTrue(reviewing, school.status)
        let turn = completedTurn()
        try XCTUnwrap(school.personalCompletion(serial: "A01-001", context: "問題"))(turn)
        for _ in 0..<300 {
            if case .pending = school.sharing[turn.id] { break }
            try await Task.sleep(for: .milliseconds(5))
        }
        guard case .pending(let item) = school.sharing[turn.id] else { return XCTFail("候補を承認前に確認") }
        XCTAssertNotNil(item.web_share_revision)
        let published = try await school.decide(item, action: "approve", turn: turn.id)
        XCTAssertEqual(published, .published)
        let withdrawn = try await school.decide(item, action: "withdraw", turn: turn.id)
        XCTAssertEqual(withdrawn, .none)
        await worker.previousPersonalAuto(web: false)
        await school.refreshPersonalSharing()
        XCTAssertEqual(school.setupSource, .personal)
        XCTAssertNil(school.personalCompletion(serial: "A01-001", context: "本文"))
        let automatic = await school.saveMode(.auto, for: .personal)
        XCTAssertTrue(automatic)
        let next = completedTurn()
        try XCTUnwrap(school.personalCompletion(serial: "A01-001", context: "問題"))(next)
        for _ in 0..<300 {
            if case .published = school.sharing[next.id] { break }
            try await Task.sleep(for: .milliseconds(5))
        }
        guard case .published(let newItem) = school.sharing[next.id] else { return XCTFail("候補を自動公開") }
        XCTAssertNotNil(newItem.web_share_revision)
        let uploads = await worker.externalUploads, activations = await worker.externalActivations
        XCTAssertEqual(uploads, 2)
        XCTAssertEqual(activations, 1)
        XCTAssertTrue(scope.chat.canAsk)
    }

    func testFormerStudentRetainsWithdrawalWhileUsingPersonalChatGPT() async throws {
        let (school, worker) = setup()
        await worker.configureAccount("personal", eligible: false)
        let key = try OpenAIConnection.random()
        var profile = ChatProfile(clientID: "personal-fixture")
        profile.publicationKey = key
        profile.tokens = .init(access: "fixture", refresh: nil, idToken: nil,
                               scopes: [OpenAIConnection.sharingScope], expires: .distantFuture)
        let vault = ChatVault(profiles: [profile], activeID: profile.clientID)
        let scope = PersonalChatScope(school: school) { _ in
            StudyChat(loadVault: { vault }, saveVault: { _ in }, inferenceSession: .shared)
        }
        await school.signIn(email: "former@example.invalid", password: "example")
        _ = try await school.publicQA("A01-001", collection: .community)
        let bearer = await worker.publicBearer, personalKey = await worker.publicPersonalKey
        XCTAssertEqual(bearer, "Bearer student-token")
        XCTAssertEqual(personalKey, key)
        await worker.simulateDecision("none")
        let item = StudyQA(id: "school-owned", question: "Q", answer: "A", source: "shared", mine: true, can_withdraw: true)
        let result = try await school.decide(item, action: "withdraw")
        XCTAssertEqual(result, .none)
        XCTAssertTrue(scope.chat.canAsk)
    }

    func testMemberWithDisabledSessionCanReadPublicQA() async throws {
        let (school, worker) = setup()
        await school.signIn(email: "student@st.spec.ed.jp", password: "example")
        await worker.disableMember()
        let items = try await school.publicQA("A01-001", collection: .community)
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

    func testMixedOriginsUseNewestPublicationWithStableUndatedItems() throws {
        let wire = """
        [
          {"id":"n1","source":"existing","question":"1","answer":"a"},
          {"id":"older","source":"existing","question":"2","answer":"a","updated_at":"2026-11-01T10:00:00Z"},
          {"id":"recent-a","source":"existing","question":"3","answer":"a","published_at":"2026-12-01T10:00:00.125Z"},
          {"id":"recent-b","source":"existing","question":"4","answer":"a","published_at":"2026-12-01T19:00:00.125+09:00"},
          {"id":"newest","source":"shared","question":"5","answer":"a","published_at":"2026-12-01T10:00:00.126Z"},
          {"id":"web","source":"shared","question":"6","answer":"a","created_at":"2026-11-21T10:00:00+00:00"},
          {"id":"n2","source":"shared","question":"7","answer":"a","published_at":"unknown"}
        ]
        """
        let items = try JSONDecoder().decode([StudyQA].self, from: Data(wire.utf8))
        XCTAssertEqual(StudyQA.newestFirst(items).map(\.id), ["newest","recent-a","recent-b","web","older","n1","n2"])
    }

    func testGuestReadsBothCollectionsWithoutToken() async throws {
        let (school, worker) = setup()
        let beginner = try await school.publicQA("A01-001", collection: .beginner)
        let shared = try await school.publicQA("A01-001", collection: .community)
        XCTAssertEqual(beginner.map(\.question), (1...5).map { "教材の質問\($0)" })
        XCTAssertEqual(shared.map(\.question), ["短い質問"])
        XCTAssertEqual(shared.first?.can_withdraw, false)
        let bearer = await worker.publicBearer
        XCTAssertNil(bearer)
    }

    func testMemberKeepsCollectionsSeparateWithALegacyWorker() async throws {
        let (school, worker) = setup()
        await worker.useLegacyWorker()
        await school.signIn(email: "student@st.spec.ed.jp", password: "example")
        let beginner = try await school.publicQA("A01-001", collection: .beginner)
        let bearer = await worker.publicBearer
        XCTAssertNil(bearer)
        XCTAssertEqual(beginner.map(\.source), Array(repeating: "existing", count: 5))
        let shared = try await school.publicQA("A01-001", collection: .community)
        XCTAssertEqual(shared.map(\.source), ["shared"])
        XCTAssertEqual(shared.first?.can_withdraw, true)
    }
}
