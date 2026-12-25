import ASVChat
import ASVData
import Combine
import Foundation
import Security
import SwiftUI

enum SharingMode: String, CaseIterable, Codable {
    case auto, review, off
    var title: String {
        switch self {
        case .auto: return "自動登録"
        case .review: return "その都度ユーザーが承認"
        case .off: return "登録しない"
        }
    }
}

enum SharingSource: String, Identifiable, CaseIterable, Codable {
    case school, personal
    var id: Self { self }
    var title: String { self == .school ? "学校のAI" : "個人のChatGPT" }
}

struct SharingSettings: Decodable {
    private enum CodingKeys: String, CodingKey { case mode, personal_mode, school_revision, personal_revision, school_web, personal_web, school_auto_consent }
    let schoolConsented: Bool
    let supportsSchoolConsent: Bool
    let school: SharingMode?
    let personal: SharingMode?
    let schoolRevision: UUID?
    let personalRevision: UUID?
    let supportsPersonal: Bool
    let supportsWeb: Bool
    private let schoolWeb: Bool?
    private let personalWeb: Bool?

    init(from decoder: Decoder) throws {
        let fields = try decoder.container(keyedBy: CodingKeys.self)
        supportsSchoolConsent = fields.contains(.school_auto_consent)
        schoolConsented = try fields.decodeIfPresent(Bool.self, forKey: .school_auto_consent) ?? false
        school = try fields.decodeIfPresent(SharingMode.self, forKey: .mode)
        personal = try fields.decodeIfPresent(SharingMode.self, forKey: .personal_mode)
        schoolRevision = try fields.decodeIfPresent(UUID.self, forKey: .school_revision)
        personalRevision = try fields.decodeIfPresent(UUID.self, forKey: .personal_revision)
        supportsPersonal = fields.contains(.personal_mode) && fields.contains(.personal_revision)
        supportsWeb = fields.contains(.personal_web) && supportsPersonal
        schoolWeb = try fields.decodeIfPresent(Bool.self, forKey: .school_web)
        personalWeb = try fields.decodeIfPresent(Bool.self, forKey: .personal_web)
    }

    subscript(_ source: SharingSource) -> SharingMode? { source == .school ? school : personal }
    func webShare(_ source: SharingSource) -> Bool? { source == .school ? schoolWeb : personalWeb }
    func needsConfirmation(_ source: SharingSource) -> Bool {
        if source == .school { return !schoolConsented || school != .auto || webRevision(.school) == nil }
        switch personal {
        case .auto: return webRevision(.personal) == nil
        case .review: return supportsWeb && personalWeb == nil
        case .off: return false
        case nil: return true
        }
    }
    func webRevision(_ source: SharingSource) -> UUID? {
        guard supportsWeb, webShare(source) == true, let mode = self[source], mode != .off else { return nil }
        return source == .school ? schoolRevision : personalRevision
    }
}

struct SchoolProfile: Decodable {
    let user_id: String
    let email: String
    let eligible: Bool
    var settings: SharingSettings
    let default_model: String?
    let default_effort: String?
    var preferredProvider: SharingSource?

    private enum CodingKeys: String, CodingKey { case user_id, email, eligible, default_model, default_effort, preferred_provider }
    init(from decoder: Decoder) throws {
        let values = try decoder.container(keyedBy: CodingKeys.self)
        user_id = try values.decode(String.self, forKey: .user_id)
        email = try values.decode(String.self, forKey: .email)
        eligible = try values.decode(Bool.self, forKey: .eligible)
        default_model = try values.decodeIfPresent(String.self, forKey: .default_model)
        default_effort = try values.decodeIfPresent(String.self, forKey: .default_effort)
        preferredProvider = try values.decodeIfPresent(SharingSource.self, forKey: .preferred_provider)
        settings = try SharingSettings(from: decoder)
    }
}

enum StudyQACollection: String, CaseIterable {
    case beginner, community

    var badgeTitle: String { self == .beginner ? "事前" : "ユーザー" }
    var label: String { self == .beginner ? "事前に自動生成" : "利用者の質問から生成" }

    // Older Workers return both collections even when the client asks for only one.
    func includes(_ item: StudyQA) -> Bool {
        item.source == (self == .beginner ? "existing" : "shared")
    }
}

struct StudyQA: Decodable, Identifiable {
    let id: String
    let question: String
    let answer: String
    var published_at: String?
    var created_at: String?
    var updated_at: String?
    let source: String?
    let mine: Bool?
    let can_withdraw: Bool?
    var web_share_revision: UUID?

    static func newestFirst(_ items: [Self]) -> [Self] {
        let regular = Date.ISO8601FormatStyle()
        let precise = Date.ISO8601FormatStyle(includingFractionalSeconds: true)
        return items.map { item in
            let date = [item.published_at, item.created_at, item.updated_at].compactMap { $0 }.lazy.compactMap {
                (try? precise.parse($0)) ?? (try? regular.parse($0))
            }.first
            return (item, date ?? .distantPast)
        }.sorted { $0.1 > $1.1 }.map { $0.0 }
    }
}

/// Own each personal OAuth session and transcript under the ASV identity currently using this Mac.
@MainActor final class PersonalChatScope: ObservableObject {
    @Published private(set) var chat: StudyChat
    private var subscription: AnyCancellable?
    private var activity: AnyCancellable?
    private var publication: AnyCancellable?

    init(school: SchoolAI, makeChat: @escaping @MainActor (String?) -> StudyChat = { StudyChat(schoolAccount: $0) }) {
        chat = makeChat(school.currentAccount)
        observeActivity(school)
        subscription = school.$session.map { $0?.userID }.removeDuplicates().dropFirst().sink { [weak self, weak school] id in
            guard let self, let school else { return }
            self.chat.retire()
            self.chat = makeChat(id)
            self.observeActivity(school)
        }
    }

    private func observeActivity(_ school: SchoolAI) {
        let activeChat = chat
        publication = activeChat.$qaAccount.removeDuplicates().sink { [weak school, weak activeChat] account in
            guard let school, let activeChat else { return }
            school.bindPersonal(activeChat, account: account)
        }
        activity = chat.$isBusy.sink { [weak school] busy in school?.personalBusy = busy }
    }
}

private enum SchoolKeychain {
    static let query: [CFString: Any] = [
        kSecClass: kSecClassGenericPassword,
        kSecAttrService: "ASV.SchoolAI",
        kSecAttrAccount: "session.v1"
    ]

    static func load() throws -> SchoolSession? {
        var read = query
        read[kSecReturnData] = true
        var result: CFTypeRef?
        let status = SecItemCopyMatching(read as CFDictionary, &result)
        if status == errSecItemNotFound { return nil }
        guard status == errSecSuccess, let data = result as? Data else { throw keychainError }
        return try JSONDecoder().decode(SchoolSession.self, from: data)
    }

    static func save(_ session: SchoolSession?) throws {
        guard let session else {
            let status = SecItemDelete(query as CFDictionary)
            guard status == errSecSuccess || status == errSecItemNotFound else { throw keychainError }
            return
        }
        let data = try JSONEncoder().encode(session)
        let status = SecItemUpdate(query as CFDictionary, [kSecValueData: data] as CFDictionary)
        if status == errSecSuccess { return }
        guard status == errSecItemNotFound else { throw keychainError }
        var item = query
        item[kSecValueData] = data
        item[kSecAttrAccessible] = kSecAttrAccessibleWhenUnlockedThisDeviceOnly
        guard SecItemAdd(item as CFDictionary, nil) == errSecSuccess else { throw keychainError }
    }

    static var keychainError: LocalizedError { SchoolFailure("学校アカウントの接続情報をキーチェーンで読み書きできません。") }
}

private struct SchoolFailure: LocalizedError {
    let errorDescription: String?
    init(_ text: String) { errorDescription = text }
}

private struct SchoolConversation {
    var turns = [ChatTurn]()
    var draft = ""
}

enum QASharing {
    case working, none, pending(StudyQA), published(StudyQA), failed(String)
}

enum QADecisionStatus: String, Decodable {
    case published, pending, none, missing

    var announcement: String {
        switch self {
        case .published: return "このQ&Aは公開されています。"
        case .pending: return "このQ&Aは承認待ちです。"
        case .none, .missing: return "このQ&Aは公開されていません。"
        }
    }
}

private struct CandidateOrigin {
    let source: SharingSource
    let authorization: String
    let serial: String
    let context: String
    let webRevision: UUID?
    var publisher: PersonalQAAccount? = nil
}

@MainActor
final class SchoolAI: ObservableObject {
    @Published private(set) var session: SchoolSession?
    @Published private(set) var profile: SchoolProfile?
    @Published private(set) var useSchool = false
    @Published private(set) var changingAccount = false
    @Published private(set) var codeDestination: String?
    @Published private(set) var changingProvider = false
    @Published private(set) var unsavedProvider = false
    @Published private(set) var savingMode = false
    @Published var setupSource: SharingSource?
    @Published private(set) var status = ""
    @Published private(set) var answeringProblem: String?
    @Published private var threads = [String: SchoolConversation]()
    @Published private(set) var sharing = [UUID: QASharing]()
    @Published private(set) var publicRevision = 0
    @Published private(set) var externalSettings: SharingSettings?
    @Published private(set) var personalAccount: PersonalQAAccount?
    private weak var personalChat: StudyChat?
    private var externalEpoch = 0

    var usesExternalSharing: Bool { session == nil || profile?.eligible == false }
    var schoolReady: Bool { eligible && profile?.settings.needsConfirmation(.school) == false }
    func settings(for source: SharingSource) -> SharingSettings? {
        source == .personal && usesExternalSharing ? externalSettings : profile?.settings
    }
    func mode(for source: SharingSource) -> SharingMode? {
        if source == .personal, usesExternalSharing, personalAccount?.key == nil, personalAccount?.sharingDisabled == true { return .off }
        return settings(for: source)?[source]
    }

    fileprivate func bindPersonal(_ chat: StudyChat, account: PersonalQAAccount?) {
        let changed = personalChat !== chat || personalAccount != account
        personalChat = chat
        guard changed else { return }
        externalEpoch += 1
        externalSettings = nil
        personalAccount = account
        for (id, origin) in origins where origin.publisher != nil {
            origins.removeValue(forKey: id)
            sharing.removeValue(forKey: id)
        }
        publicRevision += 1
        if account == nil, usesExternalSharing, setupSource == .personal { setupSource = nil }
        if account != nil { Task { await refreshPersonalSharing() } }
    }

    func refreshPersonalSharing(prompt: Bool = true) async {
        guard usesExternalSharing, !savingMode, let account = personalAccount else { return }
        let version = externalEpoch
        do {
            if let key = account.key {
                let next = try await client().desktopAI("desktop-ai/personal/session", publicationKey: key, as: SharingSettings.self)
                guard externalEpoch == version, !savingMode, usesExternalSharing else { return }
                externalSettings = next
                clearDisabledSharing()
            }
            if prompt, !account.sharingDisabled, !useSchool, externalSettings?.needsConfirmation(.personal) ?? true {
                setupSource = .personal
            }
        } catch { if externalEpoch == version { status = error.localizedDescription } }
    }

    private let service: StudyWebService?
    private var origins = [UUID: CandidateOrigin]()
    private var work: Task<Void, Never>?
    private var refresh: Task<SchoolSession, Error>?
    private var generation = UUID()
    private var epoch = 0
    private var started = false
    private var rememberSession = false
    fileprivate var personalBusy = false
    private let saveSession: (SchoolSession?) throws -> Void

    convenience init() {
        self.init(service: try? .production(), load: SchoolKeychain.load, save: SchoolKeychain.save)
    }

    init(service: StudyWebService?, load: () throws -> SchoolSession?, save: @escaping (SchoolSession?) throws -> Void) {
        self.service = service
        self.saveSession = save
        do {
            session = try load()
            rememberSession = session != nil
            // A saved school login must not silently send a question on the personal plan while offline.
            useSchool = session != nil
        }
        catch { status = error.localizedDescription }
    }

    var eligible: Bool { profile?.eligible == true }
    func canShare(_ source: SharingSource) -> Bool {
        if source == .school { return schoolReady }
        guard let settings = settings(for: .personal), let mode = settings.personal, mode != .off,
              settings.personalRevision != nil, !settings.needsConfirmation(.personal) else { return false }
        return eligible || (usesExternalSharing && personalAccount?.key != nil)
    }
    var currentAccount: String? { session?.userID }

    func restore() async {
        guard !started else { return }
        started = true
        if session != nil { await reloadProfile() }
    }

    private func client() throws -> StudyWebService {
        guard let service else { throw SchoolFailure("学校のAIの接続設定を読み込めません。") }
        return service
    }

    private func requireGeneration(_ value: UUID) throws {
        try Task.checkCancellation()
        guard generation == value else { throw CancellationError() }
    }

    private func token() async throws -> String {
        guard let old = session else { throw SchoolFailure("学校アカウントでログインしてください。") }
        if old.expires.timeIntervalSinceNow > 75 { return old.access }
        if let refresh { return try await refresh.value.access }
        let owner = generation
        let task = Task {
            defer { if generation == owner { refresh = nil } }
            let new: SchoolSession
            do { new = try await client().renewSchoolSession(old.refresh) }
            catch let error as DesktopAIError where [400, 401].contains(error.status) {
                if owner == generation { signOut() }
                throw SchoolFailure("学校ログインの期限が切れました。再度ログインしてください。")
            }
            try requireGeneration(owner)
            guard new.userID == old.userID else { throw SchoolFailure("学校アカウントの接続を確認できません。") }
            if rememberSession { try saveSession(new) }
            session = new
            return new
        }
        refresh = task
        return try await task.value.access
    }

    func submitFeedback(_ draft: FeedbackDraft, id: UUID) async throws -> Int {
        struct Receipt: Decodable { let ok: Bool, id: Int }
        let owner = generation
        let access = session == nil ? nil : try await token()
        try requireGeneration(owner)
        let receipt = try await client().desktopAI("feedback", token: access, method: "POST",
                                                   body: draft.payload(id: id), as: Receipt.self)
        guard receipt.ok, receipt.id > 0 else { throw SchoolFailure("もう一度送信してください。") }
        return receipt.id
    }

    func requestCode(to address: String) async {
        guard !changingAccount, session == nil else { return }
        guard let email = StudyWebService.schoolEmail(address) else {
            status = "学校のメールアドレス（@st.spec.ed.jp）を入力してください。"
            return
        }
        changingAccount = true
        defer { changingAccount = false }
        do {
            try await client().requestSchoolCode(to: email)
            codeDestination = email
            status = "確認コードを送りました。最新のメールにある6桁を入力してください。"
        } catch { status = error.localizedDescription }
    }

    func cancelCode() {
        guard !changingAccount else { return }
        codeDestination = nil
        status = ""
    }

    func verifyCode(_ code: String, remember: Bool) async {
        guard let destination = codeDestination else { return }
        await authenticate(remember: remember) { try await $0.verifySchoolCode(email: destination, code: code) }
    }

    func signIn(email: String, password: String, remember: Bool = false) async {
        await authenticate(remember: remember) {
            try await $0.schoolSession(email: email.trimmingCharacters(in: .whitespacesAndNewlines), password: password)
        }
    }

    private func authenticate(remember: Bool, using exchange: (StudyWebService) async throws -> SchoolSession) async {
        guard !changingAccount, session == nil else { return }
        changingAccount = true
        defer { changingAccount = false }
        do {
            let new = try await exchange(client())
            if remember { try saveSession(new) }
            rememberSession = remember
            session = new
            codeDestination = nil
            useSchool = true
            try await fetchProfile(initial: true, prompt: true)
        } catch { status = error.localizedDescription }
    }

    func reloadProfile(prompt: Bool = true) async {
        guard session != nil, !changingAccount, !savingMode else { return }
        do { try await fetchProfile(initial: profile == nil, prompt: prompt) }
        catch { if !(error is CancellationError) { status = error.localizedDescription } }
    }

    @discardableResult
    private func fetchProfile(initial: Bool, prompt: Bool) async throws -> Bool {
        let owner = generation
        let version = epoch
        let profile = try await client().desktopAI("desktop-ai/session", token: token(), as: SchoolProfile.self)
        try requireGeneration(owner)
        guard profile.user_id == session?.userID, epoch == version else { return false }
        self.profile = profile
        clearDisabledSharing()
        if !profile.eligible { useSchool = false; unsavedProvider = false }
        else if !changingProvider, !unsavedProvider, answeringProblem == nil, !personalBusy {
            if let preferred = profile.preferredProvider { useSchool = preferred == .school }
            else if initial { useSchool = true }
        }
        if profile.eligible, prompt {
            if useSchool, profile.settings.needsConfirmation(.school) { setupSource = .school }
            else if profile.settings.supportsPersonal, profile.settings.needsConfirmation(.personal) { setupSource = .personal }
        }
        status = profile.eligible ? "" : "このASVアカウントでは個人のChatGPTを利用できます。"
        if !profile.eligible { await refreshPersonalSharing(prompt: prompt) }
        return true
    }

    func selectSchool(_ use: Bool) async {
        guard session != nil, answeringProblem == nil, !personalBusy, !changingProvider else { return }
        guard !use || eligible || profile == nil else { return }
        useSchool = use
        epoch += 1
        if profile?.preferredProvider != nil {
            let selected = use ? SharingSource.school : .personal
            let owner = generation
            changingProvider = true
            defer { if owner == generation { changingProvider = false; epoch += 1 } }
            do {
                struct Reply: Decodable { let preferred_provider: SharingSource }
                let reply = try await post("provider", ["provider": selected.rawValue], as: Reply.self)
                try requireGeneration(owner)
                guard reply.preferred_provider == selected else { throw SchoolFailure("選択したAIを確認できません。") }
                profile?.preferredProvider = selected
                unsavedProvider = false
                status = "質問に使うAIを「\(selected.title)」に設定しました。"
            } catch {
                guard owner == generation else { return }
                unsavedProvider = true
                status = "このMacでは「\(selected.title)」を使います。設定をほかの端末に同期できませんでした。"
            }
        }
        if use, eligible, profile?.settings.needsConfirmation(.school) == true { setupSource = .school }
        if !use, eligible, profile?.settings.supportsPersonal == true, profile?.settings.needsConfirmation(.personal) == true { setupSource = .personal }
    }

    func signOut() {
        do { if rememberSession { try saveSession(nil) } }
        catch { status = error.localizedDescription; return }
        generation = UUID()
        epoch += 1
        refresh?.cancel(); refresh = nil
        work?.cancel(); work = nil
        answeringProblem = nil
        session = nil
        rememberSession = false
        changingProvider = false
        unsavedProvider = false
        codeDestination = nil
        profile = nil
        threads = [:]
        origins.removeAll()
        sharing.removeAll()
        useSchool = false
        setupSource = nil
        status = ""
    }

    private func clearDisabledSharing() {
        for (turn, origin) in origins where !canShare(origin.source) {
            origins.removeValue(forKey: turn)
            sharing.removeValue(forKey: turn)
        }
    }

    @discardableResult
    func saveMode(_ mode: SharingMode, for source: SharingSource, reviewOnWeb: Bool = false) async -> Bool {
        guard !savingMode else { return false }
        let webShare = mode == .auto || (mode == .review && reviewOnWeb)
        if source == .personal, usesExternalSharing {
            return await saveExternalMode(mode, webShare: webShare)
        }
        guard eligible else { return false }
        if source == .school {
            guard mode != .review, profile?.settings.supportsSchoolConsent == true else {
                status = "学校AIの自動登録の利用条件を確認できません。「学校の利用資格を確認」から読み直してください。"
                return false
            }
        }
        // An older Worker treats every settings write as a school preference.
        guard source == .school || profile?.settings.supportsPersonal == true else { return false }
        let owner = generation
        savingMode = true
        epoch += 1
        defer { savingMode = false }
        do {
            let field = source == .school ? "mode" : "personal_mode"
            var fields: [String: Any] = [field: mode.rawValue, "source": source.rawValue]
            if source == .school { fields["school_auto_consent"] = mode == .auto }
            guard profile?.settings.supportsWeb == true else { throw SchoolFailure("Web版への掲載設定を読み直してください。") }
            fields["web_share"] = webShare
            let reply = try await post("settings", fields, as: SharingSettings.self)
            try requireGeneration(owner)
            guard reply[source] == mode, source != .school || reply.schoolConsented == (mode == .auto) else { throw SchoolFailure("登録方法を保存できませんでした。もう一度確認してください。") }
            if reply.webShare(source) != webShare || (mode == .auto && reply.webRevision(source) == nil) {
                throw SchoolFailure("Web版への掲載設定を保存できませんでした。もう一度確認してください。")
            }
            profile?.settings = reply
            clearDisabledSharing()
            setupSource = nil
            status = "\(source.title)で質問したときの、あなたの登録方法を「\(mode.title)」に設定しました。"
            if mode != .off {
                status += webShare ? "新しいQ&AはWeb版・Mac版・Windows版に掲載します。" : "承認したQ&AはMac版とWindows版に掲載します。"
            }
            return true
        } catch {
            if owner == generation { status = error.localizedDescription }
            return false
        }
    }

    private func saveExternalMode(_ mode: SharingMode, webShare: Bool) async -> Bool {
        guard let chat = personalChat, let account = personalAccount else { return false }
        savingMode = true
        externalEpoch += 1
        defer { savingMode = false }
        do {
            if mode == .off && account.key == nil {
                try chat.setLocalSharingOff()
            } else {
                let service = try client()
                let key = try await chat.enablePublisher { key, token, clientID in
                    struct Activation: Decodable { let ok: Bool }
                    let result = try await service.desktopAI("desktop-ai/personal/activate", publicationKey: key, method: "POST",
                                                             body: ["id_token": token, "client_id": clientID], as: Activation.self)
                    guard result.ok else { throw SchoolFailure("Q&A共有を有効にできませんでした。") }
                }
                guard usesExternalSharing, personalChat === chat, personalAccount?.key == key else { throw CancellationError() }
                let result = try await service.desktopAI("desktop-ai/personal/settings", publicationKey: key, method: "POST",
                    body: ["personal_mode": mode.rawValue, "web_share": webShare], as: SharingSettings.self)
                guard usesExternalSharing, personalChat === chat, personalAccount?.key == key else { throw CancellationError() }
                guard result.personal == mode, result.webShare(.personal) == webShare, mode != .auto || result.webRevision(.personal) != nil else { throw SchoolFailure("登録設定を確認できません。") }
                externalSettings = result
            }
            clearDisabledSharing()
            setupSource = nil
            status = "個人のChatGPTの登録方法を「" + mode.title + "」に設定しました。"
            return true
        } catch {
            if personalChat === chat { status = error.localizedDescription }
            return false
        }
    }

    private func post<T: Decodable>(_ path: String, _ body: [String: Any], as type: T.Type) async throws -> T {
        let owner = generation
        let access = try await token()
        try requireGeneration(owner)
        return try await client().desktopAI("desktop-ai/" + path, token: access, method: "POST", body: body, as: type)
    }

    func turns(_ serial: String) -> [ChatTurn] { threads[serial]?.turns ?? [] }
    func draft(_ serial: String) -> String { threads[serial]?.draft ?? "" }
    func setDraft(_ text: String, _ serial: String) { threads[serial, default: .init()].draft = text }
    func cancel() { work?.cancel() }

    /// Keep complete recent exchanges inside the Worker's per-request history limit.
    static func chatMessages(_ history: [ChatTurn], question: String) throws -> [[String: String]] {
        var remaining = 100_000 - question.utf16.count
        guard question.utf16.count <= 60_000 else { throw SchoolFailure("質問が長すぎます。短くして送信してください。") }
        var prior = [ChatTurn]()
        for turn in history.reversed() where turn.state == .complete {
            let promptSize = turn.question.utf16.count
            let answerSize = turn.answer.utf16.count
            guard prior.count < 31, promptSize <= 60_000, answerSize <= 60_000,
                  promptSize + answerSize <= remaining else { break }
            remaining -= promptSize + answerSize
            prior.append(turn)
        }
        var result = [[String: String]]()
        for turn in prior.reversed() {
            result.append(["role": "user", "content": turn.question])
            result.append(["role": "assistant", "content": turn.answer])
        }
        result.append(["role": "user", "content": question])
        return result
    }

    func send(_ serial: String, context: String) {
        guard eligible, useSchool, answeringProblem == nil else { return }
        guard schoolReady, let webRevision = profile?.settings.webRevision(.school) else { setupSource = .school; return }
        guard var thread = threads[serial] else { return }
        let question = thread.draft.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !question.isEmpty else { return }
        let turn = ChatTurn(question: question)
        let messages: [[String: String]]
        do { messages = try Self.chatMessages(thread.turns, question: question) }
        catch {
            var failed = turn
            failed.state = .interrupted(error.localizedDescription)
            thread.turns.append(failed)
            threads[serial] = thread
            return
        }
        let owner = generation
        let index = thread.turns.count
        thread.turns.append(turn)
        thread.draft = ""
        threads[serial] = thread
        answeringProblem = serial
        var fields: [String: Any] = ["turn_id": turn.id.uuidString, "serial": serial, "context": context,
                                    "messages": messages, "school_auto_consent": true]
        fields["web_share_revision"] = webRevision.uuidString.lowercased()
        work = Task {
            defer { if generation == owner { answeringProblem = nil; work = nil } }
            do {
                struct Reply: Decodable { let answer: String; let receipt: String?; let candidate: CandidateReply? }
                let result = try await post("chat", fields, as: Reply.self)
                try requireGeneration(owner)
                threads[serial]?.turns[index].answer = result.answer
                threads[serial]?.turns[index].state = .complete
                if let receipt = result.receipt {
                    origins[turn.id] = CandidateOrigin(source: .school, authorization: receipt, serial: serial, context: context, webRevision: webRevision)
                }
                if let candidate = result.candidate { show(candidate, for: turn.id) }
                else if result.receipt != nil { sharing[turn.id] = .failed("Q&Aの登録結果を確認できません。") }
            } catch {
                guard generation == owner else { return }
                let message = Task.isCancelled ? "回答を中止しました。" : error.localizedDescription
                threads[serial]?.turns[index].state = .interrupted(message)
                if threads[serial]?.draft.isEmpty == true { threads[serial]?.draft = question }
                if (error as? DesktopAIError)?.code == "school_auto_consent_required" {
                    await reloadProfile()
                }
            }
        }
    }

    /// Capture consent when the question is sent, independently of the currently displayed problem.
    func personalCompletion(serial: String, context: String) -> ((ChatTurn) -> Void)? {
        guard canShare(.personal), let settings = settings(for: .personal), let revision = settings.personalRevision else { return nil }
        let webRevision = settings.webRevision(.personal)
        let publisher = usesExternalSharing ? personalAccount : nil
        let owner = generation
        return { [weak self] turn in
            guard let self, self.generation == owner, self.canShare(.personal), turn.state == .complete,
                  self.settings(for: .personal)?.personalRevision == revision,
                  publisher == (self.usesExternalSharing ? self.personalAccount : nil) else { return }
            self.origins[turn.id] = CandidateOrigin(source: .personal, authorization: revision.uuidString, serial: serial, context: context, webRevision: webRevision, publisher: publisher)
            Task { await self.makeCandidate(turn) }
        }
    }

    func makeCandidate(_ turn: ChatTurn) async {
        guard let origin = origins[turn.id], canShare(origin.source), turn.state == .complete else { return }
        if let current = sharing[turn.id] {
            guard case .failed = current else { return }
        }
        let owner = generation
        sharing[turn.id] = .working
        do {
            if let account = origin.publisher, let key = account.key {
                guard let chat = personalChat, account == personalAccount else { return }
                // Recheck the account and consent before generation and again before uploading the summary.
                let verified = try await client().desktopAI("desktop-ai/personal/session", publicationKey: key, as: SharingSettings.self)
                try requireGeneration(owner)
                guard account == personalAccount, canShare(.personal), origins[turn.id] != nil else { return }
                if verified.personalRevision != externalSettings?.personalRevision {
                    await refreshPersonalSharing(prompt: false)
                    if account == personalAccount, origins[turn.id] != nil { sharing[turn.id] = QASharing.none }
                    return
                }
                guard verified.personal != .off, !verified.needsConfirmation(.personal), verified.personalRevision?.uuidString == origin.authorization else {
                    sharing[turn.id] = QASharing.none
                    return
                }
                let summary = try await chat.sharedSummary(turn: turn, context: origin.context, account: account)
                try requireGeneration(owner)
                guard account == personalAccount, canShare(.personal), origins[turn.id] != nil,
                      externalSettings?.personalRevision?.uuidString == origin.authorization else { return }
                guard let summary else { sharing[turn.id] = QASharing.none; return }
                var fields: [String: Any] = ["turn_id": turn.id.uuidString, "serial": origin.serial,
                    "question": summary.question, "answer": summary.answer, "personal_revision": origin.authorization.lowercased()]
                fields["web_share_revision"] = origin.webRevision?.uuidString.lowercased()
                let result = try await client().desktopAI("desktop-ai/personal/candidate", publicationKey: key,
                                                           method: "POST", body: fields, as: CandidateReply.self)
                try requireGeneration(owner)
                guard account == personalAccount, origins[turn.id] != nil else { return }
                show(result, for: turn.id)
                return
            }
            var fields: [String: Any] = ["turn_id": turn.id.uuidString, "source": origin.source.rawValue,
                                         "serial": origin.serial, "context": origin.context,
                                         "prompt": turn.question, "answer": turn.answer]
            fields["web_share_revision"] = origin.webRevision?.uuidString.lowercased()
            if origin.source == .personal {
                // Check remote consent without sending the private turn. The Worker then repeats
                // the revision check atomically with claiming and publishing the candidate.
                let current = try await fetchProfile(initial: false, prompt: false)
                try requireGeneration(owner)
                guard current, canShare(.personal), profile?.settings.personalRevision?.uuidString == origin.authorization else {
                    sharing[turn.id] = QASharing.none
                    return
                }
                fields["personal_revision"] = origin.authorization.lowercased()
            } else { fields["receipt"] = origin.authorization }
            let reply = try await post("candidate", fields, as: CandidateReply.self)
            try requireGeneration(owner)
            guard origins[turn.id] != nil, canShare(origin.source) else { return }
            show(reply, for: turn.id)
        } catch {
            if owner == generation, origins[turn.id] != nil, canShare(origin.source) { sharing[turn.id] = .failed(error.localizedDescription) }
        }
    }

    private struct CandidateReply: Decodable { let status: String; let item: StudyQA? }

    private func show(_ reply: CandidateReply, for turn: UUID) {
        switch (reply.status, reply.item) {
        case ("published", let item?):
            sharing[turn] = .published(item)
            publicRevision += 1
        case ("pending", let item?): sharing[turn] = .pending(item)
        case ("error", _): sharing[turn] = .failed("Q&Aの登録に失敗しました。")
        default: sharing[turn] = QASharing.none
        }
    }

    @discardableResult
    func decide(_ item: StudyQA, action: String, turn: UUID? = nil) async throws -> QADecisionStatus {
        struct Reply: Decodable { let status: QADecisionStatus }
        let owner = generation
        var fields: [String: Any] = ["id": item.id, "action": action]
        if action == "approve" { fields["web_share_revision"] = item.web_share_revision?.uuidString.lowercased() }
        let result: Reply
        if usesExternalSharing, let key = personalAccount?.key {
            do {
                result = try await client().desktopAI("desktop-ai/personal/decision", publicationKey: key, method: "POST", body: fields, as: Reply.self)
            } catch let error as DesktopAIError where action == "withdraw" && session != nil && [401, 403, 404].contains(error.status) {
                // A former student or ASV administrator can still withdraw via the school identity.
                try requireGeneration(owner)
                result = try await post("decision", fields, as: Reply.self)
            }
            guard personalAccount?.key == key else { throw CancellationError() }
        } else { result = try await post("decision", fields, as: Reply.self) }
        try requireGeneration(owner)
        if let turn {
            switch result.status {
            case .published: sharing[turn] = .published(item)
            case .pending: sharing[turn] = .pending(item)
            case .none, .missing: sharing[turn] = QASharing.none
            }
        }
        if result.status == .none || result.status == .missing {
            for (id, state) in sharing {
                if case .published(let other) = state, other.id == item.id { sharing[id] = QASharing.none }
            }
        }
        publicRevision += 1
        return result.status
    }

    func publicQA(_ serial: String, collection: StudyQACollection) async throws -> [StudyQA] {
        struct Reply: Decodable { let items: [StudyQA] }
        let owner = generation
        let key = collection == .community && usesExternalSharing ? personalAccount?.key : nil
        let access = collection == .community && session != nil ? try? await token() : nil
        try Task.checkCancellation()
        let query = [URLQueryItem(name: "serial", value: serial), URLQueryItem(name: "collection", value: collection.rawValue)]
        let reply: Reply
        do { reply = try await client().desktopAI("desktop-ai/qa", token: access, publicationKey: key, query: query, as: Reply.self) }
        catch let error as DesktopAIError where (access != nil || key != nil) && [401, 403].contains(error.status) {
            try Task.checkCancellation()
            reply = try await client().desktopAI("desktop-ai/qa", query: query, as: Reply.self)
        }
        if access != nil { try requireGeneration(owner) }
        if let key, key != personalAccount?.key { throw CancellationError() }
        return reply.items.filter(collection.includes)
    }
}
