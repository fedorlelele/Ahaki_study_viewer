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

struct SchoolModel: Decodable, Identifiable {
    let id: String
    let efforts: [String]
}

struct SchoolProfile: Decodable {
    let user_id: String
    let email: String
    let eligible: Bool
    var mode: SharingMode?
    let models: [SchoolModel]
    let default_model: String?
    let default_effort: String?
}

struct StudyQA: Decodable, Identifiable {
    let id: String
    let question: String
    let answer: String
    let source: String?
    let mine: Bool?
    let can_withdraw: Bool?
}

/// Own each personal OAuth session and transcript under the ASV identity currently using this Mac.
@MainActor final class PersonalChatScope: ObservableObject {
    @Published private(set) var chat: StudyChat
    private var subscription: AnyCancellable?

    init(school: SchoolAI, makeChat: @escaping @MainActor (String?) -> StudyChat = { StudyChat(schoolAccount: $0) }) {
        chat = makeChat(school.currentAccount)
        subscription = school.$session.map { $0?.userID }.removeDuplicates().dropFirst().sink { [weak self] id in
            self?.chat.retire()
            self?.chat = makeChat(id)
        }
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
    let receipt: String
    let serial: String
    let context: String
}

@MainActor
final class SchoolAI: ObservableObject {
    @Published private(set) var session: SchoolSession?
    @Published private(set) var profile: SchoolProfile?
    @Published private(set) var useSchool = false
    @Published private(set) var changingAccount = false
    @Published private(set) var savingMode = false
    @Published var showSetup = false
    @Published private(set) var status = ""
    @Published private(set) var answeringProblem: String?
    @Published private(set) var model = ""
    @Published var effort = "auto"
    @Published private var threads = [String: SchoolConversation]()
    @Published private(set) var sharing = [UUID: QASharing]()
    @Published private(set) var publicRevision = 0

    private let service: StudyWebService?
    private(set) var personalShareable = Set<UUID>()
    func allowPersonalCandidate(_ id: UUID) { if canShare { personalShareable.insert(id) } }
    private var receipts = [UUID: CandidateOrigin]()
    private var work: Task<Void, Never>?
    private var refresh: Task<SchoolSession, Error>?
    private var generation = UUID()
    private var epoch = 0
    private var started = false
    private let saveSession: (SchoolSession?) throws -> Void

    convenience init() {
        self.init(service: try? .production(), load: SchoolKeychain.load, save: SchoolKeychain.save)
    }

    init(service: StudyWebService?, load: () throws -> SchoolSession?, save: @escaping (SchoolSession?) throws -> Void) {
        self.service = service
        self.saveSession = save
        do {
            session = try load()
            // A saved school login must not silently send a question on the personal plan while offline.
            useSchool = session != nil
        }
        catch { status = error.localizedDescription }
    }

    var eligible: Bool { profile?.eligible == true }
    var canShare: Bool { eligible && profile?.mode != nil && profile?.mode != .off }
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
            try saveSession(new)
            session = new
            return new
        }
        refresh = task
        return try await task.value.access
    }

    func signIn(email: String, password: String) async {
        guard !changingAccount, session == nil else { return }
        changingAccount = true
        defer { changingAccount = false }
        do {
            let new = try await client().schoolSession(email: email.trimmingCharacters(in: .whitespacesAndNewlines), password: password)
            try saveSession(new)
            session = new
            useSchool = true
            try await fetchProfile(initial: true, prompt: true)
        } catch { status = error.localizedDescription }
    }

    func reloadProfile(prompt: Bool = true) async {
        guard session != nil, !changingAccount, !savingMode else { return }
        do { try await fetchProfile(initial: profile == nil, prompt: prompt) }
        catch { if !(error is CancellationError) { status = error.localizedDescription } }
    }

    private func fetchProfile(initial: Bool, prompt: Bool) async throws {
        let owner = generation
        let version = epoch
        let profile = try await client().desktopAI("desktop-ai/session", token: token(), as: SchoolProfile.self)
        try requireGeneration(owner)
        guard profile.user_id == session?.userID, epoch == version else { return }
        self.profile = profile
        if !canShare { clearSharing() }
        if initial || !profile.eligible { useSchool = profile.eligible }
        if !profile.models.contains(where: { $0.id == model }) {
            selectModel(profile.default_model ?? profile.models.first?.id ?? "")
        }
        if profile.eligible, profile.mode == nil, prompt { showSetup = true }
        status = profile.eligible ? "" : "このASVアカウントでは個人のChatGPTを利用できます。"
    }

    func selectSchool(_ use: Bool) {
        guard session != nil, answeringProblem == nil else { return }
        guard !use || eligible || profile == nil else { return }
        useSchool = use
    }

    func selectModel(_ id: String) {
        model = id
        let choices = profile?.models.first(where: { $0.id == id })?.efforts ?? []
        if let value = profile?.default_effort, choices.contains(value) { effort = value }
        else { effort = choices.first ?? "auto" }
    }

    func signOut() {
        do { try saveSession(nil) }
        catch { status = error.localizedDescription; return }
        generation = UUID()
        epoch += 1
        refresh?.cancel(); refresh = nil
        work?.cancel(); work = nil
        answeringProblem = nil
        session = nil
        profile = nil
        threads = [:]
        clearSharing()
        useSchool = false
        showSetup = false
        model = ""
        status = ""
    }

    private func clearSharing() {
        receipts.removeAll()
        sharing.removeAll()
        personalShareable.removeAll()
    }

    func saveMode(_ mode: SharingMode) async {
        guard eligible, !savingMode else { return }
        let owner = generation
        savingMode = true
        epoch += 1
        defer { savingMode = false }
        do {
            struct Reply: Decodable { let mode: SharingMode }
            let reply = try await post("settings", ["mode": mode.rawValue], as: Reply.self)
            try requireGeneration(owner)
            profile?.mode = reply.mode
            if mode == .off { clearSharing() }
            showSetup = false
            status = "登録方法を「\(mode.title)」に設定しました。"
        } catch { if owner == generation { status = error.localizedDescription } }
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
        guard eligible, useSchool, answeringProblem == nil, var thread = threads[serial] else { return }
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
        let allowCandidate = canShare
        let index = thread.turns.count
        thread.turns.append(turn)
        thread.draft = ""
        threads[serial] = thread
        answeringProblem = serial
        let fields: [String: Any] = ["turn_id": turn.id.uuidString, "serial": serial, "context": context,
                                    "messages": messages, "model": model, "effort": effort]
        work = Task {
            defer { if generation == owner { answeringProblem = nil; work = nil } }
            do {
                struct Reply: Decodable { let answer: String; let receipt: String? }
                let result = try await post("chat", fields, as: Reply.self)
                try requireGeneration(owner)
                threads[serial]?.turns[index].answer = result.answer
                threads[serial]?.turns[index].state = .complete
                if allowCandidate, canShare, let receipt = result.receipt, let completed = threads[serial]?.turns[index] {
                    receipts[turn.id] = CandidateOrigin(receipt: receipt, serial: serial, context: context)
                    Task { await makeCandidate(completed, serial: serial, context: context, personal: false) }
                }
            } catch {
                guard generation == owner else { return }
                let message = Task.isCancelled ? "回答を中止しました。" : error.localizedDescription
                threads[serial]?.turns[index].state = .interrupted(message)
                if threads[serial]?.draft.isEmpty == true { threads[serial]?.draft = question }
            }
        }
    }

    func makeCandidate(_ turn: ChatTurn, serial: String, context: String, personal: Bool) async {
        guard eligible, canShare, turn.state == .complete else { return }
        if let current = sharing[turn.id] {
            guard case .failed = current else { return }
        }
        var fields: [String: Any] = ["turn_id": turn.id.uuidString, "source": personal ? "personal" : "school",
                                    "serial": serial, "context": context, "prompt": turn.question, "answer": turn.answer]
        if personal {
            guard personalShareable.contains(turn.id) else { return }
            fields["personal_opt_in"] = true
        }
        else {
            guard let origin = receipts[turn.id], origin.serial == serial, origin.context == context else { return }
            fields["receipt"] = origin.receipt
        }
        let owner = generation
        sharing[turn.id] = .working
        do {
            struct Reply: Decodable { let status: String; let item: StudyQA? }
            let reply = try await post("candidate", fields, as: Reply.self)
            try requireGeneration(owner)
            guard canShare else { return }
            switch (reply.status, reply.item) {
            case ("published", let item?) where !personal:
                sharing[turn.id] = .published(item)
                publicRevision += 1
            case ("pending", let item?): sharing[turn.id] = .pending(item)
            default: sharing[turn.id] = .none as QASharing
            }
        } catch {
            if owner == generation, canShare { sharing[turn.id] = .failed(error.localizedDescription) }
        }
    }

    @discardableResult
    func decide(_ item: StudyQA, action: String, turn: UUID? = nil) async throws -> QADecisionStatus {
        struct Reply: Decodable { let status: QADecisionStatus }
        let owner = generation
        let result = try await post("decision", ["id": item.id, "action": action], as: Reply.self)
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

    func publicQA(_ serial: String) async throws -> [StudyQA] {
        struct Reply: Decodable { let items: [StudyQA] }
        let owner = generation
        let access = session == nil ? nil : try? await token()
        try Task.checkCancellation()
        let query = [URLQueryItem(name: "serial", value: serial)]
        let reply: Reply
        do { reply = try await client().desktopAI("desktop-ai/qa", token: access, query: query, as: Reply.self) }
        catch let error as DesktopAIError where access != nil && [401, 403].contains(error.status) {
            try Task.checkCancellation()
            return try await client().desktopAI("desktop-ai/qa", query: query, as: Reply.self).items
        }
        if access != nil { try requireGeneration(owner) }
        return reply.items
    }
}
