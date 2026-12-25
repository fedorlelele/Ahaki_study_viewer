import Foundation

public struct SchoolSession: Codable, Equatable, Sendable {
    public let userID: String
    public let email: String
    public let access: String
    public let refresh: String
    public let expires: Date
}

public struct DesktopAIError: LocalizedError {
    public let status: Int
    public let code: String
    public let message: String
    public var errorDescription: String? { message }
}

extension StudyWebService {
    private func responseData(_ request: URLRequest) async throws -> Data {
        let (data, response) = try await transport(request)
        guard (200...299).contains(response.statusCode) else {
            let obj = (try? JSONSerialization.jsonObject(with: data)) as? [String: Any]
            let code = obj?["code"] as? String ?? obj?["error_code"] as? String ?? obj?["error"] as? String ?? ""
            let text = obj?["message"] as? String ?? ""
            let hint: String
            let path = request.url?.path
            switch (response.statusCode, path) {
            case (429, "/feedback"): hint = "時間をおいてもう一度送信してください。"
            case (_, "/feedback"): hint = "フィードバックを送信できません（HTTP \(response.statusCode)）。"
            case (429, "/auth/v1/otp"), (429, "/auth/v1/verify"):
                hint = "短時間に認証が繰り返されました。しばらく待ってからお試しください。"
            case (400...499, "/auth/v1/verify"):
                hint = "確認コードを検証できません。最新のメールの6桁を確認し、期限が切れた場合は再送してください。"
            case (400...499, "/auth/v1/otp"):
                hint = "確認コードを送信できません。メールアドレスを確認してもう一度お試しください。"
            case (500...599, "/auth/v1/otp"):
                hint = "確認コードのメールを送信できません。時間をおいてもう一度お試しください。"
            case (401, _): hint = "ログイン情報を確認してください。学校アカウントで再度ログインできます。"
            case (403, _): hint = "このアカウントでは学校のAIを利用できません。"
            case (429, _) where code.contains("budget") || code.contains("spend_limit"):
                hint = "今月の学校AIの利用上限に達しました。"
            case (429, _): hint = "学校のAIが混み合っています。時間をおいて再度お試しください。"
            default: hint = "サーバーに接続できません（HTTP \(response.statusCode)）。"
            }
            throw DesktopAIError(status: response.statusCode, code: code,
                                 message: text.range(of: "[ぁ-龯]", options: .regularExpression) == nil ? hint : text)
        }
        return data
    }

    private func json<T: Decodable>(_ request: URLRequest, as: T.Type) async throws -> T {
        try JSONDecoder().decode(T.self, from: await responseData(request))
    }

    public static func schoolEmail(_ value: String) -> String? {
        let email = value.trimmingCharacters(in: .whitespacesAndNewlines).lowercased()
        guard email.range(of: #"^[^@\s]+@st\.spec\.ed\.jp\z"#, options: .regularExpression) != nil else { return nil }
        return email
    }

    public static func schoolCode(_ value: String) -> String? {
        let digits = value.trimmingCharacters(in: .whitespacesAndNewlines)
            .folding(options: .widthInsensitive, locale: Locale(identifier: "ja_JP"))
        guard digits.utf8.count == 6, digits.utf8.allSatisfy({ (48...57).contains($0) }) else { return nil }
        return digits
    }

    private func authRequest(_ path: String, query: [URLQueryItem] = [], body: [String: Any]) throws -> URLRequest {
        let auth = database.deletingLastPathComponent().deletingLastPathComponent().appendingPathComponent("auth/v1/" + path)
        var req = try request(auth, query: query, databaseRequest: true)
        req.httpMethod = "POST"
        req.setValue("application/json", forHTTPHeaderField: "Content-Type")
        req.httpBody = try JSONSerialization.data(withJSONObject: body)
        return req
    }

    public func requestSchoolCode(to address: String) async throws {
        guard let email = Self.schoolEmail(address) else {
            throw DesktopAIError(status: 400, code: "invalid_email", message: "学校のメールアドレス（@st.spec.ed.jp）を入力してください。")
        }
        _ = try await responseData(authRequest("otp", body: ["email": email, "create_user": true]))
    }

    public func verifySchoolCode(email address: String, code: String) async throws -> SchoolSession {
        guard let email = Self.schoolEmail(address), let token = Self.schoolCode(code) else {
            throw DesktopAIError(status: 400, code: "invalid_code", message: "学校メールに届いた6桁の確認コードを入力してください。")
        }
        let result = try await sessionReply(authRequest("verify", body: ["email": email, "token": token, "type": "email"]))
        guard Self.schoolEmail(result.email) == email else {
            throw DesktopAIError(status: 403, code: "unexpected_account", message: "確認したメールとログイン結果が一致しません。最初からやり直してください。")
        }
        return result
    }

    public func schoolSession(email: String, password: String) async throws -> SchoolSession {
        try await exchange("password", ["email": email, "password": password])
    }

    public func renewSchoolSession(_ refresh: String) async throws -> SchoolSession {
        try await exchange("refresh_token", ["refresh_token": refresh])
    }

    private func exchange(_ grant: String, _ fields: [String: String]) async throws -> SchoolSession {
        try await sessionReply(authRequest("token", query: [.init(name: "grant_type", value: grant)], body: fields))
    }

    private func sessionReply(_ request: URLRequest) async throws -> SchoolSession {
        struct TokenReply: Decodable {
            struct User: Decodable { let id: String; let email: String }
            let access_token: String
            let refresh_token: String
            let expires_in: Double
            let user: User
        }
        let reply = try await json(request, as: TokenReply.self)
        return .init(userID: reply.user.id, email: reply.user.email, access: reply.access_token,
                     refresh: reply.refresh_token, expires: Date().addingTimeInterval(reply.expires_in))
    }

    public func desktopAI<T: Decodable>(_ path: String, token: String? = nil, publicationKey: String? = nil, query: [URLQueryItem] = [],
                                        method: String = "GET", body: [String: Any]? = nil, as: T.Type) async throws -> T {
        var req = try request(aiWorker.appendingPathComponent(path), query: query)
        req.timeoutInterval = path == "feedback" ? 25 : 150
        req.httpMethod = method
        if let token { req.setValue("Bearer " + token, forHTTPHeaderField: "Authorization") }
        if let publicationKey { req.setValue(publicationKey, forHTTPHeaderField: "X-ASV-Personal-Key") }
        if let body {
            req.setValue("application/json", forHTTPHeaderField: "Content-Type")
            req.httpBody = try JSONSerialization.data(withJSONObject: body)
        }
        return try await json(req, as: T.self)
    }
}
