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
    private func json<T: Decodable>(_ request: URLRequest, as: T.Type) async throws -> T {
        let (data, response) = try await transport(request)
        guard (200...299).contains(response.statusCode) else {
            let obj = (try? JSONSerialization.jsonObject(with: data)) as? [String: Any]
            let code = obj?["code"] as? String ?? obj?["error_code"] as? String ?? obj?["error"] as? String ?? ""
            let text = obj?["message"] as? String ?? ""
            let hint: String
            switch response.statusCode {
            case 401: hint = "ログイン情報を確認してください。学校アカウントで再度ログインできます。"
            case 403: hint = "このアカウントでは学校のAIを利用できません。"
            case 429 where code.contains("budget") || code.contains("spend_limit"):
                hint = "今月の学校AIの利用上限に達しました。"
            case 429: hint = "学校のAIが混み合っています。時間をおいて再度お試しください。"
            default: hint = "サーバーに接続できません（HTTP \(response.statusCode)）。"
            }
            throw DesktopAIError(status: response.statusCode, code: code,
                                 message: text.range(of: "[ぁ-龯]", options: .regularExpression) == nil ? hint : text)
        }
        return try JSONDecoder().decode(T.self, from: data)
    }

    public func schoolSession(email: String, password: String) async throws -> SchoolSession {
        try await exchange("password", ["email": email, "password": password])
    }

    public func renewSchoolSession(_ refresh: String) async throws -> SchoolSession {
        try await exchange("refresh_token", ["refresh_token": refresh])
    }

    private func exchange(_ grant: String, _ fields: [String: String]) async throws -> SchoolSession {
        struct TokenReply: Decodable {
            struct User: Decodable { let id: String; let email: String }
            let access_token: String
            let refresh_token: String
            let expires_in: Double
            let user: User
        }
        let auth = database.deletingLastPathComponent().deletingLastPathComponent().appendingPathComponent("auth/v1/token")
        var req = try request(auth, query: [.init(name: "grant_type", value: grant)], databaseRequest: true)
        req.httpMethod = "POST"
        req.setValue("application/json", forHTTPHeaderField: "Content-Type")
        req.httpBody = try JSONEncoder().encode(fields)
        let reply = try await json(req, as: TokenReply.self)
        return .init(userID: reply.user.id, email: reply.user.email, access: reply.access_token,
                     refresh: reply.refresh_token, expires: Date().addingTimeInterval(reply.expires_in))
    }

    public func desktopAI<T: Decodable>(_ path: String, token: String? = nil, query: [URLQueryItem] = [],
                                        method: String = "GET", body: [String: Any]? = nil, as: T.Type) async throws -> T {
        var req = try request(aiWorker.appendingPathComponent(path), query: query)
        req.timeoutInterval = 150
        req.httpMethod = method
        if let token { req.setValue("Bearer " + token, forHTTPHeaderField: "Authorization") }
        if let body {
            req.setValue("application/json", forHTTPHeaderField: "Content-Type")
            req.httpBody = try JSONSerialization.data(withJSONObject: body)
        }
        return try await json(req, as: T.self)
    }
}
