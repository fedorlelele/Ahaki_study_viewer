import Foundation

public struct StudyDeepDive: Codable, Sendable {
    public let explanation: String
    let serial: String?
}

extension QuestionSync {
    private struct Reply: Codable {
        let found: Bool
        let data: StudyDeepDive?
    }

    private func deepDiveFile(_ serial: String) throws -> URL {
        guard serial.range(of: #"^[AB][0-9]{2}-[0-9]{3}\z"#, options: .regularExpression) != nil
        else { throw StudySyncError.catalog }
        return directory.appendingPathComponent("deep-dive", isDirectory: true).appendingPathComponent(serial + ".json")
    }

    public func savedDeepDive(for question: ExamQuestion) -> StudyDeepDive? {
        guard let file = try? deepDiveFile(question.id),
              let saved = try? JSONDecoder().decode(Reply.self, from: Data(contentsOf: file)) else { return question.deepDive }
        return saved.data
    }

    public func refreshDeepDive(_ serial: String, using service: StudyWebService) async throws -> StudyDeepDive? {
        let file = try deepDiveFile(serial)
        let request = try service.request(service.aiWorker.appendingPathComponent("ai/deep_dive"),
                                          query: [URLQueryItem(name: "serial", value: serial)])
        let (bytes, _) = try await service.fetch(request)
        let reply = try JSONDecoder().decode(Reply.self, from: bytes)
        if reply.found {
            guard let item = reply.data, item.serial == serial,
                  !item.explanation.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty else { throw StudySyncError.catalog }
        } else if reply.data != nil { throw StudySyncError.catalog }
        try Task.checkCancellation()
        // Keep the public result, including a confirmed removal, available between launches.
        do {
            try FileManager.default.createDirectory(at: file.deletingLastPathComponent(), withIntermediateDirectories: true)
            try bytes.write(to: file, options: .atomic)
        } catch { /* A read-only or full disk still permits reading the online result. */ }
        return reply.data
    }
}
