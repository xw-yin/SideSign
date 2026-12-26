//
//  RemoteAnisetteDataProvider.swift
//  SideSign
//
//  Created by Magesh K on 07/09/26.
//  Copyright © 2026 SideSign. All rights reserved.
//

import Foundation
import AnisetteKit

public struct RemoteAnisetteDataProvider: AnisetteDataProvider, Sendable {
    public var requiresLocalLibraries: Bool { false }

    public let serverURL: URL

    private final class ProvisioningSessionManager: @unchecked Sendable {
        private let lock = NSLock()
        private var routing: String?
        var routingInfo: String? {
            get { lock.withLock { routing } }
            set { lock.withLock { routing = newValue } }
        }
        private var counter: UInt32 = 0
        private var activeSessions: [UInt32: URLSessionWebSocketTask] = [:]

        func store(_ task: URLSessionWebSocketTask) -> UInt32 {
            lock.withLock {
                counter &+= 1
                if counter == 0 { counter = 1 }
                activeSessions[counter] = task
                return counter
            }
        }

        func retrieve(for session: UInt32) -> URLSessionWebSocketTask? {
            lock.withLock {
                activeSessions.removeValue(forKey: session)
            }
        }

        var isPrepared: Bool { lock.withLock { activeSessions[0] != nil } }
        func prepare(_ socket: URLSessionWebSocketTask) { lock.withLock { activeSessions[0] = socket } }
        func takePrepared() -> URLSessionWebSocketTask? { retrieve(for: 0) }

        func cancelAll() {
            lock.withLock {
                for task in activeSessions.values {
                    task.cancel(with: .normalClosure, reason: nil)
                }
                activeSessions.removeAll()
            }
        }
    }

    private let sessionManager = ProvisioningSessionManager()

    // AnisetteKit's response type only exposes OTP and machine ID.
    var routingInfo: String? { sessionManager.routingInfo }

    private let persist: (@Sendable (Data) throws -> Void)?

    public init(serverURL: URL, persist: (@Sendable (Data) throws -> Void)? = nil) {
        self.persist = persist
        self.serverURL = serverURL
    }

    public struct AnisetteClientInfo: Codable, Sendable {
        public let clientInfo: String
        public let userAgent: String

        enum CodingKeys: String, CodingKey {
            case clientInfo = "client_info"
            case userAgent = "user_agent"
        }
    }

    public func fetchClientInfo() async throws -> AnisetteClientInfo {
        let baseURL = serverURL.absoluteString.trimmingCharacters(in: CharacterSet(charactersIn: "/"))
        guard let url = URL(string: "\(baseURL)/v3/client_info") else {
            throw AnisetteError.invalidURL
        }
        var request = URLRequest(url: url)
        request.cachePolicy = .reloadIgnoringLocalCacheData
        request.timeoutInterval = Constants.Anisette.serverValidationTimeout

        let (data, response) = try await URLSession.shared.data(for: request)
        guard let httpResp = response as? HTTPURLResponse, httpResp.isSuccess else {
            let status = (response as? HTTPURLResponse)?.statusCode ?? -1
            throw AnisetteError.badServerResponse(statusCode: status, payload: "Failed to fetch client_info from \(serverURL.absoluteString)")
        }

        return try JSONDecoder().decode(AnisetteClientInfo.self, from: data)
    }

    public func getAnisetteHeaders(
        libDir: String,
        provisioningDir: String,
        identifier: [UInt8],
        adiPb: [UInt8]
    ) async throws -> AnisetteDataResponse {
        try await getAnisetteHeaders(
            libDir: libDir,
            provisioningDir: provisioningDir,
            identifier: identifier,
            adiPb: adiPb,
            sim: nil,
            deviceID: nil,
            localUserID: nil
        )
    }

    public func getAnisetteHeaders(
        libDir: String,
        provisioningDir: String,
        identifier: [UInt8],
        adiPb: [UInt8],
        sim: String? = nil,
        deviceID: String? = nil,
        localUserID: String? = nil
    ) async throws -> AnisetteDataResponse {
        // anisette-v3 servers Base64-decode the identifier and use the first
        // 16 bytes as the ADI identity; sending hex makes them provision for
        // garbage bytes, and Apple then rejects the CPIM with HTTP 401.
        let cleanIdentifier = Data(identifier).base64EncodedString()
        let baseURL = serverURL.absoluteString.trimmingCharacters(in: CharacterSet(charactersIn: "/"))

        guard !adiPb.isEmpty, let url = URL(string: "\(baseURL)/\(Constants.URLs.v3GetHeaders)") else {
            throw AnisetteError.invalidAnisetteData
        }
        var request = URLRequest(url: url)
        request.timeoutInterval = Constants.Anisette.remoteRequestTimeout
        request.httpMethod = "POST"
        request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        request.cachePolicy = .reloadIgnoringLocalCacheData
        var payload = ["identifier": cleanIdentifier, "adi_pb": Data(adiPb).base64EncodedString()]
        if let sim {
            guard !sim.isEmpty, let deviceID, let localUserID else { throw AnisetteError.invalidAnisetteData }
            payload["sim"] = sim
            payload["device_id"] = deviceID
            payload["md_lu"] = localUserID
        }
        request.httpBody = try JSONSerialization.data(withJSONObject: payload)
        let (data, response) = try await URLSession.shared.data(for: request)
        guard let http = response as? HTTPURLResponse, http.isSuccess else {
            throw AnisetteError.badServerResponse(statusCode: (response as? HTTPURLResponse)?.statusCode ?? -1,
                                                  payload: "v3/get_headers")
        }
        let json = try JSONDecoder().decode([String: String].self, from: data)
        if json["result"] == "GetHeadersError" {
            if json["message"]?.contains("-45061") == true {
                throw AnisetteError.incorrectlyProvisioned(payload: "-45061")
            }
            throw AnisetteError.badServerResponse(statusCode: http.statusCode, payload: "GetHeadersError")
        }
        let responseData = try AnisetteDataResponse(from: json)
        if let routing = json["X-Apple-I-MD-RINFO"], UInt64(routing) != nil {
            sessionManager.routingInfo = routing
        }
        return responseData
    }

    func closeProvisioning() { sessionManager.cancelAll() }

    public func startProvision(
        libDir: String,
        provisioningDir: String,
        identifier: [UInt8],
        spim: [UInt8]
    ) async throws -> (cpim: Data, session: UInt32) {
        if !sessionManager.isPrepared { try await prepare(identifier: identifier) }
        guard let webSocketTask = sessionManager.takePrepared() else { throw CancellationError() }
        do {
            try await sendWebSocketJSON(["spim": Data(spim).base64EncodedString()], to: webSocketTask)
            let json = try await receiveWebSocketJSON(from: webSocketTask)
            guard json["result"] as? String == "GiveEndProvisioningData",
                  let value = json["cpim"] as? String, let cpim = Data(base64Encoded: value), !cpim.isEmpty else {
                throw AnisetteError.invalidAnisetteData
            }
            return (cpim, sessionManager.store(webSocketTask))
        } catch {
            webSocketTask.cancel(with: .goingAway, reason: nil)
            throw error
        }
    }

    // Confirm the v3 peer is ready before AnisetteKit starts Apple provisioning.
    func prepare(identifier: [UInt8]) async throws {
        let baseURL = serverURL.absoluteString.trimmingCharacters(in: CharacterSet(charactersIn: "/"))
        guard let httpURL = URL(string: "\(baseURL)/\(Constants.URLs.v3ProvisioningSession)"),
              var webSocketComponents = URLComponents(url: httpURL, resolvingAgainstBaseURL: true) else {
            throw AnisetteError.invalidURL
        }
        webSocketComponents.scheme = (webSocketComponents.scheme == "http") ? "ws" : "wss"
        guard let webSocketURL = webSocketComponents.url else {
            throw AnisetteError.invalidURL
        }

        let webSocketTask = URLSession.shared.webSocketTask(with: webSocketURL)
        webSocketTask.resume()

        do {
            let hello = try await receiveWebSocketJSON(from: webSocketTask)
            guard hello["result"] as? String == "GiveIdentifier" else { throw AnisetteError.invalidAnisetteData }
            try await sendWebSocketJSON(["identifier": Data(identifier).base64EncodedString()], to: webSocketTask)
            let ready = try await receiveWebSocketJSON(from: webSocketTask)
            guard ready["result"] as? String == "GiveStartProvisioningData" else {
                throw AnisetteError.invalidAnisetteData
            }
            sessionManager.prepare(webSocketTask)
        } catch {
            webSocketTask.cancel(with: .goingAway, reason: nil)
            throw error
        }
    }

    public func endProvision(
        libDir: String,
        provisioningDir: String,
        identifier: [UInt8],
        session: UInt32,
        ptm: [UInt8],
        tk: [UInt8]
    ) async throws -> Data {
        guard let webSocketTask = sessionManager.retrieve(for: session) else {
            throw AnisetteError.badServerResponse(statusCode: -1, payload: "Active WebSocket session not found for id \(session)")
        }
        defer {
            webSocketTask.cancel(with: .normalClosure, reason: nil)
        }

        let ptmBase64 = Data(ptm).base64EncodedString()
        let tkBase64 = Data(tk).base64EncodedString()
        try await sendWebSocketJSON(["ptm": ptmBase64, "tk": tkBase64], to: webSocketTask)

        while true {
            let json = try await receiveWebSocketJSON(from: webSocketTask)
            guard let result = json["result"] as? String else {
                throw AnisetteError.badServerResponse(statusCode: -1, payload: "Missing result in WebSocket response")
            }

            switch result {
            case "ProvisioningSuccess":
                guard let adiPbStr = json["adi_pb"] as? String,
                      let adiPbData = Data(base64Encoded: adiPbStr), !adiPbData.isEmpty else {
                    throw AnisetteError.badServerResponse(statusCode: -1, payload: "Missing/invalid adi_pb in ProvisioningSuccess")
                }
                try persist?(adiPbData)
                return adiPbData

            default:
                let msg = json["message"] as? String ?? result
                throw AnisetteError.badServerResponse(statusCode: -1, payload: "Remote provisioning end error: \(msg)")
            }
        }
    }

    private func sendWebSocketJSON(_ dict: [String: String], to webSocketTask: URLSessionWebSocketTask) async throws {
        let data = try JSONSerialization.data(withJSONObject: dict)
        guard let str = String(data: data, encoding: .utf8) else {
            throw AnisetteError.invalidAnisetteData
        }
        try await webSocketTask.send(.string(str))
    }

    private func receiveWebSocketJSON(from webSocketTask: URLSessionWebSocketTask) async throws -> [String: Any] {
        let timeout = Task {
            try await Task.sleep(nanoseconds: 15_000_000_000)
            webSocketTask.cancel(with: .goingAway, reason: nil)
        }
        defer { timeout.cancel() }
        let msg = try await withTaskCancellationHandler {
            try await webSocketTask.receive()
        } onCancel: {
            webSocketTask.cancel(with: .goingAway, reason: nil)
        }
        let str: String
        switch msg {
        case .string(let s):
            str = s
        case .data(let d):
            str = String(data: d, encoding: .utf8) ?? ""
        @unknown default:
            str = ""
        }
        guard let jsonData = str.data(using: .utf8),
              let json = try JSONSerialization.jsonObject(with: jsonData) as? [String: Any] else {
            throw AnisetteError.invalidAnisetteData
        }
        return json
    }
}
