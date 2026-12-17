// The delivery scenarios of interop/README.md: `unreliable` (datagram messages) and `droppable`
// (message streams).

import TrevRPC

let unreliableRequests = 50
/// Too large for a datagram, compressed or not.
let unreliableLargeSize = 4096
let droppableRequests = 20
let droppableLargeSize = 16384

/// Base64 digits from the same xorshift generator as the other clients'.
func incompressible(_ count: Int) -> String {
    let digits = Array("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/")
    var state: UInt64 = 0x9E37_79B9_7F4A_7C15
    var out = ""
    out.reserveCapacity(count)
    for _ in 0..<count {
        state ^= state << 13
        state ^= state >> 7
        state ^= state << 17
        out.append(digits[Int(state % 64)])
    }
    return out
}

/// Small messages that may travel as datagrams both ways, and one too large for a datagram.
func unreliable(_ c: Clients) async throws {
    let large = incompressible(unreliableLargeSize)
    let messages = (0..<unreliableRequests).map(String.init) + [large]
    var pending = Set(messages)
    var responses = 0
    let call = Trevrpc_Interop_V1_UnreliableEchoClient(c.channel).bidi()
    func receive() async throws -> Bool {
        guard let response = try await call.receive() else { return false }
        guard pending.contains(response.message), response.index == 0 else {
            throw ScenarioError(
                description: "unexpected or repeated response (\(response.message.prefix(32)), \(response.index))")
        }
        pending.remove(response.message)
        responses += 1
        return true
    }
    for message in messages.prefix(unreliableRequests) {
        try await call.send(request(message, count: 1))
    }
    // The stream may overtake the datagrams still queued, and the server drops those that arrive
    // after the requests end: send the rest once one came back.
    guard try await receive() else {
        throw ScenarioError(description: "the stream ended before the first response")
    }
    try await call.send(request(large, count: 1))
    await call.closeSend()
    while try await receive() {}
    let status = try await call.status()
    if pending.contains(large) {
        throw ScenarioError(description: "the 4096-byte echo, which cannot be a datagram, is missing")
    }
    let received = try metadataCount(status.metadata, "interop-received")
    let datagrams = try metadataCount(status.metadata, "interop-datagrams-received")
    let total = messages.count
    guard c.channel.transport == .quic else {
        try expect([total, total, 0], [responses, received, datagrams], "responses, received, datagrams")
        return
    }
    guard (1...total).contains(received), datagrams >= 1 else {
        throw ScenarioError(
            description:
                "on QUIC: interop-received = \(received), interop-datagrams-received = \(datagrams); want 1...\(total) and at least 1"
        )
    }
    guard c.channel.datagramsReceived > 0 else {
        throw ScenarioError(
            description: "the connection received no DATAGRAM frames, so the server sent no response as a datagram")
    }
}

/// Twenty large requests sent without waiting, then superseded, then a last one that has the server
/// supersede the large responses it is still writing. Which large messages are dropped depends on
/// timing: every response must be one that was sent, at most once, and "first" and "last", which
/// nothing supersedes, must be there.
func droppable(_ c: Clients) async throws {
    try await droppableScenario(c, tagged: false)
}

/// `droppable` with message options: the large requests are of group 1 and layer 1, a key of group 2
/// follows them, and both supersedes, the client's by group and the server's by layer, spare the
/// key, whose response must arrive. A request of group 1 sent after the client's supersede is
/// dropped by the client on native QUIC, where it would go on a message stream, and arrives on a
/// reliable transport. The key and the server's response to it go with an urgency of their own, which
/// exercises per-message priority; the scenario cannot check what it does to the order of arrival.
func droppableTagged(_ c: Clients) async throws {
    try await droppableScenario(c, tagged: true)
}

private func droppableScenario(_ c: Clients, tagged: Bool) async throws {
    // Distinct messages of the full size, so that a repeated response is told from a repeated
    // request.
    let digits = incompressible(droppableLargeSize).dropFirst(2)
    func large(_ index: Int) -> String { (index < 10 ? "0\(index)" : "\(index)") + digits }
    let larges = (0..<droppableRequests).map(large)
    let keyMessage = large(droppableRequests)
    let requests = tagged ? 4 + droppableRequests : 2 + droppableRequests
    let total = requests + 2
    var counts: [String: Int] = [:]
    func key(_ message: String, _ index: UInt32) -> String { "\(message)#\(index)" }
    let call = Trevrpc_Interop_V1_DroppableEchoClient(c.channel).bidi()
    func receive() async throws -> Bool {
        guard let response = try await call.receive() else { return false }
        counts[key(response.message, response.index), default: 0] += 1
        return true
    }
    try await call.send(request("first", count: 1))
    guard try await receive() else {
        throw ScenarioError(description: "the stream ended before the first response")
    }
    var last = request("last", count: 3)
    last.supersede = true
    if tagged {
        let stale = MessageOptions(group: 1, layer: 1)
        for message in larges {
            var large = request(message, count: 1)
            large.group = stale.group
            large.layer = UInt32(stale.layer)
            try await call.send(large, options: stale)
        }
        let current = MessageOptions(group: 2)
        let keyOptions = MessageOptions(group: 2, urgency: 0)
        var keyRequest = request(keyMessage, count: 1)
        keyRequest.group = keyOptions.group
        keyRequest.urgency = UInt32(keyOptions.urgency!)
        try await call.send(keyRequest, options: keyOptions)
        call.supersedeRequests(.beforeGroup(2))
        // Sent after the supersede, but of a group below 2: the client drops it where it would go
        // on a message stream.
        var late = request("late", count: 1)
        late.group = stale.group
        late.layer = UInt32(stale.layer)
        try await call.send(late, options: stale)
        last.group = current.group
        last.supersedeFromLayer = 1
        try await call.send(last, options: current)
    } else {
        for message in larges {
            try await call.send(request(message, count: 1))
        }
        call.supersedeRequests()
        try await call.send(last)
    }
    await call.closeSend()
    while try await receive() {}
    let status = try await call.status()

    // The server sends these after the supersede that could drop the others; neither supersede
    // selects the key.
    let required =
        [key("first", 0), key("last", 0), key("last", 1), key("last", 2)] + (tagged ? [key(keyMessage, 0)] : [])
    let lateKey = key("late", 0)
    let sent = Set(required + larges.map { key($0, 0) } + (tagged ? [lateKey] : []))
    for (response, times) in counts where times > 1 || !sent.contains(response) {
        throw ScenarioError(description: "unexpected or repeated response (\(response.prefix(32))) x\(times)")
    }
    let missing = required.filter { counts[$0] == nil }
    guard missing.isEmpty else {
        throw ScenarioError(description: "responses missing: \(missing)")
    }
    let received = try metadataCount(status.metadata, "interop-received")
    let streams = try metadataCount(status.metadata, "interop-message-streams-received")
    let responses = counts.values.reduce(0, +)
    if tagged {
        let late = counts[lateKey] != nil
        let reliable = c.channel.transport != .quic
        guard late == reliable else {
            throw ScenarioError(
                description:
                    "on \(c.channel.transport): the late request's response arrived = \(late), want \(reliable): it is of a group superseded before it was sent"
            )
        }
    }
    guard c.channel.transport == .quic else {
        try expect([total, requests, 0], [responses, received, streams], "responses, received, message streams")
        return
    }
    // The late request never leaves the client.
    let most = tagged ? requests - 1 : requests
    let least = most - droppableRequests
    guard (least...most).contains(received), streams >= 1 else {
        throw ScenarioError(
            description:
                "on QUIC: interop-received = \(received), interop-message-streams-received = \(streams); want \(least)...\(most) and at least 1"
        )
    }
}
