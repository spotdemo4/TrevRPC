// The editions scenario of interop/README.md: calls EditionsEcho, whose messages are in an edition
// 2024 file, and checks every field of both responses, presence included.

import TrevRPC

typealias EditionsPoint = Trevrpc_Interop_V1_EditionsPoint

func point(_ x: Int32, _ y: Int32) -> EditionsPoint {
    var point = EditionsPoint()
    point.x = x
    point.y = y
    return point
}

func editions(_ c: Clients) async throws {
    let client = Trevrpc_Interop_V1_EditionsEchoClient(c.channel)

    var request = Trevrpc_Interop_V1_EditionsRequest()
    // Explicit presence: present though empty.
    request.text = ""
    request.count = 41
    request.point = point(-1, 2)
    request.packed = [1, 2, 300]
    request.expanded = [4, 5, 70000]
    request.openLevel = .high
    request.closedLevel = .high
    request.points = [point(1, 2), point(3, 4)]
    let full = try await client.unary(request)
    try expect(true, full.textPresent, "text_present")
    try expect(true, full.hasText, "text presence")
    try expect("", full.text, "text")
    try expect(42, full.count, "count")
    try expect(true, full.hasPoint, "point presence")
    try expect(point(2, -1), full.point, "point")
    try expect([4, 5, 70000], full.packed, "packed")
    try expect([1, 2, 300], full.expanded, "expanded")
    try expect(true, full.hasOpenLevel, "open_level presence")
    try expect(.high, full.openLevel, "open_level")
    try expect(true, full.hasClosedLevel, "closed_level presence")
    try expect(.high, full.closedLevel, "closed_level")
    try expect([point(3, 4), point(1, 2)], full.points, "points")

    // Nothing set: what the server must not invent, and the implicit field it adds one to.
    let empty = try await client.unary(Trevrpc_Interop_V1_EditionsRequest())
    try expect(false, empty.textPresent, "text_present")
    try expect(false, empty.hasText, "text presence")
    try expect(1, empty.count, "count")
    try expect(false, empty.hasPoint, "point presence")
    try expect([], empty.packed, "packed")
    try expect([], empty.expanded, "expanded")
    try expect(false, empty.hasOpenLevel, "open_level presence")
    try expect(false, empty.hasClosedLevel, "closed_level presence")
    try expect([], empty.points, "points")
}
