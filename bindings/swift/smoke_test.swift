import Foundation

enum SmokeFailure: Error, CustomStringConvertible {
    case message(String)
    var description: String {
        switch self {
        case .message(let msg): return msg
        }
    }
}

func assertTrue(_ cond: Bool, _ msg: String) throws {
    if !cond {
        throw SmokeFailure.message("Assertion failed: \(msg)")
    }
}

final class SmokeObserver: QueryObserver {
    private var emissions: [String] = []
    private let condition = NSCondition()

    func onRows(rowsJson: String) {
        condition.lock()
        emissions.append(rowsJson)
        condition.broadcast()
        condition.unlock()
    }

    func mark() -> Int {
        condition.lock()
        defer { condition.unlock() }
        return emissions.count
    }

    func waitFor(
        since startIndex: Int,
        timeoutSecs: TimeInterval = 10.0,
        label: String,
        predicate: ([ [String: Any] ]) -> Bool
    ) throws -> [[String: Any]] {
        let deadline = Date().addingTimeInterval(timeoutSecs)
        condition.lock()
        defer { condition.unlock() }

        while true {
            if startIndex < emissions.count {
                for i in startIndex..<emissions.count {
                    let raw = emissions[i]
                    if let data = raw.data(using: .utf8),
                       let parsed = try? JSONSerialization.jsonObject(with: data) as? [[String: Any]],
                       predicate(parsed) {
                        return parsed
                    }
                }
            }
            if Date() >= deadline {
                let latest = emissions.last ?? "<none>"
                throw SmokeFailure.message(
                    "Timed out waiting for observer (\(label)); total emissions=\(emissions.count), latest=\(latest)"
                )
            }
            condition.wait(until: deadline)
        }
    }
}

final class SmokeTableObserver: TableChangeObserver {
    private var events: [[String]] = []
    private let condition = NSCondition()

    func onTablesChanged(tables: [String]) {
        condition.lock()
        events.append(tables)
        condition.broadcast()
        condition.unlock()
    }

    func mark() -> Int {
        condition.lock()
        defer { condition.unlock() }
        return events.count
    }

    func count() -> Int {
        condition.lock()
        defer { condition.unlock() }
        return events.count
    }

    func waitFor(
        since startIndex: Int,
        timeoutSecs: TimeInterval = 10.0,
        label: String,
        predicate: ([String]) -> Bool
    ) throws -> [String] {
        let deadline = Date().addingTimeInterval(timeoutSecs)
        condition.lock()
        defer { condition.unlock() }

        while true {
            if startIndex < events.count {
                for i in startIndex..<events.count {
                    if predicate(events[i]) {
                        return events[i]
                    }
                }
            }
            if Date() >= deadline {
                let latest = events.last?.joined(separator: ",") ?? "<none>"
                throw SmokeFailure.message(
                    "Timed out waiting for table observer (\(label)); total events=\(events.count), latest=\(latest)"
                )
            }
            condition.wait(until: deadline)
        }
    }
}

func parseJsonArray(_ raw: String) throws -> [[String: Any]] {
    guard let data = raw.data(using: .utf8),
          let arr = try JSONSerialization.jsonObject(with: data) as? [[String: Any]] else {
        throw SmokeFailure.message("Expected JSON array, got: \(raw)")
    }
    return arr
}

func parseJsonObject(_ raw: String) throws -> [String: Any] {
    guard let data = raw.data(using: .utf8),
          let obj = try JSONSerialization.jsonObject(with: data) as? [String: Any] else {
        throw SmokeFailure.message("Expected JSON object, got: \(raw)")
    }
    return obj
}

func run() throws {
    let args = CommandLine.arguments
    guard args.count >= 4 else {
        throw SmokeFailure.message("Usage: smoke_test <wsUrl> <token> <dbPath>")
    }
    let wsUrl = args[1]
    let token = args[2]
    let dbPath = args[3]

    let schemaJson = """
    {
      "tables": [
        {
          "name": "tasks",
          "columns": [
            { "name": "workspace_id", "col_type": "Text", "nullable": false },
            { "name": "title", "col_type": "Text", "nullable": false },
            { "name": "done", "col_type": "Boolean", "nullable": false, "default_sql": "0" },
            { "name": "priority", "col_type": "Integer", "nullable": false, "default_sql": "0" }
          ],
          "indexes": [
            { "name": "idx_tasks_ws_done", "columns": ["workspace_id", "done"], "unique": false }
          ]
        }
      ]
    }
    """

    let options = MobileConnectOptions(
        wsUrl: wsUrl,
        clientId: "swift-smoke-client-1",
        dbPath: dbPath,
        token: token,
        slices: ["workspace:ws1"],
        schemaJson: schemaJson,
        initialBackoffMs: 100,
        maxBackoffMs: 2000,
        refreshBeforeExpiryMs: 30000,
        pingIntervalMs: 15000,
        pongTimeoutMs: 5000,
        connectTimeoutMs: 5000,
        sliceTables: ["workspace": ["tasks"]]
    )

    let client = try WarpSyncMobileClient.connect(options: options)
    defer {
        _ = try? client.shutdown()
    }

    // 1. Wait for initial snapshot sync.
    try client.waitSynced(timeoutMs: 10_000)
    let status = try parseJsonObject(try client.statusJson())
    try assertTrue((status["state"] as? String) == "Synced", "expected Synced status, got \(status)")
    try assertTrue((status["connected"] as? Bool) == true, "expected connected=true")
    try assertTrue((status["active_slices"] as? [String]) == ["workspace:ws1"], "unexpected status active_slices: \(status)")
    try assertTrue((status["synced_slices"] as? [String]) == ["workspace:ws1"], "unexpected status synced_slices: \(status)")

    let slices = try client.activeSlices()
    try assertTrue(slices == ["workspace:ws1"], "unexpected activeSlices: \(slices)")

    let initialCursor = try client.cursor(slice: "workspace:ws1")
    try assertTrue(initialCursor != nil, "expected initial cursor for workspace:ws1")

    // 2. Execute direct typed & parameterized SQLite queries.
    let allRows = try parseJsonArray(
        try client.queryJson(
            sql: "SELECT id, workspace_id, title, done, priority FROM tasks ORDER BY id ASC",
            paramsJson: nil
        )
    )
    try assertTrue(allRows.count == 3, "expected 3 initial rows, got \(allRows.count)")
    try assertTrue((allRows[0]["id"] as? String) == "t1", "expected t1 first")

    let doneRows = try parseJsonArray(
        try client.queryJson(
            sql: "SELECT id, title, done FROM tasks WHERE workspace_id = ?1 AND done = ?2 ORDER BY id ASC",
            paramsJson: #"["ws1", true]"#
        )
    )
    try assertTrue(doneRows.count == 1 && (doneRows[0]["id"] as? String) == "t2", "expected t2 done row")

    // Idempotent applySchemaJson + updateToken sanity checks.
    let diff = try parseJsonObject(try client.applySchemaJson(schemaJson: schemaJson))
    try assertTrue((diff["resync_triggered"] as? Bool) == false, "unexpected resync_triggered")
    client.updateToken(token: token, slices: ["workspace:ws1"])

    // 3. Subscribe with QueryObserver and TableChangeObserver, and verify initial emission.
    let observer = SmokeObserver()
    let subId = try client.subscribeQuery(
        sql: "SELECT id, title, done FROM tasks WHERE workspace_id = 'ws1' AND done = 0 ORDER BY id ASC",
        paramsJson: nil,
        watchedTables: ["tasks"],
        observer: observer
    )

    let tableObserver = SmokeTableObserver()
    let tableSub = try client.subscribeTables(tables: nil, observer: tableObserver)

    let initialEmission = try observer.waitFor(since: 0, label: "initial subscription") { rows in
        rows.count == 2
    }
    try assertTrue(initialEmission.count == 2, "expected 2 open tasks initially")

    // 4. Apply an optimistic mutation and verify both QueryObserver and TableChangeObserver receive it.
    let beforeOpt = observer.mark()
    let beforeOptTable = tableObserver.mark()
    let opsJson = """
    [
      {
        "op": "upsert",
        "table": "tasks",
        "id": "t-swift",
        "row": {
          "workspace_id": "ws1",
          "title": "Swift optimistic draft",
          "done": false,
          "priority": 42
        }
      }
    ]
    """
    try client.mutateOptimistic(
        requestId: "req-swift-1",
        slice: "workspace:ws1",
        opsJson: opsJson
    )
    let pendingAfterOpt = try client.pendingCount()
    try assertTrue(pendingAfterOpt == 1, "expected pendingCount=1, got \(pendingAfterOpt)")

    let optRows = try observer.waitFor(since: beforeOpt, label: "optimistic write") { rows in
        rows.contains { row in
            (row["id"] as? String) == "t-swift" &&
            (row["title"] as? String) == "Swift optimistic draft"
        }
    }
    try assertTrue(optRows.count == 3, "expected 3 open tasks with optimistic row")

    let optChangedTables = try tableObserver.waitFor(since: beforeOptTable, label: "optimistic tasks change") { tables in
        tables.contains("tasks")
    }
    try assertTrue(optChangedTables.contains("tasks"), "expected tasks in table change event")

    // 5. Signal the test harness to commit the authoritative Postgres tx + wakeup.
    let beforeCommit = observer.mark()
    let beforeCommitTable = tableObserver.mark()
    print("OPTIMISTIC_READY")
    fflush(stdout)

    // 6. Wait for authoritative reconciliation from Postgres via warpsync-server.
    let reconciledRows = try observer.waitFor(
        since: beforeCommit,
        timeoutSecs: 15.0,
        label: "authoritative Postgres reconciliation"
    ) { rows in
        rows.contains { row in
            (row["id"] as? String) == "t-swift" &&
            (row["title"] as? String) == "Authoritative title from Postgres"
        }
    }
    try assertTrue(reconciledRows.count == 3, "expected 3 open tasks after reconciliation")
    _ = try tableObserver.waitFor(since: beforeCommitTable, label: "reconciled tasks change") { tables in
        tables.contains("tasks")
    }

    let pendingAfterReconcile = try client.pendingCount()
    try assertTrue(pendingAfterReconcile == 0, "expected pendingCount=0 after reconciliation, got \(pendingAfterReconcile)")

    let afterCursor = try client.cursor(slice: "workspace:ws1") ?? 0
    try assertTrue(afterCursor > (initialCursor ?? 0), "expected cursor to advance")

    // 7. Dynamic ref-counted subscribeSlice (authorized via Postgres slice_auth_sql) + waitForSlice + waitForPriority
    //    + warm unsubscribe() vs evictSlice() vs unsubscribeAndEvict().
    let beforeWs2Table = tableObserver.mark()
    let ws2Handle = try client.subscribeSlice(
        slice: "workspace:ws2",
        options: MobileSliceOptions(priority: 1, ttlMs: nil)
    )
    try assertTrue(ws2Handle.slice() == "workspace:ws2", "unexpected ws2Handle.slice(): \(ws2Handle.slice())")
    try client.waitForSlice(slice: "workspace:ws2", timeoutMs: 10_000)
    try client.waitForPriority(maxPriority: 1, timeoutMs: 10_000)

    let ws2Rows = try parseJsonArray(
        try client.queryJson(
            sql: "SELECT id, title, priority FROM tasks WHERE workspace_id = ?1 ORDER BY id ASC",
            paramsJson: #"["ws2"]"#
        )
    )
    try assertTrue(
        ws2Rows.count == 1 && (ws2Rows[0]["id"] as? String) == "t-ws2",
        "expected on-demand ws2 row t-ws2, got \(ws2Rows)"
    )
    _ = try tableObserver.waitFor(since: beforeWs2Table, label: "ws2 snapshot table change") { tables in
        tables.contains("tasks")
    }

    // Warm unsubscribe (idempotent) stops live updates while keeping local SQLite rows and cursor warm.
    ws2Handle.unsubscribe()
    ws2Handle.unsubscribe()

    let ws2RowsWarm = try parseJsonArray(
        try client.queryJson(
            sql: "SELECT id FROM tasks WHERE workspace_id = ?1 ORDER BY id ASC",
            paramsJson: #"["ws2"]"#
        )
    )
    try assertTrue(
        ws2RowsWarm.count == 1 && (ws2RowsWarm[0]["id"] as? String) == "t-ws2",
        "expected ws2 row to persist after warm unsubscribe(), got \(ws2RowsWarm)"
    )
    try assertTrue(
        try client.cursor(slice: "workspace:ws2") != nil,
        "expected ws2 cursor to persist after warm unsubscribe()"
    )

    // Explicit evictSlice() wipes workspace:ws2 rows and cursor cleanly while preserving workspace:ws1.
    let beforeEvictTable = tableObserver.mark()
    try client.evictSlice(slice: "workspace:ws2")
    let ws2RowsEvicted = try parseJsonArray(
        try client.queryJson(
            sql: "SELECT id FROM tasks WHERE workspace_id = ?1 ORDER BY id ASC",
            paramsJson: #"["ws2"]"#
        )
    )
    try assertTrue(
        ws2RowsEvicted.isEmpty,
        "expected ws2 rows to be wiped after evictSlice(), got \(ws2RowsEvicted)"
    )
    try assertTrue(
        try client.cursor(slice: "workspace:ws2") == nil,
        "expected ws2 cursor to be cleared after evictSlice()"
    )
    _ = try tableObserver.waitFor(since: beforeEvictTable, label: "ws2 eviction table change") { tables in
        tables.contains("tasks")
    }

    let ws1RowsAfterEvict = try parseJsonArray(
        try client.queryJson(
            sql: "SELECT id FROM tasks WHERE workspace_id = ?1 ORDER BY id ASC",
            paramsJson: #"["ws1"]"#
        )
    )
    try assertTrue(
        ws1RowsAfterEvict.count == 4,
        "expected ws1 rows (4) to remain untouched after evicting ws2, got \(ws1RowsAfterEvict.count)"
    )

    // Re-subscribe workspace:ws2 with a long TTL and verify unsubscribeAndEvict() wipes rows immediately.
    let ws2Handle2 = try client.subscribeSlice(
        slice: "workspace:ws2",
        options: MobileSliceOptions(priority: 1, ttlMs: 60_000)
    )
    try client.waitForSlice(slice: "workspace:ws2", timeoutMs: 10_000)
    let ws2RowsResynced = try parseJsonArray(
        try client.queryJson(
            sql: "SELECT id FROM tasks WHERE workspace_id = ?1 ORDER BY id ASC",
            paramsJson: #"["ws2"]"#
        )
    )
    try assertTrue(
        ws2RowsResynced.count == 1 && (ws2RowsResynced[0]["id"] as? String) == "t-ws2",
        "expected ws2 row after re-subscribe, got \(ws2RowsResynced)"
    )

    ws2Handle2.unsubscribeAndEvict()
    ws2Handle2.unsubscribeAndEvict()
    let ws2RowsImmediateEvict = try parseJsonArray(
        try client.queryJson(
            sql: "SELECT id FROM tasks WHERE workspace_id = ?1 ORDER BY id ASC",
            paramsJson: #"["ws2"]"#
        )
    )
    try assertTrue(
        ws2RowsImmediateEvict.isEmpty,
        "expected ws2 rows to be wiped immediately after unsubscribeAndEvict(), got \(ws2RowsImmediateEvict)"
    )

    // 8. Phase 6: Co-located local SQLite + FTS5 writes via executeLocalBatch / executeLocal + synced-table write rejection.
    let beforeLocalTable = tableObserver.mark()
    let batchRes = try client.executeLocalBatch(
        sql: """
        CREATE TABLE local_notes (id TEXT PRIMARY KEY, body TEXT NOT NULL);
        CREATE VIRTUAL TABLE local_notes_fts USING fts5(id, body);
        """
    )
    try assertTrue(batchRes.touchedTables.contains("local_notes"), "expected local_notes in batch touchedTables: \(batchRes.touchedTables)")

    let insertRes = try client.executeLocal(
        sql: "INSERT INTO local_notes (id, body) VALUES (?1, ?2)",
        paramsJson: #"["note-1", "Swift co-located FTS5 note"]"#
    )
    try assertTrue(insertRes.rowsAffected == 1, "expected rowsAffected=1, got \(insertRes.rowsAffected)")
    try assertTrue(insertRes.touchedTables == ["local_notes"], "unexpected touchedTables: \(insertRes.touchedTables)")

    let ftsInsertRes = try client.executeLocal(
        sql: "INSERT INTO local_notes_fts (id, body) VALUES (?1, ?2)",
        paramsJson: #"["note-1", "Swift co-located FTS5 note"]"#
    )
    try assertTrue(ftsInsertRes.rowsAffected == 1, "expected FTS5 rowsAffected=1")

    let ftsMatches = try parseJsonArray(
        try client.queryJson(
            sql: "SELECT id FROM local_notes_fts WHERE local_notes_fts MATCH ?1",
            paramsJson: #"["FTS5"]"#
        )
    )
    try assertTrue(
        ftsMatches.count == 1 && (ftsMatches[0]["id"] as? String) == "note-1",
        "expected FTS5 match for note-1, got \(ftsMatches)"
    )

    _ = try tableObserver.waitFor(since: beforeLocalTable, label: "local_notes change") { tables in
        tables.contains("local_notes")
    }

    // Attempting a direct SQL write to a synced table MUST be rejected by the authorizer.
    var rejectedSyncedWrite = false
    do {
        _ = try client.executeLocal(
            sql: "INSERT INTO tasks (id, workspace_id, title, done, priority) VALUES (?1, ?2, ?3, ?4, ?5)",
            paramsJson: #"["illegal-1", "ws1", "Should fail", 0, 0]"#
        )
    } catch MobileSyncError.Client(_) {
        rejectedSyncedWrite = true
    }
    try assertTrue(rejectedSyncedWrite, "expected executeLocal to reject direct write to synced tasks table")

    // Unsubscribe TableChangeObserver (idempotently) and verify no more events arrive.
    tableSub.unsubscribe()
    tableSub.unsubscribe()
    let countAfterUnsub = tableObserver.count()
    _ = try client.executeLocal(
        sql: "INSERT INTO local_notes (id, body) VALUES (?1, ?2)",
        paramsJson: #"["note-2", "After table unsubscribe"]"#
    )
    Thread.sleep(forTimeInterval: 0.15)
    try assertTrue(
        tableObserver.count() == countAfterUnsub,
        "expected no table observer events after unsubscribe"
    )

    // 9. Unsubscribe query and shut down cleanly.
    let didUnsub = client.unsubscribeQuery(subscriptionId: subId)
    try assertTrue(didUnsub, "expected unsubscribeQuery to return true")
    try assertTrue(!client.unsubscribeQuery(subscriptionId: subId), "expected second unsubscribeQuery to return false")

    try client.shutdown()
    print("SWIFT_SMOKE_PASS")
    fflush(stdout)
}

@main
struct SmokeTestMain {
    static func main() {
        do {
            try run()
        } catch {
            fputs("SWIFT_SMOKE_FAIL: \(error)\n", stderr)
            exit(1)
        }
    }
}
