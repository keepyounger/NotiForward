import Foundation

/// Wakes the capture loop when Notification Center writes its database, using kernel file events
/// (kqueue via DispatchSource) instead of polling. SQLite in WAL mode appends to `db-wal` for
/// each new notification and recreates or truncates it on checkpoints, so the file watches are
/// re-armed only when a watched file is replaced and the folder is watched for them reappearing.
final class DatabaseChangeMonitor: @unchecked Sendable {
    private let queue = DispatchQueue(label: "com.ct106.notiforward.database-monitor")
    private let folder: String
    private let files: [String]
    // All state below is only touched on `queue`.
    private var sources: [DispatchSourceFileSystemObject] = []
    private var watchedFiles = Set<String>()
    private var hasPendingChange = false
    private var waiter: CheckedContinuation<Bool, Never>?
    private var waitGeneration = 0

    init(databasePath: String) {
        folder = (databasePath as NSString).deletingLastPathComponent
        files = [databasePath, databasePath + "-wal"]
        queue.sync { arm() }
    }

    deinit { stop() }

    /// Returns `true` after a file event, or `false` after `timeout` as a safety net for missed
    /// events. A change that arrives while nobody is waiting is remembered, so the next call
    /// returns at once.
    @discardableResult
    func waitForChange(timeout: TimeInterval) async -> Bool {
        await withCheckedContinuation { (continuation: CheckedContinuation<Bool, Never>) in
            queue.async {
                if self.hasPendingChange {
                    self.hasPendingChange = false
                    continuation.resume(returning: true)
                    return
                }
                self.waitGeneration += 1
                let generation = self.waitGeneration
                self.waiter = continuation
                self.queue.asyncAfter(deadline: .now() + timeout) {
                    guard self.waitGeneration == generation else { return }
                    self.resumeWaiter(triggeredByEvent: false)
                }
            }
        }
    }

    func stop() {
        queue.sync {
            sources.forEach { $0.cancel() }
            sources.removeAll()
            watchedFiles.removeAll()
            resumeWaiter(triggeredByEvent: true)
        }
    }

    private func signalChange() {
        if waiter != nil {
            resumeWaiter(triggeredByEvent: true)
        } else {
            hasPendingChange = true
        }
    }

    private func resumeWaiter(triggeredByEvent: Bool) {
        waiter?.resume(returning: triggeredByEvent)
        waiter = nil
    }

    private func arm() {
        sources.forEach { $0.cancel() }
        sources.removeAll()
        watchedFiles.removeAll()
        // Folder writes signal changes and detect reappearing db-wal. Re-arming on every
        // append tore down and recreated all kqueue watches mid-write, which could drop events.
        watch(folder, events: .write) { [weak self] _ in
            guard let self else { return }
            self.signalChange()
            if self.watchedFiles.count < self.files.count { self.arm() }
        }
        for file in files {
            watch(file, events: [.write, .extend, .delete, .rename, .revoke]) { [weak self] data in
                guard let self else { return }
                self.signalChange()
                if !data.isDisjoint(with: [.delete, .rename, .revoke]) {
                    self.arm()
                }
            }
        }
    }

    private func watch(_ path: String, events: DispatchSource.FileSystemEvent,
                       onEvent: @escaping @Sendable (DispatchSource.FileSystemEvent) -> Void) {
        let descriptor = open(path, O_EVTONLY)
        guard descriptor >= 0 else { return }
        let source = DispatchSource.makeFileSystemObjectSource(fileDescriptor: descriptor, eventMask: events, queue: queue)
        source.setEventHandler { [weak self, unowned source] in
            guard self != nil else { return }
            onEvent(source.data)
        }
        source.setCancelHandler { close(descriptor) }
        source.resume()
        sources.append(source)
        if files.contains(path) { watchedFiles.insert(path) }
    }
}
