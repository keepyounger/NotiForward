import AppKit
import ApplicationServices
import Foundation

struct BannerNotification: Sendable {
    let id: UUID
    let appName: String
    let title: String
    let subtitle: String
    let body: String
    let capturedAt: Date
}

/// Reads notification banners from Notification Center's accessibility tree. Banners appear
/// immediately, while usernoted commits them to SQLite several seconds later. The banner group's
/// accessibility identifier is the same UUID as `record.uuid`, so the database reader can skip
/// notifications already forwarded from a banner.
final class BannerAccessibilityCapture: @unchecked Sendable {
    private static let pollInterval: UInt64 = 100_000_000 // 100ms
    private static let notificationCenterBundleID = "com.apple.notificationcenterui"

    static var isAuthorized: Bool { AXIsProcessTrusted() }

    static func requestAccess() {
        // TCC never re-prompts after a denial; open the Accessibility pane directly.
        let pane = "x-apple.systempreferences:com.apple.preference.security?Privacy_Accessibility"
        if let url = URL(string: pane), NSWorkspace.shared.open(url) { return }
        // kAXTrustedCheckOptionPrompt is a mutable global var, which Swift 6 concurrency
        // rejects as non-Sendable. Use its documented string value directly instead.
        let options = ["AXTrustedCheckOptionPrompt": true] as CFDictionary
        _ = AXIsProcessTrustedWithOptions(options)
    }

    func stream() -> AsyncStream<BannerNotification> {
        AsyncStream { continuation in
            let task = Task.detached(priority: .utility) {
                var seen: Set<UUID> = []
                var seenOrder: [UUID] = []
                while !Task.isCancelled {
                    if let windows = self.bannerWindows() {
                        for banner in self.parse(windows: windows) {
                            guard !seen.contains(banner.id) else { continue }
                            seen.insert(banner.id)
                            seenOrder.append(banner.id)
                            continuation.yield(banner)
                        }
                        if seenOrder.count > 200 {
                            seenOrder = Array(seenOrder.suffix(100))
                            seen = Set(seenOrder)
                        }
                    }
                    try? await Task.sleep(nanoseconds: Self.pollInterval)
                }
                continuation.finish()
            }
            continuation.onTermination = { _ in task.cancel() }
        }
    }

    private func bannerWindows() -> [AXUIElement]? {
        guard let app = NSWorkspace.shared.runningApplications.first(where: {
            $0.bundleIdentifier == Self.notificationCenterBundleID
        }) else { return nil }
        let element = AXUIElementCreateApplication(app.processIdentifier)
        var value: AnyObject?
        guard AXUIElementCopyAttributeValue(element, kAXWindowsAttribute as CFString, &value) == .success else {
            return nil
        }
        return value as? [AXUIElement]
    }

    private func parse(windows: [AXUIElement]) -> [BannerNotification] {
        var result: [BannerNotification] = []
        for window in windows {
            collect(element: window, depth: 0, into: &result)
        }
        return result
    }

    private func collect(element: AXUIElement, depth: Int, into result: inout [BannerNotification]) {
        if depth > 8 { return }
        var childrenValue: AnyObject?
        let childrenStatus = AXUIElementCopyAttributeValue(element, kAXChildrenAttribute as CFString, &childrenValue)
        let children = childrenStatus == .success ? (childrenValue as? [AXUIElement] ?? []) : []

        var title = "", subtitle = "", body = ""
        for child in children {
            let field = attribute(child, kAXIdentifierAttribute)
            let text = attribute(child, kAXValueAttribute)
            switch field {
            case "title": title = text
            case "subtitle": subtitle = text
            case "body": body = text
            default: break
            }
        }
        let identifier = attribute(element, kAXIdentifierAttribute)
        if !title.isEmpty || !subtitle.isEmpty || !body.isEmpty,
           let id = Self.parseUUID(identifier) {
            let description = attribute(element, kAXDescriptionAttribute)
            let joined = [title, subtitle, body].filter { !$0.isEmpty }.joined(separator: ", ")
            var appName = ""
            if !joined.isEmpty, description.hasSuffix(joined) {
                appName = String(description.dropLast(joined.count))
                    .trimmingCharacters(in: .whitespacesAndNewlines)
            }
            if appName.isEmpty { appName = "Notification" }
            result.append(BannerNotification(
                id: id, appName: appName, title: title, subtitle: subtitle,
                body: body, capturedAt: Date()
            ))
            return
        }
        for child in children {
            collect(element: child, depth: depth + 1, into: &result)
        }
    }

    /// Notification Center's AX identifier is the 32-character hex form of `record.uuid`
    /// (no hyphens), which Foundation's UUID(uuidString:) rejects.
    private static func parseUUID(_ raw: String) -> UUID? {
        if let id = UUID(uuidString: raw) { return id }
        let hex = raw.filter(\.isHexDigit)
        guard hex.count == 32 else { return nil }
        let formatted = [
            String(hex.prefix(8)),
            String(hex.dropFirst(8).prefix(4)),
            String(hex.dropFirst(12).prefix(4)),
            String(hex.dropFirst(16).prefix(4)),
            String(hex.dropFirst(20))
        ].joined(separator: "-")
        return UUID(uuidString: formatted)
    }

    private func attribute(_ element: AXUIElement, _ name: String) -> String {
        var value: AnyObject?
        guard AXUIElementCopyAttributeValue(element, name as CFString, &value) == .success else { return "" }
        return value as? String ?? ""
    }
}
