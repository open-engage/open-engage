import Foundation

#if canImport(UIKit)
import UIKit

/// Lifecycle wiring (iOS only): flush on resign-active/background via the
/// background URLSession, resume on become-active. Host apps must recreate
/// the background session with the same identifier in
/// `application(_:handleEventsForBackgroundURLSession:)` and call the
/// completion handler after processing (05 §3.3).
final class LifecycleObserver {
    private weak var client: OpenEngageClient?
    private var tokens: [NSObjectProtocol] = []

    init(client: OpenEngageClient) {
        self.client = client
        let center = NotificationCenter.default
        tokens.append(center.addObserver(forName: UIApplication.willResignActiveNotification, object: nil, queue: nil) { [weak client] _ in
            Task { @MainActor in client?.notifyBackground() }
        })
        tokens.append(center.addObserver(forName: UIApplication.didEnterBackgroundNotification, object: nil, queue: nil) { [weak client] _ in
            Task { @MainActor in client?.notifyBackground() }
        })
        tokens.append(center.addObserver(forName: UIApplication.didBecomeActiveNotification, object: nil, queue: nil) { [weak client] _ in
            Task { @MainActor in client?.notifyForeground() }
        })
    }

    deinit {
        tokens.forEach { NotificationCenter.default.removeObserver($0) }
    }
}
#else
/// No-op on non-UIKit platforms (macOS test host).
final class LifecycleObserver {
    init(client: OpenEngageClient) {}
}
#endif
