import AppKit
import Foundation

// MARK: - Local Daemon API Models (127.0.0.1:8981)

struct LocalNodesSnapshot: Decodable {
    let nodes: [NodeSummary]
    let containers: [CloudContainerSummary]?
    let direct_peers: [String: DirectPeerProbe]
    let upstream_rtt_ms: UInt64?
    let self_node_id: String?
}

struct NodeSummary: Decodable {
    let node_id: String
    let online: Bool
    let capabilities: NodeCapabilities
    let telemetry: NodeTelemetry?
}

struct NodeCapabilities: Decodable {
    let os: String
    let arch: String
    let cpu_cores: UInt32
    let total_memory_mb: UInt64
    let max_concurrency: UInt32
}

struct NodeTelemetry: Decodable {
    let active_jobs: UInt32?
    let free_memory_mb: UInt64?
    let load_avg_1m: Double?
}

struct CloudContainerSummary: Decodable {
    let workspace_id: String
    let status: String
    let active_sessions: UInt32
}

struct DirectPeerProbe: Decodable {
    let latency_ms: UInt64
    let direct: Bool
}

// MARK: - Menu Bar Controller

@MainActor
final class MenuBarController: NSObject, NSApplicationDelegate {
    private var statusItem: NSStatusItem!
    private var timer: Timer?
    private var latestSnapshot: LocalNodesSnapshot?
    private var loadHistory: [Double] = Array(repeating: 0.0, count: 8)
    private var lastLaunchAt: Date = .distantPast
    private var consecutiveFailures: Int = 0
    private var pollInFlight: Bool = false
    private let controlBase = ProcessInfo.processInfo.environment["CLOUDBUILD_LOCAL_CONTROL"]
        ?? "127.0.0.1:8981"

    func applicationDidFinishLaunching(_ notification: Notification) {
        statusItem = NSStatusBar.system.statusItem(withLength: NSStatusItem.variableLength)
        if let btn = statusItem.button {
            btn.font = NSFont.monospacedDigitSystemFont(ofSize: 12, weight: .medium)
            btn.imagePosition = .imageLeading
            btn.target = self
            btn.action = #selector(handleClick(_:))
            btn.sendAction(on: [.leftMouseUp, .rightMouseUp])
            btn.title = " --"
            btn.toolTip = "cloudbuild mesh — click to open cloudbuild dash"
        }

        pollOnce()
        timer = Timer.scheduledTimer(withTimeInterval: 2.0, repeats: true) { [weak self] _ in
            Task { @MainActor in
                self?.pollOnce()
            }
        }
    }

    @objc private func handleClick(_ sender: NSStatusBarButton) {
        guard let event = NSApp.currentEvent else {
            openDashInTerminal()
            return
        }
        let isRightClick = event.type == .rightMouseUp
            || (event.type == .leftMouseUp && event.modifierFlags.contains(.option))
            || (event.type == .leftMouseUp && event.modifierFlags.contains(.control))

        if isRightClick {
            showContextMenu()
        } else {
            openDashInTerminal()
        }
    }

    private func localHostShortName() -> String {
        let raw = ProcessInfo.processInfo.hostName
        let base = raw.split(separator: ".").first.map(String.init) ?? raw
        return base.lowercased()
    }

    private func resolveLocalNode(in snap: LocalNodesSnapshot) -> NodeSummary? {
        if let selfId = snap.self_node_id, !selfId.isEmpty {
            if let exact = snap.nodes.first(where: { $0.node_id == selfId }) {
                return exact
            }
        }
        let host = localHostShortName()
        return snap.nodes.first(where: { $0.node_id.lowercased() == host })
    }

    private func localMacLoadAvg1m() -> Double {
        var avgs = [Double](repeating: 0.0, count: 3)
        if getloadavg(&avgs, 3) >= 1 {
            return max(0.0, avgs[0])
        }
        return 0.0
    }

    private func formatCompactLoad(_ value: Double) -> String {
        if value >= 100.0 {
            return String(format: "%.0f", value)
        }
        return String(format: "%.1f", value)
    }

    private func showContextMenu() {
        let menu = NSMenu()
        let openItem = NSMenuItem(
            title: "Open cloudbuild dash",
            action: #selector(openDashAction),
            keyEquivalent: ""
        )
        openItem.target = self
        menu.addItem(openItem)
        menu.addItem(.separator())

        if let snap = latestSnapshot {
            let localNode = resolveLocalNode(in: snap)
            let localId = snap.self_node_id ?? localNode?.node_id ?? localHostShortName()
            let localLoad = localMacLoadAvg1m()
            let localCores = Double(max(ProcessInfo.processInfo.processorCount, 1))
            let localPct = Int((localLoad / localCores * 100.0).rounded())

            let onlineNodes = snap.nodes.filter { $0.online }
            let clusterLoad = onlineNodes.reduce(0.0) { $0 + Double($1.telemetry?.load_avg_1m ?? 0) }
            let clusterCores = Double(max(onlineNodes.reduce(UInt32(0)) { $0 + $1.capabilities.cpu_cores }, 1))
            let clusterPct = Int((clusterLoad / clusterCores * 100.0).rounded())

            let summaryHeader = NSMenuItem(
                title: String(
                    format: "Local (%@): %.1f (%d%%)  ·  Cluster: %.1f (%d%%)",
                    localId, localLoad, localPct, clusterLoad, clusterPct
                ),
                action: nil,
                keyEquivalent: ""
            )
            summaryHeader.isEnabled = false
            menu.addItem(summaryHeader)
            menu.addItem(.separator())

            let sorted = snap.nodes.sorted { lhs, rhs in
                if lhs.online != rhs.online { return lhs.online && !rhs.online }
                return lhs.node_id < rhs.node_id
            }
            for node in sorted {
                let isSelf = node.node_id == localId
                let dot = node.online ? "●" : "○"
                let loadVal = isSelf ? localLoad : (node.telemetry?.load_avg_1m ?? 0)
                let loadStr = node.online ? String(format: "%.1f", loadVal) : "-"
                let active = node.online ? (node.telemetry?.active_jobs ?? 0) : 0
                let maxC = max(node.capabilities.max_concurrency, 1)
                let latStr: String
                if !node.online {
                    latStr = "offline"
                } else if isSelf {
                    latStr = "this Mac"
                } else if let p = snap.direct_peers[node.node_id], p.direct {
                    latStr = "\(p.latency_ms)ms lan"
                } else if let hub = snap.upstream_rtt_ms {
                    latStr = "\(hub)ms hub"
                } else {
                    latStr = "local"
                }
                let jobsPart = node.online ? "\(active)/\(maxC)" : "-"
                let label = "\(dot) \(node.node_id)  ·  load \(loadStr)  ·  \(jobsPart)  ·  \(latStr)"
                let item = NSMenuItem(title: label, action: nil, keyEquivalent: "")
                item.isEnabled = false
                menu.addItem(item)
            }
            if let containers = snap.containers, !containers.isEmpty {
                menu.addItem(.separator())
                for c in containers {
                    let item = NSMenuItem(
                        title: "☁ \(c.workspace_id)  ·  \(c.status) (\(c.active_sessions)/1)",
                        action: nil,
                        keyEquivalent: ""
                    )
                    item.isEnabled = false
                    menu.addItem(item)
                }
            }
        } else {
            let off = NSMenuItem(title: "Local daemon not reachable", action: nil, keyEquivalent: "")
            off.isEnabled = false
            menu.addItem(off)
        }

        menu.addItem(.separator())
        let restartItem = NSMenuItem(
            title: "Restart local daemon",
            action: #selector(restartDaemonAction),
            keyEquivalent: ""
        )
        restartItem.target = self
        menu.addItem(restartItem)

        let quitItem = NSMenuItem(
            title: "Quit CloudBuild Menu Bar",
            action: #selector(quitAction),
            keyEquivalent: "q"
        )
        quitItem.target = self
        menu.addItem(quitItem)

        statusItem.menu = menu
        statusItem.button?.performClick(nil)
        statusItem.menu = nil
    }

    @objc private func openDashAction() {
        openDashInTerminal()
    }

    @objc private func restartDaemonAction() {
        let uid = getuid()
        let proc = Process()
        proc.executableURL = URL(fileURLWithPath: "/bin/launchctl")
        proc.arguments = ["kickstart", "-k", "gui/\(uid)/dev.cloudbuild.agent"]
        try? proc.run()
    }

    @objc private func quitAction() {
        NSApp.terminate(nil)
    }

    private func resolveCloudbuildBinary() -> String {
        let home = FileManager.default.homeDirectoryForCurrentUser.path
        let candidates = [
            "\(home)/.cargo/bin/cloudbuild",
            "/opt/homebrew/bin/cloudbuild",
            "/usr/local/bin/cloudbuild",
        ]
        for path in candidates where FileManager.default.isExecutableFile(atPath: path) {
            return path
        }
        return "cloudbuild"
    }

    private func isDashRunning() -> Bool {
        let proc = Process()
        proc.executableURL = URL(fileURLWithPath: "/usr/bin/pgrep")
        proc.arguments = ["-f", "cloudbuild dash"]
        proc.standardOutput = FileHandle.nullDevice
        proc.standardError = FileHandle.nullDevice
        do {
            try proc.run()
            proc.waitUntilExit()
            return proc.terminationStatus == 0
        } catch {
            return false
        }
    }

    private func focusExistingDashWindow() {
        let terminalApps = ["Ghostty", "WezTerm", "kitty", "iTerm2", "Terminal"]
        for appName in terminalApps {
            if let running = NSWorkspace.shared.runningApplications.first(where: {
                $0.localizedName == appName
            }) {
                running.activate(options: [.activateAllWindows])
                // Raise the specific window titled "cloudbuild dash" if Accessibility permits.
                let script = """
                tell application "System Events"
                    if exists process "\(appName)" then
                        tell process "\(appName)"
                            set frontmost to true
                            repeat with w in windows
                                if name of w contains "cloudbuild dash" then
                                    perform action "AXRaise" of w
                                    exit repeat
                                end if
                            end repeat
                        end tell
                    end if
                end tell
                """
                runOsaScript(script)
                return
            }
        }
    }

    private func openDashInTerminal() {
        // Focus existing window instead of spawning a duplicate!
        if isDashRunning() {
            focusExistingDashWindow()
            return
        }
        // Debounce rapid double-clicks while the terminal window is launching.
        let now = Date()
        if now.timeIntervalSince(lastLaunchAt) < 1.5 {
            focusExistingDashWindow()
            return
        }
        lastLaunchAt = now

        let bin = resolveCloudbuildBinary()
        let fm = FileManager.default

        if let preferred = ProcessInfo.processInfo.environment["CLOUDBUILD_TERMINAL"],
           !preferred.isEmpty {
            launchOpen(args: ["-na", preferred, "--args", "-e", bin, "dash"])
            return
        }

        if fm.fileExists(atPath: "/Applications/Ghostty.app") {
            launchOpen(args: [
                "-na", "/Applications/Ghostty.app",
                "--args", "--title=cloudbuild dash", "-e", bin, "dash",
            ])
            return
        }

        if fm.fileExists(atPath: "/Applications/WezTerm.app") {
            launchOpen(args: [
                "-na", "/Applications/WezTerm.app",
                "--args", "start", "--", bin, "dash",
            ])
            return
        }

        if fm.fileExists(atPath: "/Applications/kitty.app") {
            launchOpen(args: [
                "-na", "/Applications/kitty.app",
                "--args", bin, "dash",
            ])
            return
        }

        if fm.fileExists(atPath: "/Applications/iTerm.app") {
            let script = """
            tell application "iTerm"
                activate
                create window with default profile command "\(bin) dash"
            end tell
            """
            runOsaScript(script)
            return
        }

        // Universal macOS Terminal.app fallback
        let script = """
        tell application "Terminal"
            activate
            do script "\(bin) dash"
        end tell
        """
        runOsaScript(script)
    }

    private func launchOpen(args: [String]) {
        let proc = Process()
        proc.executableURL = URL(fileURLWithPath: "/usr/bin/open")
        proc.arguments = args
        try? proc.run()
    }

    private func runOsaScript(_ source: String) {
        let proc = Process()
        proc.executableURL = URL(fileURLWithPath: "/usr/bin/osascript")
        proc.arguments = ["-e", source]
        try? proc.run()
    }

    private func pollOnce() {
        if pollInFlight { return }
        guard let url = URL(string: "http://\(controlBase)/local/nodes") else { return }
        pollInFlight = true
        var req = URLRequest(url: url, cachePolicy: .reloadIgnoringLocalCacheData, timeoutInterval: 3.0)
        req.httpShouldUsePipelining = false

        URLSession.shared.dataTask(with: req) { [weak self] data, resp, _ in
            guard let self else { return }
            let ok = (resp as? HTTPURLResponse)?.statusCode == 200
            let decoded: LocalNodesSnapshot? = ok
                ? data.flatMap { try? JSONDecoder().decode(LocalNodesSnapshot.self, from: $0) }
                : nil

            Task { @MainActor in
                self.pollInFlight = false
                self.updateUI(snapshot: decoded)
            }
        }.resume()
    }

    private func updateUI(snapshot: LocalNodesSnapshot?) {
        guard let btn = statusItem.button else { return }

        guard let snap = snapshot else {
            consecutiveFailures += 1
            // Keep showing last known good load across transient blips (require 3 consecutive misses = 6s).
            if consecutiveFailures < 3, latestSnapshot != nil {
                return
            }
            latestSnapshot = nil
            btn.image = renderSparkIcon(values: Array(repeating: 0, count: 8), active: false, online: false)
            btn.title = " off"
            btn.toolTip = "cloudbuild daemon offline — click to open cloudbuild dash (right-click for menu)"
            return
        }

        consecutiveFailures = 0
        latestSnapshot = snap

        let onlineNodes = snap.nodes.filter { $0.online }
        let localNode = resolveLocalNode(in: snap)
        let localId = snap.self_node_id ?? localNode?.node_id ?? localHostShortName()
        let localLoad = localMacLoadAvg1m()
        let localCores = Double(max(ProcessInfo.processInfo.processorCount, 1))
        let localPct = Int((localLoad / localCores * 100.0).rounded())

        let activeJobs = onlineNodes.reduce(UInt32(0)) { $0 + ($1.telemetry?.active_jobs ?? 0) }
            + (snap.containers ?? []).reduce(UInt32(0)) { $0 + $1.active_sessions }
        let clusterLoad = onlineNodes.reduce(0.0) { $0 + Double($1.telemetry?.load_avg_1m ?? 0) }
        let clusterCores = Double(max(onlineNodes.reduce(UInt32(0)) { $0 + $1.capabilities.cpu_cores }, 1))
        let clusterPct = Int((clusterLoad / clusterCores * 100.0).rounded())

        loadHistory.removeFirst()
        loadHistory.append(localLoad)

        btn.image = renderSparkIcon(
            values: loadHistory,
            active: activeJobs > 0,
            online: !onlineNodes.isEmpty
        )

        let localStr = formatCompactLoad(localLoad)
        let clusterStr = formatCompactLoad(clusterLoad)
        if activeJobs > 0 {
            btn.title = " \(activeJobs)⚡ \(localStr)/\(clusterStr)"
        } else {
            btn.title = " \(localStr)/\(clusterStr)"
        }

        var tipLines = [
            "cloudbuild mesh (local / cluster) — click for dash · right-click for menu",
            String(
                format: "This Mac (%@): load %.1f (%d%% of %dc)",
                localId, localLoad, localPct, Int(localCores)
            ),
            String(
                format: "Cluster (%d online): load %.1f (%d%% of %dc) · %d active",
                onlineNodes.count, clusterLoad, clusterPct, Int(clusterCores), activeJobs
            ),
            "",
        ]
        for node in onlineNodes.sorted(by: { $0.node_id < $1.node_id }) {
            let isSelf = node.node_id == localId
            let load = isSelf ? localLoad : (node.telemetry?.load_avg_1m ?? 0)
            let jobs = node.telemetry?.active_jobs ?? 0
            let maxC = max(node.capabilities.max_concurrency, 1)
            let freeG = Double(node.telemetry?.free_memory_mb ?? 0) / 1024.0
            let totG = Double(node.capabilities.total_memory_mb) / 1024.0
            let lat: String
            if isSelf {
                lat = "this Mac"
            } else if let p = snap.direct_peers[node.node_id], p.direct {
                lat = "\(p.latency_ms)ms lan"
            } else if let hub = snap.upstream_rtt_ms {
                lat = "\(hub)ms hub"
            } else {
                lat = "hub"
            }
            tipLines.append(
                String(format: "● %-15s load %5.1f  %d/%d  %2.0f/%2.0fG  %@",
                       (node.node_id as NSString).utf8String!,
                       load, jobs, maxC, freeG, totG, lat)
            )
        }
        btn.toolTip = tipLines.joined(separator: "\n")
    }

    /// Renders a crisp 18x14 Retina mini-sparkline icon right in the macOS menu bar!
    private func renderSparkIcon(values: [Double], active: Bool, online: Bool) -> NSImage {
        let size = NSSize(width: 20, height: 14)
        let img = NSImage(size: size, flipped: false) { rect in
            let barCount = values.count
            let maxVal = max(values.max() ?? 1.0, 12.0)
            let gap: CGFloat = 1.0
            let barW = (rect.width - CGFloat(barCount - 1) * gap) / CGFloat(barCount)

            let color: NSColor
            if !online {
                color = NSColor.secondaryLabelColor.withAlphaComponent(0.5)
            } else if active {
                color = NSColor(srgbRed: 0.98, green: 0.45, blue: 0.09, alpha: 1.0) // Grafana orange
            } else {
                color = NSColor.labelColor
            }
            color.setFill()

            for (i, v) in values.enumerated() {
                let norm = max(0.15, min(1.0, CGFloat(v / maxVal)))
                let h = max(2.0, (rect.height - 2.0) * norm)
                let x = CGFloat(i) * (barW + gap)
                let barRect = NSRect(x: x, y: 1.0, width: barW, height: h)
                let path = NSBezierPath(roundedRect: barRect, xRadius: 0.6, yRadius: 0.6)
                path.fill()
            }
            return true
        }
        // Keep orange tint when jobs are actively running; otherwise template so light/dark menu bar adapts!
        img.isTemplate = !active && online
        return img
    }
}

// MARK: - Entrypoint

MainActor.assumeIsolated {
    let app = NSApplication.shared
    app.setActivationPolicy(.accessory) // Menu bar only — no Dock icon!
    let controller = MenuBarController()
    app.delegate = controller
    app.run()
}
