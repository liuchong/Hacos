import AppKit
import ApplicationServices
import Carbon.HIToolbox
import CryptoKit
import Foundation

struct Request: Decodable {
    let operation: String
    let app: String?
    let target: String?
    let text: String?
}

struct Control: Encodable {
    var id: Int
    let role: String
    let title: String?
    let value: String?
    let canClick: Bool
    let canType: Bool
    let canSubmit: Bool
}

struct RunningApp: Encodable {
    let id: String
    let name: String
}

struct WindowState: Encodable {
    let app: String
    let instance: TimeInterval
    let pid: pid_t
    let title: String?
    let controls: [Control]
    let focused: Int?
    let truncated: Bool
}

struct WindowObservation {
    let state: WindowState
    let windowID: String?
    let document: String?
    let elements: [AXUIElement]
    let locations: [[Int]]
}

struct OperationError: Error {
    let message: String
    let code: String?
    init(_ message: String, code: String? = nil) {
        self.message = message
        self.code = code
    }
}

struct Failure: Encodable { let error: String; let code: String? }
struct Change: Encodable { let completed: Bool }
struct Trust: Encodable { let accessibility: Bool }
struct Observed: Encodable {
    let snapshot: String
    let window: WindowState
    let targets: [String]
}

struct TargetIdentity: Encodable {
    let app: String
    let instance: TimeInterval
    let pid: pid_t
    let windowID: String?
    let windowTitle: String?
    let document: String?
    let path: [Int]
    let control: Control
}

let desktopID = "dev.hacos.desktop"
let excludedApps: Set<String> = [
    desktopID, "com.apple.loginwindow", "com.apple.SecurityAgent",
    "com.apple.CoreServicesUIAgent", "com.apple.systempreferences", "com.apple.keychainaccess",
]

func supports(_ app: NSRunningApplication) -> Bool {
    guard app.activationPolicy == .regular, let id = app.bundleIdentifier else { return false }
    return !excludedApps.contains(id)
}

func encode<Value: Encodable>(_ value: Value) throws -> Data {
    let encoder = JSONEncoder()
    encoder.outputFormatting = [.sortedKeys]
    return try encoder.encode(value)
}

func emit<Value: Encodable>(_ value: Value) throws {
    try FileHandle.standardOutput.write(contentsOf: encode(value))
}

func attribute(_ node: AXUIElement, _ name: String) -> CFTypeRef? {
    var result: CFTypeRef?
    return AXUIElementCopyAttributeValue(node, name as CFString, &result) == .success ? result : nil
}

func axElement(_ value: CFTypeRef?) -> AXUIElement? {
    guard let value, CFGetTypeID(value) == AXUIElementGetTypeID() else { return nil }
    // SAFETY: the Core Foundation type identifier was checked before bridging.
    return unsafeBitCast(value, to: AXUIElement.self)
}

func string(_ node: AXUIElement, _ key: String) -> String? {
    if let text = attribute(node, key) as? String, !text.isEmpty { return String(text.prefix(120)) }
    if let value = attribute(node, key) as? NSNumber { return value.stringValue }
    return nil
}

func isSecure(_ node: AXUIElement) -> Bool {
    (attribute(node, kAXSubroleAttribute) as? String) == kAXSecureTextFieldSubrole
        || (attribute(node, "AXProtectedContent") as? NSNumber)?.boolValue == true
}

func isEditable(_ node: AXUIElement, _ role: String) -> Bool {
    guard [kAXTextFieldRole, kAXTextAreaRole, kAXComboBoxRole].contains(role) else { return false }
    var writable = DarwinBoolean(false)
    return AXUIElementIsAttributeSettable(node, kAXValueAttribute as CFString, &writable) == .success
        && writable.boolValue
}

func isClickable(_ node: AXUIElement) -> Bool {
    var names: CFArray?
    return AXUIElementCopyActionNames(node, &names) == .success
        && (names as? [String])?.contains(kAXPressAction) == true
}

func headingText(_ element: AXUIElement, depth: Int = 0) -> String? {
    guard depth < 3, !isSecure(element) else { return nil }
    if let title = string(element, kAXTitleAttribute) ?? string(element, kAXDescriptionAttribute) {
        return title
    }
    if let children = attribute(element, kAXChildrenAttribute) as? [AXUIElement] {
        let label = children.prefix(6).compactMap { headingText($0, depth: depth + 1) }.joined(separator: " ")
        if !label.isEmpty { return String(label.prefix(120)) }
    }
    if let label = attribute(element, kAXValueAttribute) as? String, !label.isEmpty {
        return String(label.prefix(120))
    }
    return nil
}

func inspect(_ app: NSRunningApplication) throws -> WindowObservation {
    let root = AXUIElementCreateApplication(app.processIdentifier)
    AXUIElementSetMessagingTimeout(root, 0.35)
    guard let window = axElement(attribute(root, kAXFocusedWindowAttribute))
        ?? axElement(attribute(root, kAXMainWindowAttribute)) else {
        throw OperationError("Open a window of the selected app before observing it.")
    }
    if let modal = attribute(window, kAXModalAttribute) as? NSNumber, modal.boolValue {
        throw OperationError("Dismiss the app's modal dialog before using Computer Use.")
    }

    let focused = axElement(attribute(root, kAXFocusedUIElementAttribute))
    var candidates: [(element: AXUIElement, path: [Int], control: Control, priority: Int)] = []
    let scanLimit = 450
    var queue: [(AXUIElement, [Int], Bool)] = [(window, [], false)]
    var offset = 0
    let deadline = ProcessInfo.processInfo.systemUptime + 2
    while offset < queue.count && ProcessInfo.processInfo.systemUptime < deadline {
        let (node, path, insideWebArea) = queue[offset]
        offset += 1
        let role = (attribute(node, kAXRoleAttribute) as? String) ?? "AXUnknown"
        let webArea = insideWebArea || role == "AXWebArea"
        let heading = webArea && role == "AXHeading"
        if role == kAXSheetRole {
            throw OperationError("Dismiss the app's modal dialog before using Computer Use.")
        }
        // Secure fields and their descendants never participate in the observation or actions.
        if isSecure(node) { continue }
        let title = heading
            ? headingText(node)
            : string(node, kAXTitleAttribute) ?? string(node, kAXDescriptionAttribute)
        let value = heading ? nil : string(node, kAXValueAttribute)
        let enabled = (attribute(node, kAXEnabledAttribute) as? NSNumber)?.boolValue ?? true
        let click = enabled && isClickable(node)
        let type = enabled && isEditable(node, role)
        if title != nil || value != nil || click || type {
            let control = Control(id: 0, role: role, title: title, value: value, canClick: click, canType: type,
                                  canSubmit: type && role != kAXTextAreaRole)
            let priority: Int
            if let focused, CFEqual(node, focused)
                || (role == kAXComboBoxRole && matchesKeyboardFocus(focused, expected: node)) {
                priority = 0
            } else if type {
                priority = 1
            } else if heading {
                priority = 2
            } else if click && role == kAXButtonRole {
                priority = 3
            } else if webArea && role == "AXLink" {
                priority = 4
            } else {
                priority = 5
            }
            candidates.append((node, path, control, priority))
        }
        if queue.count < scanLimit,
           let children = attribute(node, kAXChildrenAttribute) as? [AXUIElement] {
            for (index, child) in children.prefix(scanLimit - queue.count).enumerated() {
                queue.append((child, path + [index], webArea))
            }
        }
    }
    // Keep forms usable while exposing page headings and links before unrelated chrome.
    let selected = (0..<6).flatMap { priority in candidates.filter { $0.priority == priority } }.prefix(75)
    let controls = selected.enumerated().map { index, candidate in
        var control = candidate.control
        control.id = index + 1
        return control
    }
    let state = WindowState(app: app.bundleIdentifier ?? "", instance: app.launchDate?.timeIntervalSince1970 ?? 0,
                            pid: app.processIdentifier, title: string(window, kAXTitleAttribute), controls: controls,
                            focused: selected.first?.priority == 0 ? 1 : nil,
                            truncated: candidates.count > controls.count || offset < queue.count || queue.count == scanLimit)
    return WindowObservation(state: state, windowID: string(window, "AXWindowNumber"),
                             document: attribute(window, kAXDocumentAttribute) as? String,
                             elements: selected.map { $0.element }, locations: selected.map { $0.path })
}

func sha256(_ bytes: Data) -> String {
    SHA256.hash(data: bytes).map { String(format: "%02x", $0) }.joined()
}

func targetIdentity(_ observation: WindowObservation, index: Int) throws -> String {
    let state = observation.state
    var control = state.controls[index]
    // Display numbering changes with focus and carries no identity.
    control.id = 0
    return sha256(try encode(TargetIdentity(app: state.app, instance: state.instance, pid: state.pid,
                                            windowID: observation.windowID, windowTitle: state.title,
                                            document: observation.document, path: observation.locations[index],
                                            control: control)))
}

// A composite input can expose the combo box in the accessibility tree
// while reporting its inner text field as the keyboard focus.
func matchesKeyboardFocus(_ focused: AXUIElement, expected: AXUIElement) -> Bool {
    guard !isSecure(focused) else { return false }
    if CFEqual(focused, expected) { return true }
    guard (attribute(expected, kAXRoleAttribute) as? String) == kAXComboBoxRole,
          (attribute(focused, kAXRoleAttribute) as? String) == kAXTextFieldRole else { return false }

    var node = focused
    for _ in 0..<5 {
        guard let parent = axElement(attribute(node, kAXParentAttribute)),
              !isSecure(parent) else { return false }
        if CFEqual(parent, expected) { return true }
        node = parent
    }
    return false
}

func focusKeyboardTarget(_ element: AXUIElement, in app: NSRunningApplication) throws {
    try requireRelevantForeground(app)
    let root = AXUIElementCreateApplication(app.processIdentifier)
    AXUIElementSetMessagingTimeout(root, 0.35)

    func isFocused() -> Bool {
        guard let focused = axElement(attribute(root, kAXFocusedUIElementAttribute)) else { return false }
        return matchesKeyboardFocus(focused, expected: element)
    }

    if !isFocused() {
        guard AXUIElementSetAttributeValue(element, kAXFocusedAttribute as CFString, kCFBooleanTrue) == .success else {
            throw OperationError("Could not focus the selected input.")
        }
        // Firefox may acknowledge a focus request before exposing the new focus.
        let deadline = ProcessInfo.processInfo.systemUptime + 0.35
        while true {
            try requireRelevantForeground(app)
            if isFocused() { break }
            guard ProcessInfo.processInfo.systemUptime < deadline else {
                throw OperationError("The selected input lost focus. Observe the app again before continuing.")
            }
            Thread.sleep(forTimeInterval: 0.025)
        }
    }
    try requireRelevantForeground(app)
}

func requireRelevantForeground(_ app: NSRunningApplication) throws {
    guard let foreground = NSWorkspace.shared.frontmostApplication,
          foreground.processIdentifier == app.processIdentifier || foreground.bundleIdentifier == desktopID else {
        throw OperationError("The user switched apps. Observe the target again before acting.")
    }
}

func press(_ key: Int, in app: NSRunningApplication, flags: CGEventFlags = [], text: [UInt16] = []) throws {
    let key = CGKeyCode(key)
    let source = CGEventSource(stateID: .hidSystemState)
    guard let down = CGEvent(keyboardEventSource: source, virtualKey: key, keyDown: true),
          let up = CGEvent(keyboardEventSource: source, virtualKey: key, keyDown: false) else {
        throw OperationError("Could not send input to the selected control.")
    }
    down.flags = down.flags.intersection(.maskNonCoalesced).union(flags)
    up.flags = up.flags.intersection(.maskNonCoalesced).union(flags)
    if !text.isEmpty {
        down.keyboardSetUnicodeString(stringLength: text.count, unicodeString: text)
    }
    down.postToPid(app.processIdentifier)
    if key == CGKeyCode(kVK_Return) { Thread.sleep(forTimeInterval: 0.05) }
    up.postToPid(app.processIdentifier)
}

func replaceText(_ input: String, in element: AXUIElement, of app: NSRunningApplication) throws {
    if AXUIElementSetAttributeValue(element, kAXValueAttribute as CFString, input as CFString) == .success,
       attribute(element, kAXValueAttribute) as? String == input {
        return
    }
    // Some editable controls accept AXValue without applying it. Send text only to the verified focused field.
    guard !input.unicodeScalars.contains(where: { $0.value < 32 || $0.value == 127 }) else {
        throw OperationError("This control only supports direct entry of single-line text.")
    }
    try focusKeyboardTarget(element, in: app)
    try press(kVK_ANSI_A, in: app, flags: .maskCommand)
    if input.isEmpty { try press(kVK_Delete, in: app) }
    var chunk: [UInt16] = []
    for scalar in input.unicodeScalars {
        let units = Array(String(scalar).utf16)
        if chunk.count + units.count > 16 {
            try focusKeyboardTarget(element, in: app)
            try press(0, in: app, text: chunk)
            chunk.removeAll(keepingCapacity: true)
        }
        chunk.append(contentsOf: units)
    }
    if !chunk.isEmpty {
        try focusKeyboardTarget(element, in: app)
        try press(0, in: app, text: chunk)
    }
    for _ in 0..<6 {
        if attribute(element, kAXValueAttribute) as? String == input { return }
        Thread.sleep(forTimeInterval: 0.025)
    }
    throw OperationError("The application did not apply the replacement text.")
}

func perform(_ request: Request) throws {
    if request.operation == "status" {
        try emit(Trust(accessibility: AXIsProcessTrusted()))
        return
    }
    if request.operation == "list" {
        let apps = NSWorkspace.shared.runningApplications.filter(supports)
        let values = apps.prefix(80).compactMap { app in
            app.bundleIdentifier.map { RunningApp(id: $0, name: app.localizedName ?? $0) }
        }
        try emit(values)
        return
    }
    guard AXIsProcessTrusted() else {
        throw OperationError("macOS Accessibility is unavailable. In Hacos, use Help > Check Computer Use Permission before trying again in a new turn.",
                             code: "accessibility_required")
    }
    guard let bundleID = request.app else { throw OperationError("Choose a running application.") }
    let apps = NSRunningApplication.runningApplications(withBundleIdentifier: bundleID).filter(supports)
    guard apps.count == 1, let app = apps.first else {
        throw OperationError("The application is unavailable or does not have a unique running instance.")
    }
    let observation = try inspect(app)
    if request.operation == "observe" {
        let targets = try observation.elements.indices.map { try targetIdentity(observation, index: $0) }
        try emit(Observed(snapshot: sha256(try encode(targets)), window: observation.state, targets: targets))
        return
    }
    // Other controls can change during a browser update. Revalidate the
    // observed control and window, regardless of their current list position.
    guard let target = request.target,
          let index = try observation.elements.indices.first(where: { try targetIdentity(observation, index: $0) == target }) else {
        throw OperationError("The selected control changed. Observe the app again before acting.")
    }
    // Yield after the user leaves the target and the Desktop session that requested the action.
    try requireRelevantForeground(app)
    let element = observation.elements[index]
    let control = observation.state.controls[index]
    guard !app.isTerminated, !isSecure(element) else { throw OperationError("The target is unavailable.") }
    let outcome: AXError
    switch request.operation {
    case "click":
        guard control.canClick else { throw OperationError("This control does not support clicking.") }
        outcome = AXUIElementPerformAction(element, kAXPressAction as CFString)
    case "type":
        guard control.canType, let input = request.text, input.utf8.count <= 2_000,
              !input.contains("\0") else {
            throw OperationError("Choose an editable control and enter up to 2,000 bytes of text.")
        }
        try replaceText(input, in: element, of: app)
        outcome = .success
    case "submit":
        guard control.canSubmit else { throw OperationError("Choose a single-line editable control.") }
        try focusKeyboardTarget(element, in: app)
        try press(kVK_Return, in: app, text: [0x0d])
        outcome = .success
    default:
        throw OperationError("Unsupported Computer Use operation.")
    }
    guard outcome == .success else { throw OperationError("The application did not accept the operation.") }
    try emit(Change(completed: true))
}

do {
    let raw = FileHandle.standardInput.readData(ofLength: 16_385)
    guard raw.count <= 16_384 else { throw OperationError("Computer Use request is too large.") }
    try perform(JSONDecoder().decode(Request.self, from: raw))
} catch let error as OperationError {
    try emit(Failure(error: error.message, code: error.code))
} catch {
    try emit(Failure(error: "Computer Use could not process the request.", code: nil))
}
