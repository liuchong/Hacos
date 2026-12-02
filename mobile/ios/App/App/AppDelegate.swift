import CryptoKit
import UIKit
import Capacitor

enum PushCryptoDecryptorError: Error {
    case invalidBase64Url
    case invalidUtf8
}

/// Decodes PushCrypto v1 envelopes (X25519 + HKDF-SHA256 + AES-256-GCM) matching
/// `fabric/tunnel-relay` PushCrypto v1 for UNNotificationServiceExtension reuse.
enum PushCryptoDecryptor {
    private static let hkdfInfo = Data("hacos-push-v1".utf8)

    static func decodeBase64Url(_ raw: String) throws -> Data {
        var padded = raw.replacingOccurrences(of: "-", with: "+").replacingOccurrences(of: "_", with: "/")
        let remainder = padded.count % 4
        if remainder > 0 {
            padded += String(repeating: "=", count: 4 - remainder)
        }
        guard let data = Data(base64Encoded: padded) else {
            throw PushCryptoDecryptorError.invalidBase64Url
        }
        return data
    }

    static func open(
        notificationId: String,
        ephemeralRawPublicKey32: Data,
        nonce: Data,
        ciphertext: Data,
        tag: Data,
        recipientPrivateKey: Curve25519.KeyAgreement.PrivateKey
    ) throws -> String {
        let ephemPub = try Curve25519.KeyAgreement.PublicKey(rawRepresentation: ephemeralRawPublicKey32)
        let shared = try recipientPrivateKey.sharedSecretFromKeyAgreement(with: ephemPub)
        let aesKey = shared.hkdfDerivedSymmetricKey(
            using: SHA256.self,
            salt: nonce,
            sharedInfo: hkdfInfo,
            outputByteCount: 32
        )
        let sealedBox = try AES.GCM.SealedBox(
            nonce: AES.GCM.Nonce(data: nonce),
            ciphertext: ciphertext,
            tag: tag
        )
        let plain = try AES.GCM.open(sealedBox, using: aesKey, authenticating: Data(notificationId.utf8))
        guard let text = String(data: plain, encoding: .utf8) else {
            throw PushCryptoDecryptorError.invalidUtf8
        }
        return text
    }

    static func buildShareDeepLink(title: String?, text: String?) -> URL? {
        var components = URLComponents()
        components.scheme = "hacos"
        components.host = "share"
        var items: [URLQueryItem] = []
        if let title, !title.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            items.append(URLQueryItem(name: "title", value: title.trimmingCharacters(in: .whitespacesAndNewlines)))
        }
        if let text, !text.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            items.append(URLQueryItem(name: "text", value: text.trimmingCharacters(in: .whitespacesAndNewlines)))
        }
        components.queryItems = items.isEmpty ? nil : items
        return components.url
    }
}

@UIApplicationMain
class AppDelegate: UIResponder, UIApplicationDelegate {

    var window: UIWindow?

    func application(_ application: UIApplication, didFinishLaunchingWithOptions launchOptions: [UIApplication.LaunchOptionsKey: Any]?) -> Bool {
        // Override point for customization after application launch.
        return true
    }

    func applicationWillResignActive(_ application: UIApplication) {
        // Sent when the application is about to move from active to inactive state. This can occur for certain types of temporary interruptions (such as an incoming phone call or SMS message) or when the user quits the application and it begins the transition to the background state.
        // Use this method to pause ongoing tasks, disable timers, and invalidate graphics rendering callbacks. Games should use this method to pause the game.
    }

    func applicationDidEnterBackground(_ application: UIApplication) {
        // Use this method to release shared resources, save user data, invalidate timers, and store enough application state information to restore your application to its current state in case it is terminated later.
        // If your application supports background execution, this method is called instead of applicationWillTerminate: when the user quits.
    }

    func applicationWillEnterForeground(_ application: UIApplication) {
        // Called as part of the transition from the background to the active state; here you can undo many of the changes made on entering the background.
    }

    func applicationDidBecomeActive(_ application: UIApplication) {
        // Restart any tasks that were paused (or not yet started) while the application was inactive. If the application was previously in the background, optionally refresh the user interface.
    }

    func applicationWillTerminate(_ application: UIApplication) {
        // Called when the application is about to terminate. Save data if appropriate. See also applicationDidEnterBackground:.
    }

    func application(_ app: UIApplication, open url: URL, options: [UIApplication.OpenURLOptionsKey: Any] = [:]) -> Bool {
        // Called when the app was launched with a url. Feel free to add additional processing here,
        // but if you want the App API to support tracking app url opens, make sure to keep this call
        return ApplicationDelegateProxy.shared.application(app, open: url, options: options)
    }

    func application(_ application: UIApplication, continue userActivity: NSUserActivity, restorationHandler: @escaping ([UIUserActivityRestoring]?) -> Void) -> Bool {
        // Called when the app was launched with an activity, including Universal Links.
        // Feel free to add additional processing here, but if you want the App API to support
        // tracking app url opens, make sure to keep this call
        return ApplicationDelegateProxy.shared.application(application, continue: userActivity, restorationHandler: restorationHandler)
    }

}
