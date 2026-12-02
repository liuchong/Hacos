package dev.hacos.mobile;

import java.nio.charset.StandardCharsets;
import java.security.KeyFactory;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import javax.crypto.Cipher;
import javax.crypto.KeyAgreement;
import javax.crypto.Mac;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/**
 * Decodes PushCrypto v1 envelopes (X25519 + HKDF-SHA256 + AES-256-GCM) matching
 * {@code fabric/tunnel-relay} PushCrypto v1.
 */
public final class PushCryptoDecryptor {
    private static final byte[] HKDF_INFO = "hacos-push-v1".getBytes(StandardCharsets.UTF_8);

    private PushCryptoDecryptor() {}

    public static byte[] deriveAesKey(byte[] sharedSecret, byte[] saltNonce) throws Exception {
        Mac extract = Mac.getInstance("HmacSHA256");
        extract.init(new SecretKeySpec(saltNonce, "HmacSHA256"));
        byte[] prk = extract.doFinal(sharedSecret);

        Mac expand = Mac.getInstance("HmacSHA256");
        expand.init(new SecretKeySpec(prk, "HmacSHA256"));
        expand.update(HKDF_INFO);
        expand.update((byte) 0x01);
        byte[] okm = expand.doFinal();
        byte[] key = new byte[32];
        System.arraycopy(okm, 0, key, 0, 32);
        return key;
    }

    public static String open(
        String notificationId,
        String ephemeralPublicKeyB64Url,
        String nonceB64Url,
        String ciphertextB64Url,
        String tagB64Url,
        String recipientPrivateKeyPkcs8B64Url
    ) throws Exception {
        Base64.Decoder decoder = Base64.getUrlDecoder();
        byte[] privBytes = decoder.decode(recipientPrivateKeyPkcs8B64Url);
        byte[] ephemPubBytes = decoder.decode(ephemeralPublicKeyB64Url);
        byte[] nonce = decoder.decode(nonceB64Url);
        byte[] ciphertext = decoder.decode(ciphertextB64Url);
        byte[] tag = decoder.decode(tagB64Url);

        KeyFactory kf = KeyFactory.getInstance("X25519");
        PrivateKey privKey = kf.generatePrivate(new PKCS8EncodedKeySpec(privBytes));
        PublicKey ephemPubKey = kf.generatePublic(new X509EncodedKeySpec(ephemPubBytes));

        KeyAgreement ka = KeyAgreement.getInstance("X25519");
        ka.init(privKey);
        ka.doPhase(ephemPubKey, true);
        byte[] sharedSecret = ka.generateSecret();

        byte[] aesKey = deriveAesKey(sharedSecret, nonce);
        byte[] combined = new byte[ciphertext.length + tag.length];
        System.arraycopy(ciphertext, 0, combined, 0, ciphertext.length);
        System.arraycopy(tag, 0, combined, ciphertext.length, tag.length);

        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(
            Cipher.DECRYPT_MODE,
            new SecretKeySpec(aesKey, "AES"),
            new GCMParameterSpec(128, nonce)
        );
        cipher.updateAAD(notificationId.getBytes(StandardCharsets.UTF_8));
        byte[] plain = cipher.doFinal(combined);
        return new String(plain, StandardCharsets.UTF_8);
    }
}
