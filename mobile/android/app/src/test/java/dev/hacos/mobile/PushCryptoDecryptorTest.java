package dev.hacos.mobile;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.SecureRandom;
import java.util.Base64;
import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.KeyAgreement;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.junit.Test;

public class PushCryptoDecryptorTest {
    @Test
    public void decryptsPushCryptoV1EnvelopeAndRejectsTampering() throws Exception {
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("X25519");
        KeyPair recipient = kpg.generateKeyPair();
        KeyPair ephemeral = kpg.generateKeyPair();

        KeyAgreement ka = KeyAgreement.getInstance("X25519");
        ka.init(ephemeral.getPrivate());
        ka.doPhase(recipient.getPublic(), true);
        byte[] shared = ka.generateSecret();

        byte[] nonce = new byte[12];
        new SecureRandom().nextBytes(nonce);
        byte[] aesKey = PushCryptoDecryptor.deriveAesKey(shared, nonce);

        String notificationId = "perm:per_android_1";
        String expectedJson = "{\"notificationId\":\"perm:per_android_1\",\"title\":\"Allow edit\"}";

        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(aesKey, "AES"), new GCMParameterSpec(128, nonce));
        cipher.updateAAD(notificationId.getBytes(StandardCharsets.UTF_8));
        byte[] sealed = cipher.doFinal(expectedJson.getBytes(StandardCharsets.UTF_8));

        int ctLen = sealed.length - 16;
        byte[] ct = new byte[ctLen];
        byte[] tag = new byte[16];
        System.arraycopy(sealed, 0, ct, 0, ctLen);
        System.arraycopy(sealed, ctLen, tag, 0, 16);

        Base64.Encoder b64u = Base64.getUrlEncoder().withoutPadding();
        String opened = PushCryptoDecryptor.open(
            notificationId,
            b64u.encodeToString(ephemeral.getPublic().getEncoded()),
            b64u.encodeToString(nonce),
            b64u.encodeToString(ct),
            b64u.encodeToString(tag),
            b64u.encodeToString(recipient.getPrivate().getEncoded())
        );
        assertEquals(expectedJson, opened);

        assertThrows(
            AEADBadTagException.class,
            () -> PushCryptoDecryptor.open(
                "perm:wrong_aad",
                b64u.encodeToString(ephemeral.getPublic().getEncoded()),
                b64u.encodeToString(nonce),
                b64u.encodeToString(ct),
                b64u.encodeToString(tag),
                b64u.encodeToString(recipient.getPrivate().getEncoded())
            )
        );
    }
}
