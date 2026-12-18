package io.ledger.notifier;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.HexFormat;

/**
 * Assinatura HMAC-SHA256 de "&lt;timestamp&gt;.&lt;corpo&gt;", enviada no header X-Signature como "sha256=&lt;hex&gt;",
 * com o timestamp (segundos Unix) em X-Webhook-Timestamp. O receptor recalcula e rejeita timestamps velhos
 * (ex.: mais de 5 minutos), o que impede reenviar um webhook interceptado.
 */
public final class Signer {
    private Signer() {
    }

    public static String sign(String secret, long timestampSeconds, byte[] body) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            mac.update((timestampSeconds + ".").getBytes(StandardCharsets.UTF_8));
            return "sha256=" + HexFormat.of().formatHex(mac.doFinal(body));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }
}
