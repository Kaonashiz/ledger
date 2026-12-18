package io.ledger.notifier;

import org.junit.jupiter.api.Test;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;

import static org.assertj.core.api.Assertions.assertThat;

class SignerTest {
    @Test
    void knownVector() throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec("s3cr3t".getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        String expected = "sha256=" + HexFormat.of().formatHex(mac.doFinal("1766000000.{}".getBytes(StandardCharsets.UTF_8)));

        String signature = Signer.sign("s3cr3t", 1766000000L, "{}".getBytes(StandardCharsets.UTF_8));

        assertThat(signature).startsWith("sha256=").isEqualTo(expected);
    }

    @Test
    void timestampIsPartOfTheSignature() {
        byte[] body = "{}".getBytes(StandardCharsets.UTF_8);
        assertThat(Signer.sign("s3cr3t", 1766000000L, body)).isNotEqualTo(Signer.sign("s3cr3t", 1766000001L, body));
    }
}
