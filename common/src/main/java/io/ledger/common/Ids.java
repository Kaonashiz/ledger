package io.ledger.common;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/** Ids determinísticos: as mesmas partes sempre geram o mesmo UUID, o que torna reenvios deduplicáveis. */
public final class Ids {
    private Ids() {
    }

    public static UUID derive(String... parts) {
        return UUID.nameUUIDFromBytes(String.join(":", parts).getBytes(StandardCharsets.UTF_8));
    }
}
