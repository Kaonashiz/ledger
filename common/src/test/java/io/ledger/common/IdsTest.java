package io.ledger.common;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class IdsTest {
    @Test
    void deriveIsDeterministic() {
        assertThat(Ids.derive("k", "transfer")).isEqualTo(Ids.derive("k", "transfer"));
        assertThat(Ids.derive("k", "transfer")).isNotEqualTo(Ids.derive("k", "deposit"));
    }

    @Test
    void systemAccountsRecognized() {
        assertThat(SystemAccounts.isSystem("TRANSIT")).isTrue();
        assertThat(SystemAccounts.isSystem("EXTERNAL")).isTrue();
        assertThat(SystemAccounts.isSystem("A")).isFalse();
    }
}
