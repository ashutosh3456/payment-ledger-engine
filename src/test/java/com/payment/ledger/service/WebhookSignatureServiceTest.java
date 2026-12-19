package com.payment.ledger.service;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WebhookSignatureServiceTest {

    private final WebhookSignatureService signatureService =
            new WebhookSignatureService("test-webhook-secret");

    @Test
    void sign_returnsDeterministicSha256Hex() {
        String timestamp = "1797536400";
        String payload = "{\"amount\":50.00}";

        String sig1 = signatureService.sign(timestamp, payload);
        String sig2 = signatureService.sign(timestamp, payload);

        assertEquals(sig1, sig2);
        assertTrue(sig1.startsWith("sha256="));
        assertEquals(7 + 64, sig1.length()); // "sha256=" + 64 hex chars (256 bits)
    }

    @Test
    void sign_changesWhenPayloadIsModified() {
        String timestamp = "1797536400";

        String original = signatureService.sign(timestamp, "{\"amount\":50.00}");
        String tampered = signatureService.sign(timestamp, "{\"amount\":500.00}");

        assertNotEquals(original, tampered);
    }

    @Test
    void sign_changesWhenTimestampIsModified() {
        String payload = "{\"amount\":50.00}";

        String earlier = signatureService.sign("1797536400", payload);
        String replayed = signatureService.sign("1797536460", payload);

        assertNotEquals(earlier, replayed);
    }

    @Test
    void sign_changesWhenSecretDiffers() {
        WebhookSignatureService otherService = new WebhookSignatureService("different-secret");

        String sig1 = signatureService.sign("1797536400", "{\"amount\":50.00}");
        String sig2 = otherService.sign("1797536400", "{\"amount\":50.00}");

        assertNotEquals(sig1, sig2);
    }
}