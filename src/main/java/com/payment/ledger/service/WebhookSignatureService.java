package com.payment.ledger.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

@Service
public class WebhookSignatureService {

    private static final String ALGORITHM = "HmacSHA256";
    private final byte[] secretBytes;

    public WebhookSignatureService(
            @Value("${app.webhook.signing-secret:dev-webhook-secret-change-me}") String signingSecret
    ) {
        this.secretBytes = signingSecret.getBytes(StandardCharsets.UTF_8);
    }

    public String sign(String timestamp, String rawPayload) {
        String signedContent = timestamp + "." + rawPayload;
        try {
            // Mac instances are not thread-safe, so create one per call
            Mac mac = Mac.getInstance(ALGORITHM);
            mac.init(new SecretKeySpec(secretBytes, ALGORITHM));
            byte[] digest = mac.doFinal(signedContent.getBytes(StandardCharsets.UTF_8));
            return "sha256=" + HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException | InvalidKeyException e) {
            throw new IllegalStateException("Failed to compute HMAC-SHA256 webhook signature", e);
        }
    }
}