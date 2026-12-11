package com.payment.ledger.config;

import com.payment.ledger.entity.Account;
import com.payment.ledger.repository.AccountRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

@Component
@RequiredArgsConstructor
@Slf4j
public class DataSeeder implements CommandLineRunner {

    public static final UUID USER_ACCOUNT_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
    public static final UUID MERCHANT_ACCOUNT_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");

    private final AccountRepository accountRepository;

    @Override
    public void run(String... args) {
        if (accountRepository.count() == 0) {
            OffsetDateTime now = OffsetDateTime.now();

            Account userWallet = Account.builder()
                    .id(USER_ACCOUNT_ID)
                    .ownerName("Rahul Sharma (User Wallet)")
                    .accountType(Account.AccountType.USER_WALLET)
                    .currency("INR")
                    .balance(new BigDecimal("10000.0000"))
                    .createdAt(now)
                    .updatedAt(now)
                    .build();

            Account merchantAccount = Account.builder()
                    .id(MERCHANT_ACCOUNT_ID)
                    .ownerName("Acme Cloud Merchant")
                    .accountType(Account.AccountType.MERCHANT)
                    .currency("INR")
                    .balance(BigDecimal.ZERO)
                    .createdAt(now)
                    .updatedAt(now)
                    .build();

            accountRepository.saveAll(List.of(userWallet, merchantAccount));
            log.info("Seeded default test accounts: User={} (INR 10000.00), Merchant={}",
                    USER_ACCOUNT_ID, MERCHANT_ACCOUNT_ID);
        }
    }
}