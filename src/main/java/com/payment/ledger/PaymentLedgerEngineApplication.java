package com.payment.ledger;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class PaymentLedgerEngineApplication {

	public static void main(String[] args) {
		SpringApplication.run(PaymentLedgerEngineApplication.class, args);
	}

}
