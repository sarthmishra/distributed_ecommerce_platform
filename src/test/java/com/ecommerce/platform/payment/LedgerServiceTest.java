package com.ecommerce.platform.payment;

import com.ecommerce.platform.payment.model.Account;
import com.ecommerce.platform.payment.model.AccountType;
import com.ecommerce.platform.payment.model.JournalEntry;
import com.ecommerce.platform.payment.dto.TransferRequest;
import com.ecommerce.platform.payment.service.IdempotencyService;
import com.ecommerce.platform.payment.service.LedgerService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(properties = {"spring.kafka.listener.auto-startup=false", "spring.kafka.admin.auto-create=false"})
@Transactional
public class LedgerServiceTest {

    @Autowired
    private LedgerService ledgerService;

    @Autowired
    private IdempotencyService idempotencyService;

    private Account customerAccount;
    private Account merchantAccount;
    private Account systemSourceAccount;

    @BeforeEach
    void setUp() {
        String testId = UUID.randomUUID().toString();
        systemSourceAccount = ledgerService.createAccount("system-" + testId + "@bank.com", AccountType.SYSTEM_SETTLEMENT);
        customerAccount = ledgerService.createAccount("user-" + testId + "@example.com", AccountType.CUSTOMER_WALLET);
        merchantAccount = ledgerService.createAccount("merchant-" + testId + "@store.com", AccountType.MERCHANT_REVENUE);

        // Initial deposit: System -> Customer Wallet ₹5000.00
        ledgerService.recordTransfer(
                "INIT-DEPOSIT-100",
                systemSourceAccount.getAccountNumber(),
                customerAccount.getAccountNumber(),
                new BigDecimal("5000.00"),
                "Initial wallet top-up"
        );
    }

    @Test
    @DisplayName("Should verify initial deposit balance for customer wallet")
    void testInitialBalance() {
        BigDecimal balance = ledgerService.calculateAccountBalance(customerAccount);
        assertEquals(new BigDecimal("5000.00"), balance);
    }

    @Test
    @DisplayName("Should execute double-entry transfer between customer and merchant")
    void testDoubleEntryTransfer() {
        BigDecimal transferAmount = new BigDecimal("1200.00");
        
        JournalEntry journal = ledgerService.recordTransfer(
                "TXN-ORDER-999",
                customerAccount.getAccountNumber(),
                merchantAccount.getAccountNumber(),
                transferAmount,
                "Payment for order #999"
        );

        assertNotNull(journal);
        assertEquals(2, journal.getEntries().size());

        // Check updated balances
        BigDecimal customerBalance = ledgerService.calculateAccountBalance(customerAccount);
        BigDecimal merchantBalance = ledgerService.calculateAccountBalance(merchantAccount);

        assertEquals(new BigDecimal("3800.00"), customerBalance);
        assertEquals(new BigDecimal("1200.00"), merchantBalance);
    }

    @Test
    @DisplayName("Should throw IllegalStateException when customer has insufficient wallet balance")
    void testInsufficientWalletBalance() {
        BigDecimal excessiveAmount = new BigDecimal("10000.00");

        assertThrows(IllegalStateException.class, () -> {
            ledgerService.recordTransfer(
                    "TXN-ORDER-FAIL",
                    customerAccount.getAccountNumber(),
                    merchantAccount.getAccountNumber(),
                    excessiveAmount,
                    "Payment attempt exceeding balance"
            );
        });
    }

    @Test
    @DisplayName("Should return the cached result for repeated idempotent transfers")
    void testIdempotentTransferReplay() {
        TransferRequest request = new TransferRequest(
                customerAccount.getAccountNumber(),
                merchantAccount.getAccountNumber(),
                new BigDecimal("100.00"),
                "Idempotent transfer"
        );

        IdempotencyService.TransferExecution first =
                idempotencyService.executeTransfer("IDEM-TRANSFER-1", request);
        IdempotencyService.TransferExecution replay =
                idempotencyService.executeTransfer("IDEM-TRANSFER-1", request);

        assertFalse(first.replayed());
        assertTrue(replay.replayed());
        assertEquals(first.responseBody(), replay.responseBody());
        assertEquals(new BigDecimal("4900.00"), ledgerService.calculateAccountBalance(customerAccount));
    }

    @Test
    @DisplayName("Should reject reuse of an idempotency key with a different transfer")
    void testIdempotencyKeyMismatch() {
        TransferRequest firstRequest = new TransferRequest(
                customerAccount.getAccountNumber(),
                merchantAccount.getAccountNumber(),
                new BigDecimal("100.00"),
                "First transfer"
        );
        idempotencyService.executeTransfer("IDEM-TRANSFER-2", firstRequest);

        TransferRequest secondRequest = new TransferRequest(
                customerAccount.getAccountNumber(),
                merchantAccount.getAccountNumber(),
                new BigDecimal("200.00"),
                "Different transfer"
        );

        assertThrows(IllegalArgumentException.class,
                () -> idempotencyService.executeTransfer("IDEM-TRANSFER-2", secondRequest));
    }
}
