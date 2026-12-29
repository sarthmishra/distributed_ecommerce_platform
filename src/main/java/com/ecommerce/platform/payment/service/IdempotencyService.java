package com.ecommerce.platform.payment.service;

import com.ecommerce.platform.payment.model.IdempotentRecord;
import com.ecommerce.platform.payment.model.JournalEntry;
import com.ecommerce.platform.payment.dto.TransferRequest;
import com.ecommerce.platform.payment.repository.IdempotencyRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;
import java.util.Optional;

@Service
public class IdempotencyService {

    private final IdempotencyRepository idempotencyRepository;
    private final LedgerService ledgerService;
    private final ObjectMapper objectMapper;

    public IdempotencyService(IdempotencyRepository idempotencyRepository,
                              LedgerService ledgerService,
                              ObjectMapper objectMapper) {
        this.idempotencyRepository = idempotencyRepository;
        this.ledgerService = ledgerService;
        this.objectMapper = objectMapper;
    }

    @Transactional(readOnly = true)
    public Optional<IdempotentRecord> getRecord(String idempotencyKey) {
        return idempotencyRepository.findByIdempotencyKey(idempotencyKey);
    }

    @Transactional
    public IdempotentRecord saveRecord(String idempotencyKey, String requestHash, int responseCode, String responseBody) {
        IdempotentRecord record = new IdempotentRecord(idempotencyKey, requestHash, responseCode, responseBody);
        return idempotencyRepository.save(record);
    }

    public record TransferExecution(boolean replayed, int responseCode, String responseBody) {}

    @Transactional
    public TransferExecution executeTransfer(String idempotencyKey, TransferRequest request) {
        String requestHash = calculateRequestHash(request);

        if (idempotencyKey != null && !idempotencyKey.isBlank()) {
            Optional<IdempotentRecord> existingRecord =
                    idempotencyRepository.findByIdempotencyKey(idempotencyKey);

            if (existingRecord.isPresent()) {
                IdempotentRecord record = existingRecord.get();
                if (!record.getRequestHash().equals(requestHash)) {
                    throw new IllegalArgumentException("Idempotency key was already used with a different request");
                }
                if (record.getResponseCode() == 202) {
                    throw new IllegalStateException("A transfer with this idempotency key is already in progress");
                }
                return new TransferExecution(true, record.getResponseCode(), record.getResponseBody());
            }

            IdempotentRecord reserved;
            try {
                reserved = idempotencyRepository.saveAndFlush(
                        new IdempotentRecord(idempotencyKey, requestHash, 202, "IN_PROGRESS")
                );
            } catch (DataIntegrityViolationException ex) {
                throw new IllegalStateException("An idempotent transfer with this key is already in progress or completed", ex);
            }

            String transactionId = "TXN-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
            JournalEntry journalEntry = ledgerService.recordTransfer(
                    transactionId,
                    request.fromAccountNumber(),
                    request.toAccountNumber(),
                    request.amount(),
                    request.description()
            );

            reserved.setResponseCode(200);
            reserved.setResponseBody(journalEntry.getTransactionId());
            idempotencyRepository.save(reserved);

            return new TransferExecution(false, 200, journalEntry.getTransactionId());
        }

        String transactionId = "TXN-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        JournalEntry journalEntry = ledgerService.recordTransfer(
                transactionId,
                request.fromAccountNumber(),
                request.toAccountNumber(),
                request.amount(),
                request.description()
        );
        return new TransferExecution(false, 200, journalEntry.getTransactionId());
    }

    private String calculateRequestHash(TransferRequest request) {
        try {
            return objectMapper.writeValueAsString(request);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to calculate transfer request hash", ex);
        }
    }
}
