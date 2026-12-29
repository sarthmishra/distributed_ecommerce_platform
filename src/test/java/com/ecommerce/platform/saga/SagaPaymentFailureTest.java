package com.ecommerce.platform.saga;

import com.ecommerce.platform.event.dto.OrderCreatedEvent;
import com.ecommerce.platform.inventory.dto.CreateProductRequest;
import com.ecommerce.platform.inventory.service.InventoryService;
import com.ecommerce.platform.order.dto.CreateOrderRequest;
import com.ecommerce.platform.order.dto.OrderResponse;
import com.ecommerce.platform.order.model.OrderStatus;
import com.ecommerce.platform.order.service.OrderService;
import com.ecommerce.platform.outbox.repository.OutboxEventRepository;
import com.ecommerce.platform.saga.service.SagaOrchestrator;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@DirtiesContext
@EmbeddedKafka(partitions = 1, brokerProperties = { "listeners=PLAINTEXT://localhost:9095", "port=9095" })
class SagaPaymentFailureTest {

    @Autowired private SagaOrchestrator sagaOrchestrator;
    @Autowired private OrderService orderService;
    @Autowired private InventoryService inventoryService;
    @Autowired private OutboxEventRepository outboxEventRepository;

    @Test
    void insufficientFundsMarksOrderPaymentFailed() {
        inventoryService.createProduct(new CreateProductRequest(
                "FAIL-SKU", "Test item", "For failure test", new BigDecimal("1000.00"), 5));

        OrderResponse order = orderService.createOrder(
                new CreateOrderRequest("nofunds@example.com", "FAIL-SKU", 1));

        sagaOrchestrator.handleOrderCreated(new OrderCreatedEvent(
                order.orderNumber(), order.customerEmail(), order.productSku(),
                order.quantity(), order.totalAmount()), null);
        assertEquals(OrderStatus.PAYMENT_FAILED,
                orderService.getOrderByNumber(order.orderNumber()).status());

        assertTrue(outboxEventRepository.findAll().stream().anyMatch(e ->
                e.getAggregateId().equals(order.orderNumber())
                        && e.getEventType().equals("PAYMENT_FAILED")));
    }
}