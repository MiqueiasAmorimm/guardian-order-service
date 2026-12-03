package com.guardian.order_service.application.usecase;

import com.guardian.order_service.domain.model.Order;
import com.guardian.order_service.domain.model.OrderStatus;
import com.guardian.order_service.infrastructure.CatalogClient;
import com.guardian.order_service.infrastructure.ProductInfo;
import com.guardian.order_service.infrastructure.event.OrderCreatedEvent;
import com.guardian.order_service.infrastructure.repository.OrderRepository;
import com.guardian.order_service.web.dto.CreateOrderRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.guardian.order_service.infrastructure.outbox.OutboxEvent;
import com.guardian.order_service.infrastructure.outbox.OutboxEventRepository;

import java.math.BigDecimal;
import java.time.Instant;

@Service
public class CreateOrderUseCase {
    private final CatalogClient catalogClient;
    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate transactionTemplate;

    public CreateOrderUseCase(CatalogClient catalogClient,
                              OrderRepository orderRepository,
                              OutboxEventRepository outboxEventRepository,
                              ObjectMapper objectMapper,
                              TransactionTemplate transactionTemplate) {
        this.catalogClient = catalogClient;
        this.orderRepository = orderRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.objectMapper = objectMapper;
        this.transactionTemplate = transactionTemplate;
    }
    public Order execute(CreateOrderRequest request) {
        ProductInfo product = catalogClient.getProduct(request.getProductId());

        return transactionTemplate.execute(status -> {
            Order order = new Order(request.getProductId(), request.getQuantity(), OrderStatus.CREATED);
            order.updateStatus(OrderStatus.AWAITING_PAYMENT);
            Order savedOrder = orderRepository.save(order);

            OrderCreatedEvent event = new OrderCreatedEvent(
                    savedOrder.getId(),
                    product.getPrice().multiply(BigDecimal.valueOf(savedOrder.getQuantity())),
                    "BRL",
                    Instant.now());

            String payload;
            try {
                payload = objectMapper.writeValueAsString(event);
            } catch (JsonProcessingException e) {
                throw new IllegalStateException("Could not serialize order.created event", e);
            }
            outboxEventRepository.save(new OutboxEvent(savedOrder.getId(), "order.created", payload));
            return savedOrder;
        });
    }
}