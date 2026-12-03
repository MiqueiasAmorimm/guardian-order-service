package com.guardian.order_service.application.usecase;

import com.guardian.order_service.domain.model.Order;
import com.guardian.order_service.domain.model.OrderStatus;
import com.guardian.order_service.infrastructure.CatalogClient;
import com.guardian.order_service.infrastructure.ProductInfo;
import com.guardian.order_service.infrastructure.repository.OrderRepository;
import com.guardian.order_service.web.dto.CreateOrderRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.guardian.order_service.infrastructure.outbox.OutboxEvent;
import com.guardian.order_service.infrastructure.outbox.OutboxEventRepository;
import org.mockito.Spy;

import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
public class CreateOrderUseCaseTest {
    @Mock
    private OrderRepository orderRepository;

    @Mock
    private CatalogClient catalogClient;

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Spy
    private ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    @Mock
    TransactionTemplate transactionTemplate;

    @BeforeEach
    void setUp() {
        lenient().when(transactionTemplate.execute(any())).thenAnswer(inv -> {
            TransactionCallback<?> cb = inv.getArgument(0);
            return cb.doInTransaction(null);
        });
    }

    @InjectMocks
    private CreateOrderUseCase createOrderUseCase;

    @Test
    void shouldCreateOrderWhenProductExists() {
        CreateOrderRequest request = new CreateOrderRequest(
                UUID.randomUUID(),
                2
        );

        ProductInfo productInfo = new ProductInfo();
        productInfo.setPrice(BigDecimal.valueOf(100));
        when(catalogClient.getProduct(any())).thenReturn(productInfo);
        when(orderRepository.save(any(Order.class))).thenAnswer(invocation -> invocation.getArgument(0));

        Order result = createOrderUseCase.execute(request);

        assertNotNull(result);
        assertEquals(OrderStatus.AWAITING_PAYMENT, result.getStatus());
    }
    @Test
    void shouldThrowExceptionWhenProductNotFound() {
        CreateOrderRequest request = new CreateOrderRequest(UUID.randomUUID(), 2);
        when(catalogClient.getProduct(any())).thenThrow(new IllegalArgumentException("Product not found"));

        assertThrows(IllegalArgumentException.class, () -> createOrderUseCase.execute(request));
        verifyNoInteractions(transactionTemplate, orderRepository, outboxEventRepository);
    }

    @Test
    void shouldPublishOrderTotalAsPriceTimesQuantity() {
        CreateOrderRequest request = new CreateOrderRequest(UUID.randomUUID(), 3);
        ProductInfo product = new ProductInfo();
        product.setPrice(new BigDecimal("19.90"));
        when(catalogClient.getProduct(any())).thenReturn(product);
        when(orderRepository.save(any(Order.class))).thenAnswer(invocation -> invocation.getArgument(0));

        createOrderUseCase.execute(request);
        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(captor.capture());
        OutboxEvent saved = captor.getValue();

        assertEquals("order.created", saved.getTopic());
        assertTrue(saved.getPayload().contains("59.70"));
        assertTrue(saved.getPayload().contains("BRL"));
    }
}