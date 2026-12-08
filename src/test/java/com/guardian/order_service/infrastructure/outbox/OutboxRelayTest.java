package com.guardian.order_service.infrastructure.outbox;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OutboxRelayTest {

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    @InjectMocks
    private OutboxRelay outboxRelay;

    @Test
    void shouldMarkEventAsPublishedAfterKafkaConfirms() {
        OutboxEvent event = new OutboxEvent(UUID.randomUUID(), "order.created", "{\"total\":59.70}");
        when(outboxEventRepository.findTop50ByPublishedAtIsNullOrderByCreatedAtAsc())
                .thenReturn(List.of(event));
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));

        outboxRelay.publishPendingEvents();

        assertNotNull(event.getPublishedAt());
        verify(outboxEventRepository).save(event);
    }

    @Test
    void shouldNotMarkEventAsPublishedWhenKafkaFails() {
        OutboxEvent event = new OutboxEvent(UUID.randomUUID(), "order.created", "{\"total\":59.70}");
        when(outboxEventRepository.findTop50ByPublishedAtIsNullOrderByCreatedAtAsc())
                .thenReturn(List.of(event));
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("kafka down")));

        outboxRelay.publishPendingEvents();

        assertNull(event.getPublishedAt());
        verify(outboxEventRepository, never()).save(any());
    }

    @Test
    void shouldStopAtFirstFailureToKeepEventOrder() {
        OutboxEvent first = new OutboxEvent(UUID.randomUUID(), "order.created", "{\"n\":1}");
        OutboxEvent second = new OutboxEvent(UUID.randomUUID(), "order.created", "{\"n\":2}");
        when(outboxEventRepository.findTop50ByPublishedAtIsNullOrderByCreatedAtAsc())
                .thenReturn(List.of(first, second));
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("kafka down")));

        outboxRelay.publishPendingEvents();

        verify(kafkaTemplate, times(1)).send(anyString(), anyString(), anyString());
        assertNull(first.getPublishedAt());
        assertNull(second.getPublishedAt());
    }
}