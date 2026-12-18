package com.guardian.order_service.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.dockerjava.api.DockerClient;
import com.guardian.order_service.application.usecase.CreateOrderUseCase;
import com.guardian.order_service.domain.model.Order;
import com.guardian.order_service.domain.model.OrderStatus;
import com.guardian.order_service.infrastructure.CatalogClient;
import com.guardian.order_service.infrastructure.ProductInfo;
import com.guardian.order_service.infrastructure.repository.OrderRepository;
import com.guardian.order_service.web.dto.CreateOrderRequest;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

class OrderOutboxIntegrationTest extends AbstractIntegrationTest {

    @MockitoBean
    private CatalogClient catalogClient;

    @Autowired
    private CreateOrderUseCase createOrderUseCase;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void shouldSaveOrderAndPublishOrderCreatedEventThroughOutbox() throws Exception {
        ProductInfo product = new ProductInfo();
        product.setId(UUID.randomUUID());
        product.setName("Keyboard");
        product.setPrice(new BigDecimal("19.90"));
        when(catalogClient.getProduct(any())).thenReturn(product);

        Order order = createOrderUseCase.execute(new CreateOrderRequest(product.getId(), 3));
        String orderId = order.getId().toString();

        assertThat(orderRepository.findById(order.getId()).orElseThrow().getStatus())
                .isEqualTo(OrderStatus.AWAITING_PAYMENT);

        ConsumerRecord<String, String> record = waitForOrderCreatedRecord(orderId);

        assertThat(record.key()).isEqualTo(orderId);
        JsonNode json = objectMapper.readTree(record.value());
        assertThat(json.get("orderId").asText()).isEqualTo(orderId);
        assertThat(json.get("amount").decimalValue()).isEqualByComparingTo("59.70");
        assertThat(json.get("currency").asText()).isEqualTo("BRL");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(countPublished(order, true)).isEqualTo(1));
    }

    @Test
    void shouldKeepEventPendingWhileKafkaIsDownAndPublishItWhenKafkaReturns() throws Exception {
        ProductInfo product = new ProductInfo();
        product.setId(UUID.randomUUID());
        product.setName("Mouse");
        product.setPrice(new BigDecimal("10.00"));
        when(catalogClient.getProduct(any())).thenReturn(product);

        DockerClient docker = kafka.getDockerClient();
        docker.pauseContainerCmd(kafka.getContainerId()).exec();

        Order order;
        try {
            order = createOrderUseCase.execute(new CreateOrderRequest(product.getId(), 2));

            assertThat(orderRepository.findById(order.getId()).orElseThrow().getStatus())
                    .isEqualTo(OrderStatus.AWAITING_PAYMENT);

            await().during(Duration.ofSeconds(5)).atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThat(countPublished(order, true)).isZero());
            assertThat(countPublished(order, false)).isEqualTo(1);
        } finally {
            docker.unpauseContainerCmd(kafka.getContainerId()).exec();
        }

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(countPublished(order, true)).isEqualTo(1));

        ConsumerRecord<String, String> record = waitForOrderCreatedRecord(order.getId().toString());
        assertThat(record.key()).isEqualTo(order.getId().toString());
    }

    private Integer countPublished(Order order, boolean published) {
        String condition = published ? "published_at is not null" : "published_at is null";
        return jdbcTemplate.queryForObject(
                "select count(*) from outbox_events where aggregate_id = ? and " + condition,
                Integer.class, order.getId());
    }

    private ConsumerRecord<String, String> waitForOrderCreatedRecord(String orderId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "integration-test-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, "1000");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of("order.created"));
            AtomicReference<ConsumerRecord<String, String>> found = new AtomicReference<>();

            await().atMost(Duration.ofSeconds(30)).pollInSameThread().until(() -> {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(500))) {
                    if (orderId.equals(r.key())) {
                        found.set(r);
                    }
                }
                return found.get() != null;
            });
            return found.get();
        }
    }
}