package com.example.rabbitmq.message;

import com.example.rabbitmq.config.RabbitMQConfig;
import com.example.rabbitmq.domain.Order;
import com.example.rabbitmq.domain.OrderRepository;
import com.example.rabbitmq.domain.OrderStatus;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
@Slf4j
public class MessageConsumer {

    private final OrderRepository orderRepository;

    /**
     * Direct Queue 메시지 소비
     * - 특정 큐에서만 메시지를 받음
     */
    @RabbitListener(queues = RabbitMQConfig.DIRECT_QUEUE)
    @Transactional
    public void consumeDirectMessage(OrderMessage message) {
        log.info("Consumed direct message: {}", message);

        try {
            processOrder(message, OrderStatus.PROCESSING);
            log.info("Successfully processed direct message for order: {}", message.getOrderId());
        } catch (Exception e) {
            log.error("Error processing direct message: {}", message, e);
            throw e;
        }
    }

    /**
     * Topic Queue 1 메시지 소비
     * - order.*.created 패턴에 매칭되는 메시지만 수신
     */
    @RabbitListener(queues = RabbitMQConfig.TOPIC_QUEUE_1)
    @Transactional
    public void consumeTopicMessage1(OrderMessage message) {
        log.info("Topic Queue 1 - Consumed message: {}", message);

        try {
            processOrder(message, OrderStatus.PROCESSING);
            log.info("Topic Queue 1 - Successfully processed order: {}", message.getOrderId());
        } catch (Exception e) {
            log.error("Topic Queue 1 - Error processing message: {}", message, e);
            throw e;
        }
    }

    /**
     * Topic Queue 2 메시지 소비
     * - order.# 패턴에 매칭되는 모든 메시지 수신
     */
    @RabbitListener(queues = RabbitMQConfig.TOPIC_QUEUE_2)
    @Transactional
    public void consumeTopicMessage2(OrderMessage message) {
        log.info("Topic Queue 2 - Consumed message: {}", message);

        try {
            processOrder(message, OrderStatus.COMPLETED);
            log.info("Topic Queue 2 - Successfully processed order: {}", message.getOrderId());
        } catch (Exception e) {
            log.error("Topic Queue 2 - Error processing message: {}", message, e);
        }
    }

    /**
     * Fanout Queue 1 메시지 소비
     * - Fanout Exchange에서 브로드캐스트된 메시지 수신
     */
    @RabbitListener(queues = RabbitMQConfig.FANOUT_QUEUE_1)
    public void consumeFanoutMessage1(OrderMessage message) {
        log.info("Fanout Queue 1 - Consumed message: {}", message);
        log.info("Fanout Queue 1 - Sending email notification to: {}", message.getCustomerEmail());
    }

    /**
     * Fanout Queue 2 메시지 소비
     * - Fanout Exchange에서 브로드캐스트된 메시지 수신
     */
    @RabbitListener(queues = RabbitMQConfig.FANOUT_QUEUE_2)
    public void consumeFanoutMessage2(OrderMessage message) {
        log.info("Fanout Queue 2 - Consumed message: {}", message);
        log.info("Fanout Queue 2 - Updating inventory for product: {}", message.getProductName());
    }

    /**
     * Dead Letter Queue 메시지 소비
     * - 처리 실패하거나 만료된 메시지 처리
     */
    @RabbitListener(queues = RabbitMQConfig.DLQ)
    @Transactional
    public void consumeDeadLetterMessage(OrderMessage message) {
        log.warn("Dead Letter Queue - Received failed message: {}", message);

        try {
            processOrder(message, OrderStatus.FAILED);
            log.info("Dead Letter Queue - Marked order as FAILED: {}", message.getOrderId());
        } catch (Exception e) {
            log.error("Dead Letter Queue - Error processing message: {}", message, e);
        }
    }

    /**
     * Main Queue (DLQ 설정된 큐) 메시지 소비
     * - 메시지를 처리하지 않으면 TTL 후 DLQ로 이동
     */
    @RabbitListener(queues = RabbitMQConfig.MAIN_QUEUE_WITH_DLQ)
    public void consumeMainQueueMessage(OrderMessage message) {
        log.info("Main Queue - Consumed message: {}", message);

        // 의도적으로 메시지를 처리하지 않음 (DLQ 테스트용)
        // 10초 후 자동으로 DLQ로 이동됨
        log.info("Main Queue - Message will be moved to DLQ after TTL expires");
    }

    /**
     * 주문 처리 헬퍼 메서드
     */
    private void processOrder(OrderMessage message, OrderStatus status) {
        if (message.getOrderId() != null) {
            orderRepository.findById(message.getOrderId()).ifPresent(order -> {
                order.setStatus(status);
                orderRepository.save(order);
                log.info("Updated order {} status to {}", order.getId(), status);
            });
        } else {
            Order order = Order.builder()
                    .productName(message.getProductName())
                    .quantity(message.getQuantity())
                    .price(message.getPrice())
                    .customerEmail(message.getCustomerEmail())
                    .status(status)
                    .build();
            orderRepository.save(order);
            log.info("Created new order with status {}", status);
        }
    }
}
