package com.example.rabbitmq.message;

import com.example.rabbitmq.config.RabbitMQConfig;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class MessageProducer {

    private final RabbitTemplate rabbitTemplate;

    /**
     * Direct Exchange로 메시지 전송
     * - 정확히 일치하는 routing key를 가진 큐로 메시지 전달
     */
    public void sendDirectMessage(OrderMessage message) {
        log.info("Sending direct message: {}", message);
        rabbitTemplate.convertAndSend(
                RabbitMQConfig.DIRECT_EXCHANGE,
                RabbitMQConfig.DIRECT_ROUTING_KEY,
                message
        );
    }

    /**
     * Topic Exchange로 메시지 전송
     * - 패턴 매칭으로 여러 큐에 메시지 전달 가능
     * - * : 정확히 하나의 단어 매칭
     * - # : 0개 이상의 단어 매칭
     */
    public void sendTopicMessage(String routingKey, OrderMessage message) {
        log.info("Sending topic message with routing key '{}': {}", routingKey, message);
        rabbitTemplate.convertAndSend(
                RabbitMQConfig.TOPIC_EXCHANGE,
                routingKey,
                message
        );
    }

    /**
     * Fanout Exchange로 메시지 전송
     * - 연결된 모든 큐에 메시지 브로드캐스트
     * - routing key 무시
     */
    public void sendFanoutMessage(OrderMessage message) {
        log.info("Sending fanout message: {}", message);
        rabbitTemplate.convertAndSend(
                RabbitMQConfig.FANOUT_EXCHANGE,
                "",
                message
        );
    }

    /**
     * DLQ(Dead Letter Queue) 테스트용 메시지 전송
     * - 메시지가 처리되지 않으면 DLQ로 이동
     */
    public void sendMessageWithDlq(OrderMessage message) {
        log.info("Sending message to queue with DLQ: {}", message);
        rabbitTemplate.convertAndSend(
                RabbitMQConfig.MAIN_EXCHANGE,
                "main.routing.key",
                message
        );
    }

    /**
     * 메시지 우선순위 설정 예제
     */
    public void sendPriorityMessage(OrderMessage message, int priority) {
        log.info("Sending priority message (priority={}): {}", priority, message);
        rabbitTemplate.convertAndSend(
                RabbitMQConfig.DIRECT_EXCHANGE,
                RabbitMQConfig.DIRECT_ROUTING_KEY,
                message,
                m -> {
                    m.getMessageProperties().setPriority(priority);
                    return m;
                }
        );
    }

    /**
     * 메시지 만료 시간 설정 예제
     */
    public void sendMessageWithTtl(OrderMessage message, String ttl) {
        log.info("Sending message with TTL={}: {}", ttl, message);
        rabbitTemplate.convertAndSend(
                RabbitMQConfig.DIRECT_EXCHANGE,
                RabbitMQConfig.DIRECT_ROUTING_KEY,
                message,
                m -> {
                    m.getMessageProperties().setExpiration(ttl);
                    return m;
                }
        );
    }
}
