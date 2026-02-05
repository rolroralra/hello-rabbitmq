# 고급 기능

## Dead Letter Queue (DLQ)

### 개념
처리 실패하거나 만료된 메시지를 별도의 Queue로 보내는 메커니즘입니다.

### DLQ가 필요한 경우
- 메시지 처리 실패 시 재처리 방지
- 만료된 메시지 수집 및 분석
- 독 메시지(poison message) 격리

### 설정 방법

```java
@Configuration
public class DLQConfig {

    // Dead Letter Exchange
    @Bean
    public DirectExchange dlx() {
        return new DirectExchange("dlx.exchange");
    }

    // Dead Letter Queue
    @Bean
    public Queue dlq() {
        return new Queue("dlq.queue", true);
    }

    // DLQ Binding
    @Bean
    public Binding dlqBinding(Queue dlq, DirectExchange dlx) {
        return BindingBuilder.bind(dlq).to(dlx).with("dlq.routing.key");
    }

    // Main Queue with DLQ
    @Bean
    public Queue mainQueue() {
        return QueueBuilder.durable("main.queue")
                .withArgument("x-dead-letter-exchange", "dlx.exchange")
                .withArgument("x-dead-letter-routing-key", "dlq.routing.key")
                .withArgument("x-message-ttl", 60000)  // 60초 TTL
                .build();
    }
}
```

### Consumer 예제

```java
@Service
@Slf4j
public class DLQConsumer {

    @RabbitListener(queues = "main.queue")
    public void processMainQueue(OrderMessage message) {
        log.info("Processing message: {}", message);

        // 메시지를 처리하지 않으면 TTL 후 DLQ로 이동
        // 또는 예외 발생 시 DLQ로 이동
        throw new AmqpRejectAndDontRequeueException("Processing failed");
    }

    @RabbitListener(queues = "dlq.queue")
    public void processDLQ(OrderMessage message) {
        log.warn("Received message from DLQ: {}", message);
        // 실패한 메시지 분석 및 처리
    }
}
```

## Message TTL (Time To Live)

### Queue 레벨 TTL
모든 메시지에 동일한 TTL 적용:

```java
@Bean
public Queue queueWithTtl() {
    return QueueBuilder.durable("ttl.queue")
            .withArgument("x-message-ttl", 30000)  // 30초
            .build();
}
```

### Message 레벨 TTL
개별 메시지에 TTL 적용:

```java
public void sendMessageWithTtl(Object message, String ttl) {
    rabbitTemplate.convertAndSend(
        "my.exchange",
        "my.routing.key",
        message,
        m -> {
            m.getMessageProperties().setExpiration(ttl);
            return m;
        }
    );
}
```

## Message Priority

### Queue 설정

```java
@Bean
public Queue priorityQueue() {
    return QueueBuilder.durable("priority.queue")
            .withArgument("x-max-priority", 10)  // 0-10 우선순위
            .build();
}
```

### 우선순위 메시지 전송

```java
public void sendPriorityMessage(Object message, int priority) {
    rabbitTemplate.convertAndSend(
        "my.exchange",
        "priority.routing.key",
        message,
        m -> {
            m.getMessageProperties().setPriority(priority);
            return m;
        }
    );
}
```

## Delayed Message

### Plugin 필요
RabbitMQ Delayed Message Plugin 설치 필요

### 설정

```java
@Bean
public CustomExchange delayedExchange() {
    Map<String, Object> args = new HashMap<>();
    args.put("x-delayed-type", "direct");
    return new CustomExchange("delayed.exchange", "x-delayed-message", true, false, args);
}

@Bean
public Queue delayedQueue() {
    return new Queue("delayed.queue", true);
}

@Bean
public Binding delayedBinding(Queue delayedQueue, CustomExchange delayedExchange) {
    return BindingBuilder.bind(delayedQueue).to(delayedExchange).with("delayed.routing.key").noargs();
}
```

### 지연 메시지 전송

```java
public void sendDelayedMessage(Object message, int delayMs) {
    rabbitTemplate.convertAndSend(
        "delayed.exchange",
        "delayed.routing.key",
        message,
        m -> {
            m.getMessageProperties().setDelay(delayMs);
            return m;
        }
    );
}
```

## Publisher Confirms

메시지가 Exchange에 성공적으로 전달되었는지 확인:

```java
@Configuration
public class RabbitConfig {

    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);

        // Publisher Confirms 활성화
        template.setConfirmCallback((correlationData, ack, cause) -> {
            if (ack) {
                log.info("Message confirmed: {}", correlationData);
            } else {
                log.error("Message not confirmed: {}, cause: {}", correlationData, cause);
            }
        });

        // Publisher Returns 활성화
        template.setReturnsCallback(returned -> {
            log.error("Message returned: {}", returned.getMessage());
        });

        template.setMandatory(true);
        return template;
    }
}
```

```yaml
spring:
  rabbitmq:
    publisher-confirm-type: correlated
    publisher-returns: true
```

## Alternate Exchange

메시지가 라우팅되지 않을 때 대체 Exchange로 전송:

```java
@Bean
public DirectExchange mainExchange() {
    return ExchangeBuilder.directExchange("main.exchange")
            .withArgument("alternate-exchange", "alternate.exchange")
            .build();
}

@Bean
public FanoutExchange alternateExchange() {
    return new FanoutExchange("alternate.exchange");
}

@Bean
public Queue unroutedQueue() {
    return new Queue("unrouted.queue");
}

@Bean
public Binding alternateBinding(Queue unroutedQueue, FanoutExchange alternateExchange) {
    return BindingBuilder.bind(unroutedQueue).to(alternateExchange);
}
```

## Quorum Queues

고가용성과 데이터 안정성을 위한 복제 Queue:

```java
@Bean
public Queue quorumQueue() {
    return QueueBuilder.durable("quorum.queue")
            .withArgument("x-queue-type", "quorum")
            .build();
}
```

### 특징
- Raft 합의 알고리즘 기반
- 자동 복제 및 장애 복구
- 높은 데이터 안정성

## Stream Queues

대용량 메시지 스트리밍을 위한 Queue:

```java
@Bean
public Queue streamQueue() {
    return QueueBuilder.durable("stream.queue")
            .withArgument("x-queue-type", "stream")
            .withArgument("x-max-age", "7D")  // 7일 보관
            .build();
}
```

### 특징
- 로그 기반 저장
- 높은 처리량
- 메시지 재생 가능

## Consistent Hash Exchange

부하 분산을 위한 Exchange:

```java
@Bean
public CustomExchange consistentHashExchange() {
    Map<String, Object> args = new HashMap<>();
    return new CustomExchange("consistent-hash", "x-consistent-hash", true, false, args);
}

@Bean
public Binding chBinding(Queue queue1, CustomExchange consistentHashExchange) {
    return BindingBuilder.bind(queue1).to(consistentHashExchange).with("10").noargs();
}
```

## 모니터링 및 관리

### Management Plugin
RabbitMQ Management UI 접속:
- URL: http://localhost:15672
- 기본 계정: guest/guest

### Metrics

```java
@Component
@RequiredArgsConstructor
public class RabbitMetrics {

    private final RabbitAdmin rabbitAdmin;

    public Properties getQueueInfo(String queueName) {
        return rabbitAdmin.getQueueProperties(queueName);
    }

    public int getMessageCount(String queueName) {
        Properties props = rabbitAdmin.getQueueProperties(queueName);
        return (int) props.get("QUEUE_MESSAGE_COUNT");
    }
}
```

### Health Check

```yaml
management:
  health:
    rabbit:
      enabled: true
```

```java
@Component
public class RabbitHealthIndicator implements HealthIndicator {

    private final ConnectionFactory connectionFactory;

    @Override
    public Health health() {
        try {
            Connection connection = connectionFactory.createConnection();
            connection.close();
            return Health.up().build();
        } catch (Exception e) {
            return Health.down(e).build();
        }
    }
}
```
