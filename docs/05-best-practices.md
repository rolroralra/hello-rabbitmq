# RabbitMQ 모범 사례

## 메시지 설계

### 1. 메시지는 작게 유지
```java
// ❌ 나쁜 예: 큰 파일을 직접 전송
public void sendLargeFile(byte[] fileData) {
    rabbitTemplate.convertAndSend("exchange", "key", fileData);
}

// ✅ 좋은 예: 파일 URL만 전송
public void sendFileReference(String fileUrl) {
    FileMessage message = new FileMessage(fileUrl);
    rabbitTemplate.convertAndSend("exchange", "key", message);
}
```

### 2. 멱등성(Idempotency) 보장
중복 메시지 처리를 고려한 설계:

```java
@Service
public class IdempotentMessageConsumer {

    private final Set<String> processedMessageIds = new ConcurrentHashSet<>();

    @RabbitListener(queues = "my.queue")
    public void consume(OrderMessage message) {
        String messageId = message.getMessageId();

        // 이미 처리된 메시지는 스킵
        if (processedMessageIds.contains(messageId)) {
            log.warn("Duplicate message detected: {}", messageId);
            return;
        }

        try {
            processOrder(message);
            processedMessageIds.add(messageId);
        } catch (Exception e) {
            log.error("Error processing message: {}", messageId, e);
            throw e;
        }
    }
}
```

### 3. 메시지 버전 관리
스키마 변경에 대비:

```java
@Data
public class OrderMessage {
    private String version = "1.0";
    private Long orderId;
    private String productName;
    // ... 기타 필드
}

@RabbitListener(queues = "order.queue")
public void consume(OrderMessage message) {
    switch (message.getVersion()) {
        case "1.0" -> processV1(message);
        case "2.0" -> processV2(message);
        default -> log.warn("Unknown version: {}", message.getVersion());
    }
}
```

## Queue 및 Exchange 설계

### 1. Queue 네이밍 규칙
일관성 있는 네이밍:

```
{service}.{domain}.{action}
예: order.payment.created
    user.notification.sent
    inventory.stock.updated
```

### 2. Durable Queue 사용
메시지 영속성 보장:

```java
@Bean
public Queue durableQueue() {
    return new Queue("my.queue", true);  // durable = true
}
```

### 3. Exchange 재사용
비슷한 목적의 메시지는 동일한 Exchange 사용:

```java
// ✅ 좋은 예: 하나의 Topic Exchange로 여러 이벤트 처리
TopicExchange orderExchange = new TopicExchange("order.events");
// order.created, order.updated, order.cancelled 등

// ❌ 나쁜 예: 이벤트마다 Exchange 생성
DirectExchange orderCreatedExchange = new DirectExchange("order.created");
DirectExchange orderUpdatedExchange = new DirectExchange("order.updated");
```

## Consumer 설계

### 1. 예외 처리
적절한 예외 처리로 메시지 손실 방지:

```java
@RabbitListener(queues = "my.queue")
public void consume(OrderMessage message) {
    try {
        processOrder(message);
    } catch (RecoverableException e) {
        // 재시도 가능한 오류
        log.error("Recoverable error: {}", message, e);
        throw new AmqpRejectAndDontRequeueException("Will retry later", e);
    } catch (UnrecoverableException e) {
        // 재시도 불가능한 오류
        log.error("Unrecoverable error: {}", message, e);
        throw new AmqpRejectAndDontRequeueException("Cannot process", e);
    }
}
```

### 2. 재시도 정책
적절한 재시도 설정:

```yaml
spring:
  rabbitmq:
    listener:
      simple:
        retry:
          enabled: true
          initial-interval: 1000    # 1초
          max-attempts: 3
          multiplier: 2             # 지수 백오프
          max-interval: 10000       # 최대 10초
```

### 3. Prefetch Count 최적화
```yaml
spring:
  rabbitmq:
    listener:
      simple:
        prefetch: 10  # Consumer당 한 번에 가져올 메시지 수
```

**권장값:**
- CPU 집약적 작업: 1-5
- I/O 집약적 작업: 10-50
- 가벼운 작업: 50-100

### 4. 동시성 설정
```yaml
spring:
  rabbitmq:
    listener:
      simple:
        concurrency: 3      # 최소 Consumer 수
        max-concurrency: 10  # 최대 Consumer 수
```

## 성능 최적화

### 1. Connection Pooling
```yaml
spring:
  rabbitmq:
    cache:
      channel:
        size: 25
        checkout-timeout: 5000
```

### 2. Batch 처리
```java
@RabbitListener(
    queues = "batch.queue",
    containerFactory = "batchContainerFactory"
)
public void processBatch(List<OrderMessage> messages) {
    log.info("Processing batch of {} messages", messages.size());
    orderRepository.saveAll(toOrders(messages));
}
```

### 3. Lazy Queue
메모리 사용량 감소:

```java
@Bean
public Queue lazyQueue() {
    return QueueBuilder.durable("lazy.queue")
            .withArgument("x-queue-mode", "lazy")
            .build();
}
```

### 4. 메시지 압축
큰 메시지는 압축:

```java
public void sendCompressedMessage(Object message) throws IOException {
    byte[] serialized = serialize(message);
    byte[] compressed = compress(serialized);

    rabbitTemplate.convertAndSend("exchange", "key", compressed, m -> {
        m.getMessageProperties().setContentEncoding("gzip");
        return m;
    });
}
```

## 보안

### 1. 사용자 및 권한 관리
```yaml
spring:
  rabbitmq:
    username: ${RABBITMQ_USER}
    password: ${RABBITMQ_PASSWORD}
```

### 2. TLS/SSL 사용
```yaml
spring:
  rabbitmq:
    ssl:
      enabled: true
      key-store: classpath:keystore.p12
      key-store-password: ${KEYSTORE_PASSWORD}
      trust-store: classpath:truststore.p12
      trust-store-password: ${TRUSTSTORE_PASSWORD}
```

### 3. Virtual Host 분리
환경별로 Virtual Host 분리:

```yaml
spring:
  rabbitmq:
    virtual-host: /production
```

## 모니터링

### 1. Logging
```java
@Slf4j
@Component
public class RabbitMQLogger {

    @EventListener
    public void onConnectionCreated(ConnectionCreatedEvent event) {
        log.info("RabbitMQ connection created: {}", event.getConnection());
    }

    @EventListener
    public void onConnectionClosed(ConnectionClosedEvent event) {
        log.warn("RabbitMQ connection closed: {}", event.getConnection());
    }
}
```

### 2. Metrics
Micrometer로 메트릭 수집:

```java
@Component
@RequiredArgsConstructor
public class RabbitMQMetrics {

    private final MeterRegistry registry;

    public void recordMessageProcessed(String queue) {
        registry.counter("rabbitmq.message.processed", "queue", queue).increment();
    }

    public void recordProcessingTime(String queue, long duration) {
        registry.timer("rabbitmq.message.processing.time", "queue", queue)
                .record(duration, TimeUnit.MILLISECONDS);
    }
}
```

### 3. Health Check
```yaml
management:
  endpoint:
    health:
      show-details: always
  health:
    rabbit:
      enabled: true
```

## 장애 대응

### 1. Circuit Breaker
Spring Cloud Circuit Breaker 사용:

```java
@Service
@RequiredArgsConstructor
public class ResilientMessageProducer {

    private final RabbitTemplate rabbitTemplate;
    private final CircuitBreakerFactory factory;

    public void sendWithCircuitBreaker(String exchange, String routingKey, Object message) {
        CircuitBreaker cb = factory.create("rabbitmq");
        cb.run(
            () -> rabbitTemplate.convertAndSend(exchange, routingKey, message),
            throwable -> {
                log.error("Circuit breaker fallback", throwable);
                return null;
            }
        );
    }
}
```

### 2. Dead Letter Queue 활용
모든 중요한 Queue에 DLQ 설정

### 3. Backup Exchange
```java
@Bean
public DirectExchange primaryExchange() {
    return ExchangeBuilder.directExchange("primary.exchange")
            .withArgument("alternate-exchange", "backup.exchange")
            .build();
}
```

## 테스트

### 1. 통합 테스트
```java
@SpringBootTest
@TestPropertySource(properties = {
    "spring.rabbitmq.host=localhost",
    "spring.rabbitmq.port=5672"
})
class MessageProducerTest {

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Test
    void testSendMessage() {
        OrderMessage message = new OrderMessage();
        rabbitTemplate.convertAndSend("test.exchange", "test.key", message);

        // 검증 로직
    }
}
```

### 2. Embedded RabbitMQ
```java
@SpringBootTest
@RabbitListenerTest
class MessageConsumerTest {

    @Autowired
    private RabbitListenerTestHarness harness;

    @Test
    void testConsumeMessage() {
        OrderMessage message = new OrderMessage();
        // 테스트 로직
    }
}
```

## 체크리스트

### 개발 전
- [ ] Queue 네이밍 규칙 정의
- [ ] Exchange 타입 선택
- [ ] 메시지 스키마 설계
- [ ] DLQ 전략 수립

### 개발 중
- [ ] Durable Queue/Exchange 사용
- [ ] 예외 처리 구현
- [ ] 멱등성 보장
- [ ] 로깅 추가

### 배포 전
- [ ] Connection Pool 설정
- [ ] Prefetch Count 최적화
- [ ] 재시도 정책 설정
- [ ] 모니터링 설정
- [ ] 통합 테스트 작성

### 운영 중
- [ ] Queue 길이 모니터링
- [ ] Consumer 처리 속도 측정
- [ ] DLQ 메시지 분석
- [ ] 정기적인 성능 검토
