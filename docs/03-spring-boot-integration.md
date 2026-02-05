# Spring Boot와 RabbitMQ 통합

이 문서에서는 Spring Boot 애플리케이션에서 RabbitMQ를 사용하는 방법을 설명합니다.

## 의존성 설정

### build.gradle.kts
```kotlin
dependencies {
    implementation("org.springframework.boot:spring-boot-starter-amqp")
    implementation("org.springframework.boot:spring-boot-docker-compose")

    testImplementation("org.springframework.amqp:spring-rabbit-test")
}
```

## 설정

### application.yml
```yaml
spring:
  rabbitmq:
    host: localhost
    port: 5672
    username: guest
    password: guest

    # 선택적 설정
    listener:
      simple:
        # 동시 처리할 메시지 수
        concurrency: 3
        max-concurrency: 10

        # 재시도 설정
        retry:
          enabled: true
          initial-interval: 1000
          max-attempts: 3
          multiplier: 2

        # 메시지 확인 모드
        acknowledge-mode: auto

    # 연결 설정
    connection-timeout: 60000

    # Publisher Confirms
    publisher-confirm-type: correlated
    publisher-returns: true
```

## Configuration 클래스

### RabbitMQConfig.java
```java
@Configuration
public class RabbitMQConfig {

    // JSON 메시지 변환기
    @Bean
    public MessageConverter messageConverter() {
        return new Jackson2JsonMessageConverter();
    }

    // RabbitTemplate 설정
    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(messageConverter());
        return template;
    }

    // Queue 정의
    @Bean
    public Queue myQueue() {
        return new Queue("my.queue", true);  // durable = true
    }

    // Exchange 정의
    @Bean
    public DirectExchange myExchange() {
        return new DirectExchange("my.exchange");
    }

    // Binding 정의
    @Bean
    public Binding binding(Queue myQueue, DirectExchange myExchange) {
        return BindingBuilder.bind(myQueue)
            .to(myExchange)
            .with("my.routing.key");
    }
}
```

## Producer (메시지 전송)

### MessageProducer.java
```java
@Service
@RequiredArgsConstructor
public class MessageProducer {

    private final RabbitTemplate rabbitTemplate;

    // 기본 메시지 전송
    public void sendMessage(String exchange, String routingKey, Object message) {
        rabbitTemplate.convertAndSend(exchange, routingKey, message);
    }

    // 메시지 속성 설정
    public void sendMessageWithProperties(Object message) {
        rabbitTemplate.convertAndSend(
            "my.exchange",
            "my.routing.key",
            message,
            m -> {
                m.getMessageProperties().setPriority(5);
                m.getMessageProperties().setExpiration("10000");
                return m;
            }
        );
    }

    // 응답 대기 (Request-Reply 패턴)
    public Object sendAndReceive(String exchange, String routingKey, Object message) {
        return rabbitTemplate.convertSendAndReceive(exchange, routingKey, message);
    }
}
```

## Consumer (메시지 수신)

### MessageConsumer.java
```java
@Service
@Slf4j
public class MessageConsumer {

    // 기본 메시지 수신
    @RabbitListener(queues = "my.queue")
    public void consumeMessage(OrderMessage message) {
        log.info("Received message: {}", message);
        // 메시지 처리 로직
    }

    // 여러 Queue 리스닝
    @RabbitListener(queues = {"queue1", "queue2"})
    public void consumeMultipleQueues(String message) {
        log.info("Received: {}", message);
    }

    // 메시지 수동 확인 (Manual Acknowledgment)
    @RabbitListener(queues = "my.queue", ackMode = "MANUAL")
    public void consumeWithManualAck(
            OrderMessage message,
            Channel channel,
            @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {
        try {
            // 메시지 처리
            log.info("Processing: {}", message);

            // 성공 시 확인
            channel.basicAck(tag, false);
        } catch (Exception e) {
            // 실패 시 재큐잉
            channel.basicNack(tag, false, true);
        }
    }

    // 에러 핸들링
    @RabbitListener(queues = "my.queue")
    public void consumeWithErrorHandler(OrderMessage message) {
        try {
            // 처리 로직
            processOrder(message);
        } catch (Exception e) {
            log.error("Error processing message: {}", message, e);
            throw new AmqpRejectAndDontRequeueException("Processing failed", e);
        }
    }
}
```

## 동적 Queue 및 Binding 생성

```java
@Service
@RequiredArgsConstructor
public class DynamicQueueService {

    private final AmqpAdmin amqpAdmin;

    public void createQueueDynamically(String queueName) {
        Queue queue = new Queue(queueName, true);
        amqpAdmin.declareQueue(queue);
    }

    public void createBindingDynamically(String queueName, String exchangeName, String routingKey) {
        Queue queue = new Queue(queueName);
        DirectExchange exchange = new DirectExchange(exchangeName);
        Binding binding = BindingBuilder.bind(queue).to(exchange).with(routingKey);

        amqpAdmin.declareBinding(binding);
    }
}
```

## 메시지 우선순위

```java
// Configuration
@Bean
public Queue priorityQueue() {
    Map<String, Object> args = new HashMap<>();
    args.put("x-max-priority", 10);  // 0-10 우선순위
    return new Queue("priority.queue", true, false, false, args);
}

// Producer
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

## 배치 메시지 처리

```java
@RabbitListener(queues = "batch.queue", containerFactory = "batchRabbitListenerContainerFactory")
public void processBatch(List<OrderMessage> messages) {
    log.info("Processing batch of {} messages", messages.size());
    messages.forEach(this::processOrder);
}

// Configuration
@Bean
public SimpleRabbitListenerContainerFactory batchRabbitListenerContainerFactory(
        ConnectionFactory connectionFactory) {
    SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
    factory.setConnectionFactory(connectionFactory);
    factory.setBatchListener(true);
    factory.setBatchSize(10);
    factory.setConsumerBatchEnabled(true);
    return factory;
}
```

## 트랜잭션

```java
@Service
@Transactional
public class TransactionalMessageService {

    private final RabbitTemplate rabbitTemplate;
    private final OrderRepository orderRepository;

    public void createOrderAndSendMessage(OrderRequest request) {
        // DB 저장
        Order order = orderRepository.save(toOrder(request));

        // 메시지 전송 (동일 트랜잭션)
        rabbitTemplate.convertAndSend("order.exchange", "order.created", toMessage(order));

        // 트랜잭션이 커밋될 때만 메시지 전송됨
    }
}
```

## 성능 최적화 팁

1. **Connection Pool 설정**
```yaml
spring:
  rabbitmq:
    cache:
      channel:
        size: 25
        checkout-timeout: 5000
```

2. **Prefetch Count 조정**
```yaml
spring:
  rabbitmq:
    listener:
      simple:
        prefetch: 10  # 한 번에 가져올 메시지 수
```

3. **동시 처리 수 조정**
```yaml
spring:
  rabbitmq:
    listener:
      simple:
        concurrency: 5
        max-concurrency: 10
```

4. **메시지 크기 최적화**
- 큰 파일은 직접 전송하지 말고 URL만 전송
- 메시지 압축 고려
