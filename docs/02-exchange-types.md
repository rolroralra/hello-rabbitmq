# Exchange 타입

RabbitMQ에서 Exchange는 메시지를 적절한 Queue로 라우팅하는 역할을 합니다. Exchange 타입에 따라 라우팅 방식이 달라집니다.

![RabbitMQ 메시지 흐름](https://www.cloudamqp.com/img/blog/exchanges-topic-fanout-direct.png)


## 1. Direct Exchange

### 개념
Routing Key가 **정확히 일치**하는 Queue로만 메시지를 전달합니다.

### 동작 방식

```mermaid
graph TD
    subgraph "Direct Exchange"
        P1[Producer]
        DE[Direct Exchange]
        Q1[Queue: orders]
        Q2[Queue: payments]
        P1 -->|routing key: order| DE
        DE -->|exact match| Q1
        P1 -->|routing key: payment| DE
        DE -->|exact match| Q2
    end

    style DE fill: #ff9999
```

### 사용 사례
- 특정 작업을 처리하는 단일 워커
- 1:1 메시지 전달이 필요한 경우

### 예제 코드
```java
// Exchange 정의
DirectExchange directExchange = new DirectExchange("direct.exchange");

// Queue 바인딩
Binding binding = BindingBuilder
    .bind(queue)
    .to(directExchange)
    .with("order.create");

// 메시지 전송
rabbitTemplate.convertAndSend("direct.exchange", "order.create", message);
```

## 2. Topic Exchange

### 개념
Routing Key **패턴 매칭**을 통해 여러 Queue로 메시지를 전달합니다.

### 패턴 규칙
- `*` : 정확히 하나의 단어와 매칭
- `#` : 0개 이상의 단어와 매칭

### 동작 방식
```mermaid
graph TD
    subgraph "Topic Exchange"
        P3[Producer]
        TE[Topic Exchange]
        Q6[Queue: log.error]
        Q7[Queue: log.*]
        P3 -->|log . error| TE
        TE -->|패턴 매칭| Q6
        TE -->|패턴 매칭| Q7
    end

    style TE fill: #ff9999
```

```
Producer → Exchange (routing_key: "order.payment.created")
                ↓
         ├─ Queue1 (binding: "order.*.created")      ✅ 매칭
         ├─ Queue2 (binding: "order.#")               ✅ 매칭
         └─ Queue3 (binding: "payment.#")             ❌ 불일치
```

### 사용 사례
- 로그 레벨별 처리 (error.#, warn.#, info.#)
- 이벤트 타입별 구독 (order.*.created, order.*.updated)

### 예제 코드
```java
// Exchange 정의
TopicExchange topicExchange = new TopicExchange("topic.exchange");

// Queue 바인딩
Binding binding1 = BindingBuilder
    .bind(queue1)
    .to(topicExchange)
    .with("order.*.created");

Binding binding2 = BindingBuilder
    .bind(queue2)
    .to(topicExchange)
    .with("order.#");

// 메시지 전송
rabbitTemplate.convertAndSend("topic.exchange", "order.payment.created", message);
```

## 3. Fanout Exchange

### 개념
연결된 **모든 Queue**에 메시지를 브로드캐스트합니다. Routing Key를 무시합니다.

### 동작 방식

```mermaid
graph TD
   subgraph "Fanout Exchange"
      P2[Producer]
      FE[Fanout Exchange]
      Q3[Queue 1]
      Q4[Queue 2]
      Q5[Queue 3]
      P2 -->|무시| FE
      FE -->|모든 큐로 복사| Q3
      FE -->|모든 큐로 복사| Q4
      FE -->|모든 큐로 복사| Q5
   end

    style FE fill: #ff9999
```

```
Producer → Exchange
                ↓
         ├─ Queue1  ✅
         ├─ Queue2  ✅
         └─ Queue3  ✅
```

### 사용 사례
- 알림 서비스 (이메일, SMS, 푸시 알림 동시 전송)
- 캐시 무효화 (모든 서버에 캐시 갱신 명령)
- 실시간 업데이트 (채팅방의 모든 참가자에게 메시지 전송)

### 예제 코드
```java
// Exchange 정의
FanoutExchange fanoutExchange = new FanoutExchange("fanout.exchange");

// Queue 바인딩 (Routing Key 불필요)
Binding binding1 = BindingBuilder.bind(queue1).to(fanoutExchange);
Binding binding2 = BindingBuilder.bind(queue2).to(fanoutExchange);

// 메시지 전송
rabbitTemplate.convertAndSend("fanout.exchange", "", message);
```

## 4. Headers Exchange

### 개념
메시지 헤더의 속성을 기반으로 라우팅합니다. Routing Key 대신 헤더를 사용합니다.

### 동작 방식
```
Producer → Exchange (headers: {type: "pdf", size: "large"})
                ↓
         ├─ Queue1 (match: type=pdf)           ✅ 매칭
         └─ Queue2 (match: type=pdf, size=large) ✅ 매칭
```

### 매칭 모드
- `x-match: all` : 모든 헤더가 일치해야 함
- `x-match: any` : 하나 이상의 헤더만 일치하면 됨

### 사용 사례
- 복잡한 라우팅 조건이 필요한 경우
- Routing Key로 표현하기 어려운 조건

### 예제 코드
```java
// Exchange 정의
HeadersExchange headersExchange = new HeadersExchange("headers.exchange");

// Queue 바인딩
Map<String, Object> headers = new HashMap<>();
headers.put("x-match", "all");
headers.put("type", "pdf");

Binding binding = BindingBuilder
    .bind(queue)
    .to(headersExchange)
    .whereAll(headers)
    .match();
```

## Exchange 타입 비교

| Exchange 타입 | 라우팅 방식 | Routing Key 사용 | 사용 사례 |
|--------------|-----------|----------------|----------|
| Direct | 정확히 일치 | 필수 | 1:1 메시지 전달 |
| Topic | 패턴 매칭 | 필수 | 유연한 라우팅 |
| Fanout | 모든 Queue | 무시됨 | 브로드캐스트 |
| Headers | 헤더 매칭 | 무시됨 | 복잡한 조건 |

## 어떤 Exchange를 선택해야 할까?

1. **단순한 1:1 통신** → Direct Exchange
2. **유연한 패턴 기반 라우팅** → Topic Exchange
3. **모든 구독자에게 전송** → Fanout Exchange
4. **복잡한 조건 기반 라우팅** → Headers Exchange
