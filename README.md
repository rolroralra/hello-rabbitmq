# Hello RabbitMQ

RabbitMQ를 처음 접하는 개발자를 위한 학습용 프로젝트입니다. Spring Boot 3.4와 Java 21을 사용하여 RabbitMQ의 주요 기능을 실습할 수 있습니다.

## 프로젝트 개요

이 프로젝트는 RabbitMQ의 핵심 개념과 다양한 Exchange 타입을 실습할 수 있는 예제 코드를 제공합니다.

### 주요 기능

- **다양한 Exchange 타입**: Direct, Topic, Fanout Exchange 예제
- **Dead Letter Queue (DLQ)**: 실패한 메시지 처리
- **메시지 우선순위**: Priority Queue 구현
- **TTL (Time To Live)**: 메시지 만료 처리
- **데이터베이스 연동**: PostgreSQL과 함께 사용하는 실제 시나리오
- **Spring Docker Compose Support**: 로컬 개발 환경 자동 구성

## 기술 스택

- Java 21
- Spring Boot 3.4.2
- Spring AMQP
- RabbitMQ 3.13
- PostgreSQL 16
- Gradle (Kotlin DSL)

## 시작하기

### 사전 요구사항

- JDK 21
- Docker Desktop (RabbitMQ 및 PostgreSQL 실행용)

### 프로젝트 실행

1. 프로젝트 클론 또는 다운로드

2. 애플리케이션 실행
```bash
./gradlew bootRun
```

Spring Boot Docker Compose Support가 자동으로 RabbitMQ와 PostgreSQL 컨테이너를 시작합니다.

3. RabbitMQ Management UI 접속
- URL: http://localhost:15672
- 계정: guest / guest

4. API 테스트
```bash
# Direct Exchange 테스트
curl -X POST http://localhost:8080/api/orders/direct \
  -H "Content-Type: application/json" \
  -d '{
    "productName": "MacBook Pro",
    "quantity": 1,
    "price": 2500.00,
    "customerEmail": "test@example.com"
  }'

# Topic Exchange 테스트
curl -X POST "http://localhost:8080/api/orders/topic?routingKey=order.payment.created" \
  -H "Content-Type: application/json" \
  -d '{
    "productName": "iPhone",
    "quantity": 2,
    "price": 1200.00,
    "customerEmail": "test@example.com"
  }'

# Fanout Exchange 테스트
curl -X POST http://localhost:8080/api/orders/fanout \
  -H "Content-Type: application/json" \
  -d '{
    "productName": "iPad",
    "quantity": 1,
    "price": 800.00,
    "customerEmail": "test@example.com"
  }'
```

## 프로젝트 구조

```
hello-rabbitmq/
├── src/main/java/com/example/rabbitmq/
│   ├── config/              # RabbitMQ 설정
│   │   └── RabbitMQConfig.java
│   ├── domain/              # 도메인 엔티티
│   │   ├── Order.java
│   │   ├── OrderStatus.java
│   │   └── OrderRepository.java
│   ├── message/             # 메시지 Producer/Consumer
│   │   ├── OrderMessage.java
│   │   ├── MessageProducer.java
│   │   └── MessageConsumer.java
│   └── controller/          # REST API 컨트롤러
│       └── OrderController.java
├── docs/                    # 문서
│   ├── 01-rabbitmq-overview.md
│   ├── 02-exchange-types.md
│   ├── 03-spring-boot-integration.md
│   ├── 04-advanced-features.md
│   └── 05-best-practices.md
└── compose.yml             # Docker Compose 설정
```

## API 엔드포인트

### 메시지 전송

| Method | Endpoint | 설명 |
|--------|----------|------|
| POST | `/api/orders/direct` | Direct Exchange로 메시지 전송 |
| POST | `/api/orders/topic?routingKey={key}` | Topic Exchange로 메시지 전송 |
| POST | `/api/orders/fanout` | Fanout Exchange로 메시지 전송 (브로드캐스트) |
| POST | `/api/orders/dlq` | DLQ 테스트용 메시지 전송 |
| POST | `/api/orders/priority?priority={num}` | 우선순위 메시지 전송 |
| POST | `/api/orders/ttl?ttl={ms}` | TTL 설정된 메시지 전송 |

### 주문 조회

| Method | Endpoint | 설명 |
|--------|----------|------|
| GET | `/api/orders` | 모든 주문 조회 |
| GET | `/api/orders/status/{status}` | 상태별 주문 조회 |
| GET | `/api/orders/customer/{email}` | 고객별 주문 조회 |

## 학습 가이드

### 1단계: RabbitMQ 기본 개념 이해
- [docs/01-rabbitmq-overview.md](docs/01-rabbitmq-overview.md)에서 RabbitMQ의 기본 개념 학습

### 2단계: Exchange 타입 이해
- [docs/02-exchange-types.md](docs/02-exchange-types.md)에서 각 Exchange 타입의 차이점 이해
- `RabbitMQConfig.java`에서 설정 확인

### 3단계: Producer와 Consumer 구현
- [docs/03-spring-boot-integration.md](docs/03-spring-boot-integration.md)에서 Spring Boot 통합 방법 학습
- `MessageProducer.java`와 `MessageConsumer.java` 코드 분석

### 4단계: 고급 기능 실습
- [docs/04-advanced-features.md](docs/04-advanced-features.md)에서 DLQ, Priority Queue, TTL 등 고급 기능 학습
- API를 통해 실제로 테스트

### 5단계: 모범 사례 적용
- [docs/05-best-practices.md](docs/05-best-practices.md)에서 프로덕션 환경 적용 시 고려사항 학습

## 실습 시나리오

### 시나리오 1: 주문 처리 플로우

1. **주문 생성** (Direct Exchange)
   - 고객이 주문을 생성하면 주문 처리 큐로 메시지 전송
   - Consumer가 주문을 처리하고 DB에 저장

2. **이벤트 브로드캐스트** (Fanout Exchange)
   - 주문 완료 시 여러 서비스에 알림
   - 이메일 서비스: 고객에게 확인 이메일 발송
   - 재고 서비스: 재고 차감

3. **특정 이벤트 구독** (Topic Exchange)
   - `order.payment.created`: 결제 완료 이벤트만 처리
   - `order.#`: 모든 주문 관련 이벤트 처리

### 시나리오 2: 실패 처리

1. **DLQ 테스트**
   - `/api/orders/dlq` 엔드포인트로 메시지 전송
   - `MainQueueWithDlq` Consumer가 메시지를 처리하지 않음
   - 10초 후 자동으로 DLQ로 이동
   - DLQ Consumer가 실패 메시지 처리

### 시나리오 3: 우선순위 처리

1. **일반 주문** (priority=5)
2. **긴급 주문** (priority=10)
3. Priority Queue가 긴급 주문을 먼저 처리

## RabbitMQ Management UI 활용

1. **Queues 탭**
   - Queue 상태 확인 (메시지 수, Consumer 수)
   - 메시지 미리보기

2. **Exchanges 탭**
   - Exchange 타입 및 Binding 확인

3. **Connections 탭**
   - 애플리케이션 연결 상태 확인

## 트러블슈팅

### RabbitMQ 컨테이너가 시작되지 않는 경우
```bash
docker ps -a  # 컨테이너 상태 확인
docker logs hello-rabbitmq  # 로그 확인
docker-compose down  # 컨테이너 중지
docker-compose up -d  # 재시작
```

### 메시지가 Consumer에 도달하지 않는 경우
1. RabbitMQ Management UI에서 Queue에 메시지가 있는지 확인
2. Consumer가 실행 중인지 확인
3. Binding이 올바르게 설정되었는지 확인
4. 애플리케이션 로그 확인 (`logging.level.com.example.rabbitmq: DEBUG`)

## 추가 학습 자료

- [RabbitMQ 공식 문서](https://www.rabbitmq.com/documentation.html)
- [Spring AMQP 문서](https://docs.spring.io/spring-amqp/reference/)
- [AMQP 프로토콜 설명](https://www.amqp.org/)

## 라이선스

이 프로젝트는 학습 목적으로 제공됩니다.
