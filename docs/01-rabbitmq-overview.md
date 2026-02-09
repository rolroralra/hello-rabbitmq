# RabbitMQ 개요

## RabbitMQ란?

RabbitMQ는 **메시지 브로커(Message Broker)** 소프트웨어로, 애플리케이션 간에 메시지를 안정적으로 전달하는 미들웨어입니다. AMQP(Advanced Message Queuing Protocol)를 구현한 오픈소스 메시지 큐 시스템입니다.

## 왜 RabbitMQ를 사용하는가?

### 1. 비동기 처리
- 시간이 오래 걸리는 작업을 백그라운드로 처리
- 사용자 요청에 대한 빠른 응답 제공

### 2. 서비스 간 결합도 감소
- 마이크로서비스 아키텍처에서 서비스 간 직접 의존성 제거
- 서비스가 독립적으로 확장 가능

### 3. 부하 분산 및 확장성
- 여러 컨슈머가 동일한 큐에서 메시지를 처리
- 수평적 확장이 용이

### 4. 안정성 및 내구성
- 메시지 영속성 보장
- 장애 발생 시에도 메시지 손실 방지

## 핵심 개념

### Producer (생산자)
메시지를 생성하고 Exchange에 전송하는 애플리케이션입니다.

### Consumer (소비자)
Queue에서 메시지를 수신하고 처리하는 애플리케이션입니다.

### Queue (큐)
메시지가 저장되는 버퍼입니다. Consumer는 Queue에서 메시지를 가져갑니다.

### Exchange (교환기)
Producer로부터 메시지를 받아 적절한 Queue로 라우팅하는 역할을 합니다.

### Binding (바인딩)
Exchange와 Queue를 연결하는 규칙입니다. Routing Key를 사용하여 메시지를 라우팅합니다.

### Routing Key (라우팅 키)
Exchange가 메시지를 어떤 Queue로 보낼지 결정하는 데 사용하는 키입니다.

## 메시지 흐름

### 기본 흐름
```
Producer → Exchange → Binding → Queue → Consumer
```

1. **Producer**가 메시지를 **Exchange**에 전송
2. **Exchange**가 **Routing Key**와 **Binding** 규칙에 따라 **Queue**로 라우팅
3. **Consumer**가 **Queue**에서 메시지를 가져와 처리

### 상세 아키텍처

![RabbitMQ 메시지 흐름](https://www.cloudamqp.com/img/blog/exchanges-topic-fanout-direct.png)


```mermaid
graph LR
    subgraph "Application Layer"
        P1[Producer 1]
        P2[Producer 2]
        C1[Consumer 1]
        C2[Consumer 2]
    end

    subgraph "RabbitMQ Broker"
        subgraph "Exchange Types"
            EX[Exchange]
        end

        subgraph "Bindings"
            B1[Binding 1<br/>routing.key.1]
            B2[Binding 2<br/>routing.key.2]
            B3[Binding 3<br/>routing.key.*]
        end

        subgraph "Queues"
            Q1[Queue 1]
            Q2[Queue 2]
            Q3[Queue 3]
        end
    end

    P1 -->|메시지 + Routing Key| EX
    P2 -->|메시지 + Routing Key| EX

    EX -->|라우팅 규칙| B1
    EX -->|라우팅 규칙| B2
    EX -->|라우팅 규칙| B3

    B1 --> Q1
    B2 --> Q2
    B3 --> Q3

    Q1 -->|메시지 수신| C1
    Q2 -->|메시지 수신| C2
    Q3 -->|메시지 수신| C2

    style EX fill:#ff9999
    style Q1 fill:#99ccff
    style Q2 fill:#99ccff
    style Q3 fill:#99ccff
    style P1 fill:#99ff99
    style P2 fill:#99ff99
    style C1 fill:#ffcc99
    style C2 fill:#ffcc99
```

### Exchange 타입별 메시지 라우팅

```mermaid
graph TD
   subgraph "3. Fanout Exchange"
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
    
    subgraph "2. Topic Exchange"
        P3[Producer]
        TE[Topic Exchange]
        Q6[Queue: log.error]
        Q7[Queue: log.*]
        P3 -->|log . error| TE
        TE -->|패턴 매칭| Q6
        TE -->|패턴 매칭| Q7
    end

    subgraph "1. Direct Exchange"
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
    style FE fill: #ff9999
    style TE fill: #ff9999
```

## RabbitMQ vs 다른 메시지 브로커

### RabbitMQ vs Kafka
- **RabbitMQ**: 복잡한 라우팅, 낮은 지연시간, 메시지 보장
- **Kafka**: 대용량 스트리밍, 높은 처리량, 이벤트 소싱

### RabbitMQ vs Redis
- **RabbitMQ**: 메시지 브로커 전용, 복잡한 라우팅, 메시지 영속성
- **Redis**: 인메모리 데이터 스토어, 간단한 Pub/Sub, 빠른 속도

## 사용 사례

1. **비동기 작업 처리**
   - 이메일 발송
   - 파일 업로드 및 처리
   - 이미지 리사이징

2. **마이크로서비스 통신**
   - 주문 서비스 → 재고 서비스
   - 결제 서비스 → 알림 서비스

3. **이벤트 기반 아키텍처**
   - 주문 생성 이벤트 → 여러 서비스가 구독

4. **작업 큐**
   - 백그라운드 작업 분산 처리
   - 워커 풀을 통한 부하 분산
