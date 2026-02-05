package com.example.rabbitmq.controller;

import com.example.rabbitmq.domain.Order;
import com.example.rabbitmq.domain.OrderRepository;
import com.example.rabbitmq.domain.OrderStatus;
import com.example.rabbitmq.message.MessageProducer;
import com.example.rabbitmq.message.OrderMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.List;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
@Slf4j
public class OrderController {

    private final MessageProducer messageProducer;
    private final OrderRepository orderRepository;

    /**
     * Direct Exchange 예제
     * POST /api/orders/direct
     */
    @PostMapping("/direct")
    public ResponseEntity<String> sendDirectMessage(@RequestBody OrderRequest request) {
        log.info("Received direct order request: {}", request);

        Order order = createOrder(request);
        OrderMessage message = toOrderMessage(order, "CREATE");

        messageProducer.sendDirectMessage(message);

        return ResponseEntity.ok("Direct message sent for order: " + order.getId());
    }

    /**
     * Topic Exchange 예제
     * POST /api/orders/topic?routingKey=order.payment.created
     */
    @PostMapping("/topic")
    public ResponseEntity<String> sendTopicMessage(
            @RequestParam String routingKey,
            @RequestBody OrderRequest request) {
        log.info("Received topic order request with routing key '{}': {}", routingKey, request);

        Order order = createOrder(request);
        OrderMessage message = toOrderMessage(order, "CREATE");

        messageProducer.sendTopicMessage(routingKey, message);

        return ResponseEntity.ok("Topic message sent with routing key '" + routingKey + "' for order: " + order.getId());
    }

    /**
     * Fanout Exchange 예제
     * POST /api/orders/fanout
     */
    @PostMapping("/fanout")
    public ResponseEntity<String> sendFanoutMessage(@RequestBody OrderRequest request) {
        log.info("Received fanout order request: {}", request);

        Order order = createOrder(request);
        OrderMessage message = toOrderMessage(order, "CREATE");

        messageProducer.sendFanoutMessage(message);

        return ResponseEntity.ok("Fanout message sent for order: " + order.getId());
    }

    /**
     * DLQ(Dead Letter Queue) 예제
     * POST /api/orders/dlq
     */
    @PostMapping("/dlq")
    public ResponseEntity<String> sendMessageWithDlq(@RequestBody OrderRequest request) {
        log.info("Received DLQ test order request: {}", request);

        Order order = createOrder(request);
        OrderMessage message = toOrderMessage(order, "CREATE");

        messageProducer.sendMessageWithDlq(message);

        return ResponseEntity.ok("Message sent to queue with DLQ for order: " + order.getId());
    }

    /**
     * 메시지 우선순위 예제
     * POST /api/orders/priority?priority=5
     */
    @PostMapping("/priority")
    public ResponseEntity<String> sendPriorityMessage(
            @RequestParam(defaultValue = "5") int priority,
            @RequestBody OrderRequest request) {
        log.info("Received priority order request (priority={}): {}", priority, request);

        Order order = createOrder(request);
        OrderMessage message = toOrderMessage(order, "CREATE");

        messageProducer.sendPriorityMessage(message, priority);

        return ResponseEntity.ok("Priority message sent (priority=" + priority + ") for order: " + order.getId());
    }

    /**
     * 메시지 TTL(Time To Live) 예제
     * POST /api/orders/ttl?ttl=5000
     */
    @PostMapping("/ttl")
    public ResponseEntity<String> sendMessageWithTtl(
            @RequestParam(defaultValue = "10000") String ttl,
            @RequestBody OrderRequest request) {
        log.info("Received TTL order request (ttl={}): {}", ttl, request);

        Order order = createOrder(request);
        OrderMessage message = toOrderMessage(order, "CREATE");

        messageProducer.sendMessageWithTtl(message, ttl);

        return ResponseEntity.ok("Message with TTL=" + ttl + "ms sent for order: " + order.getId());
    }

    /**
     * 모든 주문 조회
     * GET /api/orders
     */
    @GetMapping
    public ResponseEntity<List<Order>> getAllOrders() {
        return ResponseEntity.ok(orderRepository.findAll());
    }

    /**
     * 상태별 주문 조회
     * GET /api/orders/status/PENDING
     */
    @GetMapping("/status/{status}")
    public ResponseEntity<List<Order>> getOrdersByStatus(@PathVariable OrderStatus status) {
        return ResponseEntity.ok(orderRepository.findByStatus(status));
    }

    /**
     * 이메일별 주문 조회
     * GET /api/orders/customer/test@example.com
     */
    @GetMapping("/customer/{email}")
    public ResponseEntity<List<Order>> getOrdersByCustomer(@PathVariable String email) {
        return ResponseEntity.ok(orderRepository.findByCustomerEmail(email));
    }

    private Order createOrder(OrderRequest request) {
        Order order = Order.builder()
                .productName(request.productName())
                .quantity(request.quantity())
                .price(request.price())
                .customerEmail(request.customerEmail())
                .status(OrderStatus.PENDING)
                .build();
        return orderRepository.save(order);
    }

    private OrderMessage toOrderMessage(Order order, String action) {
        return OrderMessage.builder()
                .orderId(order.getId())
                .productName(order.getProductName())
                .quantity(order.getQuantity())
                .price(order.getPrice())
                .customerEmail(order.getCustomerEmail())
                .action(action)
                .build();
    }

    record OrderRequest(
            String productName,
            Integer quantity,
            BigDecimal price,
            String customerEmail
    ) {}
}
