package com.example.rabbitmq.message;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.math.BigDecimal;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class OrderMessage implements Serializable {
    private Long orderId;
    private String productName;
    private Integer quantity;
    private BigDecimal price;
    private String customerEmail;
    private String action;
}
