package com.hussain.flink_fraud_service.dto;

import lombok.*;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@ToString
public class OrderRequestEvent {
    private String username;
    private String orderId;
    private String paymentStatus;
    private String region;
    private String timestamp;
}