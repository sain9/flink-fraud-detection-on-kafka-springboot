package com.hussain.flink_fraud_service.dto;

import lombok.*;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@ToString
public class FraudEvent {
    private String username;
    private String fraudReason;
    private String fraudTime;
}