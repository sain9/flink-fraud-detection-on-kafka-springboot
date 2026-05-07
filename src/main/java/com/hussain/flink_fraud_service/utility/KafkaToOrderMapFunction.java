package com.hussain.flink_fraud_service.utility;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hussain.flink_fraud_service.dto.OrderRequestEvent;
import org.apache.flink.api.common.functions.MapFunction;

public class KafkaToOrderMapFunction implements MapFunction<String, OrderRequestEvent> {
    private static final ObjectMapper mapper = new ObjectMapper();

    @Override
    public OrderRequestEvent map(String value) throws Exception {
        return mapper.readValue(value, OrderRequestEvent.class);
    }
}