package com.hussain.flink_fraud_service.utility;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.hussain.flink_fraud_service.dto.FraudEvent;
import org.apache.flink.api.common.functions.MapFunction;

public class FraudEventToJsonMapFunction implements MapFunction<FraudEvent, String> {
    private static final ObjectMapper mapper = new ObjectMapper();

    static {
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    @Override
    public String map(FraudEvent value) throws Exception {
        return mapper.writeValueAsString(value);
    }
}