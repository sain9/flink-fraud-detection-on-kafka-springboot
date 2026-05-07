package com.hussain.flink_fraud_service.function;

import com.hussain.flink_fraud_service.dto.FraudEvent;
import com.hussain.flink_fraud_service.dto.OrderRequestEvent;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Instant;

public class FraudProcessWindowFunction
        extends ProcessWindowFunction<
        OrderRequestEvent,
        FraudEvent,
        String,
        TimeWindow> {

    @Override
    public void process(
            String username,
            Context context,
            Iterable<OrderRequestEvent> elements,
            Collector<FraudEvent> out) {

        int count = 0;

        for (OrderRequestEvent ignored : elements) {
            count++;
        }

        if (count >= 3) {

            FraudEvent fraudEvent = new FraudEvent(
                    username,
                    "3 successful transactions within 1 minute",
                    Instant.now().toString()
            );

            out.collect(fraudEvent);
        }
    }
}