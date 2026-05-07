package com.hussain.flink_fraud_service.function;

import com.hussain.flink_fraud_service.dto.FraudEvent;
import com.hussain.flink_fraud_service.dto.OrderRequestEvent;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

public class FraudProcessWindowFunction
        extends ProcessWindowFunction<OrderRequestEvent, FraudEvent, String, TimeWindow> {

    private static final DateTimeFormatter IST_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
                    .withZone(ZoneId.of("Asia/Kolkata"));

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
            // Get current time in IST
            String istTime = IST_FORMATTER.format(Instant.now());

            out.collect(new FraudEvent(
                    username,
                    "3 successful transactions within 1 minute",
                    istTime  // Now in "2026-05-07 18:57:00" format
            ));
        }
    }
}