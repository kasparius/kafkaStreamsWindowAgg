package com.example.kafkawindowagg;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.logging.Logger;

import static org.apache.kafka.streams.kstream.Suppressed.BufferConfig.unbounded;

@Component
public class AggregationTopology {

    Logger log = Logger.getLogger("agg");

    @Autowired
    void buildPipeline(StreamsBuilder streamsBuilder) {
        KStream<String, Long> messageStream = streamsBuilder
                .stream("input-topic", Consumed.with(Serdes.String(), Serdes.Long())).
                peek((key, value) -> log.info(String.format("Processing message: Key = %s, Value = %d%n", key, value)));

        messageStream
                .groupByKey()
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(20))) // tumbling window
                .aggregate(
                        () -> 0L,
                        (key, newValue, aggregate) -> aggregate + newValue,
                        // Materialized state store
                        Materialized.with(Serdes.String(), Serdes.Long()))
                .suppress(Suppressed.untilWindowCloses(unbounded())).toStream()
                .map((wk, value) -> KeyValue.pair(wk.key(), value))
                .peek((key, value) -> log.info("Outgoing record - key " +key +" value " + value))
                .to("output-topic", Produced.with(Serdes.String(), Serdes.Long()));
    }

}
