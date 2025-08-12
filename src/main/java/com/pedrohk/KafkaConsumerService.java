package com.pedrohk;

import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;

public class KafkaConsumerService implements Runnable {

    private final KafkaConsumer<String, String> consumer;
    private final String topic;
    private final Queue<String> receivedMessages;
    private final AtomicBoolean running = new AtomicBoolean(true);

    public KafkaConsumerService(String bootstrapServers, String groupId, String topic) {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        props.put("group.id", groupId);
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("auto.offset.reset", "earliest");
        this.consumer = new KafkaConsumer<>(props);
        this.topic = topic;
        this.receivedMessages = new ConcurrentLinkedQueue<>();
    }

    @Override
    public void run() {
        try {
            consumer.subscribe(Collections.singletonList(topic));
            while (running.get()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                records.forEach(record -> receivedMessages.add(record.value()));
            }
        } catch (WakeupException e) {
            e.printStackTrace();
        } finally {
            consumer.close();
        }
    }

    public Queue<String> getReceivedMessages() {
        return receivedMessages;
    }

    public void stopPolling() {
        running.set(false);
        consumer.wakeup();
    }
}
