package com.pedrohk;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class KafkaQueueTest {

    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String TEST_TOPIC = "test-topic";
    private KafkaProducerService producerService;
    private KafkaConsumerService consumerService;
    private Thread consumerThread;

    @BeforeEach
    void setUp() {
        producerService = new KafkaProducerService(BOOTSTRAP_SERVERS);
        consumerService = new KafkaConsumerService(BOOTSTRAP_SERVERS, "test-group", TEST_TOPIC);
        consumerThread = new Thread(consumerService);
        consumerThread.start();

        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @AfterEach
    void tearDown() {
        if (producerService != null) {
            producerService.close();
        }
        if (consumerService != null) {
            consumerService.stopPolling();
            try {
                consumerThread.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Test
    void testSingleMessageQueue() throws ExecutionException, InterruptedException, TimeoutException {
        String testMessage = "Hello Kafka!";
        producerService.sendMessage(TEST_TOPIC, "key1", testMessage).get(5, TimeUnit.SECONDS);

        Thread.sleep(1000);

        List<String> received = consumerService.getReceivedMessages().stream().collect(Collectors.toList());
        assertEquals(1, received.size());
        assertEquals(testMessage, received.get(0));
    }

    @Test
    void testMultipleMessagesQueue() throws ExecutionException, InterruptedException, TimeoutException {
        List<String> testMessages = Arrays.asList("Message 1", "Message 2", "Message 3");

        for (int i = 0; i < testMessages.size(); i++) {
            producerService.sendMessage(TEST_TOPIC, "key" + i, testMessages.get(i)).get(5, TimeUnit.SECONDS);
        }

        Thread.sleep(2000);

        List<String> received = consumerService.getReceivedMessages().stream().sorted().collect(Collectors.toList());
        assertEquals(testMessages.size(), received.size());
        assertTrue(received.containsAll(testMessages));
    }
}
