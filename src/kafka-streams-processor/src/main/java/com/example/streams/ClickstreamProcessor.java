package com.example.streams;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.exceptions.JedisConnectionException;

import java.time.Duration;
import java.util.Properties;
import java.util.UUID;

public class ClickstreamProcessor {

    private static final Logger log = LoggerFactory.getLogger(ClickstreamProcessor.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    // Environment variables
    private static final String BOOTSTRAP_SERVERS = System.getenv("KAFKA_BOOTSTRAP_SERVERS");
    private static final String INPUT_TOPIC = System.getenv("INPUT_TOPIC");
    private static final String DLQ_TOPIC = System.getenv("DLQ_TOPIC");
    private static final String REDIS_HOST = System.getenv("REDIS_HOST");
    private static final int REDIS_PORT = Integer.parseInt(System.getenv("REDIS_PORT"));

    private static KafkaProducer<String, String> dlqProducer;
    private static JedisPool jedisPool;

    public static void main(String[] args) {
        // 1. Initialize DLQ Producer and Redis Pool
        initDlqProducer();
        initJedisPool();

        // 2. Configure Kafka Streams
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "clickstream-processor-v1");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        
        // --- Configuration for high throughput and reliability ---
        // Enable Exactly Once Semantics (v2) for deduplication
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        // Increase commit interval for higher throughput
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 5000L);
        // Configure for MSK (TLS)
        props.put(StreamsConfig.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
        props.put(SaslConfigs.SASL_MECHANISM, "AWS_MSK_IAM");
        props.put(SaslConfigs.SASL_JAAS_CONFIG, "software.amazon.msk.auth.iam.IAMLoginModule required;");
        props.put(SaslConfigs.SASL_CLIENT_CALLBACK_HANDLER_CLASS, "software.amazon.msk.auth.iam.IAMClientCallbackHandler");


        // 3. Define the topology
        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> sourceStream = builder.stream(INPUT_TOPIC);

        // --- Sliding Window Aggregation ---
        // We'll aggregate counts by "page" in a 60-second sliding window
        
        sourceStream
            // First, re-key the stream by "page". The original value is the full JSON string.
            .selectKey((key, value) -> {
                try {
                    JsonNode node = objectMapper.readTree(value);
                    return node.has("page") ? node.get("page").asText("unknown_page") : "unknown_page";
                } catch (Exception e) {
                    log.warn("Failed to parse JSON, sending to DLQ: {}", value, e);
                    sendToDlq(key, value, "JSON-Parse-Error");
                    return null; // Filter out bad records
                }
            })
            // Filter out any records that failed parsing
            .filter((key, value) -> key != null)
            // Group by the new key (page)
            .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
            // Define a 60-second sliding window with a 10-second grace period for late events
            .windowedBy(SlidingWindows.ofTimeDifferenceAndGrace(Duration.ofSeconds(60), Duration.ofSeconds(10)))
            // Count occurrences
            .count(Materialized.as("page-view-sliding-window-store"))
            // Convert the Windowed<String> KTable back to a KStream to sink
            .toStream()
            // --- Sink to Redis ---
            .foreach((windowedKey, count) -> {
                // Key format: "page_views:page_name:window_start_timestamp"
                String key = "page_views:" + windowedKey.key() + ":" + windowedKey.window().start();
                String value = String.valueOf(count);
                
                // Write to Redis with retry logic
                writeToRedis(key, value, windowedKey.key(), "Original-Data-For-DLQ");
            });

        // 4. Start the streams application
        final KafkaStreams streams = new KafkaStreams(builder.build(), props);

        // Add a shutdown hook for graceful cleanup
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutting down Kafka Streams, DLQ producer, and Jedis pool...");
            streams.close(Duration.ofSeconds(10));
            dlqProducer.close();
            jedisPool.close();
            log.info("Shutdown complete.");
        }));

        try {
            streams.start();
            log.info("Kafka Streams application started.");
        } catch (Exception e) {
            log.error("Error starting Kafka Streams", e);
            System.exit(1);
        }
    }

    /**
     * Initializes the connection pool for Redis.
     */
    private static void initJedisPool() {
        log.info("Initializing Jedis pool for {}:{}", REDIS_HOST, REDIS_PORT);
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(128); // High-throughput pool
        poolConfig.setMaxIdle(128);
        poolConfig.setMinIdle(16);
        poolConfig.setTestOnBorrow(true);
        poolConfig.setTestOnReturn(true);
        poolConfig.setTestWhileIdle(true);
        poolConfig.setTimeBetweenEvictionRuns(Duration.ofSeconds(30));
        poolConfig.setNumTestsPerEvictionRun(3);
        poolConfig.setBlockWhenExhausted(true);
        jedisPool = new JedisPool(poolConfig, REDIS_HOST, REDIS_PORT, 2000, null, true); // SSL enabled
    }

    /**
     * Initializes the KafkaProducer for sending to the Dead Letter Queue.
     */
    private static void initDlqProducer() {
        log.info("Initializing DLQ Kafka producer...");
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // Configure for MSK (TLS/IAM)
        props.put(ProducerConfig.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
        props.put(SaslConfigs.SASL_MECHANISM, "AWS_MSK_IAM");
        props.put(SaslConfigs.SASL_JAAS_CONFIG, "software.amazon.msk.auth.iam.IAMLoginModule required;");
        props.put(SaslConfigs.SASL_CLIENT_CALLBACK_HANDLER_CLASS, "software.amazon.msk.auth.iam.IAMClientCallbackHandler");
        dlqProducer = new KafkaProducer<>(props);
    }

    /**
     * Writes a key-value pair to Redis with exponential backoff and retry.
     * If retries fail, sends the original data to the DLQ.
     */
    private static void writeToRedis(String key, String value, String originalKey, String originalValue) {
        int maxRetries = 3;
        int retryDelayMs = 100;
        
        for (int i = 0; i < maxRetries; i++) {
            try (Jedis jedis = jedisPool.getResource()) {
                // Set the key with an expiration to match the window size + grace period
                // This auto-cleans old metrics from Redis.
                jedis.setex(key, 70, value); // 60s window + 10s grace
                log.debug("Successfully wrote to Redis: {} = {}", key, value);
                return; // Success
            } catch (JedisConnectionException e) {
                log.warn("Redis connection error (Attempt {}/{}), retrying in {}ms: {}", 
                         i + 1, maxRetries, retryDelayMs, e.getMessage());
                if (i == maxRetries - 1) {
                    // Final attempt failed
                    log.error("Failed to write to Redis after {} attempts. Sending to DLQ. Key: {}", 
                              maxRetries, key, e);
                    sendToDlq(originalKey, originalValue, "Redis-Write-Failure");
                }
                try {
                    Thread.sleep(retryDelayMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
                retryDelayMs *= 2; // Exponential backoff
            }
        }
    }

    /**
     * Sends a failed record to the Dead Letter Queue.
     */
    private static void sendToDlq(String key, String value, String reason) {
        if (dlqProducer != null) {
            ProducerRecord<String, String> record = new ProducerRecord<>(DLQ_TOPIC, key, value);
            // Add reason to header
            record.headers().add("X-Failure-Reason", reason.getBytes());
            
            dlqProducer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    log.error("CRITICAL: Failed to send message to DLQ topic {}", DLQ_TOPIC, exception);
                } else {
                    log.info("Sent failed record to DLQ topic {}. Reason: {}", DLQ_TOPIC, reason);
                }
            });
        }
    }
}
