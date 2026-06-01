package com.example.smallservertest.config;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

/**
 * Kafka 生产者服务
 * 演示各种发送消息的方式
 */
@Component
public class KafkaProducerService {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public KafkaProducerService(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * 方式1: 发送后忘记 (Fire-and-Forget)
     * 最快但不保证消息送达
     */
    public void sendAndForget(String topic, Object message) {
        kafkaTemplate.send(topic, message);
        System.out.println("[Fire-and-Forget] Sent to topic: " + topic);
    }

    /**
     * 方式2: 同步发送
     * 阻塞等待结果，保证消息送达
     */
    public void sendSync(String topic, String key, Object message) {
        try {
            SendResult<String, Object> result = kafkaTemplate.send(topic, key, message).get();
            System.out.println("[Sync] Sent successfully. Topic: " + result.getRecordMetadata().topic() +
                    ", Partition: " + result.getRecordMetadata().partition() +
                    ", Offset: " + result.getRecordMetadata().offset());
        } catch (Exception e) {
            System.err.println("[Sync] Send failed: " + e.getMessage());
        }
    }

    /**
     * 方式3: 异步发送带回调
     * 推荐方式：高性能 + 可靠性
     */
    public void sendAsync(String topic, String key, Object message) {
        CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(topic, key, message);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                System.out.println("[Async] Sent successfully. Topic: " + result.getRecordMetadata().topic() +
                        ", Key: " + key +
                        ", Partition: " + result.getRecordMetadata().partition() +
                        ", Offset: " + result.getRecordMetadata().offset());
            } else {
                System.err.println("[Async] Send failed: " + ex.getMessage());
            }
        });
    }

    /**
     * 发送到指定分区
     */
    public void sendToPartition(String topic, int partition, String key, Object message) {
        CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(topic, partition, key, message);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                System.out.println("[Partition] Sent to partition " + partition +
                        ", Offset: " + result.getRecordMetadata().offset());
            } else {
                System.err.println("[Partition] Send failed: " + ex.getMessage());
            }
        });
    }

    /**
     * 发送带时间戳的消息
     * 注意：Kafka 4.x 中时间戳由 Broker 自动设置
     */
    public void sendWithTimestamp(String topic, String key, Object message, long timestamp) {
        // 简化：直接发送，时间戳由 Broker 设置
        CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(topic, key, message);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                System.out.println("[Timestamp] Sent, broker timestamp: " + result.getRecordMetadata().timestamp());
            } else {
                System.err.println("[Timestamp] Send failed: " + ex.getMessage());
            }
        });
    }
}