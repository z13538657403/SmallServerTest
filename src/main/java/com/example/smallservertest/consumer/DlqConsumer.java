package com.example.smallservertest.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * 死信队列消费者
 * 处理消费失败的消息
 */
@Component
public class DlqConsumer {

    @KafkaListener(topics = "dlq-topic", groupId = "dlq-consumer-group")
    public void consumeDlq(ConsumerRecord<String, String> record) {
        System.err.println("========== DEAD LETTER QUEUE ==========");
        System.err.println("Topic: " + record.topic());
        System.err.println("Original Topic: " + record.headers().lastHeader("kafka_original-topic"));
        System.err.println("Exception: " + record.headers().lastHeader("kafka_exception-message"));
        System.err.println("Key: " + record.key());
        System.err.println("Value: " + record.value());
        System.err.println("========================================");
    }
}