package com.example.smallservertest.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * 简单字符串消息消费者
 */
@Component
public class SimpleConsumer {

    /**
     * 消费简单字符串消息
     */
    @KafkaListener(topics = "simple-topic", groupId = "simple-consumer-group")
    public void consume(ConsumerRecord<String, String> record) {
        System.out.println("[Simple] Topic: " + record.topic() +
                ", Key: " + record.key() +
                ", Value: " + record.value() +
                ", Partition: " + record.partition() +
                ", Offset: " + record.offset());
    }
}