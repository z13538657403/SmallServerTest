package com.example.smallservertest.consumer;

import com.example.smallservertest.model.OrderMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * 订单消息消费者
 * 演示各种消费消息的方式
 */
@Component
public class OrderConsumer {

    /**
     * 方式1: 基本消费方式
     * 自动提交 offset
     */
    @KafkaListener(topics = "order-topic", groupId = "order-consumer-basic")
    public void consumeBasic(OrderMessage message) {
        System.out.println("[Basic] Received order: " + message);
    }

    /**
     * 方式2: 获取完整 ConsumerRecord
     * 包含 topic、partition、offset 等元数据
     */
    @KafkaListener(topics = "order-topic", groupId = "order-consumer-detail")
    public void consumeWithMetadata(ConsumerRecord<String, OrderMessage> record) {
        System.out.println("[Detail] Topic: " + record.topic() +
                ", Partition: " + record.partition() +
                ", Offset: " + record.offset() +
                ", Key: " + record.key() +
                ", Value: " + record.value());
    }

    /**
     * 方式3: 使用注解获取 Header 信息
     */
    @KafkaListener(topics = "order-topic", groupId = "order-consumer-header")
    public void consumeWithHeaders(
            @Payload OrderMessage message,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(KafkaHeaders.RECEIVED_KEY) String key) {
        System.out.println("[Header] Topic: " + topic +
                ", Partition: " + partition +
                ", Offset: " + offset +
                ", Key: " + key +
                ", Message: " + message);
    }

    /**
     * 方式4: 手动确认
     * 需要使用 manualAckContainerFactory
     */
    @KafkaListener(topics = "order-topic", groupId = "order-consumer-manual",
            containerFactory = "manualAckContainerFactory")
    public void consumeManualAck(ConsumerRecord<String, OrderMessage> record, Acknowledgment ack) {
        try {
            System.out.println("[Manual] Processing: " + record.value());
            // 模拟业务处理
            Thread.sleep(100);
            // 手动确认
            ack.acknowledge();
            System.out.println("[Manual] Acknowledged successfully");
        } catch (Exception e) {
            System.err.println("[Manual] Processing failed: " + e.getMessage());
            // 可以选择不确认，消息会被重新投递
        }
    }

    /**
     * 方式5: 批量消费
     * 提高消费吞吐量
     */
    @KafkaListener(topics = "order-topic", groupId = "order-consumer-batch",
            containerFactory = "batchContainerFactory")
    public void consumeBatch(List<OrderMessage> messages) {
        System.out.println("[Batch] Received " + messages.size() + " messages");
        for (OrderMessage msg : messages) {
            System.out.println("[Batch] - " + msg.getOrderId());
        }
    }

    /**
     * 方式6: 指定分区消费
     */
    @KafkaListener(topicPartitions = @org.springframework.kafka.annotation.TopicPartition(
            topic = "order-topic",
            partitions = {"0", "1"}
    ), groupId = "order-consumer-partition")
    public void consumeFromPartition(ConsumerRecord<String, OrderMessage> record) {
        System.out.println("[Partition] Consumed from partition " + record.partition() +
                ": " + record.value().getOrderId());
    }

    /**
     * 方式7: 消费带过滤条件
     * 可以在配置中设置
     */
    @KafkaListener(topics = "order-topic", groupId = "order-consumer-filter",
            containerFactory = "filterContainerFactory")
    public void consumeFiltered(OrderMessage message) {
        System.out.println("[Filtered] High value order: " + message);
    }
}