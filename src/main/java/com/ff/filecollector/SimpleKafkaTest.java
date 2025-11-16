package com.ff.filecollector;

import org.apache.kafka.clients.producer.*;
import java.util.Properties;

public class SimpleKafkaTest {
    public static void main(String[] args) {
        // 1. 配置生产者
        Properties props = new Properties();
        props.put("bootstrap.servers", "113.46.234.35:9092");
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("acks", "all");
        props.put("retries", 3);

        Producer<String, String> producer = null;

        try {
            // 2. 创建生产者
            producer = new KafkaProducer<>(props);
            System.out.println("Kafka生产者创建成功，连接到: 113.46.234.35:9092");

            // 3. 发送消息
            for (int i = 1; i <= 3; i++) {
                String key = "key-" + i;
                String value = "测试消息 " + i + " - " + System.currentTimeMillis();
                ProducerRecord<String, String> record = new ProducerRecord<>("test-topic", key, value);

                producer.send(record, (metadata, e) -> {
                    if (e == null) {
                        System.out.println("✅ 发送成功 - 消息: " + value);
                        System.out.println("   主题: " + metadata.topic() + ", 分区: " + metadata.partition() + ", 偏移量: " + metadata.offset());
                    } else {
                        System.err.println("❌ 发送失败: " + e.getMessage());
                        e.printStackTrace();
                    }
                });

                Thread.sleep(1000); // 等待1秒
            }

        } catch (Exception e) {
            System.err.println("Kafka测试发生异常: " + e.getMessage());
            e.printStackTrace();
        } finally {
            // 4. 确保关闭生产者
            if (producer != null) {
                producer.close();
                System.out.println("Kafka生产者已关闭");
            }
        }

        System.out.println("测试完成！");
    }
}