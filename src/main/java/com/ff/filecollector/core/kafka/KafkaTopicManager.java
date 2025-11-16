package com.ff.filecollector.core.kafka;

import com.ff.filecollector.core.config.KafkaConfig;
import com.ff.filecollector.listener.kafka.KafkaCollectListener;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

/**
 * Kafka主题管理器
 * 负责创建和配置Kafka主题
 */
public class KafkaTopicManager {
    private static final Logger logger = LogManager.getLogger(KafkaTopicManager.class);

    private final KafkaConfig kafkaConfig;
    private AdminClient adminClient;

    public KafkaTopicManager(KafkaConfig kafkaConfig) {
        this.kafkaConfig = kafkaConfig;
    }

    /**
     * 初始化主题管理器
     */
    public void initialize() {
        if (!kafkaConfig.isEnabled()) {
            return;
        }

        try {
            Properties props = new Properties();
            props.put("bootstrap.servers", kafkaConfig.getBootstrapServers());
            props.put("request.timeout.ms", kafkaConfig.getRequestTimeoutMs());

            adminClient = AdminClient.create(props);
            logger.info("Kafka主题管理器初始化成功");

        } catch (Exception e) {
            logger.error("Kafka主题管理器初始化失败", e);
            throw new RuntimeException("主题管理器初始化失败", e);
        }
    }

    /**
     * 创建文件采集主题（如果不存在）
     */
    public void createFileCollectorTopic() {
        createFileCollectorTopic(kafkaConfig.getTopic());
    }

    /**
     * 创建指定主题
     */
    public void createFileCollectorTopic(String topicName) {
        if (adminClient == null) {
            logger.warn("主题管理器未初始化，跳过主题创建");
            return;
        }

        try {
            // 主题配置
            Map<String, String> topicConfigs = new HashMap<>();
            topicConfigs.put(TopicConfig.RETENTION_MS_CONFIG, "604800000"); // 7天保留
            topicConfigs.put(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE);
            topicConfigs.put(TopicConfig.SEGMENT_MS_CONFIG, "86400000"); // 1天分段
            topicConfigs.put(TopicConfig.MAX_MESSAGE_BYTES_CONFIG, "10485760"); // 10MB最大消息

            // 创建主题
            NewTopic newTopic = new NewTopic(topicName, 6, (short) 2) // 6个分区，2副本
                    .configs(topicConfigs);

            CreateTopicsResult result = adminClient.createTopics(Collections.singleton(newTopic));
            result.all().get(); // 等待创建完成

            logger.info("Kafka主题创建成功: {}", topicName);

        } catch (ExecutionException e) {
            if (e.getCause() instanceof org.apache.kafka.common.errors.TopicExistsException) {
                logger.info("Kafka主题已存在: {}", topicName);
            } else {
                logger.error("创建Kafka主题失败: {}", topicName, e);
            }
        } catch (Exception e) {
            logger.error("创建Kafka主题异常: {}", topicName, e);
        }
    }

    /**
     * 检查主题是否存在
     */
    public boolean topicExists(String topicName) {
        if (adminClient == null) {
            return false;
        }

        try {
            return adminClient.listTopics().names().get().contains(topicName);
        } catch (Exception e) {
            logger.error("检查主题存在性失败: {}", topicName, e);
            return false;
        }
    }

    /**
     * 关闭主题管理器
     */
    public void close() {
        if (adminClient != null) {
            try {
                adminClient.close();
                logger.info("Kafka主题管理器已关闭");
            } catch (Exception e) {
                logger.error("关闭主题管理器时发生错误", e);
            }
        }
    }
}