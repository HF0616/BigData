package com.ff.filecollector.model.kafka;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Kafka消息包装类
 *
 * 职责：
 * 1. 封装Kafka消息的完整元数据
 * 2. 提供统一的消息结构规范
 * 3. 支持消息追踪、重试、优先级等高级特性
 *
 * 设计原则：
 * - 单一职责：专注于消息封装
 * - 开闭原则：通过扩展字段支持新功能
 * - 构建器模式：提供灵活的对象创建方式
 *
 * @author File Collector Team
 * @version 1.0
 */
@JsonInclude(JsonInclude.Include.NON_NULL) // JSON序列化时忽略null字段
public class KafkaMessage {

    // ==================== 核心消息字段 ====================

    /**
     * 消息唯一标识符
     * 用途：消息去重、追踪、幂等性处理
     * 生成规则：UUID保证全局唯一
     */
    private String messageId;

    /**
     * 分区键（Partition Key）
     * 用途：
     * - 决定消息发送到哪个分区（相同key的消息进入同一分区）
     * - 保证同一业务实体的消息顺序性
     * - 可选字段，为null时Kafka使用轮询分区策略
     */
    private String key;

    /**
     * 消息体（业务数据）
     * 包含实际的业务信息，如文件事件、操作记录等
     */
    private FileEvent value;

    /**
     * 目标主题名称
     * Kafka消息发送的目标Topic
     */
    private String topic;

    /**
     * 目标分区号（可选）
     * 用途：显式指定消息发送到特定分区
     * 注意：如果同时设置了key和partition，partition优先级更高
     */
    private Integer partition;

    /**
     * 消息创建时间戳（毫秒）
     * 用途：消息时效性判断、延迟计算、审计追踪
     */
    private Long timestamp;

    // ==================== 消息元数据字段 ====================

    /**
     * 消息头（扩展元数据）
     * 用途：存储不参与序列化的附加信息
     * 示例：追踪ID、用户代理、IP地址等
     */
    private Map<String, Object> headers;

    /**
     * 消息来源标识
     * 用途：标识消息的生产者，便于问题追踪
     * 示例：file-collector-service、batch-processor等
     */
    private String source;

    /**
     * 关联ID（用于分布式追踪）
     * 用途：关联相关的业务操作，形成调用链
     * 示例：一次文件上传操作的所有相关消息使用相同的correlationId
     */
    private String correlationId;

    // ==================== 消息控制字段 ====================

    /**
     * 重试次数计数器
     * 用途：记录消息处理失败后的重试次数
     * 默认值：0（首次尝试）
     */
    private Integer retryCount = 0;

    /**
     * 消息优先级
     * 用途：区分消息的重要程度，影响处理顺序
     */
    private MessagePriority priority = MessagePriority.NORMAL;

    // ==================== 枚举定义 ====================

    /**
     * 消息优先级枚举
     * 从低到高定义4个优先级级别
     */
    public enum MessagePriority {
        LOW,        // 低优先级：可延迟处理的后台任务
        NORMAL,     // 普通优先级：常规业务消息
        HIGH,       // 高优先级：需要及时处理的重要消息
        CRITICAL    // 关键优先级：需要立即处理的紧急消息
    }

    // ==================== 构造方法 ====================

    /**
     * 默认构造方法
     * 用途：反序列化、构建器模式
     * 自动初始化：messageId、timestamp、headers
     */
    public KafkaMessage() {
        this.messageId = UUID.randomUUID().toString(); // 生成唯一ID
        this.timestamp = System.currentTimeMillis();   // 设置创建时间
        this.headers = new HashMap<>();                // 初始化头部映射
    }

    /**
     * 常用构造方法
     * 用途：快速创建包含核心字段的消息
     *
     * @param key   分区键
     * @param value 消息体
     * @param topic 目标主题
     */
    public KafkaMessage(String key, FileEvent value, String topic) {
        this(); // 调用默认构造方法初始化基础字段
        this.key = key;
        this.value = value;
        this.topic = topic;
    }

    /**
     * 完整构造方法
     * 用途：创建包含分区信息的消息
     *
     * @param key       分区键
     * @param value     消息体
     * @param topic     目标主题
     * @param partition 目标分区
     */
    public KafkaMessage(String key, FileEvent value, String topic, Integer partition) {
        this(key, value, topic);
        this.partition = partition;
    }

    // ==================== Getter和Setter方法 ====================

    public String getMessageId() {
        return messageId;
    }

    public void setMessageId(String messageId) {
        this.messageId = messageId;
    }

    public String getKey() {
        return key;
    }

    public void setKey(String key) {
        this.key = key;
    }

    public FileEvent getValue() {
        return value;
    }

    public void setValue(FileEvent value) {
        this.value = value;
    }

    public String getTopic() {
        return topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }

    public Integer getPartition() {
        return partition;
    }

    public void setPartition(Integer partition) {
        this.partition = partition;
    }

    public Long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Long timestamp) {
        this.timestamp = timestamp;
    }

    public Map<String, Object> getHeaders() {
        return headers;
    }

    public void setHeaders(Map<String, Object> headers) {
        this.headers = headers;
    }

    public String getSource() {
        return source;
    }

    public void setSource(String source) {
        this.source = source;
    }

    public String getCorrelationId() {
        return correlationId;
    }

    public void setCorrelationId(String correlationId) {
        this.correlationId = correlationId;
    }

    public Integer getRetryCount() {
        return retryCount;
    }

    public void setRetryCount(Integer retryCount) {
        this.retryCount = retryCount;
    }

    public MessagePriority getPriority() {
        return priority;
    }

    public void setPriority(MessagePriority priority) {
        this.priority = priority;
    }

    // ==================== 工具方法 ====================

    /**
     * 添加消息头
     * 用途：便捷地添加单个消息头
     *
     * @param key   消息头键
     * @param value 消息头值
     */
    public void addHeader(String key, Object value) {
        if (this.headers == null) {
            this.headers = new HashMap<>();
        }
        this.headers.put(key, value);
    }

    /**
     * 获取消息头值
     * 用途：安全地获取消息头，避免空指针
     *
     * @param key 消息头键
     * @return 消息头值，如果不存在返回null
     */
    public Object getHeader(String key) {
        return this.headers != null ? this.headers.get(key) : null;
    }

    /**
     * 增加重试次数
     * 用途：消息处理失败时调用，记录重试次数
     */
    public void incrementRetryCount() {
        this.retryCount = (this.retryCount == null ? 0 : this.retryCount) + 1;
    }

    /**
     * 检查是否应该重试
     * 用途：判断消息是否达到最大重试次数
     *
     * @param maxRetries 最大重试次数
     * @return true表示可以继续重试，false表示已达最大重试次数
     */
    public boolean shouldRetry(int maxRetries) {
        return this.retryCount < maxRetries;
    }

    /**
     * 检查是否为高优先级消息
     * 用途：快速判断消息是否需要优先处理
     *
     * @return true表示高优先级（HIGH或CRITICAL）
     */
    public boolean isHighPriority() {
        return this.priority == MessagePriority.HIGH || this.priority == MessagePriority.CRITICAL;
    }

    /**
     * 计算消息年龄（从创建到当前的时间差）
     * 用途：判断消息是否过期、计算处理延迟
     *
     * @return 消息年龄（毫秒）
     */
    public long getAge() {
        return System.currentTimeMillis() - timestamp;
    }

    // ==================== 构建器模式 ====================

    /**
     * 创建构建器实例
     * 用途：启动链式构建过程
     *
     * @return 构建器实例
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * 构建器类（Builder Pattern）
     * 优点：
     * - 提高代码可读性
     * - 支持可选参数
     * - 避免构造方法参数顺序错误
     */
    public static class Builder {
        private String key;
        private FileEvent value;
        private String topic;
        private Integer partition;
        private String source;
        private String correlationId;
        private MessagePriority priority = MessagePriority.NORMAL;
        private Map<String, Object> headers = new HashMap<>();

        /**
         * 设置分区键
         */
        public Builder key(String key) {
            this.key = key;
            return this;
        }

        /**
         * 设置消息体
         */
        public Builder value(FileEvent value) {
            this.value = value;
            return this;
        }

        /**
         * 设置目标主题
         */
        public Builder topic(String topic) {
            this.topic = topic;
            return this;
        }

        /**
         * 设置目标分区
         */
        public Builder partition(Integer partition) {
            this.partition = partition;
            return this;
        }

        /**
         * 设置消息来源
         */
        public Builder source(String source) {
            this.source = source;
            return this;
        }

        /**
         * 设置关联ID
         */
        public Builder correlationId(String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        /**
         * 设置消息优先级
         */
        public Builder priority(MessagePriority priority) {
            this.priority = priority;
            return this;
        }

        /**
         * 添加单个消息头
         */
        public Builder header(String key, Object value) {
            this.headers.put(key, value);
            return this;
        }

        /**
         * 添加多个消息头
         */
        public Builder headers(Map<String, Object> headers) {
            this.headers.putAll(headers);
            return this;
        }

        /**
         * 构建KafkaMessage实例
         * 用途：完成构建过程，返回最终对象
         *
         * @return 配置完成的KafkaMessage实例
         */
        public KafkaMessage build() {
            KafkaMessage message = new KafkaMessage();
            message.setKey(this.key);
            message.setValue(this.value);
            message.setTopic(this.topic);
            message.setPartition(this.partition);
            message.setSource(this.source);
            message.setCorrelationId(this.correlationId);
            message.setPriority(this.priority);
            message.setHeaders(new HashMap<>(this.headers)); // 防御性拷贝
            return message;
        }
    }

    // ==================== 重写Object方法 ====================

    /**
     * 转换为字符串表示
     * 用途：日志输出、调试信息
     *
     * @return 简化的消息信息字符串
     */
    @Override
    public String toString() {
        return String.format(
                "KafkaMessage{id=%s, topic=%s, key=%s, partition=%s, timestamp=%d}",
                messageId, topic, key, partition, timestamp
        );
    }

    /**
     * 简短字符串表示
     * 用途：简洁的日志输出
     *
     * @return 极简的消息信息
     */
    public String toShortString() {
        return String.format("Message[%s->%s]", key != null ? key : "null", topic);
    }

    /**
     * 详细字符串表示
     * 用途：完整的调试信息
     *
     * @return 包含所有字段的详细字符串
     */
    public String toDetailedString() {
        return String.format(
                "KafkaMessage{id=%s, topic=%s, key=%s, partition=%s, source=%s, " +
                        "priority=%s, retryCount=%d, age=%dms, headers=%d}",
                messageId, topic, key, partition, source, priority, retryCount, getAge(),
                headers != null ? headers.size() : 0
        );
    }

    /**
     * 相等性判断
     * 用途：基于messageId判断消息是否相同
     *
     * @param o 比较对象
     * @return true表示相同消息
     */
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        KafkaMessage that = (KafkaMessage) o;
        return Objects.equals(messageId, that.messageId);
    }

    /**
     * 哈希码计算
     * 用途：基于messageId生成哈希码，用于集合操作
     *
     * @return 消息的哈希码
     */
    @Override
    public int hashCode() {
        return Objects.hash(messageId);
    }

    // ==================== 业务方法 ====================

    /**
     * 验证消息完整性
     * 用途：在发送前检查必需字段是否完整
     *
     * @return 验证结果，true表示消息完整可发送
     */
    public boolean validate() {
        if (value == null) {
            return false; // 消息体不能为空
        }
        if (topic == null || topic.trim().isEmpty()) {
            return false; // 主题不能为空
        }
        if (timestamp == null || timestamp <= 0) {
            return false; // 时间戳必须有效
        }
        return true;
    }

    /**
     * 创建响应消息
     * 用途：基于当前消息创建关联的响应消息
     *
     * @param responseValue 响应消息体
     * @param responseTopic 响应主题
     * @return 新的响应消息实例
     */
    public KafkaMessage createResponse(FileEvent responseValue, String responseTopic) {
        return KafkaMessage.builder()
                .key(this.key) // 保持相同的分区键
                .value(responseValue)
                .topic(responseTopic)
                .source("response-handler")
                .correlationId(this.correlationId) // 保持关联ID
                .header("original-message-id", this.messageId) // 记录原始消息ID
                .build();
    }

    /**
     * 创建重试消息
     * 用途：处理失败时创建重试版本
     *
     * @return 重试消息实例（增加重试计数）
     */
    public KafkaMessage createRetryMessage() {
        KafkaMessage retryMessage = new KafkaMessage(this.key, this.value, this.topic, this.partition);
        retryMessage.setSource(this.source);
        retryMessage.setCorrelationId(this.correlationId);
        retryMessage.setPriority(this.priority);
        retryMessage.setHeaders(new HashMap<>(this.headers));
        retryMessage.setRetryCount(this.retryCount + 1); // 增加重试次数
        retryMessage.addHeader("original-timestamp", this.timestamp); // 记录原始时间
        retryMessage.addHeader("retry-attempt", retryMessage.getRetryCount()); // 记录重试次数
        return retryMessage;
    }
}