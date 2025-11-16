package com.ff.filecollector.core.config;

import org.apache.kafka.clients.producer.ProducerConfig;
import java.util.Properties;

/**
 * Kafka配置类
 * 用于集中管理Kafka生产者的所有配置参数，支持通过配置文件注入
 * 提供配置验证、Properties转换等功能
 */
public class KafkaConfig {
    // ============= 基础开关配置 =============

    /**
     * Kafka功能是否启用，默认关闭
     * 设置为false时，Kafka相关功能将不会初始化
     */
    private boolean enabled = false;

    /**
     * Kafka集群地址，多个地址用逗号分隔
     * 格式：host1:port1,host2:port2,...
     * 默认连接本地Kafka服务器
     */
    private String bootstrapServers = "localhost:9092";

    /**
     * Kafka主题名称，所有文件事件将发送到此主题
     * 建议根据环境设置不同的主题，如：file-events-dev, file-events-prod
     */
    private String topic = "file-collector-events";

    // ============= 生产者可靠性配置 =============

    /**
     * 消息确认机制，控制消息的持久化级别
     * all: 需要所有ISR副本确认（最可靠）
     * 1: 只需要leader副本确认
     * 0: 不需要确认（性能最高，但可能丢失消息）
     */
    private String acks = "all";

    /**
     * 发送失败时的重试次数
     * 注意：启用幂等性时，重试不会导致消息重复
     */
    private int retries = 3;

    /**
     * 是否启用幂等性，防止消息重复
     * 启用后，生产者会为每条消息分配唯一序列号，确保精确一次语义
     */
    private boolean enableIdempotence = true;

    // ============= 性能调优配置 =============

    /**
     * 批量发送的大小（字节）
     * 较小的值降低延迟，较大的值提高吞吐量
     * 16KB是经验值，可根据网络状况调整
     */
    private int batchSize = 16384;

    /**
     * 消息发送前的等待时间（毫秒）
     * 在批量发送前等待更多消息的时间
     * 0：立即发送，1-100：平衡延迟和吞吐量
     */
    private int lingerMs = 1;

    /**
     * 生产者缓冲区大小（字节）
     * 用于缓存尚未发送到服务器的消息
     * 32MB适用于大多数场景，高吞吐场景可适当增大
     */
    private int bufferMemory = 33554432;

    /**
     * 消息压缩算法，减少网络传输量
     * none：不压缩
     * gzip：高压缩率，但CPU消耗大
     * snappy：平衡压缩率和性能（推荐）
     * lz4：高性能压缩算法
     */
    private String compressionType = "snappy";

    /**
     * 单个连接的最大未确认请求数
     * 影响消息顺序：1保证严格顺序，5提高吞吐量
     * 启用幂等性时可设置为5，否则建议为1
     */
    private int maxInFlightRequestsPerConnection = 5;

    // ============= 超时控制配置 =============

    /**
     * 客户端请求超时时间（毫秒）
     * 生产者等待服务器响应的最长时间
     */
    private int requestTimeoutMs = 30000;

    /**
     * 消息交付超时时间（毫秒）
     * 从发送消息到收到确认的总时间限制
     * 必须大于 linger.ms + request.timeout.ms
     */
    private int deliveryTimeoutMs = 120000;

    // ============= 序列化配置 =============

    /**
     * 消息键的序列化器类名
     * 使用String序列化器，键通常为文件路径或目录名
     */
    private String keySerializer = "org.apache.kafka.common.serialization.StringSerializer";

    /**
     * 消息值的序列化器类名
     * 使用String序列化器，值为JSON格式的文件事件
     */
    private String valueSerializer = "org.apache.kafka.common.serialization.StringSerializer";

    // ============= 安全认证配置 =============

    /**
     * 安全协议类型
     * PLAINTEXT：明文传输（开发环境）
     * SSL：SSL加密传输
     * SASL_PLAINTEXT：SASL认证，明文传输
     * SASL_SSL：SASL认证，SSL加密传输
     */
    private String securityProtocol = "PLAINTEXT";

    /**
     * SASL认证机制
     * PLAIN：用户名密码认证
     * SCRAM-SHA-256/512：更安全的认证机制
     */
    private String saslMechanism;

    /**
     * JAAS配置内容，包含认证信息
     * 格式：org.apache.kafka.common.security.plain.PlainLoginModule required username="user" password="pass";
     */
    private String saslJaasConfig;

    // ============= Schema Registry配置 =============

    /**
     * Schema Registry地址（使用Avro序列化时需要）
     * 用于管理Avro schema的注册中心
     */
    private String schemaRegistryUrl;

    // ============= Getter和Setter方法 =============

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getBootstrapServers() {
        return bootstrapServers;
    }

    public void setBootstrapServers(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    public String getTopic() {
        return topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }

    public String getAcks() {
        return acks;
    }

    public void setAcks(String acks) {
        this.acks = acks;
    }

    public int getRetries() {
        return retries;
    }

    public void setRetries(int retries) {
        this.retries = retries;
    }

    public boolean isEnableIdempotence() {
        return enableIdempotence;
    }

    public void setEnableIdempotence(boolean enableIdempotence) {
        this.enableIdempotence = enableIdempotence;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public void setBatchSize(int batchSize) {
        this.batchSize = batchSize;
    }

    public int getLingerMs() {
        return lingerMs;
    }

    public void setLingerMs(int lingerMs) {
        this.lingerMs = lingerMs;
    }

    public int getBufferMemory() {
        return bufferMemory;
    }

    public void setBufferMemory(int bufferMemory) {
        this.bufferMemory = bufferMemory;
    }

    public String getCompressionType() {
        return compressionType;
    }

    public void setCompressionType(String compressionType) {
        this.compressionType = compressionType;
    }

    public int getMaxInFlightRequestsPerConnection() {
        return maxInFlightRequestsPerConnection;
    }

    public void setMaxInFlightRequestsPerConnection(int maxInFlightRequestsPerConnection) {
        this.maxInFlightRequestsPerConnection = maxInFlightRequestsPerConnection;
    }

    public int getRequestTimeoutMs() {
        return requestTimeoutMs;
    }

    public void setRequestTimeoutMs(int requestTimeoutMs) {
        this.requestTimeoutMs = requestTimeoutMs;
    }

    public int getDeliveryTimeoutMs() {
        return deliveryTimeoutMs;
    }

    public void setDeliveryTimeoutMs(int deliveryTimeoutMs) {
        this.deliveryTimeoutMs = deliveryTimeoutMs;
    }

    public String getKeySerializer() {
        return keySerializer;
    }

    public void setKeySerializer(String keySerializer) {
        this.keySerializer = keySerializer;
    }

    public String getValueSerializer() {
        return valueSerializer;
    }

    public void setValueSerializer(String valueSerializer) {
        this.valueSerializer = valueSerializer;
    }

    public String getSecurityProtocol() {
        return securityProtocol;
    }

    public void setSecurityProtocol(String securityProtocol) {
        this.securityProtocol = securityProtocol;
    }

    public String getSaslMechanism() {
        return saslMechanism;
    }

    public void setSaslMechanism(String saslMechanism) {
        this.saslMechanism = saslMechanism;
    }

    public String getSaslJaasConfig() {
        return saslJaasConfig;
    }

    public void setSaslJaasConfig(String saslJaasConfig) {
        this.saslJaasConfig = saslJaasConfig;
    }

    public String getSchemaRegistryUrl() {
        return schemaRegistryUrl;
    }

    public void setSchemaRegistryUrl(String schemaRegistryUrl) {
        this.schemaRegistryUrl = schemaRegistryUrl;
    }

    /**
     * 将配置转换为Kafka生产者所需的Properties对象
     * 这个方法将JavaBean配置转换为Kafka客户端能识别的Properties格式
     *
     * @return 配置好的Properties实例，可直接用于创建KafkaProducer
     */
    public Properties toProducerProperties() {
        Properties props = new Properties();

        // 基础连接配置
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.ACKS_CONFIG, acks);
        props.put(ProducerConfig.RETRIES_CONFIG, retries);

        // 性能优化配置
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, batchSize);
        props.put(ProducerConfig.LINGER_MS_CONFIG, lingerMs);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, bufferMemory);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, compressionType);

        // 序列化配置 - 必须设置
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, keySerializer);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, valueSerializer);

        // 可靠性配置
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, requestTimeoutMs);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, deliveryTimeoutMs);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, enableIdempotence);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION,
                maxInFlightRequestsPerConnection);

        // 安全配置（仅在非明文传输时设置）
        configureSecurity(props);

        return props;
    }

    /**
     * 配置安全认证相关参数
     * 根据securityProtocol判断是否需要安全配置
     *
     * @param props 目标Properties对象
     */
    private void configureSecurity(Properties props) {
        if (securityProtocol != null && !"PLAINTEXT".equals(securityProtocol)) {
            props.put("security.protocol", securityProtocol);

            if (saslMechanism != null) {
                props.put("sasl.mechanism", saslMechanism);
            }
            if (saslJaasConfig != null) {
                props.put("sasl.jaas.config", saslJaasConfig);
            }

            // 如果是SSL协议，可以在这里添加SSL相关配置
            if (securityProtocol.contains("SSL")) {
                // 可以添加SSL信任库、密钥库等配置
                // props.put("ssl.truststore.location", truststorePath);
                // props.put("ssl.truststore.password", truststorePassword);
            }
        }
    }

    /**
     * 验证配置参数的有效性
     * 在初始化Kafka生产者前调用，确保配置正确
     *
     * @throws IllegalArgumentException 当必要参数缺失或无效时抛出异常
     */
    public void validate() {
        // 只有在启用Kafka功能时才进行验证
        if (!enabled) {
            return;
        }

        // 验证必要参数
        if (bootstrapServers == null || bootstrapServers.trim().isEmpty()) {
            throw new IllegalArgumentException("Kafka bootstrap.servers 不能为空");
        }

        if (topic == null || topic.trim().isEmpty()) {
            throw new IllegalArgumentException("Kafka topic 不能为空");
        }

        // 验证bootstrap.servers格式
        if (!isValidBootstrapServersFormat()) {
            throw new IllegalArgumentException(
                    "Kafka bootstrap.servers 格式不正确，应为 host:port,host:port 格式");
        }

        // 验证超时配置的合理性
        if (deliveryTimeoutMs <= lingerMs + requestTimeoutMs) {
            throw new IllegalArgumentException(
                    "delivery.timeout.ms 必须大于 linger.ms + request.timeout.ms");
        }

        // 验证安全配置的完整性
        validateSecurityConfig();
    }

    /**
     * 验证bootstrap.servers格式
     * 格式应为：host:port,host:port,...
     */
    private boolean isValidBootstrapServersFormat() {
        if (bootstrapServers == null) return false;

        String[] servers = bootstrapServers.split(",");
        for (String server : servers) {
            String[] parts = server.trim().split(":");
            if (parts.length != 2) return false;

            // 验证端口号是否为数字
            try {
                int port = Integer.parseInt(parts[1]);
                if (port <= 0 || port > 65535) return false;
            } catch (NumberFormatException e) {
                return false;
            }
        }
        return true;
    }

    /**
     * 验证安全相关配置的完整性
     */
    private void validateSecurityConfig() {
        if (securityProtocol != null && !"PLAINTEXT".equals(securityProtocol)) {
            if (saslMechanism == null || saslMechanism.trim().isEmpty()) {
                throw new IllegalArgumentException(
                        "启用安全协议时，sasl.mechanism 不能为空");
            }
            if (saslJaasConfig == null || saslJaasConfig.trim().isEmpty()) {
                throw new IllegalArgumentException(
                        "启用安全协议时，sasl.jaas.config 不能为空");
            }
        }
    }

    /**
     * 获取配置摘要信息（用于日志输出）
     * 不包含敏感信息如密码等
     */
    public String getConfigSummary() {
        return String.format(
                "KafkaConfig{enabled=%s, servers=%s, topic=%s, acks=%s, security=%s}",
                enabled, bootstrapServers, topic, acks, securityProtocol);
    }

    @Override
    public String toString() {
        return "KafkaConfig{" +
                "enabled=" + enabled +
                ", bootstrapServers='" + bootstrapServers + '\'' +
                ", topic='" + topic + '\'' +
                ", acks='" + acks + '\'' +
                ", retries=" + retries +
                ", enableIdempotence=" + enableIdempotence +
                ", batchSize=" + batchSize +
                ", lingerMs=" + lingerMs +
                ", bufferMemory=" + bufferMemory +
                ", compressionType='" + compressionType + '\'' +
                ", maxInFlightRequestsPerConnection=" + maxInFlightRequestsPerConnection +
                ", requestTimeoutMs=" + requestTimeoutMs +
                ", deliveryTimeoutMs=" + deliveryTimeoutMs +
                ", securityProtocol='" + securityProtocol + '\'' +
                '}';
    }

    /**
     * 创建开发环境默认配置
     * 用于测试和开发环境快速配置
     */
    public static KafkaConfig createDevelopmentConfig() {
        KafkaConfig config = new KafkaConfig();
        config.setEnabled(true);
        config.setBootstrapServers("localhost:9092");
        config.setTopic("file-collector-dev");
        config.setAcks("1");  // 开发环境使用较低的可靠性要求
        config.setEnableIdempotence(false);  // 开发环境可关闭幂等性
        return config;
    }

    /**
     * 创建生产环境推荐配置
     * 高可靠性、高性能的推荐配置
     */
    public static KafkaConfig createProductionConfig() {
        KafkaConfig config = new KafkaConfig();
        config.setEnabled(true);
        config.setBootstrapServers("kafka1:9092,kafka2:9092,kafka3:9092");  // 集群配置
        config.setTopic("file-collector-prod");
        config.setAcks("all");
        config.setRetries(10);  // 生产环境增加重试次数
        config.setEnableIdempotence(true);
        config.setBatchSize(65536);  // 生产环境增大批量大小
        config.setLingerMs(5);
        config.setBufferMemory(67108864);  // 64MB缓冲区
        config.setSecurityProtocol("SASL_SSL");  // 生产环境启用安全
        return config;
    }
}