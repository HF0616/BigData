package com.ff.filecollector.core.kafka;

import com.ff.filecollector.core.config.KafkaConfig;
import com.ff.filecollector.model.kafka.FileEvent;
import com.ff.filecollector.model.kafka.FileOperation;
import com.ff.filecollector.model.FileInfo;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Kafka文件事件生产者
 * 负责将文件采集事件（创建、修改、删除、扫描）发送到Kafka消息队列
 * 提供异步发送、消息分区、统计监控等功能
 */
public class KafkaFileEventProducer {
    // 日志记录器
    private static final Logger logger = LogManager.getLogger(KafkaFileEventProducer.class);

    // Kafka配置信息
    private final KafkaConfig kafkaConfig;
    // Kafka生产者实例
    private Producer<String, String> producer;
    // 初始化状态标志（volatile保证多线程可见性）
    private volatile boolean initialized = false;
    // 关闭状态标志
    private volatile boolean closed = false;

    // 统计信息（使用AtomicLong保证线程安全）
    private final AtomicLong successCount = new AtomicLong(0);  // 成功发送计数
    private final AtomicLong errorCount = new AtomicLong(0);     // 发送失败计数
    private final AtomicLong retryCount = new AtomicLong(0);     // 重试次数计数

    /**
     * 构造函数
     * @param kafkaConfig Kafka配置参数
     */
    public KafkaFileEventProducer(KafkaConfig kafkaConfig) {
        this.kafkaConfig = kafkaConfig;
        initialize();  // 创建实例时自动初始化
    }

    /**
     * 初始化Kafka生产者（同步方法防止重复初始化）
     */
    private synchronized void initialize() {
        // 检查Kafka功能是否启用
        if (!kafkaConfig.isEnabled()) {
            logger.info("Kafka功能未启用，跳过初始化");
            return;
        }

        // 防止重复初始化
        if (initialized) {
            logger.warn("Kafka生产者已经初始化");
            return;
        }

        try {
            // 1. 验证配置参数有效性
            kafkaConfig.validate();

            // 2. 创建生产者配置Properties
            Properties props = kafkaConfig.toProducerProperties();

            // 3. 添加重要配置项
            // 启用幂等性（防止消息重复）
            props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, kafkaConfig.isEnableIdempotence());
            // 控制每个连接的最大飞行请求数（影响消息顺序）
            props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION,
                    kafkaConfig.getMaxInFlightRequestsPerConnection());

            // 4. 创建Kafka生产者实例
            producer = new KafkaProducer<>(props);
            initialized = true;  // 标记初始化成功

            logger.info("Kafka生产者初始化成功，服务器: {}, 主题: {}",
                    kafkaConfig.getBootstrapServers(), kafkaConfig.getTopic());

        } catch (Exception e) {
            logger.error("Kafka生产者初始化失败", e);
            throw new RuntimeException("Kafka生产者初始化失败", e);
        }
    }

    // ========== 业务方法：发送不同类型的事件 ==========

    /**
     * 发送文件创建事件
     */
    public Future<RecordMetadata> sendFileCreated(FileInfo fileInfo) {
        return sendFileEvent(FileOperation.CREATED, fileInfo);
    }

    /**
     * 发送文件修改事件
     */
    public Future<RecordMetadata> sendFileModified(FileInfo fileInfo) {
        return sendFileEvent(FileOperation.MODIFIED, fileInfo);
    }

    /**
     * 发送文件删除事件
     */
    public Future<RecordMetadata> sendFileDeleted(FileInfo fileInfo) {
        return sendFileEvent(FileOperation.DELETED, fileInfo);
    }

    /**
     * 发送文件扫描事件
     */
    public Future<RecordMetadata> sendFileScanned(FileInfo fileInfo) {
        return sendFileEvent(FileOperation.SCANNED, fileInfo);
    }

    /**
     * 发送通用文件事件（便捷方法）
     */
    public Future<RecordMetadata> sendFileEvent(FileOperation operation, FileInfo fileInfo) {
        return sendFileEvent(operation, fileInfo, null);
    }

    /**
     * 发送文件事件（带自定义元数据）
     * @param operation 文件操作类型
     * @param fileInfo 文件信息
     * @param metadata 自定义元数据（可选）
     * @return Future<RecordMetadata> 发送结果的Future对象
     */
    public Future<RecordMetadata> sendFileEvent(FileOperation operation, FileInfo fileInfo,
                                                Map<String, Object> metadata) {
        // 检查生产者状态
        if (!initialized || closed) {
            logger.warn("Kafka生产者未初始化或已关闭，忽略事件: {} - {}", operation,
                    fileInfo != null ? fileInfo.getPath() : "null");
            return null;
        }

        try {
            // 1. 创建文件事件对象
            FileEvent fileEvent = new FileEvent(operation, fileInfo);
            fileEvent.setSource("file-collector");  // 设置事件来源
            fileEvent.setCollectorId(getCollectorId());  // 设置采集器标识

            // 2. 添加自定义元数据（如果提供）
            if (metadata != null) {
                fileEvent.setMetadata(metadata);
            }

            // 3. 设置文件哈希值（用于去重或校验）
            if (fileInfo != null && fileInfo.getMd5() != null) {
                fileEvent.setFileHash(fileInfo.getMd5());
            }

            // 4. 发送事件到Kafka
            return sendEvent(fileEvent);

        } catch (Exception e) {
            logger.error("创建文件事件失败", e);
            errorCount.incrementAndGet();  // 错误计数
            return null;
        }
    }

    /**
     * 发送文件事件到Kafka（核心发送方法）
     */
    public Future<RecordMetadata> sendEvent(FileEvent fileEvent) {
        // 状态检查
        if (!initialized || closed) {
            logger.warn("Kafka生产者未初始化或已关闭，忽略事件: {}", fileEvent);
            return null;
        }

        try {
            // 1. 生成消息键（影响分区策略）
            String messageKey = generateMessageKey(fileEvent);

            // 2. 序列化消息值为JSON格式
            String messageValue = fileEvent.toJson();

            // 3. 创建ProducerRecord（Kafka消息记录）
            ProducerRecord<String, String> record = new ProducerRecord<>(
                    kafkaConfig.getTopic(),  // 目标主题
                    messageKey,              // 消息键
                    messageValue             // 消息值（JSON）
            );

            // 4. 异步发送消息，并注册回调处理器
            Future<RecordMetadata> future = producer.send(record, new KafkaCallback(fileEvent));

            logger.debug("文件事件已发送到Kafka: {} - {}", fileEvent.getOperation(),
                    fileEvent.getFilePath());

            return future;

        } catch (Exception e) {
            logger.error("发送文件事件到Kafka失败: {}", fileEvent, e);
            errorCount.incrementAndGet();
            return null;
        }
    }

    /**
     * 生成消息键（分区策略核心）
     * 策略：相同目录的文件分配到相同分区，保证顺序性
     */
    private String generateMessageKey(FileEvent fileEvent) {
        // 策略1：使用文件路径的父目录作为键
        if (fileEvent.getFilePath() != null) {
            String path = fileEvent.getFilePath();
            int lastSlash = path.lastIndexOf('/');
            if (lastSlash > 0) {
                return path.substring(0, lastSlash); // 返回父目录路径
            }
        }

        // 策略2：使用采集器ID作为备选键
        if (fileEvent.getCollectorId() != null) {
            return fileEvent.getCollectorId();
        }

        // 策略3：默认键
        return "default";
    }

    /**
     * 获取采集器ID（使用主机名标识消息来源）
     */
    private String getCollectorId() {
        try {
            return java.net.InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "unknown-collector";  // 容错处理
        }
    }

    // ========== 生命周期管理方法 ==========

    /**
     * 刷新生产者，确保所有缓冲消息发送完成
     */
    public void flush() {
        if (producer != null) {
            producer.flush();
            logger.debug("Kafka生产者已刷新");
        }
    }

    /**
     * 关闭生产者（同步方法，线程安全）
     */
    public synchronized void close() {
        if (closed) {
            return;  // 避免重复关闭
        }

        closed = true;  // 标记关闭状态

        if (producer != null) {
            try {
                // 1. 先刷新确保所有消息发送完成
                producer.flush();

                // 2. 关闭生产者
                producer.close();

                // 3. 记录关闭日志和统计信息
                logger.info("Kafka生产者已关闭。统计: 成功={}, 失败={}, 重试={}",
                        successCount.get(), errorCount.get(), retryCount.get());

            } catch (Exception e) {
                logger.error("关闭Kafka生产者时发生错误", e);
            } finally {
                // 清理资源
                producer = null;
                initialized = false;
            }
        }
    }

    // ========== 状态监控方法 ==========

    /**
     * 检查生产者健康状态
     */
    public boolean isHealthy() {
        return initialized && !closed;
    }

    /**
     * 获取统计信息快照
     */
    public ProducerStats getStats() {
        return new ProducerStats(
                successCount.get(),
                errorCount.get(),
                retryCount.get(),
                initialized,
                closed
        );
    }

    // ========== 内部回调类 ==========

    /**
     * Kafka回调处理器（处理发送结果）
     */
    private class KafkaCallback implements Callback {
        private final FileEvent fileEvent;  // 关联的文件事件

        public KafkaCallback(FileEvent fileEvent) {
            this.fileEvent = fileEvent;
        }

        /**
         * 发送完成回调方法
         * @param metadata 成功时的元数据
         * @param exception 失败时的异常
         */
        @Override
        public void onCompletion(RecordMetadata metadata, Exception exception) {
            if (exception == null) {
                // 发送成功处理
                successCount.incrementAndGet();
                logger.debug("文件事件发送成功: topic={}, partition={}, offset={}",
                        metadata.topic(), metadata.partition(), metadata.offset());
            } else {
                // 发送失败处理
                errorCount.incrementAndGet();

                if (exception instanceof RetriableException) {
                    // 可重试异常（网络问题等）
                    retryCount.incrementAndGet();
                    logger.warn("文件事件发送失败（可重试）: {}", fileEvent, exception);
                } else {
                    // 不可重试异常（配置错误等）
                    logger.error("文件事件发送失败: {}", fileEvent, exception);
                }
            }
        }
    }

    // ========== 统计信息类 ==========

    /**
     * 生产者统计信息（不可变对象）
     */
    public static class ProducerStats {
        private final long successCount;
        private final long errorCount;
        private final long retryCount;
        private final boolean initialized;
        private final boolean closed;

        public ProducerStats(long successCount, long errorCount, long retryCount,
                             boolean initialized, boolean closed) {
            this.successCount = successCount;
            this.errorCount = errorCount;
            this.retryCount = retryCount;
            this.initialized = initialized;
            this.closed = closed;
        }

        // Getter方法
        public long getSuccessCount() { return successCount; }
        public long getErrorCount() { return errorCount; }
        public long getRetryCount() { return retryCount; }
        public boolean isInitialized() { return initialized; }
        public boolean isClosed() { return closed; }

        /**
         * 计算发送成功率
         */
        public double getSuccessRate() {
            long total = successCount + errorCount;
            return total > 0 ? (double) successCount / total * 100 : 100.0;
        }

        @Override
        public String toString() {
            return String.format("ProducerStats{成功=%,d, 失败=%,d, 成功率=%.2f%%, 初始化=%s, 关闭=%s}",
                    successCount, errorCount, getSuccessRate(), initialized, closed);
        }
    }
}