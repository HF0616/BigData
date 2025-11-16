package com.ff.filecollector.listener.kafka;

import com.ff.filecollector.core.kafka.KafkaFileEventProducer;
import com.ff.filecollector.listener.CollectListener;
import com.ff.filecollector.model.CollectionStats;
import com.ff.filecollector.model.FileInfo;
import com.ff.filecollector.model.kafka.FileEvent;
import com.ff.filecollector.model.kafka.FileOperation;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Kafka采集监听器实现
 *
 * 功能说明：
 * - 实现CollectListener接口，将文件采集事件发送到Kafka消息队列
 * - 支持采集全生命周期事件（开始、文件处理、错误、完成）
 * - 提供事件统计和健康状态监控
 *
 * 设计特点：
 * - 异步非阻塞：事件发送不阻塞采集流程
 * - 容错处理：单事件失败不影响整体流程
 * - 统计监控：实时统计事件发送成功率
 * - 资源管理：支持优雅关闭和资源清理
 *
 * 使用场景：
 * 1. 实时文件监控系统
 * 2. 分布式采集集群事件同步
 * 3. 审计和合规性记录
 * 4. 实时数据分析管道
 */
public class KafkaCollectListener implements CollectListener {

    /**
     * 日志记录器
     */
    private static final Logger logger = LogManager.getLogger(KafkaCollectListener.class);

    /**
     * Kafka事件生产者
     * 负责将FileEvent对象序列化并发送到Kafka
     */
    private final KafkaFileEventProducer kafkaProducer;

    /**
     * 采集器唯一标识
     * 用于区分不同采集器实例产生的事件
     */
    private final String collectorId;

    /**
     * 监听器启用状态
     * 当Kafka生产者不可用时自动禁用，避免异常
     */
    private final boolean enabled;

    // ========== 事件统计计数器 ==========

    /**
     * 成功发送的事件数量
     * 使用AtomicLong保证线程安全
     */
    private final AtomicLong eventsSent = new AtomicLong(0);

    /**
     * 发送失败的事件数量
     * 用于监控发送成功率和系统健康度
     */
    private final AtomicLong eventsFailed = new AtomicLong(0);

    /**
     * 构造函数
     *
     * @param kafkaProducer Kafka事件生产者实例
     * @param collectorId 采集器唯一标识
     *
     * @example
     * // 创建Kafka监听器
     * KafkaFileEventProducer producer = new KafkaFileEventProducer("kafka:9092");
     * KafkaCollectListener listener = new KafkaCollectListener(producer, "collector-01");
     * collector.addListener(listener);
     */
    public KafkaCollectListener(KafkaFileEventProducer kafkaProducer, String collectorId) {
        this.kafkaProducer = kafkaProducer;
        this.collectorId = collectorId;

        // 检查Kafka生产者是否健康，决定是否启用监听器
        this.enabled = kafkaProducer != null && kafkaProducer.isHealthy();

        if (enabled) {
            logger.info("Kafka采集监听器已启用，采集器ID: {}", collectorId);
        } else {
            logger.warn("Kafka采集监听器未启用 - Kafka生产者不可用或为空");
        }
    }

    /**
     * 采集开始事件处理
     * 触发时机：文件采集任务开始时
     *
     * 事件内容：
     * - 采集器标识
     * - 开始时间戳
     * - 事件类型标记
     */
    @Override
    public void onStarted() {
        // 检查监听器是否启用
        if (!enabled) return;

        // 构建事件元数据
        Map<String, Object> metadata = new HashMap<>();
        metadata.put("collectorId", collectorId);
        metadata.put("eventType", "COLLECTION_STARTED");
        metadata.put("timestamp", System.currentTimeMillis());

        try {
            // 创建采集开始事件
            FileEvent startEvent = new FileEvent();
            startEvent.setOperation(FileOperation.SCANNED);
            startEvent.setSource("file-collector");
            startEvent.setCollectorId(collectorId);
            startEvent.setMetadata(metadata);
            startEvent.addMetadata("message", "文件采集开始");

            // 发送到Kafka
            kafkaProducer.sendEvent(startEvent);
            logger.debug("采集开始事件已发送到Kafka");

        } catch (Exception e) {
            // 开始事件发送失败不影响采集流程，记录警告日志
            logger.warn("发送采集开始事件失败", e);
        }
    }


    @Override
    public void onDirectoryFound(String directoryPath) {

    }

    @Override
    public void onDirectoryProcessed(String directoryPath, int fileCount) {

    }

    /**
     * 文件发现事件处理
     * 触发时机：扫描到新文件时
     *
     * 设计说明：
     * - 默认不发送发现事件，避免产生过多噪声消息
     * - 可通过配置开启，用于实时文件监控场景
     *
     * @param fileInfo 发现的文件信息
     */
    @Override
    public void onFileFound(FileInfo fileInfo) {
        // 文件发现事件，通常不发送到Kafka，避免噪声
        // 可根据需要开启

        // 如需开启发现事件，取消注释以下代码：
        /*
        if (!enabled) return;

        try {
            Map<String, Object> metadata = new HashMap<>();
            metadata.put("collectorId", collectorId);
            metadata.put("eventType", "FILE_FOUND");
            metadata.put("fileSize", fileInfo.getSize());

            kafkaProducer.sendFileEvent(FileOperation.FOUND, fileInfo, metadata);
            logger.trace("文件发现事件已发送: {}", fileInfo.getPath());

        } catch (Exception e) {
            logger.debug("发送文件发现事件失败: {}", fileInfo.getPath(), e);
        }
        */
    }

    /**
     * 文件采集完成事件处理
     * 触发时机：单个文件成功采集后
     *
     * 这是最核心的事件类型，包含：
     * - 文件基本信息（路径、大小、类型）
     * - 采集上下文（采集器、会话信息）
     * - 业务元数据（文件类型、协议等）
     *
     * @param fileInfo 已采集的文件信息
     */
    @Override
    public void onFileCollected(FileInfo fileInfo) {
        // 检查监听器状态
        if (!enabled) return;

        try {
            // 构建事件元数据
            Map<String, Object> metadata = new HashMap<>();
            metadata.put("collectorId", collectorId);
            metadata.put("fileType", fileInfo.isDirectory() ? "DIRECTORY" : "FILE");
            metadata.put("protocol", fileInfo.getProtocol());
            metadata.put("eventType", "FILE_COLLECTED");
            metadata.put("collectionTime", System.currentTimeMillis());

            // 发送文件扫描事件到Kafka
            kafkaProducer.sendFileEvent(FileOperation.SCANNED, fileInfo, metadata);

            // 更新统计计数器（线程安全）
            eventsSent.incrementAndGet();

            logger.debug("文件扫描事件已发送: {}", fileInfo.getPath());

        } catch (Exception e) {
            // 事件发送失败，更新失败计数器
            eventsFailed.incrementAndGet();
            logger.error("发送文件扫描事件失败: {}", fileInfo.getPath(), e);
        }
    }

    @Override
    public void onFileSkipped(FileInfo fileInfo, String reason) {

    }

    @Override
    public void onProgressUpdate(int currentCount, int totalCount, long currentSize) {

    }

    /**
     * 采集错误事件处理
     * 触发时机：文件采集过程中发生错误时
     *
     * 错误事件包含：
     * - 错误文件路径
     * - 异常信息
     * - 错误类型分类
     *
     * @param filePath 出错的文件路径
     * @param e 发生的异常
     */
    @Override
    public void onError(String filePath, Exception e) {
        if (!enabled) return;

        try {
            // 构建错误事件元数据
            Map<String, Object> metadata = new HashMap<>();
            metadata.put("collectorId", collectorId);
            metadata.put("errorMessage", e.getMessage());
            metadata.put("errorType", e.getClass().getSimpleName());
            metadata.put("eventType", "COLLECTION_ERROR");
            metadata.put("errorTime", System.currentTimeMillis());

            // 创建错误事件
            FileEvent errorEvent = new FileEvent();
            errorEvent.setOperation(FileOperation.SCANNED);
            errorEvent.setSource("file-collector");
            errorEvent.setCollectorId(collectorId);
            errorEvent.setFilePath(filePath);
            errorEvent.setMetadata(metadata);

            // 发送错误事件
            kafkaProducer.sendEvent(errorEvent);
            logger.debug("采集错误事件已发送: {}", filePath);

        } catch (Exception ex) {
            // 错误事件发送失败，记录错误但不影响主流程
            logger.error("发送错误事件失败", ex);
        }
    }

    @Override
    public void onWarning(String filePath, String warning) {

    }

    @Override
    public void onStatistics(CollectionStats stats) {

    }

    /**
     * 采集完成事件处理
     * 触发时机：所有文件采集完成后
     *
     * 完成事件包含完整的统计信息：
     * - 采集文件总数和总大小
     * - 事件发送统计（成功/失败数量）
     * - 采集耗时和性能指标
     *
     * @param totalCount 采集的文件总数
     * @param totalSize 采集文件的总大小（字节）
     */
    @Override
    public void onCompleted(int totalCount, long totalSize) {
        if (!enabled) return;

        // 构建完成事件元数据
        Map<String, Object> metadata = new HashMap<>();
        metadata.put("collectorId", collectorId);
        metadata.put("totalFiles", totalCount);
        metadata.put("totalSize", totalSize);
        metadata.put("eventsSent", eventsSent.get());
        metadata.put("eventsFailed", eventsFailed.get());
        metadata.put("eventType", "COLLECTION_COMPLETED");
        metadata.put("completionTime", System.currentTimeMillis());

        // 计算成功率
        long totalEvents = eventsSent.get() + eventsFailed.get();
        double successRate = totalEvents > 0 ?
                (double) eventsSent.get() / totalEvents * 100 : 100.0;
        metadata.put("successRate", successRate);

        try {
            // 创建采集完成事件
            FileEvent completeEvent = new FileEvent();
            completeEvent.setOperation(FileOperation.SCANNED);
            completeEvent.setSource("file-collector");
            completeEvent.setCollectorId(collectorId);
            completeEvent.setMetadata(metadata);
            completeEvent.addMetadata("message",
                    String.format("文件采集完成，共处理%d个文件，总大小%s",
                            totalCount, formatFileSize(totalSize)));

            // 发送完成事件
            kafkaProducer.sendEvent(completeEvent);
            logger.debug("采集完成事件已发送到Kafka");

        } catch (Exception e) {
            // 完成事件发送失败，记录警告
            logger.warn("发送采集完成事件失败", e);
        }

        // 刷新Kafka生产者，确保所有消息发送完成
        // 重要：在批量操作后调用，避免消息丢失
        kafkaProducer.flush();

        // 输出统计信息
        logger.info("Kafka监听器统计: 发送事件={}, 失败事件={}, 成功率={:.2f}%",
                eventsSent.get(), eventsFailed.get(), successRate);
    }

    /**
     * 关闭监听器，释放资源
     * 触发时机：应用程序关闭或采集器销毁时
     *
     * 重要：确保在应用程序退出前调用，避免资源泄漏
     */
    public void close() {
        if (kafkaProducer != null) {
            try {
                kafkaProducer.close();
                logger.info("Kafka生产者已关闭");
            } catch (Exception e) {
                logger.error("关闭Kafka生产者时发生错误", e);
            }
        }
        logger.info("Kafka采集监听器已关闭");
    }

    /**
     * 获取监听器统计信息
     * 用于监控和性能分析
     *
     * @return 包含事件统计信息的对象
     */
    public KafkaListenerStats getStats() {
        return new KafkaListenerStats(eventsSent.get(), eventsFailed.get(), enabled);
    }

    /**
     * 文件大小格式化工具方法
     *
     * @param size 文件大小（字节）
     * @return 格式化后的文件大小字符串
     */
    private String formatFileSize(long size) {
        if (size < 1024) return size + "B";
        if (size < 1024 * 1024) return String.format("%.1fKB", size / 1024.0);
        if (size < 1024 * 1024 * 1024) return String.format("%.1fMB", size / (1024.0 * 1024.0));
        return String.format("%.1fGB", size / (1024.0 * 1024.0 * 1024.0));
    }

    // ========== 统计信息内部类 ==========

    /**
     * Kafka监听器统计信息封装类
     * 用于收集和展示监听器的运行状态
     */
    public static class KafkaListenerStats {
        private final long eventsSent;
        private final long eventsFailed;
        private final boolean enabled;

        /**
         * 构造函数
         *
         * @param eventsSent 成功发送的事件数
         * @param eventsFailed 发送失败的事件数
         * @param enabled 监听器启用状态
         */
        public KafkaListenerStats(long eventsSent, long eventsFailed, boolean enabled) {
            this.eventsSent = eventsSent;
            this.eventsFailed = eventsFailed;
            this.enabled = enabled;
        }

        // ========== Getter方法 ==========

        public long getEventsSent() { return eventsSent; }
        public long getEventsFailed() { return eventsFailed; }
        public boolean isEnabled() { return enabled; }

        /**
         * 计算事件发送成功率
         *
         * @return 成功率百分比（0.0 - 100.0）
         */
        public double getSuccessRate() {
            long total = eventsSent + eventsFailed;
            return total > 0 ? (double) eventsSent / total * 100 : 100.0;
        }

        /**
         * 生成格式化的统计信息字符串
         *
         * @return 格式化的统计信息
         */
        @Override
        public String toString() {
            return String.format(
                    "KafkaListenerStats{发送=%,d, 失败=%,d, 成功率=%.2f%%, 启用=%s}",
                    eventsSent, eventsFailed, getSuccessRate(), enabled
            );
        }
    }
}