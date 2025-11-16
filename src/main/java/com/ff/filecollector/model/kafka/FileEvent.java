package com.ff.filecollector.model.kafka;

import com.ff.filecollector.model.FileInfo;
import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper; // 需要添加这个导入

import java.text.SimpleDateFormat; // 需要添加这个导入
import java.util.Date;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Kafka文件事件消息模型
 *
 * 功能说明：
 * - 封装文件采集过程中产生的事件消息
 * - 用于在Kafka消息队列中传输文件操作事件
 * - 支持JSON序列化和反序列化
 *
 * 使用场景：
 * 1. 文件采集事件通知
 * 2. 分布式系统间文件操作同步
 * 3. 实时文件监控和审计
 *
 * 设计特点：
 * - 事件驱动架构：每个文件操作生成独立事件
 * - 可扩展性：通过metadata字段支持自定义属性
 * - 追踪能力：支持事件关联和链路追踪
 */
@JsonInclude(JsonInclude.Include.NON_NULL) // 序列化时排除null值字段
public class FileEvent {

    // ========== 事件基础信息 ==========

    /**
     * 事件唯一标识符
     * 用途：事件去重、幂等性处理、日志追踪
     * 格式：UUID v4，全局唯一
     */
    private String eventId;

    /**
     * 文件操作类型
     * 用途：区分不同的事件类型（创建、修改、删除等）
     */
    private FileOperation operation;

    /**
     * 事件发生时间戳（毫秒）
     * 用途：事件排序、时效性判断、监控统计
     */
    private long timestamp;

    /**
     * 事件源标识
     * 用途：标识产生事件的采集器或服务
     * 示例："file-collector-01", "web-upload-service"
     */
    private String source;

    /**
     * 关联ID（用于分布式追踪）
     * 用途：关联相关事件，形成完整操作链路
     * 示例：一次批量上传的所有文件共享同一个correlationId
     */
    private String correlationId;

    // ========== 文件信息 ==========

    /**
     * 文件详细信息对象
     * 包含文件的完整元数据（路径、大小、时间等）
     */
    private FileInfo fileInfo;

    /**
     * 文件路径（冗余字段）
     * 用途：便于直接查询和过滤，避免深度解析fileInfo
     */
    private String filePath;

    /**
     * 文件大小（字节）
     * 用途：快速判断文件规模，用于流量控制
     */
    private Long fileSize;

    /**
     * 文件哈希值（MD5/SHA1）
     * 用途：文件去重、完整性校验
     * 可选：大文件可能不计算哈希以提升性能
     */
    private String fileHash;

    // ========== 上下文信息 ==========

    /**
     * 采集器唯一标识
     * 用途：标识具体的采集器实例
     */
    private String collectorId;

    /**
     * 采集会话ID
     * 用途：关联同一次采集任务的所有事件
     */
    private String sessionId;

    /**
     * 扩展元数据（键值对集合）
     * 用途：存储自定义业务数据，支持灵活扩展
     * 示例：用户信息、业务标签、处理优先级等
     */
    private Map<String, Object> metadata;

    // ========== 构造方法 ==========

    /**
     * 默认构造方法
     * 自动生成事件ID和时间戳，初始化元数据集合
     */
    public FileEvent() {
        this.eventId = UUID.randomUUID().toString();
        this.timestamp = System.currentTimeMillis();
        this.metadata = new HashMap<>();
    }

    /**
     * 快捷构造方法
     *
     * @param operation 文件操作类型
     * @param fileInfo 文件信息对象
     *
     * @example
     * // 创建文件发现事件
     * FileEvent event = new FileEvent(FileOperation.FOUND, fileInfo);
     */
    public FileEvent(FileOperation operation, FileInfo fileInfo) {
        this(); // 调用默认构造方法
        this.operation = operation;
        this.fileInfo = fileInfo;
        // 从fileInfo提取常用字段，便于直接访问
        this.filePath = fileInfo != null ? fileInfo.getPath() : null;
        this.fileSize = fileInfo != null ? fileInfo.getSize() : null;
    }

    // ========== Getter和Setter方法 ==========

    /**
     * 获取事件唯一ID
     */
    public String getEventId() {
        return eventId;
    }

    /**
     * 设置事件唯一ID（通常自动生成，手动设置需确保唯一性）
     */
    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    /**
     * 获取文件操作类型
     */
    public FileOperation getOperation() {
        return operation;
    }

    /**
     * 设置文件操作类型
     */
    public void setOperation(FileOperation operation) {
        this.operation = operation;
    }

    /**
     * 获取事件时间戳
     */
    public long getTimestamp() {
        return timestamp;
    }

    /**
     * 设置事件时间戳
     *
     * 🔴 修复：删除重复的 public 修饰符
     * 原错误：public public void setTimestamp(long timestamp)
     */
    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    /**
     * 获取事件源标识
     */
    public String getSource() {
        return source;
    }

    /**
     * 设置事件源标识
     */
    public void setSource(String source) {
        this.source = source;
    }

    /**
     * 获取关联ID
     */
    public String getCorrelationId() {
        return correlationId;
    }

    /**
     * 设置关联ID（用于事件链路追踪）
     */
    public void setCorrelationId(String correlationId) {
        this.correlationId = correlationId;
    }

    /**
     * 获取文件详细信息
     */
    public FileInfo getFileInfo() {
        return fileInfo;
    }

    /**
     * 设置文件详细信息
     */
    public void setFileInfo(FileInfo fileInfo) {
        this.fileInfo = fileInfo;
    }

    /**
     * 获取文件路径（冗余字段，便于直接访问）
     */
    public String getFilePath() {
        return filePath;
    }

    /**
     * 设置文件路径
     */
    public void setFilePath(String filePath) {
        this.filePath = filePath;
    }

    /**
     * 获取文件大小（字节）
     */
    public Long getFileSize() {
        return fileSize;
    }

    /**
     * 设置文件大小
     */
    public void setFileSize(Long fileSize) {
        this.fileSize = fileSize;
    }

    /**
     * 获取文件哈希值
     */
    public String getFileHash() {
        return fileHash;
    }

    /**
     * 设置文件哈希值
     */
    public void setFileHash(String fileHash) {
        this.fileHash = fileHash;
    }

    /**
     * 获取采集器ID
     */
    public String getCollectorId() {
        return collectorId;
    }

    /**
     * 设置采集器ID
     */
    public void setCollectorId(String collectorId) {
        this.collectorId = collectorId;
    }

    /**
     * 获取会话ID
     */
    public String getSessionId() {
        return sessionId;
    }

    /**
     * 设置会话ID
     */
    public void setSessionId(String sessionId) {
        this.sessionId = sessionId;
    }

    /**
     * 获取扩展元数据
     */
    public Map<String, Object> getMetadata() {
        return metadata;
    }

    /**
     * 设置扩展元数据（会替换整个元数据映射）
     */
    public void setMetadata(Map<String, Object> metadata) {
        this.metadata = metadata;
    }

    // ========== 业务方法 ==========

    /**
     * 添加单个元数据键值对
     *
     * @param key 元数据键
     * @param value 元数据值
     *
     * @example
     * // 添加用户信息
     * event.addMetadata("userId", "user123");
     * event.addMetadata("department", "技术部");
     */
    public void addMetadata(String key, Object value) {
        // 延迟初始化：第一次使用时创建HashMap
        if (this.metadata == null) {
            this.metadata = new HashMap<>();
        }
        this.metadata.put(key, value);
    }

    /**
     * 获取格式化的事件时间
     *
     * @return 格式化的时间字符串（yyyy-MM-dd HH:mm:ss）
     */
    public String getFormattedTime() {
        return new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date(timestamp));
    }

    /**
     * 检查是否为重要事件（基于操作类型）
     *
     * @return true-重要事件（如删除、修改），false-普通事件
     */
    public boolean isCriticalEvent() {
        return operation == FileOperation.DELETED || operation == FileOperation.MODIFIED;
    }

    // ========== 序列化方法 ==========

    /**
     * 将对象序列化为JSON字符串
     *
     * @return JSON格式的字符串
     * @throws RuntimeException 序列化失败时抛出
     *
     * @example
     * // 发送到Kafka
     * String json = event.toJson();
     * kafkaProducer.send(topic, json);
     */
    public String toJson() {
        try {
            ObjectMapper mapper = new ObjectMapper();
            // 设置日期格式
            mapper.setDateFormat(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS"));
            return mapper.writeValueAsString(this);
        } catch (Exception e) {
            throw new RuntimeException("序列化FileEvent失败: " + e.getMessage(), e);
        }
    }

    /**
     * 从JSON字符串反序列化为FileEvent对象
     *
     * @param json JSON格式的字符串
     * @return FileEvent对象
     * @throws RuntimeException 反序列化失败时抛出
     *
     * @example
     * // 从Kafka接收消息
     * FileEvent event = FileEvent.fromJson(kafkaMessage);
     * processEvent(event);
     */
    public static FileEvent fromJson(String json) {
        try {
            ObjectMapper mapper = new ObjectMapper();
            return mapper.readValue(json, FileEvent.class);
        } catch (Exception e) {
            throw new RuntimeException("反序列化FileEvent失败: " + e.getMessage(), e);
        }
    }

    // ========== 工具方法 ==========

    /**
     * 生成简短的事件描述（用于日志和调试）
     */
    @Override
    public String toString() {
        return String.format("FileEvent{operation=%s, filePath='%s', timestamp=%d}",
                operation, filePath, timestamp);
    }

    /**
     * 生成详细的事件信息（用于监控和审计）
     */
    public String toDetailString() {
        return String.format(
                "FileEvent[ID=%s, Operation=%s, File=%s, Size=%s, Time=%s]",
                eventId.substring(0, 8), // 只显示前8位ID
                operation,
                filePath,
                fileSize != null ? formatFileSize(fileSize) : "N/A",
                getFormattedTime()
        );
    }

    /**
     * 文件大小格式化工具方法
     */
    private String formatFileSize(long size) {
        if (size < 1024) return size + "B";
        if (size < 1024 * 1024) return String.format("%.1fKB", size / 1024.0);
        if (size < 1024 * 1024 * 1024) return String.format("%.1fMB", size / (1024.0 * 1024.0));
        return String.format("%.1fGB", size / (1024.0 * 1024.0 * 1024.0));
    }
}