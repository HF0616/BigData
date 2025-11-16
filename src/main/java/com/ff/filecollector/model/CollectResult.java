package com.ff.filecollector.model;

import java.util.ArrayList;
import java.util.List;

/**
 * 文件采集结果封装类
 *
 * 功能说明：
 * - 封装单次文件采集任务的所有结果信息
 * - 提供结果合并功能，支持批量采集的汇总统计
 * - 记录成功/失败状态、错误信息、性能指标等
 *
 * 使用场景：
 * 1. 单路径采集结果返回
 * 2. 多路径批量采集结果汇总
 * 3. 采集任务执行状态监控
 * 4. 错误分析和性能统计
 */
public class CollectResult {

    // ========== 基础状态信息 ==========

    /**
     * 采集任务是否成功完成
     * true: 所有文件正常采集或部分成功但无致命错误
     * false: 采集过程中发生严重错误导致任务失败
     */
    private boolean success;

    /**
     * 采集结果描述信息
     * 成功时：描述采集概况
     * 失败时：描述错误原因
     */
    private String message;

    // ========== 统计信息 ==========

    /**
     * 成功采集的文件总数
     * 注意：仅统计通过所有过滤器的文件
     */
    private int totalCount;

    /**
     * 采集文件的总大小（字节）
     * 用于性能分析和存储规划
     */
    private long totalSize;

    /**
     * 采集任务总耗时（毫秒）
     * 用于性能监控和优化分析
     */
    private long elapsedTime;

    // ========== 数据集合 ==========

    /**
     * 成功采集的文件信息列表
     * 每个FileInfo包含文件的详细元数据
     */
    private List<FileInfo> files;

    /**
     * 采集过程中遇到的错误信息列表
     * 记录文件级错误，不包含系统级异常
     */
    private List<String> errors;

    // ========== 构造函数 ==========

    /**
     * 默认构造函数
     * 初始化空的结果集合，默认状态为成功
     */
    public CollectResult() {
        this.files = new ArrayList<>();
        this.errors = new ArrayList<>();
        this.success = true; // 默认成功，遇到错误时设置为false
    }

    // ========== Getter和Setter方法 ==========

    /**
     * 获取采集成功状态
     * @return true-采集成功，false-采集失败
     */
    public boolean isSuccess() {
        return success;
    }

    /**
     * 设置采集成功状态
     * @param success 采集状态
     */
    public void setSuccess(boolean success) {
        this.success = success;
    }

    /**
     * 获取结果描述信息
     * @return 描述信息字符串
     */
    public String getMessage() {
        return message;
    }

    /**
     * 设置结果描述信息
     * @param message 描述信息
     */
    public void setMessage(String message) {
        this.message = message;
    }

    /**
     * 获取成功采集的文件数量
     * @return 文件数量
     */
    public int getTotalCount() {
        return totalCount;
    }

    /**
     * 设置文件数量（通常由addFile方法自动维护）
     * @param totalCount 文件数量
     */
    public void setTotalCount(int totalCount) {
        this.totalCount = totalCount;
    }

    /**
     * 获取采集文件的总大小
     * @return 总大小（字节）
     */
    public long getTotalSize() {
        return totalSize;
    }

    /**
     * 设置总文件大小（通常由addFile方法自动维护）
     * @param totalSize 总大小（字节）
     */
    public void setTotalSize(long totalSize) {
        this.totalSize = totalSize;
    }

    /**
     * 获取采集的文件列表
     * @return 文件信息列表（不可修改）
     */
    public List<FileInfo> getFiles() {
        return files;
    }

    /**
     * 设置文件列表（批量设置时使用）
     * @param files 文件信息列表
     */
    public void setFiles(List<FileInfo> files) {
        this.files = files;
    }

    /**
     * 获取采集耗时
     * @return 耗时（毫秒）
     */
    public long getElapsedTime() {
        return elapsedTime;
    }

    /**
     * 设置采集耗时
     * @param elapsedTime 耗时（毫秒）
     */
    public void setElapsedTime(long elapsedTime) {
        this.elapsedTime = elapsedTime;
    }

    /**
     * 获取错误信息列表
     * @return 错误信息列表（不可修改）
     */
    public List<String> getErrors() {
        return errors;
    }

    /**
     * 设置错误信息列表（批量设置时使用）
     * @param errors 错误信息列表
     */
    public void setErrors(List<String> errors) {
        this.errors = errors;
    }

    // ========== 业务操作方法 ==========

    /**
     * 添加成功采集的文件
     * 自动更新文件计数和总大小统计
     *
     * @param file 成功采集的文件信息对象
     *
     * @example
     * // 使用示例
     * FileInfo file = new FileInfo();
     * file.setSize(1024); // 1KB
     * result.addFile(file); // totalCount+1, totalSize+1024
     */
    public void addFile(FileInfo file) {
        // 添加文件到结果列表
        this.files.add(file);

        // 更新统计信息
        this.totalCount++;
        this.totalSize += file.getSize();
    }

    /**
     * 添加错误信息
     * 自动将成功状态设置为false
     *
     * @param error 错误描述信息
     *
     * @example
     * // 使用示例
     * result.addError("文件读取失败: /path/to/file.txt");
     * result.isSuccess(); // 返回false
     */
    public void addError(String error) {
        // 添加错误信息
        this.errors.add(error);

        // 遇到错误，标记为失败状态
        this.success = false;
    }

    /**
     * 合并另一个采集结果
     * 用于批量采集时汇总多个路径的结果
     *
     * @param other 另一个采集结果对象
     *
     * @example
     * // 使用示例：批量采集多个路径
     * CollectResult finalResult = new CollectResult();
     * for (String path : paths) {
     *     CollectResult singleResult = collector.collectFiles(path);
     *     finalResult.merge(singleResult);
     * }
     */
    public void merge(CollectResult other) {
        // 合并文件列表
        this.files.addAll(other.getFiles());

        // 合并统计信息
        this.totalCount += other.getTotalCount();
        this.totalSize += other.getTotalSize();

        // 合并错误信息
        this.errors.addAll(other.getErrors());

        // 如果被合并的结果有错误，当前结果也标记为有错误
        if (!other.isSuccess()) {
            this.success = false;
        }
    }

    // ========== 工具方法 ==========

    /**
     * 获取格式化的采集耗时
     * @return 人性化的时间格式（如： "2.5秒", "1分30秒"）
     */
    public String getFormattedElapsedTime() {
        if (elapsedTime < 1000) {
            return elapsedTime + "毫秒";
        } else if (elapsedTime < 60000) {
            return String.format("%.1f秒", elapsedTime / 1000.0);
        } else {
            long minutes = elapsedTime / 60000;
            long seconds = (elapsedTime % 60000) / 1000;
            return String.format("%d分%d秒", minutes, seconds);
        }
    }

    /**
     * 获取格式化的文件总大小
     * @return 人性化的大小格式（如： "1.5 MB", "2.3 GB"）
     */
    public String getFormattedTotalSize() {
        return formatFileSize(totalSize);
    }

    /**
     * 获取采集成功率
     * @return 成功率百分比（0-100），如果没有文件返回0
     */
    public double getSuccessRate() {
        if (totalCount == 0) return 0.0;
        int errorCount = errors.size();
        return ((totalCount - errorCount) * 100.0) / totalCount;
    }

    /**
     * 判断是否为空结果（没有采集到任何文件）
     * @return true-空结果，false-有采集结果
     */
    public boolean isEmpty() {
        return totalCount == 0 && errors.isEmpty();
    }

    /**
     * 生成结果摘要信息
     * @return 格式化的摘要字符串
     */
    public String getSummary() {
        return String.format(
                "采集结果: %s, 文件数: %d, 总大小: %s, 耗时: %s, 错误数: %d",
                success ? "成功" : "部分成功",
                totalCount,
                getFormattedTotalSize(),
                getFormattedElapsedTime(),
                errors.size()
        );
    }

    /**
     * 文件大小格式化工具方法
     * @param size 文件大小（字节）
     * @return 格式化后的字符串
     */
    private String formatFileSize(long size) {
        if (size < 1024) {
            return size + " B";
        } else if (size < 1024 * 1024) {
            return String.format("%.1f KB", size / 1024.0);
        } else if (size < 1024 * 1024 * 1024) {
            return String.format("%.1f MB", size / (1024.0 * 1024.0));
        } else {
            return String.format("%.1f GB", size / (1024.0 * 1024.0 * 1024.0));
        }
    }

    @Override
    public String toString() {
        return getSummary();
    }
}