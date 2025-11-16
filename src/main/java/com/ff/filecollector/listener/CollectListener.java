package com.ff.filecollector.listener;

import com.ff.filecollector.model.FileInfo;
import com.ff.filecollector.model.CollectionStats;

/**
 * 文件采集监听器接口
 * 定义文件采集过程中的所有事件回调方法
 *
 * 事件触发顺序：
 * 1. onStarted() - 采集开始
 * 2. onDirectoryFound() - 发现目录（可选）
 * 3. onFileFound() - 发现文件
 * 4. onFileCollected()/onFileSkipped() - 文件处理结果
 * 5. onProgressUpdate() - 进度更新
 * 6. onDirectoryProcessed() - 目录处理完成（可选）
 * 7. onCompleted() - 采集完成
 * 8. onStatistics() - 统计信息
 * 9. onError()/onWarning() - 错误和警告（可能在任何时候触发）
 */
public interface CollectListener {

    // ========== 生命周期事件 ==========

    /**
     * 采集任务开始
     * 触发时机：采集器开始工作时第一个调用的事件
     *
     * @example
     * // 使用场景：初始化进度条、记录开始时间、重置计数器
     * public void onStarted() {
     *     this.startTime = System.currentTimeMillis();
     *     this.processedFiles = 0;
     * }
     */
    void onStarted();

    /**
     * 采集任务完成
     * 触发时机：所有文件处理完成后调用
     *
     * @param totalCount 成功采集的文件总数
     * @param totalSize 采集文件的总大小（字节）
     *
     * @example
     * // 使用场景：显示完成信息、保存结果、清理资源
     * public void onCompleted(int totalCount, long totalSize) {
     *     logger.info("采集完成: {}个文件, 总大小: {}", totalCount, totalSize);
     * }
     */
    void onCompleted(int totalCount, long totalSize);

    // ========== 目录处理事件 ==========

    /**
     * 发现新目录
     * 触发时机：进入新目录时调用
     *
     * @param directoryPath 发现的目录路径
     *
     * @example
     * // 使用场景：记录目录结构、更新当前路径显示
     * public void onDirectoryFound(String directoryPath) {
     *     logger.debug("进入目录: {}", directoryPath);
     * }
     */
    void onDirectoryFound(String directoryPath);

    /**
     * 目录处理完成
     * 触发时机：完成一个目录下所有文件的处理后调用
     *
     * @param directoryPath 已处理的目录路径
     * @param fileCount 该目录下处理的文件数量
     *
     * @example
     * // 使用场景：目录级统计、深度控制
     * public void onDirectoryProcessed(String directoryPath, int fileCount) {
     *     logger.debug("目录处理完成: {} ({}个文件)", directoryPath, fileCount);
     * }
     */
    void onDirectoryProcessed(String directoryPath, int fileCount);

    // ========== 文件处理事件 ==========

    /**
     * 发现新文件
     * 触发时机：扫描到新文件时，在采集前调用
     *
     * @param fileInfo 发现的文件信息
     *
     * @example
     * // 使用场景：文件预览、过滤判断、计数
     * public void onFileFound(FileInfo fileInfo) {
     *     totalFoundFiles++;
     *     logger.debug("发现文件: {}", fileInfo.getName());
     * }
     */
    void onFileFound(FileInfo fileInfo);

    /**
     * 文件采集完成
     * 触发时机：文件成功采集后调用
     *
     * @param fileInfo 已成功采集的文件信息
     *
     * @example
     * // 使用场景：成功计数、文件信息记录、进度更新
     * public void onFileCollected(FileInfo fileInfo) {
     *     collectedFiles++;
     *     totalSize += fileInfo.getSize();
     * }
     */
    void onFileCollected(FileInfo fileInfo);

    /**
     * 文件采集跳过
     * 触发时机：文件被过滤器排除或跳过时调用
     *
     * @param fileInfo 被跳过的文件信息
     * @param reason 跳过原因（如：文件大小不符、类型不匹配等）
     *
     * @example
     * // 使用场景：跳过记录、过滤统计、调试信息
     * public void onFileSkipped(FileInfo fileInfo, String reason) {
     *     skippedFiles++;
     *     logger.debug("跳过文件: {} - 原因: {}", fileInfo.getName(), reason);
     * }
     */
    void onFileSkipped(FileInfo fileInfo, String reason);

    // ========== 进度更新事件 ==========

    /**
     * 进度更新
     * 触发时机：定期或在关键节点调用，用于更新进度显示
     *
     * @param currentCount 当前已采集的文件数量
     * @param totalCount 预估总文件数（-1表示未知）
     * @param currentSize 当前已采集的文件总大小（字节）
     *
     * @example
     * // 使用场景：进度条更新、速度计算、预计完成时间
     * public void onProgressUpdate(int currentCount, int totalCount, long currentSize) {
     *     double progress = totalCount > 0 ? (currentCount * 100.0 / totalCount) : 0;
     *     progressBar.setValue((int) progress);
     * }
     */
    void onProgressUpdate(int currentCount, int totalCount, long currentSize);

    // ========== 错误处理事件 ==========

    /**
     * 采集过程中发生错误
     * 触发时机：处理文件或目录时发生异常
     *
     * @param filePath 出错的文件或目录路径
     * @param e 异常信息
     *
     * @example
     * // 使用场景：错误日志、错误统计、用户通知
     * public void onError(String filePath, Exception e) {
     *     errorCount++;
     *     logger.error("处理失败: {}", filePath, e);
     * }
     */
    void onError(String filePath, Exception e);

    /**
     * 采集警告（非致命错误）
     * 触发时机：遇到可恢复的问题或非关键错误时
     *
     * @param filePath 相关文件路径
     * @param warning 警告信息
     *
     * @example
     * // 使用场景：警告日志、用户提示、质量评估
     * public void onWarning(String filePath, String warning) {
     *     logger.warn("文件警告: {} - {}", filePath, warning);
     * }
     */
    void onWarning(String filePath, String warning);

    // ========== 统计信息事件 ==========

    /**
     * 采集统计信息
     * 触发时机：采集完成后，提供详细的统计信息
     *
     * @param stats 采集统计信息对象
     *
     * @example
     * // 使用场景：详细报告、性能分析、数据持久化
     * public void onStatistics(CollectionStats stats) {
     *     saveToDatabase(stats);
     *     generateReport(stats);
     * }
     */
    void onStatistics(CollectionStats stats);
}