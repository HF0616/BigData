//package com.ff.filecollector.core;
//
//import com.ff.filecollector.listener.CollectListener;
//import com.ff.filecollector.model.FileInfo;
//
//import java.util.concurrent.ExecutorService;
//import java.util.concurrent.Executors;
//import java.util.concurrent.atomic.AtomicInteger;
//
///**
// * 批量文件处理器
// *
// * 功能说明：
// * - 提供多线程批量文件处理能力
// * - 集成文件采集和内容处理流程
// * - 支持并发控制、进度监控和错误处理
// *
// * 设计模式：
// * - 监听器模式：通过CollectListener监听文件采集事件
// * - 策略模式：FileProcessor接口定义处理逻辑
// * - 线程池模式：ExecutorService管理并发任务
// *
// * 使用场景：
// * 1. 批量文件内容分析（文本分析、数据提取）
// * 2. 文件格式转换（编码转换、格式标准化）
// * 3. 批量文件上传/下载处理
// * 4. 分布式文件处理任务
// */
//public class BatchFileProcessor {
//
//    /**
//     * 文件处理器接口
//     * 定义单个文件的处理逻辑，由调用方实现具体业务
//     */
//    public interface FileProcessor {
//        /**
//         * 处理单个文件
//         *
//         * @param fileInfo 文件元数据信息（路径、大小、时间等）
//         * @param content 文件内容（文本内容或二进制数据）
//         * @throws Exception 处理过程中可能抛出的异常
//         *
//         * @example
//         * // 示例：文本文件关键词提取
//         * public void process(FileInfo fileInfo, String content) {
//         *     if (content.contains("关键字")) {
//         *         saveToDatabase(fileInfo, extractKeywords(content));
//         *     }
//         * }
//         */
//        void process(FileInfo fileInfo, String content) throws Exception;
//    }
//
//    /**
//     * 单线程处理文件（简化版）
//     *
//     * @param collector 文件采集器实例
//     * @param sourcePath 源文件路径（支持多种协议）
//     * @param processor 文件处理器实现
//     *
//     * @example
//     * // 使用示例
//     * VFSFileCollector collector = new VFSFileCollector();
//     * BatchFileProcessor.processFiles(collector, "/path/to/files",
//     *     (fileInfo, content) -> {
//     *         System.out.println("处理文件: " + fileInfo.getName());
//     *     }
//     * );
//     */
//    public static void processFiles(VFSFileCollector collector,
//                                    String sourcePath,
//                                    FileProcessor processor) {
//        // 默认使用单线程处理
//        processFiles(collector, sourcePath, processor, 1);
//    }
//
//    /**
//     * 多线程批量处理文件（完整版）
//     *
//     * @param collector 文件采集器实例（需配置好过滤器和监听器）
//     * @param sourcePath 源路径（支持file://, ftp://, http://等协议）
//     * @param processor 文件处理器接口实现
//     * @param threadCount 并发线程数（建议根据CPU核心数和IO性能调整）
//     *
//     * @throws IllegalArgumentException 如果threadCount <= 0
//     *
//     * @example
//     * // 使用示例：4线程并发处理
//     * processFiles(collector, "file:///data/files", new FileProcessor() {
//     *     @Override
//     *     public void process(FileInfo fileInfo, String content) {
//     *         // 业务处理逻辑
//     *         if (fileInfo.getName().endsWith(".txt")) {
//     *             processTextFile(content);
//     *         }
//     *     }
//     * }, 4);
//     */
//    public static void processFiles(VFSFileCollector collector,
//                                    String sourcePath,
//                                    FileProcessor processor,
//                                    int threadCount) {
//
//        // 参数验证
//        if (threadCount <= 0) {
//            throw new IllegalArgumentException("线程数必须大于0");
//        }
//        if (collector == null || processor == null || sourcePath == null) {
//            throw new IllegalArgumentException("参数不能为null");
//        }
//
//        // 创建固定大小的线程池
//        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
//
//        // 线程安全的计数器
//        AtomicInteger processedCount = new AtomicInteger(0);  // 成功处理计数
//        AtomicInteger errorCount = new AtomicInteger(0);      // 处理失败计数
//
//        // 注册采集监听器，在文件采集过程中触发处理任务
//        collector.addListener(new CollectListener() {
//
//            /**
//             * 文件发现回调（空实现，可根据需要扩展）
//             * 触发时机：扫描到新文件时
//             */
//            @Override
//            public void onFileFound(FileInfo fileInfo) {
//                // 可在此处添加预处理逻辑，如：
//                // - 文件类型检查
//                // - 大小限制验证
//                // - 优先级排序
//            }
//
//            /**
//             * 文件采集完成回调（核心处理逻辑）
//             * 触发时机：文件元数据采集完成后，立即提交处理任务
//             *
//             * 设计特点：
//             * - 异步处理：不阻塞采集流程
//             * - 错误隔离：单个文件处理失败不影响其他文件
//             * - 资源控制：通过线程池限制并发数量
//             */
//            @Override
//            public void onFileCollected(FileInfo fileInfo) {
//                // 提交文件处理任务到线程池
//                executor.submit(() -> {
//                    try {
//                        // 步骤1：读取文件内容
//                        String content = collector.readFileContent(fileInfo.getPath());
//
//                        // 步骤2：执行业务处理逻辑
//                        processor.process(fileInfo, content);
//
//                        // 步骤3：更新成功计数器
//                        processedCount.incrementAndGet();
//
//                        // 可在此添加处理成功日志
//                        System.out.println("处理成功: " + fileInfo.getName());
//
//                    } catch (Exception e) {
//                        // 错误处理：更新失败计数器并记录日志
//                        errorCount.incrementAndGet();
//                        System.err.println("处理文件失败: " + fileInfo.getPath());
//                        e.printStackTrace();
//
//                        // 可扩展：错误重试机制
//                        // retryProcessing(fileInfo, processor, 3); // 最大重试3次
//                    }
//                });
//            }
//
//            /**
//             * 采集错误回调
//             * 触发时机：文件采集过程中发生错误时
//             */
//            @Override
//            public void onError(String filePath, Exception e) {
//                // 记录采集阶段错误（与处理阶段错误分开统计）
//                System.err.println("采集错误: " + filePath + " - " + e.getMessage());
//
//                // 可扩展：错误恢复策略
//                // - 跳过错误文件继续采集
//                // - 记录错误信息用于后续重试
//            }
//
//            /**
//             * 采集完成回调（资源清理和结果汇总）
//             * 触发时机：所有文件采集完成后
//             *
//             * 重要说明：
//             * - executor.shutdown()：停止接收新任务，等待已提交任务完成
//             * - 不是executor.shutdownNow()：不会强制中断正在执行的任务
//             */
//            @Override
//            public void onComplete(int totalCount, long totalSize) {
//                // 关闭线程池（优雅关闭，等待任务完成）
//                executor.shutdown();
//
//                // 输出处理结果统计
//                System.out.println("=== 批量处理完成 ===");
//                System.out.println("文件总数: " + totalCount);
//                System.out.println("成功处理: " + processedCount.get());
//                System.out.println("处理失败: " + errorCount.get());
//                System.out.println("成功率: " +
//                        String.format("%.2f%%", processedCount.get() * 100.0 / totalCount));
//
//                // 可扩展：结果持久化
//                // saveProcessingResult(processedCount.get(), errorCount.get());
//            }
//
//            // ========== 其他监听器方法（可根据需要实现） ==========
//
//            @Override
//            public void onStarted() {
//                System.out.println("开始批量文件处理...");
//            }
//
//            @Override
//            public void onProgressUpdate(int currentCount, int totalCount, long currentSize) {
//                // 进度更新回调（可用于显示进度条）
//                double progress = totalCount > 0 ? (currentCount * 100.0 / totalCount) : 0;
//                System.out.printf("处理进度: %.1f%% (%d/%d)%n", progress, currentCount, totalCount);
//            }
//        });
//
//        // 启动文件采集流程（会触发上述监听器回调）
//        collector.collectFiles(sourcePath);
//    }
//
//    // ========== 扩展方法 ==========
//
//    /**
//     * 带重试机制的文件处理（扩展功能）
//     */
//    private static void retryProcessing(FileInfo fileInfo, FileProcessor processor, int maxRetries) {
//        for (int attempt = 1; attempt <= maxRetries; attempt++) {
//            try {
//                // 模拟重试延迟（指数退避）
//                Thread.sleep(1000 * attempt);
//
//                // 重新尝试处理
//                processor.process(fileInfo, "重试获取内容"); // 实际需要重新读取内容
//                System.out.println("重试成功: " + fileInfo.getName() + " (第" + attempt + "次)");
//                return;
//
//            } catch (Exception e) {
//                System.err.println("重试失败[" + attempt + "/" + maxRetries + "]: " + fileInfo.getName());
//                if (attempt == maxRetries) {
//                    System.err.println("达到最大重试次数，放弃处理: " + fileInfo.getName());
//                }
//            }
//        }
//    }
//}