package com.ff.filecollector.core;

import com.ff.filecollector.core.config.CollectorConfig;
import com.ff.filecollector.filter.FileFilter;
import com.ff.filecollector.listener.CollectListener;
import com.ff.filecollector.listener.ProgressListener;
import com.ff.filecollector.model.CollectResult;
import com.ff.filecollector.model.FileInfo;
import com.ff.filecollector.util.FileUtils;
import com.ff.filecollector.util.MD5Util;
import org.apache.commons.vfs2.*;
import org.apache.commons.vfs2.impl.StandardFileSystemManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 基于 Apache Commons VFS 的通用文件采集器
 * 支持多种文件协议：file://, ftp://, sftp://, http://, https:// 等
 * 提供递归采集、文件过滤、进度监听等功能
 */
public class VFSFileCollector {

    private static final Logger logger = LogManager.getLogger(VFSFileCollector.class);

    // VFS 文件系统选项（用于配置连接参数、认证信息等）
    private final FileSystemOptions fileSystemOptions;

    // 采集配置（包含最大深度、文件大小限制、递归设置等）
    private CollectorConfig config;

    // 采集监听器列表（用于事件通知）
    private List<CollectListener> listeners;

    // 文件过滤器列表（用于过滤不需要采集的文件）
    private List<FileFilter> filters;

    /**
     * 默认构造函数
     * 使用默认的文件系统选项和采集配置
     */
    public VFSFileCollector() {
        this(new FileSystemOptions(), CollectorConfig.defaultConfig());
    }

    /**
     * 带参构造函数
     * @param fileSystemOptions VFS文件系统选项（认证、超时等配置）
     * @param config 采集器配置
     */
    public VFSFileCollector(FileSystemOptions fileSystemOptions, CollectorConfig config) {
        this.fileSystemOptions = fileSystemOptions;
        this.config = config;
        this.listeners = new ArrayList<>();
        this.filters = new ArrayList<>();
    }

    /**
     * 添加采集监听器
     * @param listener 采集事件监听器
     */
    public void addListener(CollectListener listener) {
        this.listeners.add(listener);
    }

    /**
     * 添加文件过滤器
     * @param filter 文件过滤器
     */
    public void addFilter(FileFilter filter) {
        this.filters.add(filter);
    }

    /**
     * 采集单个路径下的文件
     * @param sourcePath 源路径（支持多种协议：file://, ftp://, sftp:// 等）
     * @return 采集结果（包含文件列表、统计信息、错误信息）
     */
    public CollectResult collectFiles(String sourcePath) {
        long startTime = System.currentTimeMillis();
        CollectResult result = new CollectResult();

        // 使用 try-with-resources 确保文件系统管理器正确关闭
        try (StandardFileSystemManager fsManager = new StandardFileSystemManager()) {
            fsManager.init();

            // 解析源路径（支持多种协议）
            FileObject source = fsManager.resolveFile(sourcePath, fileSystemOptions);

            // 检查路径是否存在
            if (!source.exists()) {
                result.setSuccess(false);
                result.setMessage("源路径不存在: " + sourcePath);
                return result;
            }

            // 通知监听器采集开始
            notifyStarted();

            // 根据文件类型选择处理方式
            if (source.getType() == FileType.FILE) {
                // 单文件处理
                processSingleFile(source, result);
            } else if (source.getType() == FileType.FOLDER) {
                // 目录处理（支持递归）
                processDirectory(source, result, 0);
            }

            // 关闭源文件对象
            source.close();

        } catch (Exception e) {
            logger.error("文件采集失败: {}", sourcePath, e);
            result.setSuccess(false);
            result.setMessage("采集失败: " + e.getMessage());
            result.addError(e.getMessage());
        }

        // 计算耗时并通知完成
        result.setElapsedTime(System.currentTimeMillis() - startTime);
        notifyCompleted(result);

        // 记录采集日志
        logger.info("文件采集完成: 路径={}, 文件数={}, 总大小={}, 耗时={}ms",
                sourcePath, result.getTotalCount(),
                FileUtils.formatFileSize(result.getTotalSize()),
                result.getElapsedTime());

        return result;
    }

    /**
     * 批量采集多个路径
     * @param sourcePaths 源路径列表
     * @return 合并后的采集结果
     */
    public CollectResult collectFiles(List<String> sourcePaths) {
        CollectResult finalResult = new CollectResult();

        // 遍历所有路径并采集
        for (String path : sourcePaths) {
            CollectResult result = collectFiles(path);
            finalResult.merge(result); // 合并结果
        }

        return finalResult;
    }

    /**
     * 处理单个文件
     * @param file 文件对象
     * @param result 采集结果（用于收集文件信息和统计）
     */
    private void processSingleFile(FileObject file, CollectResult result) {
        // 检查文件数量限制
        if (result.getTotalCount() >= config.getMaxCount()) {
            return;
        }

        try {
            // 创建文件信息对象
            FileInfo fileInfo = createFileInfo(file);

            // 应用过滤器检查文件是否可采集
            if (acceptFile(fileInfo)) {
                result.addFile(fileInfo); // 添加到结果集
                notifyFileCollected(fileInfo); // 通知监听器
                logger.debug("采集文件: {}", fileInfo.getPath());
            }
        } catch (Exception e) {
            logger.error("处理文件失败: {}", file.getName().getPath(), e);
            result.addError("处理文件失败: " + file.getName().getPath() + " - " + e.getMessage());
            notifyError(file.getName().getPath(), e);
        }
    }

    /**
     * 递归处理目录
     * @param dir 目录对象
     * @param result 采集结果
     * @param depth 当前递归深度（用于控制最大深度）
     */
    private void processDirectory(FileObject dir, CollectResult result, int depth) {
        // 检查深度限制和文件数量限制
        if (depth > config.getMaxDepth() || result.getTotalCount() >= config.getMaxCount()) {
            return;
        }

        try {
            // 获取目录下的所有子文件/目录
            FileObject[] children = dir.getChildren();

            // 遍历处理每个子项
            for (FileObject child : children) {
                // 检查文件数量限制
                if (result.getTotalCount() >= config.getMaxCount()) {
                    break;
                }

                try {
                    // 根据文件类型选择处理方式
                    if (child.getType() == FileType.FILE) {
                        processSingleFile(child, result);
                    } else if (child.getType() == FileType.FOLDER && config.isRecursive()) {
                        // 递归处理子目录
                        processDirectory(child, result, depth + 1);
                    }
                } finally {
                    // 确保子文件对象被关闭
                    FileUtils.closeQuietly(child);
                }
            }
        } catch (Exception e) {
            logger.error("处理目录失败: {}", dir.getName().getPath(), e);
            result.addError("处理目录失败: " + dir.getName().getPath() + " - " + e.getMessage());
            notifyError(dir.getName().getPath(), e);
        }
    }

    /**
     * 从FileObject创建FileInfo对象
     * @param file VFS文件对象
     * @return 文件信息对象
     */
    private FileInfo createFileInfo(FileObject file) throws FileSystemException {
        FileInfo info = new FileInfo();

        // 设置基础文件信息
        info.setPath(file.getName().getPath());
        info.setName(file.getName().getBaseName());
        info.setParentPath(file.getParent().getName().getPath());
        info.setSize(file.getContent().getSize());
        info.setLastModified(new Date(file.getContent().getLastModifiedTime()));
        info.setDirectory(file.getType() == FileType.FOLDER);
        info.setHidden(file.isHidden());
        info.setCanRead(file.isReadable());
        info.setCanWrite(file.isWriteable());
        info.setProtocol(file.getName().getScheme());

        // 如果需要计算MD5（仅对文件计算，目录跳过）
        if (config.isCalculateMD5() && file.getType() == FileType.FILE) {
            try {
                info.setMd5(MD5Util.calculateMD5(file));
            } catch (Exception e) {
                logger.warn("计算MD5失败: {}", file.getName().getPath(), e);
            }
        }

        return info;
    }

    /**
     * 检查文件是否可被采集（应用所有过滤条件）
     * @param fileInfo 文件信息
     * @return true-可采集, false-被过滤
     */
    private boolean acceptFile(FileInfo fileInfo) {
        // 检查隐藏文件设置
        if (fileInfo.isHidden() && !config.isIncludeHidden()) {
            return false;
        }

        // 检查文件大小范围
        if (fileInfo.getSize() < config.getMinSize() || fileInfo.getSize() > config.getMaxSize()) {
            return false;
        }

        // 应用所有注册的过滤器
        for (FileFilter filter : filters) {
            if (!filter.accept(fileInfo)) {
                return false;
            }
        }

        return true;
    }

    // ========== 监听器通知方法 ==========

    /**
     * 通知采集开始
     */
    private void notifyStarted() {
        listeners.forEach(CollectListener::onStarted);
    }

    /**
     * 通知文件采集完成
     * @param fileInfo 已采集的文件信息
     */
    private void notifyFileCollected(FileInfo fileInfo) {
        listeners.forEach(listener -> listener.onFileCollected(fileInfo));
    }

    /**
     * 通知采集错误
     * @param filePath 文件路径
     * @param e 异常信息
     */
    private void notifyError(String filePath, Exception e) {
        listeners.forEach(listener -> listener.onError(filePath, e));
    }

    /**
     * 通知采集完成
     * getTotalCount() 总文件数
     * getTotalSize()总文件大小
     */
    private void notifyCompleted(CollectResult result) {
        listeners.forEach(listener ->
                listener.onCompleted(result.getTotalCount(), result.getTotalSize()));
    }

    // ========== Getter和Setter ==========

    public CollectorConfig getConfig() {
        return config;
    }

    public void setConfig(CollectorConfig config) {
        this.config = config;
    }
}