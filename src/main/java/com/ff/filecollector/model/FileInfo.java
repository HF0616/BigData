package com.ff.filecollector.model;

import java.util.Date;
import java.util.HashMap;
import java.util.Map;

/**
 * 文件信息实体类
 * 用于封装文件系统或网络文件的基本信息和元数据
 */
public class FileInfo {
    // 基础路径信息
    private String path;           // 文件完整路径
    private String name;          // 文件名（含扩展名）
    private String parentPath;    // 父目录路径

    // 文件属性信息
    private long size;            // 文件大小（字节）
    private Date lastModified;    // 最后修改时间
    private Date createdTime;     // 创建时间

    // 文件权限和类型标志
    private boolean isDirectory;  // 是否为目录
    private boolean isHidden;     // 是否为隐藏文件
    private boolean canRead;      // 是否可读
    private boolean isCanWrite;   // 是否可写

    // 协议和校验信息
    private String protocol;      // 文件协议（file://, http://, ftp://等）
    private String md5;           // 文件MD5校验值（用于文件去重和验证）

    // 扩展属性存储（用于存储自定义元数据）
    private Map<String, Object> attributes;

    /**
     * 默认构造函数
     * 初始化属性映射表
     */
    public FileInfo() {
        this.attributes = new HashMap<>();
    }

    // ========== Getter和Setter方法 ==========

    /**
     * 获取文件完整路径
     * @return 文件路径字符串
     */
    public String getPath() { return path; }

    /**
     * 设置文件完整路径
     * @param path 文件路径
     */
    public void setPath(String path) { this.path = path; }

    /**
     * 获取文件名（包含扩展名）
     * @return 文件名
     */
    public String getName() { return name; }

    /**
     * 设置文件名
     * @param name 文件名
     */
    public void setName(String name) { this.name = name; }

    /**
     * 获取父目录路径
     * @return 父目录路径
     */
    public String getParentPath() { return parentPath; }

    /**
     * 设置父目录路径
     * @param parentPath 父目录路径
     */
    public void setParentPath(String parentPath) { this.parentPath = parentPath; }

    /**
     * 获取文件大小（字节）
     * @return 文件大小
     */
    public long getSize() { return size; }

    /**
     * 设置文件大小
     * @param size 文件大小（字节）
     */
    public void setSize(long size) { this.size = size; }

    /**
     * 获取最后修改时间
     * @return 最后修改时间
     */
    public Date getLastModified() { return lastModified; }

    /**
     * 设置最后修改时间
     * @param lastModified 最后修改时间
     */
    public void setLastModified(Date lastModified) { this.lastModified = lastModified; }

    /**
     * 获取文件创建时间
     * @return 创建时间
     */
    public Date getCreatedTime() { return createdTime; }

    /**
     * 设置文件创建时间
     * @param createdTime 创建时间
     */
    public void setCreatedTime(Date createdTime) { this.createdTime = createdTime; }

    /**
     * 判断是否为目录
     * @return true-目录, false-文件
     */
    public boolean isDirectory() { return isDirectory; }

    /**
     * 设置目录标志
     * @param directory true-目录, false-文件
     */
    public void setDirectory(boolean directory) { isDirectory = directory; }

    /**
     * 判断是否为隐藏文件
     * @return true-隐藏文件
     */
    public boolean isHidden() { return isHidden; }

    /**
     * 设置隐藏文件标志
     * @param hidden true-隐藏文件
     */
    public void setHidden(boolean hidden) { isHidden = hidden; }

    /**
     * 判断文件是否可读
     * @return true-可读
     */
    public boolean isCanRead() { return canRead; }

    /**
     * 设置可读权限
     * @param canRead true-可读
     */
    public void setCanRead(boolean canRead) { this.canRead = canRead; }

    /**
     * 判断文件是否可写
     * @return true-可写
     */
    public boolean isCanWrite() { return isCanWrite; }

    /**
     * 设置可写权限
     * @param canWrite true-可写
     */
    public void setCanWrite(boolean canWrite) { this.isCanWrite = canWrite; }

    /**
     * 获取文件访问协议
     * @return 协议类型（file, http, ftp等）
     */
    public String getProtocol() { return protocol; }

    /**
     * 设置文件访问协议
     * @param protocol 协议类型
     */
    public void setProtocol(String protocol) { this.protocol = protocol; }

    /**
     * 获取文件MD5校验值
     * @return MD5哈希值
     */
    public String getMd5() { return md5; }

    /**
     * 设置文件MD5校验值
     * @param md5 MD5哈希值
     */
    public void setMd5(String md5) { this.md5 = md5; }

    /**
     * 获取扩展属性映射表
     * @return 属性键值对映射
     */
    public Map<String, Object> getAttributes() { return attributes; }

    /**
     * 设置扩展属性映射表
     * @param attributes 属性键值对映射
     */
    public void setAttributes(Map<String, Object> attributes) { this.attributes = attributes; }

    // ========== 业务方法 ==========

    /**
     * 添加扩展属性
     * @param key 属性键
     * @param value 属性值
     */
    public void addAttribute(String key, Object value) {
        this.attributes.put(key, value);
    }

    /**
     * 获取扩展属性值
     * @param key 属性键
     * @return 属性值，如果不存在返回null
     */
    public Object getAttribute(String key) {
        return this.attributes.get(key);
    }

    /**
     * 重写toString方法，提供友好的字符串表示
     * @return 文件信息摘要字符串
     */
    @Override
    public String toString() {
        return String.format("FileInfo{name='%s', size=%d, path='%s', protocol='%s'}",
                name, size, path, protocol);
    }

    // ========== 便捷方法（可根据需要添加） ==========

    /**
     * 获取文件扩展名
     * @return 文件扩展名（如".txt"），如果是目录返回空字符串
     */
    public String getExtension() {
        if (isDirectory || name == null || !name.contains(".")) {
            return "";
        }
        return name.substring(name.lastIndexOf("."));
    }

    /**
     * 获取文件大小的人类可读格式
     * @return 格式化的文件大小（如"1.5 MB"）
     */
    public String getFormattedSize() {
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

    /**
     * 判断文件是否为新文件（在指定时间后创建）
     * @param threshold 时间阈值
     * @return true-是新文件
     */
    public boolean isNewerThan(Date threshold) {
        return createdTime != null && createdTime.after(threshold);
    }

    /**
     * 判断文件是否可执行（基于扩展名或属性）
     * @return true-可能是可执行文件
     */
    public boolean isExecutable() {
        if (isDirectory) return false;
        String ext = getExtension().toLowerCase();
        return ext.equals(".exe") || ext.equals(".sh") || ext.equals(".bat") ||
                Boolean.TRUE.equals(attributes.get("executable"));
    }
}