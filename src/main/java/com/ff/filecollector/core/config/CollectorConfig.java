package com.ff.filecollector.core.config;

/**
 * 采集器配置
 */
public class CollectorConfig {
    private boolean recursive = true;
    private String filePattern;
    private int maxCount = Integer.MAX_VALUE;
    private int maxDepth = 100;
    private boolean includeHidden = false;
    private long minSize = 0;
    private long maxSize = Long.MAX_VALUE;
    private boolean calculateMD5 = false;
    private int timeout = 30000;
    private int bufferSize = 8192;

    // Getter和Setter方法
    public boolean isRecursive() { return recursive; }
    public void setRecursive(boolean recursive) { this.recursive = recursive; }

    public String getFilePattern() { return filePattern; }
    public void setFilePattern(String filePattern) { this.filePattern = filePattern; }

    public int getMaxCount() { return maxCount; }
    public void setMaxCount(int maxCount) { this.maxCount = maxCount; }

    public int getMaxDepth() { return maxDepth; }
    public void setMaxDepth(int maxDepth) { this.maxDepth = maxDepth; }

    public boolean isIncludeHidden() { return includeHidden; }
    public void setIncludeHidden(boolean includeHidden) { this.includeHidden = includeHidden; }

    public long getMinSize() { return minSize; }
    public void setMinSize(long minSize) { this.minSize = minSize; }

    public long getMaxSize() { return maxSize; }
    public void setMaxSize(long maxSize) { this.maxSize = maxSize; }

    public boolean isCalculateMD5() { return calculateMD5; }
    public void setCalculateMD5(boolean calculateMD5) { this.calculateMD5 = calculateMD5; }

    public int getTimeout() { return timeout; }
    public void setTimeout(int timeout) { this.timeout = timeout; }

    public int getBufferSize() { return bufferSize; }
    public void setBufferSize(int bufferSize) { this.bufferSize = bufferSize; }

    public static CollectorConfig defaultConfig() {
        return new CollectorConfig();
    }

    public static CollectorConfig create(boolean recursive, String filePattern, int maxCount) {
        CollectorConfig config = new CollectorConfig();
        config.setRecursive(recursive);
        config.setFilePattern(filePattern);
        config.setMaxCount(maxCount);
        return config;
    }
}