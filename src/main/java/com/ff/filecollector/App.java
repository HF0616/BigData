package com.ff.filecollector;

import com.ff.filecollector.core.VFSFileCollector;
import com.ff.filecollector.core.config.CollectorConfig;
import com.ff.filecollector.core.config.KafkaConfig;
import com.ff.filecollector.core.kafka.KafkaFileEventProducer;
import com.ff.filecollector.core.kafka.KafkaTopicManager;
import com.ff.filecollector.listener.kafka.KafkaCollectListener;
import com.ff.filecollector.model.CollectResult;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.*;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Date;
import java.util.Properties;

/**
 * 主应用程序 - 集成Kafka支持
 * 负责文件采集任务的启动、配置管理和资源清理
 */
public class App {
    private static final Logger logger = LogManager.getLogger(App.class);

    // Kafka组件实例
    private static KafkaFileEventProducer kafkaProducer;
    private static KafkaTopicManager topicManager;
    private static KafkaCollectListener kafkaListener;

    /**
     * 应用程序主入口
     *
     * @param args 命令行参数：[source-path] [file-pattern] [--kafka-config file] [--log-config file]
     */
    public static void main(String[] args) {
        // 初始化日志目录
        initializeLogging();

        // 开发测试：如果没有参数，使用默认参数
        if (args.length == 0) {
            logger.info("未提供参数，使用默认测试参数...");
            // 设置默认参数 - 匹配包含"浩飞"的文件
            args = new String[]{"C:\\Users\\Administrator\\Documents", ".*浩飞.*"};
        }

        String sourcePath = args[0];
        String filePattern = args.length > 1 ? args[1] : null;
        String kafkaConfigFile = extractKafkaConfigFile(args);

        try {
            logger.info("╔══════════════════════════════════════════════════════════════╗");
            logger.info("║                   文件采集器启动                              ║");
            logger.info("╚══════════════════════════════════════════════════════════════╝");
            logger.info("源路径: {}", sourcePath);
            logger.info("文件模式: {}", filePattern != null ? filePattern : "所有文件");
            logger.info("启动时间: {}", new Date());
            logger.info("工作目录: {}", System.getProperty("user.dir"));

            // 1. 加载配置
            CollectorConfig collectorConfig = loadCollectorConfig(filePattern);
            KafkaConfig kafkaConfig = loadKafkaConfigFromFile(kafkaConfigFile);

            // 2. 创建文件采集器
            VFSFileCollector collector = new VFSFileCollector();
            collector.setConfig(collectorConfig);

            // 3. 设置Kafka集成
            setupKafkaIntegration(collector, kafkaConfig, sourcePath);

            // 4. 开始采集
            logger.info("开始文件采集...");
            long startTime = System.currentTimeMillis();

            CollectResult result = collector.collectFiles(sourcePath);

            long endTime = System.currentTimeMillis();
            logger.info("文件采集完成，耗时: {} 毫秒", endTime - startTime);

            // 5. 输出结果
            printResults(result);

            logger.info("╔══════════════════════════════════════════════════════════════╗");
            logger.info("║                   文件采集完成                              ║");
            logger.info("╚══════════════════════════════════════════════════════════════╝");

        } catch (Exception e) {
            logger.error("文件采集过程中发生严重错误", e);
            System.err.println("错误: " + e.getMessage());
            System.exit(1);
        } finally {
            // 6. 清理资源
            cleanupResources();
        }
    }

    /**
     * 初始化日志系统
     */
    private static void initializeLogging() {
        try {
            // 创建日志目录
            File logDir = new File("logs");
            if (!logDir.exists()) {
                if (logDir.mkdirs()) {
                    logger.debug("创建日志目录: {}", logDir.getAbsolutePath());
                }
            }

            // 检查Log4j2配置
            String configLocation = System.getProperty("log4j.configurationFile");
            if (configLocation != null) {
                logger.info("使用自定义Log4j2配置: {}", configLocation);
            } else {
                logger.info("使用默认Log4j2配置");
            }

        } catch (Exception e) {
            System.err.println("初始化日志系统失败: " + e.getMessage());
        }
    }

    /**
     * 打印使用说明
     */
    private static void printUsage() {
        System.out.println("用法: java -jar file-collector.jar <source-path> [file-pattern] [options]");
        System.out.println();
        System.out.println("参数说明:");
        System.out.println("  <source-path>    文件源路径 (例如: file:///home/data, ftp://server/path)");
        System.out.println("  <file-pattern>   文件匹配模式 (正则表达式，可选)");
        System.out.println();
        System.out.println("选项:");
        System.out.println("  --kafka-config <file>  指定Kafka配置文件路径");
        System.out.println("  --log-config <file>    指定日志配置文件路径");
        System.out.println();
        System.out.println("示例:");
        System.out.println("  java -jar file-collector.jar file:///home/data");
        System.out.println("  java -jar file-collector.jar file:///home/data \".*\\.txt$\"");
        System.out.println("  java -jar file-collector.jar file:///home/data --kafka-config kafka.properties");
    }

    /**
     * 从参数中提取Kafka配置文件路径
     */
    private static String extractKafkaConfigFile(String[] args) {
        for (int i = 0; i < args.length; i++) {
            if ("--kafka-config".equals(args[i]) && i + 1 < args.length) {
                return args[i + 1];
            }
        }
        // 使用resources目录下的配置文件
        return "kafka/application-kafka.properties";
    }

    /**
     * 加载采集器配置
     */
    private static CollectorConfig loadCollectorConfig(String filePattern) {
        CollectorConfig config = new CollectorConfig();
        config.setRecursive(true);        // 递归扫描子目录
        config.setMaxDepth(10);           // 最大递归深度
        config.setMaxCount(10000);        // 最大文件数量限制
        config.setIncludeHidden(false);   // 不包含隐藏文件

        if (filePattern != null) {
            config.setFilePattern(filePattern);
        }

        logger.info("采集器配置 - 递归: {}, 最大深度: {}, 最大数量: {}, 文件模式: {}",
                config.isRecursive(), config.getMaxDepth(), config.getMaxCount(),
                config.getFilePattern() != null ? config.getFilePattern() : "无");
        return config;
    }

    /**
     * 加载Kafka配置
     */
    private static KafkaConfig loadKafkaConfig(String configFile) {
        try {
            KafkaConfig config = loadKafkaConfigFromFile(configFile);
            logger.info("Kafka配置加载成功 - 文件: {}", configFile);
            logger.info("Kafka配置 - 启用: {}, 服务器: {}, 主题: {}",
                    config.isEnabled(), config.getBootstrapServers(), config.getTopic());
            return config;
        } catch (Exception e) {
            logger.warn("加载Kafka配置失败: {}，使用默认配置", e.getMessage());
            return createDefaultKafkaConfig();
        }
    }

    /**
     * 从文件加载Kafka配置
     */
    private static KafkaConfig loadKafkaConfigFromFile(String configFile) throws IOException {
        Properties props = new Properties();

        // 首先尝试从classpath加载
        try (InputStream is = App.class.getClassLoader().getResourceAsStream(configFile)) {
            if (is != null) {
                props.load(is);
                logger.info("从classpath加载Kafka配置: {}", configFile);
            } else {
                // 如果classpath没有，尝试从文件系统加载
                File configFileObj = new File(configFile);
                if (configFileObj.exists()) {
                    try (FileInputStream fis = new FileInputStream(configFileObj)) {
                        props.load(fis);
                        logger.info("从文件系统加载Kafka配置: {}", configFile);
                    }
                } else {
                    // 尝试从src/main/resources目录加载
                    File resourcesFile = new File("src/main/resources/" + configFile);
                    if (resourcesFile.exists()) {
                        try (FileInputStream fis = new FileInputStream(resourcesFile)) {
                            props.load(fis);
                            logger.info("从resources目录加载Kafka配置: {}", resourcesFile.getAbsolutePath());
                        }
                    } else {
                        throw new FileNotFoundException("Kafka配置文件未找到: " + configFile);
                    }
                }
            }
        }

        return propertiesToKafkaConfig(props);
    }

    /**
     * 将Properties转换为KafkaConfig
     */
    private static KafkaConfig propertiesToKafkaConfig(Properties props) {
        KafkaConfig config = new KafkaConfig();

        // 设置基础配置
        config.setEnabled(Boolean.parseBoolean(props.getProperty("kafka.enabled", "true")));
        config.setBootstrapServers(props.getProperty("kafka.bootstrap.servers", "localhost:9092"));
        config.setTopic(props.getProperty("kafka.topic", "file-collector-events"));

        // 设置生产者配置
        config.setAcks(props.getProperty("kafka.acks", "all"));
        config.setRetries(Integer.parseInt(props.getProperty("kafka.retries", "3")));
        config.setEnableIdempotence(Boolean.parseBoolean(props.getProperty("kafka.enable.idempotence", "true")));

        // 设置性能配置
        config.setBatchSize(Integer.parseInt(props.getProperty("kafka.batch.size", "16384")));
        config.setLingerMs(Integer.parseInt(props.getProperty("kafka.linger.ms", "1")));
        config.setBufferMemory(Integer.parseInt(props.getProperty("kafka.buffer.memory", "33554432")));
        config.setCompressionType(props.getProperty("kafka.compression.type", "snappy"));
        config.setMaxInFlightRequestsPerConnection(
                Integer.parseInt(props.getProperty("kafka.max.in.flight.requests.per.connection", "5")));

        // 设置超时配置
        config.setRequestTimeoutMs(Integer.parseInt(props.getProperty("kafka.request.timeout.ms", "30000")));
        config.setDeliveryTimeoutMs(Integer.parseInt(props.getProperty("kafka.delivery.timeout.ms", "120000")));

        // 设置序列化配置
        config.setKeySerializer(props.getProperty("kafka.key.serializer",
                "org.apache.kafka.common.serialization.StringSerializer"));
        config.setValueSerializer(props.getProperty("value.serializer",
                "org.apache.kafka.common.serialization.StringSerializer"));

        // 设置安全配置
        config.setSecurityProtocol(props.getProperty("security.protocol", "PLAINTEXT"));
        config.setSaslMechanism(props.getProperty("sasl.mechanism"));
        config.setSaslJaasConfig(props.getProperty("sasl.jaas.config"));

        return config;
    }

    /**
     * 创建默认Kafka配置
     */
    private static KafkaConfig createDefaultKafkaConfig() {
        KafkaConfig config = new KafkaConfig();
        config.setEnabled(true);
        config.setBootstrapServers("113.46.234.35:29092");
        config.setTopic("file-collector-events");
        config.setAcks("all");
        config.setRetries(3);
        config.setEnableIdempotence(true);
        config.setBatchSize(16384);
        config.setLingerMs(1);
        config.setBufferMemory(33554432);
        config.setCompressionType("snappy");
        config.setMaxInFlightRequestsPerConnection(5);
        config.setRequestTimeoutMs(30000);
        config.setDeliveryTimeoutMs(120000);
        return config;
    }

    /**
     * 设置Kafka集成
     */
    private static void setupKafkaIntegration(VFSFileCollector collector,
                                              KafkaConfig kafkaConfig,
                                              String sourcePath) {
        if (!kafkaConfig.isEnabled()) {
            logger.info("Kafka功能未启用，跳过Kafka集成");
            return;
        }

        try {
            logger.info("开始设置Kafka集成...");
            logger.info("尝试连接Kafka服务器: {}", kafkaConfig.getBootstrapServers());

            // 1. 创建主题管理器并初始化
            topicManager = new KafkaTopicManager(kafkaConfig);
            topicManager.initialize();

            // 2. 测试Kafka连接
            testKafkaConnection(kafkaConfig);

            // 3. 确保Kafka主题存在
            ensureKafkaTopicExists(kafkaConfig);

            // 4. 创建Kafka生产者
            kafkaProducer = new KafkaFileEventProducer(kafkaConfig);
            logger.debug("Kafka生产者创建成功");

            // 5. 创建Kafka监听器
            String collectorId = generateCollectorId(sourcePath);
            kafkaListener = new KafkaCollectListener(kafkaProducer, collectorId);

            // 6. 添加到采集器
            collector.addListener(kafkaListener);

            logger.info("Kafka集成设置完成 - 采集器ID: {}", collectorId);

        } catch (Exception e) {
            logger.error("Kafka集成设置失败: {}，将继续使用无Kafka模式", e.getMessage());
            // 清理部分初始化的资源
            if (kafkaProducer != null) {
                kafkaProducer.close();
                kafkaProducer = null;
            }
            if (topicManager != null) {
                topicManager.close();
                topicManager = null;
            }
            kafkaListener = null;
        }
    }

    /**
     * 测试Kafka连接
     */
    private static void testKafkaConnection(KafkaConfig kafkaConfig) {
        try {
            Properties props = new Properties();
            props.put("bootstrap.servers", kafkaConfig.getBootstrapServers());
            props.put("request.timeout.ms", 5000);

            // 这里需要根据你的KafkaTopicManager实现来调整
            // 暂时注释掉具体的连接测试
            logger.info("Kafka连接测试跳过（需要具体实现）");

        } catch (Exception e) {
            logger.warn("Kafka连接测试失败: {}", e.getMessage());
        }
    }

    /**
     * 确保Kafka主题存在
     */
    private static void ensureKafkaTopicExists(KafkaConfig kafkaConfig) {
        if (topicManager == null) {
            logger.warn("主题管理器未初始化，跳过主题检查");
            return;
        }

        try {
            // 检查主题是否存在
            boolean topicExists = topicManager.topicExists(kafkaConfig.getTopic());
            if (!topicExists) {
                logger.info("创建Kafka主题: {}", kafkaConfig.getTopic());
                topicManager.createFileCollectorTopic();
                logger.info("Kafka主题创建成功");
            } else {
                logger.info("Kafka主题已存在: {}", kafkaConfig.getTopic());
            }
        } catch (Exception e) {
            logger.warn("Kafka主题操作失败: {}，将继续尝试运行", e.getMessage());
            // 即使主题创建失败，也尝试继续运行
        }
    }

    /**
     * 生成采集器ID
     */
    private static String generateCollectorId(String sourcePath) {
        try {
            String hostname = InetAddress.getLocalHost().getHostName();
            // 简化路径，只取最后一部分
            String pathName = new File(sourcePath.replaceFirst("file://", "")).getName();
            String safePath = pathName.replaceAll("[^a-zA-Z0-9\\u4e00-\\u9fa5]", "-");
            return String.format("%s-%s-%d", hostname, safePath, System.currentTimeMillis() % 10000);
        } catch (Exception e) {
            logger.warn("生成采集器ID失败，使用默认ID: {}", e.getMessage());
            return "collector-" + System.currentTimeMillis();
        }
    }

    /**
     * 输出采集结果
     */
    private static void printResults(CollectResult result) {
        if (result == null) {
            logger.error("采集结果为空");
            return;
        }

        logger.info("╔══════════════════════════════════════════════════════════════╗");
        logger.info("║                    采集结果报告                               ║");
        logger.info("╚══════════════════════════════════════════════════════════════╝");

        logger.info("采集状态: {}", result.isSuccess() ? "✅ 成功" : "❌ 失败");
        logger.info("文件数量: {} 个文件", String.format("%,d", result.getTotalCount()));
        logger.info("总大小: {}", formatFileSize(result.getTotalSize()));
        logger.info("耗时: {} 毫秒", String.format("%,d", result.getElapsedTime()));

        if (result.getMessage() != null) {
            logger.info("消息: {}", result.getMessage());
        }

        // 显示Kafka统计
        if (kafkaProducer != null) {
            try {
                KafkaFileEventProducer.ProducerStats stats = kafkaProducer.getStats();
                logger.info("Kafka事件统计 - 成功: {}, 失败: {}, 成功率: {:.2f}%",
                        String.format("%,d", stats.getSuccessCount()),
                        String.format("%,d", stats.getErrorCount()),
                        stats.getSuccessRate());
            } catch (Exception e) {
                logger.info("Kafka事件统计: 无法获取统计信息");
            }
        } else {
            logger.info("Kafka事件统计: 未启用");
        }

        // 显示错误信息
        if (result.getErrors() != null && !result.getErrors().isEmpty()) {
            logger.warn("发现 {} 个错误:", result.getErrors().size());
            for (String error : result.getErrors()) {
                logger.warn("  • {}", error);
            }
        }

        logger.info("════════════════════════════════════════════════════════════════");
    }

    /**
     * 格式化文件大小
     */
    private static String formatFileSize(long size) {
        if (size < 1024) {
            return size + " B";
        } else if (size < 1024 * 1024) {
            return String.format("%.2f KB", size / 1024.0);
        } else if (size < 1024 * 1024 * 1024) {
            return String.format("%.2f MB", size / (1024.0 * 1024));
        } else {
            return String.format("%.2f GB", size / (1024.0 * 1024 * 1024));
        }
    }

    /**
     * 清理资源
     */
    private static void cleanupResources() {
        logger.info("开始清理资源...");

        try {
            // 先关闭生产者
            if (kafkaProducer != null) {
                kafkaProducer.close();
                logger.debug("Kafka生产者已关闭");
                kafkaProducer = null;
            }

            // 再关闭主题管理器
            if (topicManager != null) {
                topicManager.close();
                logger.debug("Kafka主题管理器已关闭");
                topicManager = null;
            }
        } catch (Exception e) {
            logger.error("资源清理过程中发生错误", e);
        }

        logger.info("资源清理完成");
    }

    /**
     * 优雅关闭钩子
     */
    static {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("接收到关闭信号，正在关闭应用...");
            cleanupResources();
        }));
    }
}