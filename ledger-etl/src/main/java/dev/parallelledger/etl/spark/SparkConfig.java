package dev.parallelledger.etl.spark;

import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class SparkConfig {

    private static final Logger log = LoggerFactory.getLogger(SparkConfig.class);

    /**
     * One SparkSession for the whole application, stopped when Spring shuts down.
     * It is safe to share: several threads can submit Spark jobs to it at the same time.
     */
    @Bean(destroyMethod = "stop")
    public SparkSession sparkSession(SparkProperties properties) {
        SparkSession.Builder builder = SparkSession.builder()
                .appName(properties.appName())
                .master(properties.master())
                // Web UI off: this is a batch job and nobody watches it while it runs.
                // It saves memory and threads, and Spark does not open port 4040,
                // which on Windows (the OS this project is developed on) triggers a firewall prompt.
                .config("spark.ui.enabled", properties.uiEnabled());
        properties.conf().forEach(builder::config);

        SparkSession spark = builder.getOrCreate();
        log.info("Spark {} started: master={}, defaultParallelism={}",
                spark.version(), properties.master(), spark.sparkContext().defaultParallelism());
        return spark;
    }
}
