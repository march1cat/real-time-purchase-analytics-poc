package ind.poc.demo.analytics;

import ind.poc.demo.model.PurchaseData;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.streaming.OutputMode;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.StreamingQueryException;
import java.util.concurrent.TimeoutException;
import java.util.List;

public class AgeGroupProductRanker {

    /**
     * 從 OpenSearch 讀取歷史已統計的資料 (Static Dataset)
     */
    public static Dataset<Row> readHistoricalData(SparkSession spark) {
        try {
            return spark.read()
                    .format("es")
                    .option("es.nodes", "192.168.0.186")
                    .option("es.port", "9200")
                    .option("es.nodes.wan.only", "true")
                    .option("es.net.http.auth.user", "admin")
                    .option("es.net.http.auth.pass", "admin")
                    .option("es.net.ssl", "true")
                    .option("es.net.ssl.cert.allow.self.signed", "true")
                    .load("age-group-product-rank");
        } catch (Exception e) {
            System.out.println("⚠️ OpenSearch 歷史索引不存在或讀取失敗，將初始化空數據集。原因: " + e.getMessage());
            return spark.createDataFrame(java.util.Collections.emptyList(),
                    new org.apache.spark.sql.types.StructType()
                            .add("age_group", org.apache.spark.sql.types.DataTypes.StringType)
                            .add("productId", org.apache.spark.sql.types.DataTypes.StringType)
                            .add("total_quantity", org.apache.spark.sql.types.DataTypes.LongType)
                            .add("doc_id", org.apache.spark.sql.types.DataTypes.StringType)
            );
        }
    }

    public static void processAgeGroupProductRank(SparkSession spark, Dataset<PurchaseData> purchaseDS) throws TimeoutException, StreamingQueryException {

        // 1. 系統啟動時，先取得 OpenSearch 歷史資料
        Dataset<Row> historicalDS = readHistoricalData(spark)
                .select("age_group", "productId", "total_quantity");

        // 2. 處理當前 Kafka 流入的即時資料 (將年齡分組轉換完成)
        Dataset<Row> currentStreamDS = purchaseDS
                .withColumn("age_group",
                        functions.when(functions.col("userAge").between(0, 19), "0-19")
                                .when(functions.col("userAge").between(20, 29), "20-29")
                                .when(functions.col("userAge").between(30, 39), "30-39")
                                .when(functions.col("userAge").between(40, 49), "40-49")
                                .otherwise("50+"))
                .select(functions.col("age_group"), functions.col("productId"), functions.col("quantity").cast("long").as("total_quantity"));

        // 3. 微批次聚合
        Dataset<Row> rankedDS = currentStreamDS
                .groupBy(functions.col("age_group"), functions.col("productId"))
                .agg(functions.sum("total_quantity").as("total_quantity"))
                .withColumn("doc_id", functions.concat(functions.col("age_group"), functions.lit("_"), functions.col("productId")));

        // 4. 改用 foreachBatch 控制輸出與通知
        StreamingQuery query = rankedDS.writeStream()
                .outputMode(OutputMode.Update())
                .option("checkpointLocation", "/tmp/spark-checkpoint-age-rank")
                .foreachBatch((Dataset<Row> batchDF, Long batchId) -> {
                    if (!batchDF.isEmpty()) {
                        System.out.println("🚀 處理微批次 Batch ID: " + batchId + "，開始寫入 OpenSearch...");

                        // 4.1. 先將當前批次資料寫入 OpenSearch
                        batchDF.write()
                                .mode("append") // Micro-batch 靜態寫入模式使用 append 配合 es.mapping.id 做 Upsert
                                .format("es")
                                .option("es.nodes", "192.168.0.186")
                                .option("es.port", "9200")
                                .option("es.nodes.wan.only", "true")
                                .option("es.mapping.id", "doc_id")
                                .option("es.net.http.auth.user", "admin")
                                .option("es.net.http.auth.pass", "admin")
                                .option("es.net.ssl", "true")
                                .option("es.net.ssl.cert.allow.self.signed", "true")
                                .save("age-group-product-rank");

                        // 4.2. 確保寫入 OpenSearch 成功後，提取此批次受影響的年齡層 (去重)
                        // 這裡收集回 Driver 端，因為通知訊息量極小（通常只有 1~5 個分組），收集回來發送最安全
                        List<Row> affectedGroups = batchDF.select("age_group").distinct().collectAsList();

                        // 4.3. 逐一發送通知到您指定的 topic-product-summary-updated
                        for (Row row : affectedGroups) {
                            String ageGroupRaw = row.getString(0);

                            // 💡 貼心對照轉換：將 Spark 內部定義的 "20-29" 轉化為後端 Web 面板認識的 "20"
                            String cleanedAgeGroup;
                            if ("20-29".equals(ageGroupRaw)) cleanedAgeGroup = "20";
                            else if ("30-39".equals(ageGroupRaw)) cleanedAgeGroup = "30";
                            else if ("40-49".equals(ageGroupRaw)) cleanedAgeGroup = "40";
                            else if ("50+".equals(ageGroupRaw)) cleanedAgeGroup = "50";
                            else cleanedAgeGroup = "ALL"; // 預設或全體

                            // 發送事件
                            KafkaNoticeProducer.sendNotice("topic-product-summary-updated", cleanedAgeGroup);
                        }
                    }
                })
                .start();

        query.awaitTermination();
    }
}