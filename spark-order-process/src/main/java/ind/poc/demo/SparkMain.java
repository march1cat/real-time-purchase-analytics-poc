package ind.poc.demo;

import ind.poc.demo.analytics.AgeGroupProductRanker;
import ind.poc.demo.model.PurchaseData;
import org.apache.spark.sql.*;
import org.apache.spark.sql.streaming.StreamingQueryException;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeoutException;

import static org.apache.spark.sql.functions.avg;

public class SparkMain {
    public static void main(String[] args) throws TimeoutException, StreamingQueryException {
        // 1. 初始化 Spark Session
        SparkSession spark = SparkSession.builder()
                .appName("SparkKafkaConsumerApp")
                .master("local[*]")
                .getOrCreate();

        // 2. 定義 JSON 結構的 Schema
        StructType schema = new StructType()
                .add("id", DataTypes.StringType)
                .add("userId", DataTypes.StringType)
                .add("orderId", DataTypes.StringType)
                .add("productId", DataTypes.StringType)
                .add("price", DataTypes.createDecimalType(10, 2))
                .add("quantity", DataTypes.IntegerType)
                .add("createdAt", DataTypes.DoubleType)
                .add("createdBy", DataTypes.StringType)
                .add("userName", DataTypes.StringType)
                .add("userAge", DataTypes.IntegerType)
                .add("userGender", DataTypes.StringType)
                .add("userRegion", DataTypes.StringType);

        // 3. 建立 Kafka 串流讀取器
        Dataset<Row> kafkaRawDF = spark.readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", "192.168.0.186:9092")
                .option("subscribe", "topic-purchases-items")
                .option("startingOffsets", "latest") // 👈 earliest 確保重啟時會重播 Kafka 歷史資料
                .load();

        // 4. 轉換成強型別的 Dataset<PurchaseData>
        Dataset<PurchaseData> purchaseDS = kafkaRawDF
                .selectExpr("CAST(value AS STRING) as json_str")
                .select(functions.from_json(functions.col("json_str"), schema).as("data"))
                .select("data.*")
                .as(Encoders.bean(PurchaseData.class));

        // 5. 執行變更後的統計方法，傳入 spark 實例以利讀取 OpenSearch 歷史資料
        AgeGroupProductRanker.processAgeGroupProductRank(spark, purchaseDS);
    }
}
