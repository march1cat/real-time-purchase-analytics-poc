package ind.poc.demo.analytics;

import ind.poc.demo.model.PurchaseData;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.streaming.OutputMode;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.StreamingQueryException;
import java.util.concurrent.TimeoutException;

public class RegionSalesRanker {

    public static void processRegionSalesRank(Dataset<PurchaseData> purchaseDS) throws TimeoutException, StreamingQueryException {
        // 1. 計算銷售額並依地區加總
        Dataset<?> regionSalesDS = purchaseDS
                .withColumn("sales_amount", functions.col("price").multiply(functions.col("quantity")))
                .groupBy(functions.col("userRegion"))
                .agg(functions.sum("sales_amount").as("total_sales"));

        // 2. 輸出至 OpenSearch
        StreamingQuery query = regionSalesDS.writeStream()
                .outputMode(OutputMode.Update()) // 👈 關鍵修正：將 Complete 改為 Update
                .format("es")
                .option("es.nodes", "192.168.0.186")
                .option("es.port", "9200")
                .option("es.nodes.wan.only", "true")
                .option("es.mapping.id", "userRegion") // 透過地區名稱做 Upsert
                .option("checkpointLocation", "/tmp/spark-checkpoint-region-sales")
                .option("es.net.http.auth.user", "admin") // 例如 "admin"
                .option("es.net.http.auth.pass", "admin") // 例如 "YourSecurePassword123!"

                // 🔐 2. 如果您的 OpenSearch 連線網址是 https://，請務必加上這兩行
                .option("es.net.ssl", "true")                         // 啟用 SSL 連線
                .option("es.net.ssl.cert.allow.self.signed", "true")  // 允許內部或自簽憑證
                .start("region-sales-rank");

        query.awaitTermination();
    }
}