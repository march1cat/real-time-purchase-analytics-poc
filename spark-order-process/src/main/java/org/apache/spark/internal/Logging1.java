package org.apache.spark.internal;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 終極橋接方案：手動在外部實現該接口
 * 用以解決 Spark 3.5+ 將 Logging 設為私有，導致第三方組件（OpenSearch Connector）崩潰的問題
 */
public interface Logging1 {
    default Logger log() {
        return LoggerFactory.getLogger(this.getClass().getName());
    }

    default String logName() {
        return this.getClass().getName();
    }

    default Logger org$apache$spark$internal$Logging$$log_() {
        return log();
    }

    default void org$apache$spark$internal$Logging$$log__(Logger x) {
        // 留空即可，供內部反射機制存取
    }
}