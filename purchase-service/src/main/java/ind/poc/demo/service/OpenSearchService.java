package ind.poc.demo.service;

import ind.poc.demo.model.opensearch.AgeGroupProductRank;
import ind.poc.demo.model.opensearch.ProductRankResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.opensearch._types.FieldValue;
import org.opensearch.client.opensearch._types.SortOrder;
import org.opensearch.client.opensearch.core.SearchResponse;
import org.opensearch.client.opensearch.core.search.Hit;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class OpenSearchService {

    private final OpenSearchClient openSearchClient;

    /**
     * 測試 OpenSearch 連線狀態
     * @return 是否連線成功
     */
    public boolean ping() {
        try {
            return openSearchClient.ping().value();
        } catch (Exception e) {
            log.error("Failed to ping OpenSearch server", e);
            return false;
        }
    }

    public ProductRankResponse getTopProductsByAgeGroup(String ageGroup) {
        String indexName = "age-group-product-rank";

        try {
            // 使用 OpenSearch 現代化的 Fluent API 建立查詢 DSL：
            // 1. 指定 Index 為 age-group-product-rank
            // 2. 透過 query 進行 term 精確過濾 age_group 欄位 (注意：若 age_group 欄位在 index mappings 中未設為 keyword，需使用 age_group.keyword)
            // 3. 依照 total_quantity 進行降序排列 (DESC) 確保前幾名在最前方
            // 4. 設定 size 為 3，限制僅取前三筆
            SearchResponse<AgeGroupProductRank> response = openSearchClient.search(s -> s
                            .index(indexName)
                            .query(q -> q
                                    .term(t -> t
                                            .field("age_group")
                                            .value(FieldValue.of(ageGroup))
                                    )
                            )
                            .sort(sort -> sort
                                    .field(f -> f
                                            .field("total_quantity")
                                            .order(SortOrder.Desc)
                                    )
                            )
                            .size(3),
                    AgeGroupProductRank.class
            );

            List<ProductRankResponse.ProductRankDetail> rankDetails = new ArrayList<>();

            // 解析查詢命中的 Hits 資料並轉換為對應的 DTO 結構
            if (response.hits() != null && response.hits().hits() != null) {
                for (Hit<AgeGroupProductRank> hit : response.hits().hits()) {
                    AgeGroupProductRank source = hit.source();
                    if (source != null) {
                        rankDetails.add(ProductRankResponse.ProductRankDetail.builder()
                                .productId(source.getProductId())
                                .totalQuantity(source.getTotalQuantity())
                                .build());
                    }
                }
            }

            return ProductRankResponse.builder()
                    .ageGroup(ageGroup)
                    .topProducts(rankDetails)
                    .build();

        } catch (IOException e) {
            log.error("Failed to retrieve top products for age group: {} from index: {}", ageGroup, indexName, e);
            throw new RuntimeException("Error searching top products in OpenSearch", e);
        }
    }
}