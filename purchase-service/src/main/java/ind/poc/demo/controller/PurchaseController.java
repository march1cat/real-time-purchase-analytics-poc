package ind.poc.demo.controller;

import ind.poc.demo.kafka.PurchaseProducer;
import ind.poc.demo.model.database.Product;
import ind.poc.demo.model.database.Purchase;
import ind.poc.demo.model.kafka.KafkaPurchaseData;
import ind.poc.demo.model.opensearch.ProductRankResponse;
import ind.poc.demo.model.web.AgePurchaseProductRank;
import ind.poc.demo.model.web.PurchaseRequest;
import ind.poc.demo.model.web.PurchaseResponse;
import ind.poc.demo.model.web.UserInformation;
import ind.poc.demo.service.*;
import lombok.AllArgsConstructor;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.math.BigDecimal;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@RestController
@RequestMapping("/api/purchases")
@RequiredArgsConstructor
@Slf4j
public class PurchaseController {

    // 實際開發時，此處可注入需要的 Service 元件

    private final PurchaseService purchaseService;
    private final UserService userService;
    private final ProductService productService;
    private final PurchaseProducer purchaseProducer;
    private final OpenSearchService openSearchService;
    private final SseBroadcasterService sseBroadcasterService;

    @PostMapping("/add")
    public ResponseEntity<PurchaseResponse> addPurchase(@RequestBody PurchaseRequest request) {
        try {
            // 1. 優先查詢使用者資訊 (提取至迴圈外，確保後續組裝時能直接以記憶體變數高效處理)
            UserInformation userInfo = userService.GetUser(request.getUserId());

            // 呼叫 Service 執行寫入資料庫的 Method
            List<Purchase> savedPurchases = purchaseService.writePurchases(
                    request.getUserId(),
                    request.getOrderId(),
                    request.getPurchases()
            );
            log.info("Successfully saved {} purchase records to database for order: {}", savedPurchases.size(), request.getOrderId());

            // 2. 以資料庫新增的實體為「基底基石」，並結合優化撈出的 userInfo 精確組裝為 Kafka 傳輸資料
            List<KafkaPurchaseData> kafkaEvents = savedPurchases.stream()
                    .map(purchase -> KafkaPurchaseData.builder()
                            .id(purchase.getId())                 // 使用資料庫自動生成的 ULID
                            .userId(purchase.getUserId())
                            .orderId(purchase.getOrderId())
                            .productId(purchase.getProductId())
                            .price(purchase.getPrice())           // 來自實體(資料庫)的精確單價
                            .quantity(purchase.getQuantity())
                            .createdAt(purchase.getCreatedAt())   // 來自 @PrePersist 生成的建立時間
                            .createdBy(purchase.getCreatedBy())   // 來自實體的建立者資訊
                            // 放入新增的 User 欄位資訊
                            .userName(userInfo.getName())
                            .userAge(userInfo.getAge())
                            .userGender(userInfo.getGender())
                            .userRegion(userInfo.getRegion())
                            .build())
                    .collect(Collectors.toList());

            // 3. 將這些以資料庫真實資料為基底的模型批次發送至 Kafka Topic
            purchaseProducer.producePurchase(kafkaEvents);

            // 4. 回傳成功回應
            PurchaseResponse response = PurchaseResponse.builder()
                    .isSuccess(true)
                    .message("Purchase processed, saved to DB, and synced to Kafka successfully for order: " + request.getOrderId())
                    .build();
            return ResponseEntity.ok(response);

        } catch (Exception e) {
            // 使用 try-catch 包裹，發生異常時記錄 Log 並回傳失敗回應
            log.error("Failed to process purchase order: {}", request.getOrderId(), e);
            PurchaseResponse errorResponse = PurchaseResponse.builder()
                    .isSuccess(false)
                    .message("Failed to process purchase: " + e.getMessage())
                    .build();
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }

    @GetMapping("/ageRank")
    public ResponseEntity<List<AgePurchaseProductRank>> getAgeRank(@RequestParam String ageGroup) {
        try {
            // 1. 透過 OpenSearchService 取得該年齡層銷售前三名的商品 ID 與銷售數量
            ProductRankResponse rankResponse = openSearchService.getTopProductsByAgeGroup(ageGroup);
            if (rankResponse == null || rankResponse.getTopProducts() == null || rankResponse.getTopProducts().isEmpty()) {
                return ResponseEntity.ok(Collections.emptyList());
            }

            // 2. 收集需要查詢資料庫的商品 ID (去重)
            Set<String> productIds = rankResponse.getTopProducts().stream()
                    .map(ProductRankResponse.ProductRankDetail::getProductId)
                    .collect(Collectors.toSet());

            // 3. 透過 ProductService 批次查詢商品資料，並取得以商品 ID 為 key 的對照 Map
            //    此設計在後續組裝時能以時間複雜度 O(1) 的效率直接於記憶體中取得實體
            Map<String, Product> productMap = productService.getProductsByIdsMap(productIds);

            // 4. 依照 OpenSearch 回傳的前三名順序，利用對照 Map O(1) 高效組裝對應的 Web DTO 返回
            List<AgePurchaseProductRank> responseList = rankResponse.getTopProducts().stream()
                    .map(detail -> {
                        Product product = productMap.get(detail.getProductId());
                        if (product == null) {
                            // 若商品已被軟刪除或資料庫不存在，回傳預設空屬性或未知商品
                            return AgePurchaseProductRank.builder()
                                    .productId(detail.getProductId())
                                    .productName("Unknown Product")
                                    .price(BigDecimal.ZERO)
                                    .totalQuantity(detail.getTotalQuantity())
                                    .build();
                        }
                        return AgePurchaseProductRank.builder()
                                .productId(product.getId())
                                .productName(product.getName())
                                .price(product.getPrice())
                                .totalQuantity(detail.getTotalQuantity())
                                .build();
                    })
                    .collect(Collectors.toList());

            return ResponseEntity.ok(responseList);

        } catch (Exception e) {
            log.error("Failed to query top products for age group: {}", ageGroup, e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).build();
        }
    }

    @GetMapping(value = "/ageRankStream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter getAgeRankStream(@RequestParam String ageGroup) {
        log.info("New SSE client connected for age group: {}", ageGroup);
        return sseBroadcasterService.register(ageGroup);
    }
}