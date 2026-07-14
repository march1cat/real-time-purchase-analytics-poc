package ind.poc.demo.service;

import ind.poc.demo.model.database.Product;
import ind.poc.demo.model.opensearch.ProductRankResponse;
import ind.poc.demo.model.web.AgePurchaseProductRank;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.math.BigDecimal;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class SseBroadcasterService {

    private final OpenSearchService openSearchService;
    private final ProductService productService;

    // 依 ageGroup 分組存放所有的連線： Map<ageGroup, List<SseEmitter>>
    private final Map<String, List<SseEmitter>> emitMap = new ConcurrentHashMap<>();

    /**
     * 註冊新的 SSE 連線
     */
    public SseEmitter register(String ageGroup) {
        // 設定 30 分鐘超時
        SseEmitter emitter = new SseEmitter(1800000L);

        this.emitMap.computeIfAbsent(ageGroup, k -> Collections.synchronizedList(new ArrayList<>())).add(emitter);

        // 註冊生命週期 Callback，結束時自動移除
        emitter.onCompletion(() -> removeEmitter(ageGroup, emitter));
        emitter.onTimeout(() -> removeEmitter(ageGroup, emitter));
        emitter.onError((ex) -> removeEmitter(ageGroup, emitter));

        // 連線建立時，先立刻推送一次當前最新的數據給該 Client
        sendLatestRankToSingleEmitter(ageGroup, emitter);

        return emitter;
    }

    private void removeEmitter(String ageGroup, SseEmitter emitter) {
        List<SseEmitter> emitters = this.emitMap.get(ageGroup);
        if (emitters != null) {
            emitters.remove(emitter);
            if (emitters.isEmpty()) {
                this.emitMap.remove(ageGroup);
            }
        }
    }

    /**
     * 廣播特定年齡層（或全部）的最新排行。
     * 使用 @Async 確保 Kafka 監聽執行緒不會被資料庫與網路 I/O 阻塞。
     */
    @Async
    public void broadcastLatestRank(String ageGroup) {
        List<SseEmitter> emitters = this.emitMap.get(ageGroup);
        if (emitters == null || emitters.isEmpty()) {
            return;
        }

        log.info("Kafka triggered rank update. Broadcasting latest rank for age group: {}", ageGroup);
        List<AgePurchaseProductRank> responseList = fetchLatestRank(ageGroup);

        // 複製一份清單進行廣播，避免走訪時發生 ConcurrentModificationException
        List<SseEmitter> copyEmitters = new ArrayList<>(emitters);
        for (SseEmitter emitter : copyEmitters) {
            try {
                emitter.send(SseEmitter.event()
                        .name("ageRankUpdate")
                        .data(responseList));
            } catch (IOException e) {
                log.warn("Failed to send SSE to emitter, removing it.", e);
                removeEmitter(ageGroup, emitter);
            }
        }
    }

    /**
     * 單獨為剛連線進來的 Client 推送一次
     */
    private void sendLatestRankToSingleEmitter(String ageGroup, SseEmitter emitter) {
        try {
            List<AgePurchaseProductRank> responseList = fetchLatestRank(ageGroup);
            emitter.send(SseEmitter.event()
                    .name("ageRankUpdate")
                    .data(responseList));
        } catch (IOException e) {
            log.error("Failed to send initial data to emitter", e);
        }
    }

    /**
     * 核心邏輯：從 OpenSearch 與 DB 獲取排行與組裝 DTO (複製自原 getAgeRank 邏輯)
     */
    private List<AgePurchaseProductRank> fetchLatestRank(String ageGroup) {
        try {
            ProductRankResponse rankResponse = openSearchService.getTopProductsByAgeGroup(ageGroup);
            if (rankResponse == null || rankResponse.getTopProducts() == null || rankResponse.getTopProducts().isEmpty()) {
                return Collections.emptyList();
            }

            Set<String> productIds = rankResponse.getTopProducts().stream()
                    .map(ProductRankResponse.ProductRankDetail::getProductId)
                    .collect(Collectors.toSet());

            Map<String, Product> productMap = productService.getProductsByIdsMap(productIds);

            return rankResponse.getTopProducts().stream()
                    .map(detail -> {
                        Product product = productMap.get(detail.getProductId());
                        if (product == null) {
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
        } catch (Exception e) {
            log.error("Failed to fetch rank for broadcasting", e);
            return Collections.emptyList();
        }
    }
}