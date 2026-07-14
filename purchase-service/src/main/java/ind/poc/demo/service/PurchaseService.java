package ind.poc.demo.service;

import ind.poc.demo.model.database.Product;
import ind.poc.demo.model.database.Purchase;
import ind.poc.demo.model.web.PurchaseItem;
import ind.poc.demo.repository.ProductRepository;
import ind.poc.demo.repository.PurchaseRepository;
import lombok.AllArgsConstructor;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.*;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
public class PurchaseService {

    private final PurchaseRepository purchaseRepository;
    private final ProductRepository productRepository;

    /**
     * 將購買明細批次寫入資料庫
     * @param userId 使用者ID
     * @param orderId 訂單ID
     * @param purchaseItems 購買品項列表
     */
    @Transactional(rollbackFor = Exception.class) // 放置事務管理，確保批次寫入的一致性與回滾
    public List<Purchase> writePurchases(String userId, String orderId, List<PurchaseItem> purchaseItems) {
        if (purchaseItems == null || purchaseItems.isEmpty()) {
            return Collections.emptyList();
        }

        // 1. 收集所有需要查詢的 Product ID (去重複)
        Set<String> productIds = purchaseItems.stream()
                .map(PurchaseItem::getProductId)
                .collect(Collectors.toSet());

        // 2. 一次性自資料庫撈出所有商品，並轉化成 HashMap 結構
        //    藉此讓後續迴圈在查詢商品時，能以時間複雜度 O(1) 的效率在記憶體中取得資料
        Map<String, Product> productMap = productRepository.findAllById(productIds).stream()
                .filter(product -> product.getIsDelete() != null && !product.getIsDelete()) // 排除已軟刪除的商品
                .collect(Collectors.toMap(Product::getId, product -> product));

        List<Purchase> purchasesToSave = new ArrayList<>();

        // 3. 進行資料組裝
        for (PurchaseItem item : purchaseItems) {
            // 從 Map 中以 O(1) 複雜度獲取 Product 物件
            Product product = productMap.get(item.getProductId());

            if (product == null) {
                throw new IllegalArgumentException("Product not found or has been deleted: " + item.getProductId());
            }

            // 組裝 Purchase Entity
            Purchase purchase = Purchase.builder()
                    .userId(userId)
                    .orderId(orderId)
                    .productId(item.getProductId())
                    .price(product.getPrice()) // 取得商品單價
                    .quantity(item.getQuantity())
                    .build();

            purchasesToSave.add(purchase);
        }

        // 4. 批次儲存至資料庫
        return purchaseRepository.saveAll(purchasesToSave);
    }
}