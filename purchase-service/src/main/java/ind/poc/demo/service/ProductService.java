package ind.poc.demo.service;

import ind.poc.demo.model.database.Product;
import ind.poc.demo.repository.ProductRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
public class ProductService {

    private final ProductRepository productRepository;

    /**
     * 批次取得多個 Product 並包裝成以 ID 為 Key 的 Map 結構
     * 藉此讓後續組裝資料時，能以 O(1) 的複雜度在記憶體中高速對照，且排除已軟刪除的商品
     *
     * @param productIds 欲查詢的商品 ID 集合
     * @return 作用中商品對照 Map
     */
    @Transactional(readOnly = true)
    public Map<String, Product> getProductsByIdsMap(Set<String> productIds) {
        if (productIds == null || productIds.isEmpty()) {
            return Collections.emptyMap();
        }

        return productRepository.findAllById(productIds).stream()
                .filter(product -> product.getIsDelete() != null && !product.getIsDelete())
                .collect(Collectors.toMap(Product::getId, product -> product));
    }
}