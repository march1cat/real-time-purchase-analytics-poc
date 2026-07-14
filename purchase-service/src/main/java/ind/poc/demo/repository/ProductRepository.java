package ind.poc.demo.repository;

import ind.poc.demo.model.database.Product;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.stereotype.Repository;
import java.util.List;
import java.util.Optional;

@Repository
public interface ProductRepository extends JpaRepository<Product, String> {

    // 只查詢未被軟刪除的資料
    List<Product> findByIsDeleteFalse();

    // 根據 ID 查詢未被軟刪除的資料
    Optional<Product> findByIdAndIsDeleteFalse(String id);

    // 軟刪除特定 ID 資料
    @Modifying
    @Query("UPDATE Product p SET p.isDelete = true, p.updatedAt = CURRENT_TIMESTAMP WHERE p.id = ?1")
    void softDeleteById(String id);
}