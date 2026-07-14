package ind.poc.demo.repository;

import ind.poc.demo.model.database.Purchase;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.stereotype.Repository;
import java.util.List;
import java.util.Optional;

@Repository
public interface PurchaseRepository extends JpaRepository<Purchase, String> {

    // 查詢未被軟刪除的購買紀錄
    List<Purchase> findByIsDeleteFalse();

    // 根據 ID 查詢未被軟刪除的特定紀錄
    Optional<Purchase> findByIdAndIsDeleteFalse(String id);

    // 根據使用者 ID 查詢未被軟刪除的紀錄
    List<Purchase> findByUserIdAndIsDeleteFalse(String userId);

    // 軟刪除特定 ID 的購買紀錄
    @Modifying
    @Query("UPDATE Purchase p SET p.isDelete = true, p.updatedAt = CURRENT_TIMESTAMP WHERE p.id = ?1")
    void softDeleteById(String id);
}