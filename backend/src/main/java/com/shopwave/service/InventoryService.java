package com.shopwave.service;

import com.shopwave.domain.Inventory;
import com.shopwave.exception.InsufficientStockException;
import com.shopwave.exception.NotFoundException;
import com.shopwave.repository.InventoryRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;
import java.util.Arrays;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * InventoryService — stok rezervasyon ve güncelleme işlemleri.
 *
 * Monolith'te bu servis, OrderService ile AYNI transaction içinde çalışır.
 * Sipariş kaydedilirken stok aynı anda rezerve edilir; rollback durumunda
 * her ikisi de geri alınır. Bu "free" atomiklik dağıtık sistemde kaybolur.
 *
 * LAB NOTU (Servis Ayrımı — Lab 3):
 *   Bu sınıf ayrı bir "inventory-service" Spring Boot uygulamasına taşınacak.
 *   OrderService HTTP ile iletişim kuracak.
 *   Ağ kesilmesi, timeout, partial failure senaryoları gözlemlenecek.
 *   Çözüm yolları: Saga (choreography / orchestration), 2PC, Outbox.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class InventoryService {

    private final InventoryRepository inventoryRepository;
    private final AuditService        auditService;

    @Value("${shopwave.chaos.delay.enabled:false}")
    private boolean chaosDelayEnabled;

    @Value("${shopwave.chaos.delay.fixed-ms:0}")
    private long chaosDelayFixedMs;

    @Value("${shopwave.chaos.delay.jitter-ms:0}")
    private long chaosDelayJitterMs;

    @Value("${shopwave.chaos.delay.target-operations:}")
    private String[] chaosDelayTargetOperations;

    @Value("${shopwave.timeout.stock-reservation-ms:2000}")
    private long stockReservationTimeoutMs;

    // ─── Queries ──────────────────────────────────────────────

    @Transactional(readOnly = true)
    public Inventory getByProductId(Long productId) {
        return inventoryRepository.findByProductId(productId)
                .orElseThrow(() -> new NotFoundException("Inventory not found for product: " + productId));
    }

    @Transactional(readOnly = true)
    public List<Inventory> getLowStock(int threshold) {
        return inventoryRepository.findLowStock(threshold);
    }

    // ─── Commands ─────────────────────────────────────────────

    /**
     * Sipariş için stok ayır.
     * Pessimistic lock ile eş zamanlı isteklerde race condition önlenir.
     *
     * LAB NOTU:
     *   Tek instance'ta bu yeterli. Birden fazla backend instance çalıştığında
     *   DB lock hâlâ işe yarar (DB-level lock). Ama inventory ayrı servise
     *   taşınırsa bu metot HTTP'ye dönüşür ve DB lock artık kullanılamaz.
     */
    @Transactional
    public void reserve(Long productId, int quantity) {
        // TODO LAB-2: yapay gecikme ekle (chaos delay) → race condition gözlemle
        long deadlineNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(stockReservationTimeoutMs);

        checkDeadline(deadlineNs, "reserveStock");
        maybeDelay("reserveStock");
        checkDeadline(deadlineNs, "reserveStock");
        Inventory inv = inventoryRepository.findByProductIdWithLock(productId)
                .orElseThrow(() -> new NotFoundException("Inventory not found: " + productId));

        if (!inv.canReserve(quantity)) {
            throw new InsufficientStockException(productId, inv.availableQuantity(), quantity);
        }

        inv.reserve(quantity);
        inventoryRepository.save(inv);
        checkDeadline(deadlineNs, "reserveStock");

        auditService.log("STOCK_RESERVED", "Inventory", productId,
                "qty=" + quantity + " remaining=" + inv.availableQuantity());
        log.info("Stock reserved productId={} qty={} available={}", productId, quantity, inv.availableQuantity());
    }

    /** Sipariş iptalinde rezervasyonu geri bırak. */
    @Transactional
    public void release(Long productId, int quantity) {
        Inventory inv = inventoryRepository.findByProductIdWithLock(productId)
                .orElseThrow(() -> new NotFoundException("Inventory not found: " + productId));

        inv.release(quantity);
        inventoryRepository.save(inv);

        auditService.log("STOCK_RELEASED", "Inventory", productId, "qty=" + quantity);
        log.info("Stock released productId={} qty={}", productId, quantity);
    }

    /** Sipariş tesliminde fiziksel stoktan düş. */
    @Transactional
    public void deduct(Long productId, int quantity) {
        Inventory inv = inventoryRepository.findByProductIdWithLock(productId)
                .orElseThrow(() -> new NotFoundException("Inventory not found: " + productId));

        inv.deduct(quantity);
        inventoryRepository.save(inv);

        auditService.log("STOCK_DEDUCTED", "Inventory", productId,
                "qty=" + quantity + " remaining=" + inv.availableQuantity());
    }

    /** Manuel stok ekle (yeni sevkiyat geldiğinde). */
    @Transactional
    public void addStock(Long productId, int quantity) {
        Inventory inv = inventoryRepository.findByProductIdWithLock(productId)
                .orElseThrow(() -> new NotFoundException("Inventory not found: " + productId));

        inv.setQuantity(inv.getQuantity() + quantity);
        inventoryRepository.save(inv);

        auditService.log("STOCK_ADDED", "Inventory", productId,
                "added=" + quantity + " total=" + inv.getQuantity());
        log.info("Stock added productId={} qty={} total={}", productId, quantity, inv.getQuantity());
    }

    private void maybeDelay(String operation) {
        if (!chaosDelayEnabled || !targetsOperation(operation)) {
            return;
        }

        long delayMs = chaosDelayFixedMs + randomJitterMs();
        if (delayMs <= 0) {
            return;
        }

        try {
            Thread.sleep(delayMs);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Chaos delay interrupted", ex);
        }
    }

    private boolean targetsOperation(String operation) {
        if (chaosDelayTargetOperations == null || chaosDelayTargetOperations.length == 0) {
            return true;
        }

        return Arrays.stream(chaosDelayTargetOperations)
                .anyMatch(operation::equals);
    }

    private long randomJitterMs() {
        if (chaosDelayJitterMs <= 0) {
            return 0;
        }

        return ThreadLocalRandom.current().nextLong(chaosDelayJitterMs + 1);
    }

    private void checkDeadline(long deadlineNs, String operation) {
        if (System.nanoTime() > deadlineNs) {
            throw timeout(operation, stockReservationTimeoutMs);
        }
    }

    private ResponseStatusException timeout(String operation, long timeoutMs) {
        return new ResponseStatusException(
                HttpStatus.GATEWAY_TIMEOUT,
                "%s exceeded deadline of %d ms".formatted(operation, timeoutMs)
        );
    }
}
