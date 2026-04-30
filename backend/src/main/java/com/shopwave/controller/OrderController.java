package com.shopwave.controller;

import com.shopwave.dto.OrderDto;
import com.shopwave.dto.PlaceOrderRequest;
import com.shopwave.service.OrderService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;
import java.util.List;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@RestController
@RequestMapping("/api/v1/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

    @Value("${shopwave.request-id.enabled:true}")
    private boolean requestIdEnabled;

    @Value("${shopwave.request-id.header-name:X-Request-Id}")
    private String requestIdHeaderName;

    @GetMapping("/{id}")
    public OrderDto getById(@PathVariable Long id) {
        return orderService.getById(id);
    }

    @GetMapping("/ref/{ref}")
    public OrderDto getByRef(@PathVariable String ref) {
        return orderService.getByRef(ref);
    }

    @GetMapping("/customer/{customerId}")
    public List<OrderDto> getByCustomer(@PathVariable Long customerId) {
        return orderService.getByCustomer(customerId);
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public ResponseEntity<OrderDto> place(
            @RequestHeader(value = "X-Idempotency-Key", required = false) String idempotencyKey,
            @RequestHeader(value = "X-Request-Id", required = false) String requestId,
            @Valid @RequestBody PlaceOrderRequest req) {
        log.info("[POST /orders] idempotencyKey={} requestId={}", idempotencyKey, requestId);
        String effectiveRequestId = (requestId == null || requestId.isBlank()) ? UUID.randomUUID().toString() : requestId;
        OrderDto created = orderService.placeOrder(req, idempotencyKey);
        ResponseEntity.BodyBuilder builder = ResponseEntity.status(HttpStatus.CREATED);
        if (requestIdEnabled) {
            builder.header(requestIdHeaderName, effectiveRequestId);
        }
        return builder.body(created);
    }

    @PostMapping("/{id}/confirm")
    public OrderDto confirm(@PathVariable Long id) {
        return orderService.confirm(id);
    }

    @PostMapping("/{id}/ship")
    public OrderDto ship(@PathVariable Long id) {
        return orderService.ship(id);
    }

    @PostMapping("/{id}/deliver")
    public OrderDto deliver(@PathVariable Long id) {
        return orderService.deliver(id);
    }

    @PostMapping("/{id}/cancel")
    public OrderDto cancel(@PathVariable Long id) {
        return orderService.cancel(id);
    }
}
