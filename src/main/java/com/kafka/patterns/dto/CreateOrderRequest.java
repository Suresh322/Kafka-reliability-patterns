package com.kafka.patterns.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
@Schema(description = "Request body to create a new order and publish an order event")
public class CreateOrderRequest {

    @NotBlank
    @Schema(description = "Customer identifier", example = "cust-001")
    private String customerId;

    @NotBlank
    @Schema(description = "Product identifier", example = "prod-laptop-42")
    private String productId;

    @Min(1)
    @Schema(description = "Quantity ordered", example = "2")
    private int quantity;

    @NotNull
    @Positive
    @Schema(description = "Total order amount", example = "1999.99")
    private BigDecimal amount;
}
