package ir.aliakrami.orderevent.dto;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import lombok.Data;

import java.math.BigDecimal;

/**
 * Inbound request payload for creating a new order event.
 * Validated before being handed off to the producer.
 */
@Data
public class CreateOrderRequest {

    @NotBlank(message = "customerId must not be blank")
    private String customerId;

    @NotNull(message = "totalAmount is required")
    @DecimalMin(value = "0.01", message = "totalAmount must be greater than zero")
    private BigDecimal totalAmount;

    @NotBlank(message = "currency must not be blank")
    @Size(min = 3, max = 3, message = "currency must be a 3-letter ISO code (e.g. USD)")
    private String currency;
}
