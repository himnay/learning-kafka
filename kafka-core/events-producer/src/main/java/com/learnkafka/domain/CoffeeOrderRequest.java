package com.learnkafka.domain;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

/**
 * REST input for POST /v1/coffee-orders. The producer builds the full Avro CoffeeOrder from it.
 * The sizes match the coffee_order columns: longer values are a 400, not a failed INSERT.
 */
public record CoffeeOrderRequest(
        @NotBlank @Size(max = 255) String name,
        @Size(max = 255) String nickName
) {}
