package com.example.pedidos360_orders.dto;

import java.time.Instant;

public record CatalogoEventoDto(
        String evento,
        Long productoId,
        Object detalle,
        Instant timestamp
) {}
