package com.example.pedidos360_orders.dto;

import java.time.Instant;

public record OrdenEventoDto(
        String evento,
        Long pedidoId,
        Long productoId,
        Integer cantidad,
        String estado,
        Instant timestamp
) {}