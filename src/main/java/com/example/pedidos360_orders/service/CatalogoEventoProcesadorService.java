package com.example.pedidos360_orders.service;

import com.example.pedidos360_orders.dto.CatalogoEventoDto;
import com.example.pedidos360_orders.enums.EstadoPedido;
import com.example.pedidos360_orders.repository.PedidoRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class CatalogoEventoProcesadorService {

    private static final Logger log = LoggerFactory.getLogger(CatalogoEventoProcesadorService.class);

    private final PedidoRepository pedidoRepository;

    public CatalogoEventoProcesadorService(PedidoRepository pedidoRepository) {
        this.pedidoRepository = pedidoRepository;
    }

    public void procesar(CatalogoEventoDto evento) {
        if (evento == null || evento.evento() == null || evento.evento().isBlank()) {
            throw new IllegalArgumentException("Evento de catálogo inválido: sin tipo de evento");
        }
        if (evento.productoId() == null) {
            throw new IllegalArgumentException("Evento de catálogo inválido: sin productoId");
        }
        switch (evento.evento()) {
            case "ALERTA_STOCK_BAJO" -> {
                long pendientes = pedidoRepository.findAll().stream()
                        .filter(p -> evento.productoId().equals(p.getProductoId())
                                && p.getEstado() == EstadoPedido.CREADO)
                        .count();
                log.warn("Alerta de stock bajo del producto {}: {} pedido(s) en estado CREADO podrían no cumplirse. Detalle={}",
                        evento.productoId(), pendientes, evento.detalle());
            }
            case "STOCK_REDUCIDO", "PRODUCTO_CREADO" ->
                    log.info("Catálogo informó {} para el producto {}: {}",
                            evento.evento(), evento.productoId(), evento.detalle());
            default -> log.info("Evento de catálogo '{}' registrado sin acción", evento.evento());
        }
    }
}
