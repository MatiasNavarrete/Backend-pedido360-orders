package com.example.pedidos360_orders.controller;

import com.example.pedidos360_orders.client.CatalogoClient;
import com.example.pedidos360_orders.entity.Pedido;
import com.example.pedidos360_orders.enums.EstadoPedido;
import com.example.pedidos360_orders.repository.PedidoRepository;
import com.example.pedidos360_orders.service.EventoProducerService;
import com.example.pedidos360_orders.service.OrdersKafkaProducerService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/orders")
public class PedidoController {

    @Autowired
    private PedidoRepository pedidoRepository;
    @Autowired
    private CatalogoClient catalogoClient;
    @Autowired
    private EventoProducerService eventoProducerService;
    @Autowired
    private OrdersKafkaProducerService ordersKafkaProducerService;

    @GetMapping
    public List<Pedido> listarTodos() {
        return pedidoRepository.findAll();
    }

    @PostMapping
    public Pedido crearPedido(@RequestBody Pedido pedido) {
        pedido.setEstado(EstadoPedido.CREADO);
        Pedido pedidoGuardado = pedidoRepository.save(pedido);

        eventoProducerService.emitir("{\"evento\": \"PEDIDO_CREADO\", \"pedidoId\": " + pedidoGuardado.getId() + "}");
        ordersKafkaProducerService.publicarPedidoCreado(
                pedidoGuardado.getId(),
                pedidoGuardado.getProductoId(),
                pedidoGuardado.getCantidad(),
                pedidoGuardado.getEstado().name()
        );

        return pedidoGuardado;
    }

    @PutMapping("/{id}/estado")
    public ResponseEntity<?> cambiarEstado(@PathVariable Long id, @RequestParam EstadoPedido nuevoEstado) {
        return pedidoRepository.findById(id).map(pedido -> {

            if (nuevoEstado == EstadoPedido.DESPACHADO &&
                    (pedido.getEstado() == EstadoPedido.CREADO || pedido.getEstado() == EstadoPedido.CANCELADO)) {
                return ResponseEntity.badRequest().body("Error: El pedido debe ser ACEPTADO antes de ser DESPACHADO.");
            }

            if (nuevoEstado == EstadoPedido.ACEPTADO && pedido.getEstado() != EstadoPedido.ACEPTADO) {
                try {
                    catalogoClient.reducirStock(pedido.getProductoId(), pedido.getCantidad());
                } catch (Exception e) {
                    return ResponseEntity.badRequest().body("Error: Stock insuficiente o producto no encontrado.");
                }
            }

            pedido.setEstado(nuevoEstado);
            pedidoRepository.save(pedido);

            eventoProducerService.emitir("{\"evento\": \"ESTADO_ACTUALIZADO\", \"pedidoId\": " + id + ", \"nuevoEstado\": \"" + nuevoEstado + "\"}");
            ordersKafkaProducerService.publicarEstadoActualizado(
                    pedido.getId(),
                    pedido.getProductoId(),
                    pedido.getCantidad(),
                    nuevoEstado.name()
            );

            return ResponseEntity.ok().body("Estado actualizado a: " + nuevoEstado);

        }).orElse(ResponseEntity.notFound().build());
    }
}