package com.example.pedidos360_orders.service;

import com.example.pedidos360_orders.dto.OrdenEventoDto;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;

@Service
public class OrdersKafkaProducerService {

    private static final Logger log = LoggerFactory.getLogger(OrdersKafkaProducerService.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String topicoPedidos;
    private final String topicoEstados;

    public OrdersKafkaProducerService(
            KafkaTemplate<String, Object> kafkaTemplate,
            @Value("${app.kafka.topicos.pedidos}") String topicoPedidos,
            @Value("${app.kafka.topicos.estados}") String topicoEstados
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.topicoPedidos = topicoPedidos;
        this.topicoEstados = topicoEstados;
    }

    public void publicarPedidoCreado(Long pedidoId, Long productoId, Integer cantidad, String estado) {
        OrdenEventoDto mensaje = new OrdenEventoDto(
                "PEDIDO_CREADO",
                pedidoId,
                productoId,
                cantidad,
                estado,
                Instant.now()
        );
        enviar(topicoPedidos, String.valueOf(pedidoId), mensaje);
    }

    public void publicarEstadoActualizado(Long pedidoId, Long productoId, Integer cantidad, String nuevoEstado) {
        OrdenEventoDto mensaje = new OrdenEventoDto(
                "ESTADO_ACTUALIZADO",
                pedidoId,
                productoId,
                cantidad,
                nuevoEstado,
                Instant.now()
        );
        enviar(topicoEstados, String.valueOf(pedidoId), mensaje);
    }

    private void enviar(String topico, String key, OrdenEventoDto mensaje) {
        kafkaTemplate.send(topico, key, mensaje)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Error enviando evento a Kafka [topico={}, pedidoId={}]: {}",
                                topico, mensaje.pedidoId(), ex.getMessage());
                    } else if (result != null) {
                        log.info("Evento de orden enviado a Kafka [topico={}, particion={}, offset={}, evento={}]",
                                topico,
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset(),
                                mensaje.evento());
                    }
                });
    }
}