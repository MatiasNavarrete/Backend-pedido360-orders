package com.example.pedidos360_orders.consumer;

import com.example.pedidos360_orders.dto.CatalogoEventoDto;
import com.example.pedidos360_orders.service.CatalogoEventoProcesadorService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class CatalogoEventoConsumer {

    private static final Logger log = LoggerFactory.getLogger(CatalogoEventoConsumer.class);

    private final CatalogoEventoProcesadorService procesador;

    public CatalogoEventoConsumer(CatalogoEventoProcesadorService procesador) {
        this.procesador = procesador;
    }

    @KafkaListener(topics = "${app.kafka.topicos.catalogo}", groupId = "${app.kafka.consumer.group-id}")
    public void consumir(ConsumerRecord<String, CatalogoEventoDto> record) {
        log.info("Evento de catálogo recibido [topico={}, particion={}, offset={}, clave={}]",
                record.topic(), record.partition(), record.offset(), record.key());
        procesador.procesar(record.value());
    }
}
