package com.example.pedidos360_orders.service;

import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import com.azure.messaging.servicebus.ServiceBusSenderClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class EventoProducerService {
    private final ServiceBusSenderClient senderClient;

    public EventoProducerService(
            @Value("${spring.cloud.azure.servicebus.connection-string}") String connectionString,
            @Value("${app.mensajeria.cola-destino}") String queueName) {
        this.senderClient = new ServiceBusClientBuilder()
                .connectionString(connectionString)
                .sender()
                .queueName(queueName)
                .buildClient();
    }

    public void emitir(String mensajeJson) {
        System.out.println("Simulación: Evento de compra enviado a la cola");
        //senderClient.sendMessage(new ServiceBusMessage(mensajeJson));
    }
}