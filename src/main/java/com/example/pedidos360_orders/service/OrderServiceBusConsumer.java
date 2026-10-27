package com.example.pedidos360_orders.service;

import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusProcessorClient;
import com.azure.messaging.servicebus.ServiceBusReceivedMessageContext;
import com.example.pedidos360_orders.repository.PedidoRepository;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class OrderServiceBusConsumer {

    private static final Logger logger = LoggerFactory.getLogger(OrderServiceBusConsumer.class);

    private final String connectionString;
    private final String queueName;
    private final PedidoRepository pedidoRepository;

    private ServiceBusProcessorClient processorClient;

    public OrderServiceBusConsumer(
            @Value("${spring.cloud.azure.servicebus.connection-string}") String connectionString,
            @Value("${app.mensajeria.cola-destino}") String queueName,
            PedidoRepository pedidoRepository) {
        this.connectionString = connectionString;
        this.queueName = queueName;
        this.pedidoRepository = pedidoRepository;
    }

    @PostConstruct
    public void startProcessor() {
        // Inicializa el procesador en segundo plano (equivalente a un consumidor concurrente / @RabbitListener)
        processorClient = new ServiceBusClientBuilder()
                .connectionString(connectionString)
                .processor()
                .queueName(queueName)
                .disableAutoComplete()
                .processMessage(this::processMessage)
                .processError(context -> logger.error("Error crítico en el procesador de Service Bus: {}", context.getException().getMessage()))
                .buildProcessorClient();

        processorClient.start();
        logger.info("Iniciado exitosamente el consumidor de Azure Service Bus para la cola: {}", queueName);
    }

    private void processMessage(ServiceBusReceivedMessageContext context) {
        String messageBody = context.getMessage().getBody().toString();
        long deliveryCount = context.getMessage().getDeliveryCount() + 1; // Control de intentos actuales

        logger.info("Mensaje recibido en Orders [Intento {}]: {}", deliveryCount, messageBody);

        try {
            if (messageBody == null || messageBody.isBlank()) {
                throw new IllegalArgumentException("El cuerpo del mensaje recibido está vacío o es inválido.");
            }
            // 1. Confirmación manual de mensajes (Manejo explícito de ACK)
            context.complete();
            logger.info("Mensaje procesado correctamente y confirmado con ACK.");

        } catch (Exception e) {
            logger.error("Fallo al procesar el mensaje en el intento {}: {}", deliveryCount, e.getMessage());

            // 2. Lógica de reintentos y envío a Dead Letter Queue (DLQ) tras 3 intentos
            if (deliveryCount >= 3) {
                logger.warn("El mensaje alcanzó el límite máximo de 3 reintentos. Derivando a Dead Letter Queue (DLQ)...");
                context.deadLetter();
            } else {
                // Si aún no llega a 3 intentos, abandonamos el mensaje para que Azure reintente
                context.abandon();
                logger.info("Mensaje abandonado para permitir un nuevo reintento por parte de Azure.");
            }
        }
    }

    @PreDestroy
    public void stopProcessor() {
        if (processorClient != null) {
            processorClient.close();
            logger.info("Consumidor de Azure Service Bus detenido correctamente.");
        }
    }
}