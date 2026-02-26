package com.msgpipeline.handler;

// Importaciones de AWS Lambda Events — modelos del evento SQS
import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.SQSEvent;
import com.amazonaws.services.lambda.runtime.events.SQSEvent.SQSMessage;
// Importaciones del modelo y del SDK de DynamoDB
import com.msgpipeline.model.MessageRecord;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
// Importaciones de Spring para inyección de dependencias
import org.springframework.stereotype.Component;
// Importaciones de Java estándar
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.logging.Logger;

// @Component registra esta clase como un bean de Spring,
// permitiendo que Spring la gestione e inyecte dependencias
@Component
// RequestHandler<SQSEvent, String>: Interface de AWS Lambda que define
// el tipo de evento de entrada (SQSEvent) y el tipo de salida (String)
public class SqsMessageHandler implements RequestHandler<SQSEvent, String> {
    // Logger estándar de Java para registrar información de procesamiento
    private static final Logger logger = Logger.getLogger(SqsMessageHandler.class.getName());
    // Nombre de la tabla DynamoDB — se lee de la variable de entorno TABLE_NAME
    // Si no está definida, usa 'msg-pipeline-messages' como valor por defecto
    private static final String TABLE_NAME = System.getenv("TABLE_NAME") != null ? System.getenv("TABLE_NAME")
            : "msg-pipeline-messages";
    // Cliente de DynamoDB — se crea una sola vez (static) para reutilizarlo
    // entre invocaciones del Lambda (mejora el rendimiento en invocaciones
    // calientes)
    private static final DynamoDbClient dynamoDbClient = DynamoDbClient.builder()
            // Región donde está la tabla DynamoDB
            .region(Region.US_EAST_1)
            // .build() construye el cliente con la configuración definida
            .build();

    // handleRequest es el método que AWS Lambda invoca automáticamente
    // cuando recibe un evento de SQS
    // @param event - El evento SQS que contiene una lista de mensajes
    // @param context - Contexto del Lambda (información de la ejecución)
    // @return String - Mensaje de resultado del procesamiento
    @Override
    public String handleRequest(SQSEvent event, Context context) {
        // Log: muestra cuántos mensajes llegaron en este lote
        logger.info("Received " + event.getRecords().size() + " messages from SQS");
        // Itera sobre cada mensaje del lote (SQS puede enviar hasta 10 a la vez)
        for (SQSMessage sqsMessage : event.getRecords()) {
            // Intenta procesar el mensaje — si falla, registra el error
            // pero continúa con los demás mensajes del lote
            try {
                processMessage(sqsMessage, context);
            } catch (Exception e) {
                // Log del error con el ID del mensaje para trazabilidad
                logger.severe("Error processing message " + sqsMessage.getMessageId()
                        + ": " + e.getMessage());
                // Relanzar la excepción hace que SQS reencole el mensaje
                throw new RuntimeException("Failed to process message", e);
            }
        }
        // Retorna confirmación de procesamiento exitoso
        return "Successfully processed " + event.getRecords().size() + " messages";
    }

    // Método privado que procesa un mensaje individual de SQS
    // Extrae el contenido y lo guarda en DynamoDB
    private void processMessage(SQSMessage sqsMessage, Context context) {
        // Obtiene el cuerpo del mensaje (el JSON enviado por la API)
        String messageBody = sqsMessage.getBody();
        // Log del contenido del mensaje para debugging
        logger.info("Processing message body: " + messageBody);
        // Genera un UUID único como identificador del registro en DynamoDB
        // Esto será la clave primaria (messageId) de la tabla
        String messageId = UUID.randomUUID().toString();
        // Construye el objeto MessageRecord con todos los campos necesarios
        MessageRecord record = MessageRecord.builder()
                // ID único generado por nosotros — clave primaria en DynamoDB
                .messageId(messageId)
                // Cuerpo original del mensaje tal como llegó de SQS
                .body(messageBody)
                // Marca de tiempo actual en formato ISO-8601 (ej: 2026-02-24T10:30:00Z)
                .processedAt(Instant.now().toString())
                // ID interno de SQS — útil para rastrear el mensaje en la cola
                .sqsMessageId(sqsMessage.getMessageId())
                // Estado del procesamiento
                .status("PROCESSED")
                .build();
        // Guarda el registro en DynamoDB
        saveToDb(record);
        // Log de confirmación de guardado exitoso
        logger.info("Saved message " + messageId + " to DynamoDB table " + TABLE_NAME);
    }

    // Método privado que construye el item de DynamoDB y lo guarda
    private void saveToDb(MessageRecord record) {
        // DynamoDB almacena items como Map<String, AttributeValue>
        // Cada entrada del mapa es un atributo (columna) del item
        Map<String, AttributeValue> item = new HashMap<>();
        // Agrega el messageId — clave primaria, tipo String (S)
        item.put("messageId",
                AttributeValue.builder().s(record.getMessageId()).build());
        // Agrega el cuerpo del mensaje, tipo String (S)
        item.put("body",
                AttributeValue.builder().s(record.getBody()).build());
        // Agrega la marca de tiempo de procesamiento, tipo String (S)
        item.put("processedAt",
                AttributeValue.builder().s(record.getProcessedAt()).build());
        // Agrega el ID de SQS original, tipo String (S)
        item.put("sqsMessageId",
                AttributeValue.builder().s(record.getSqsMessageId()).build());
        // Agrega el estado del procesamiento, tipo String (S)
        item.put("status",
                AttributeValue.builder().s(record.getStatus()).build());
        // Construye la solicitud PutItem para DynamoDB
        // PutItem crea un nuevo item o reemplaza uno existente con la misma clave
        PutItemRequest putItemRequest = PutItemRequest.builder()
                // Nombre de la tabla donde se guardará el item
                .tableName(TABLE_NAME)
                // El item a guardar (mapa de atributos)
                .item(item)
                .build();
        // Ejecuta la operación PutItem — guarda el item en DynamoDB
        // Si hay un error (timeout, throttling, etc.) se lanza una excepción
        dynamoDbClient.putItem(putItemRequest);
    }
}