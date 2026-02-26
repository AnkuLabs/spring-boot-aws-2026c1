package com.msgpipeline.model;

// Lombok: genera automáticamente getters, setters, constructor vacío y toString
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

// @Data genera: getters, setters, equals, hashCode y toString
@Data
// @NoArgsConstructor genera un constructor sin argumentos (requerido para deserializaciónJSON)
@NoArgsConstructor
// @AllArgsConstructor genera un constructor con todos los campos
@AllArgsConstructor
// @Builder permite crear instancias con el patrón builder:MessageRecord.builder().field(val).build()
@Builder
public class MessageRecord {
    // Identificador único del mensaje — será la clave primaria en DynamoDB
    private String messageId;
    // Contenido original del mensaje recibido por la API
    private String body;
    // Marca de tiempo en la que se procesó el mensaje (formato ISO-8601)
    private String processedAt;
    // Identificador del mensaje dentro de SQS (útil para trazabilidad)
    private String sqsMessageId;
    // Estado del procesamiento: 'PROCESSED', 'ERROR', etc.
    private String status;
}