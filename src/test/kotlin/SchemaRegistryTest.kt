package org.example

import org.junit.jupiter.api.Test
import org.junit.platform.commons.logging.LoggerFactory.getLogger
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.Network
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.kafka.ConfluentKafkaContainer
import org.testcontainers.utility.DockerImageName
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse

@Testcontainers
class SchemaRegistryTest {

    val logger = getLogger(SchemaRegistryTest::class.java)

    companion object {
        val kafkaNetwork = Network.newNetwork()
    }

    @Container
    val kafkaContainer = ConfluentKafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:8.1.1"))
        .apply {
            withNetwork(kafkaNetwork)
            withListener("kafka:19092")
        }

    @Container
    val schemaRegistryContainer =
        GenericContainer<Nothing>(DockerImageName.parse("confluentinc/cp-schema-registry:8.1.1"))
            .apply {
                withExposedPorts(8085)
                withNetwork(kafkaNetwork)
                withNetworkAliases("schema-registry")
                withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
                withEnv("SCHEMA_REGISTRY_CUB_KAFKA_MIN_BROKERS", "1")
                withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://kafka:19092")
                withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8085")
                waitingFor(Wait.forHttp("/subjects").forStatusCode(200))
            }

    @Test
    fun jsonSchemaOpenModel() {
        checkCompatibilityTest(
            schemaType = "JSON",
            compatibility = "BACKWARD",
            schema1 = """
            {
                "type": "object",
                "properties": {
                    "id": {
                        "type": "integer",
                        "format": "int64",
                        "example": 1
                    },
                    "name": {
                        "type": "string",
                        "example": "Dogs"
                    }
                }
            }
            """.trimIndent(),
            schema2 = """
            {
                "type": "object",
                "properties": {
                    "id": {
                        "type": "integer",
                        "format": "int64",
                        "example": 1
                    },
                    "name": {
                        "type": "string",
                        "example": "Dogs"
                    },
                    "newAwesomeField": {
                        "type": "string",
                        "example": "Some awesome free text"
                    }
                }
            }
            """.trimIndent()
        )
    }

    @Test
    fun jsonSchemaClosedModel() {
        checkCompatibilityTest(
            schemaType = "JSON",
            compatibility = "BACKWARD",
            schema1 = """
            {
                "type": "object",
                "properties": {
                    "id": {
                        "type": "integer",
                        "format": "int64",
                        "example": 1
                    },
                    "name": {
                        "type": "string",
                        "example": "Dogs"
                    }
                },
                "additionalProperties": false
            }
            """.trimIndent(),
            schema2 = """
            {
                "type": "object",
                "properties": {
                    "id": {
                        "type": "integer",
                        "format": "int64",
                        "example": 1
                    },
                    "name": {
                        "type": "string",
                        "example": "Dogs"
                    },
                    "newAwesomeField": {
                        "type": "string",
                        "example": "Some awesome free text"
                    }
                },
                "additionalProperties": false
            }
            """.trimIndent()
        )
    }

    @Test
    fun jsonSchemaClosedModelForward() {
        checkCompatibilityTest(
            schemaType = "JSON",
            compatibility = "FORWARD",
            schema1 = """
            {
                "type": "object",
                "properties": {
                    "id": {
                        "type": "integer",
                        "format": "int64",
                        "example": 1
                    },
                    "name": {
                        "type": "string",
                        "example": "Dogs"
                    }
                },
                "additionalProperties": false
            }
            """.trimIndent(),
            schema2 = """
            {
                "type": "object",
                "properties": {
                    "id": {
                        "type": "integer",
                        "format": "int64",
                        "example": 1
                    },
                    "name": {
                        "type": "string",
                        "example": "Dogs"
                    },
                    "newAwesomeField": {
                        "type": "string",
                        "example": "Some awesome free text"
                    }
                },
                "additionalProperties": false
            }
            """.trimIndent()
        )
    }

    @Test
    fun jsonSchemaOpenModelForward() {
        checkCompatibilityTest(
            schemaType = "JSON",
            compatibility = "FORWARD",
            schema1 = """
            {
                "type": "object",
                "properties": {
                    "id": {
                        "type": "integer",
                        "format": "int64",
                        "example": 1
                    },
                    "name": {
                        "type": "string",
                        "example": "Dogs"
                    }
                }
            }
            """.trimIndent(),
            schema2 = """
            {
                "type": "object",
                "properties": {
                    "id": {
                        "type": "integer",
                        "format": "int64",
                        "example": 1
                    },
                    "name": {
                        "type": "string",
                        "example": "Dogs"
                    },
                    "newAwesomeField": {
                        "type": "string",
                        "example": "Some awesome free text"
                    }
                }
            }
            """.trimIndent()
        )
    }

    @Test
    fun jsonSchemaPatternFull() {
        checkCompatibilityTest(
            schemaType = "JSON",
            compatibility = "FULL",
            schema1 = """
            {
                "type": "object",
                "properties": {
                    "id": {
                        "type": "integer",
                        "format": "int64",
                        "example": 1
                    },
                    "name": {
                        "type": "string",
                        "example": "Dogs"
                    }
                },
                "patternProperties": {
                    "^s_": { "type": "string" },
                    "^i_": { "type": "integer" }
                },
                "additionalProperties": false
            }
            """.trimIndent(),
            schema2 = """
            {
                "type": "object",
                "properties": {
                    "id": {
                        "type": "integer",
                        "format": "int64",
                        "example": 1
                    },
                    "name": {
                        "type": "string",
                        "example": "Dogs"
                    },
                    "s_newAwesomeField": {
                        "type": "string",
                        "example": "Some awesome free text"
                    },
                    "i_newAwesomeField": {
                        "type": "integer",
                        "example": 1234
                    }
                },
                "patternProperties": {
                    "^s_": { "type": "string" },
                    "^i_": { "type": "integer" }
                },
                "additionalProperties": false
            }
            """.trimIndent()
        )
    }

    @Test
    fun avroFull() {
        checkCompatibilityTest(
            schemaType = "AVRO",
            compatibility = "FULL",
            schema1 = """
            {
              "type": "record",
              "name": "Category",
              "fields": [
                {
                  "name": "id",
                  "type": "long"
                },
                {
                  "name": "name",
                  "type": "string"
                }
              ]
            }
            """.trimIndent(),
            schema2 = """
            {
              "type": "record",
              "name": "Category",
              "fields": [
                {
                  "name": "id",
                  "type": "long"
                },
                {
                  "name": "name",
                  "type": "string"
                },
                {
                  "name": "newAwesomeField",
                  "type": ["null", "string"],
                  "default": null
                }
              ]
            }
            """.trimIndent()
        )
    }

    fun checkCompatibilityTest(schemaType: String, compatibility: String, schema1: String, schema2: String) {
        val externalSrPort = schemaRegistryContainer.getMappedPort(8085)
        val getResponse = HttpClient.newHttpClient().send(
            HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:$externalSrPort/subjects/category/versions")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        )
        logger.info { "Starting with no schemas in the registry ${getResponse.body()}" }

        val setModeResponse = HttpClient.newHttpClient().send(
            HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:$externalSrPort/config/category")).PUT(
                    HttpRequest.BodyPublishers.ofString("""
                        {
                          "compatibility": "$compatibility"
                        }
                    """.trimIndent())
                ).build(),
            HttpResponse.BodyHandlers.ofString()
        )
        logger.info { "Compatibility set as: ${setModeResponse.body()}" }

        val escapedSchema = schema1
            .replace("\"", "\\\"")
            .replace("\n", "")
            .replace("\r", "")

        val postResponse = HttpClient.newHttpClient().send(
            HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:$externalSrPort/subjects/category/versions"))
                .POST(HttpRequest.BodyPublishers.ofString("""
                    {
                        "version": 1,
                        "schema": "$escapedSchema",
                        "schemaType": "$schemaType"
                    }
                """.trimIndent())).build(),
            HttpResponse.BodyHandlers.ofString()
        )
        logger.info { "Registered schema version 1: ${postResponse.body()}" }

        val escapedSchema2 = schema2
            .replace("\"", "\\\"")
            .replace("\n", "")
            .replace("\r", "")

        val postResponse2 = HttpClient.newHttpClient().send(
            HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:$externalSrPort/subjects/category/versions"))
                .POST(HttpRequest.BodyPublishers.ofString("""
                    {
                        "version": 2,
                        "schema": "$escapedSchema2",
                        "schemaType": "$schemaType"
                    }
                """.trimIndent())).build(),
            HttpResponse.BodyHandlers.ofString()
        )
        logger.info { "Registered schema version 2: ${postResponse2.body()}" }

    }
}