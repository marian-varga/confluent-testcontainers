Just run the test to see the schema registry requests for different scenarios

`mvn test`

...
```
org.example.SchemaRegistryTest checkCompatibilityTest
INFO: Registered schema version 1: {"id":1,"version":1,"guid":"e7fef951-7178-b920-08b4-df4f1228a3cd","schemaType":"JSON","metadata":{"properties":{"confluent:version":"1"}},"schema":"{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\",\"format\":\"int64\",\"example\":1},\"name\":{\"type\":\"string\",\"example\":\"Dogs\"}},\"patternProperties\":{\"^s_\":{\"type\":\"string\"},\"^i_\":{\"type\":\"integer\"}},\"additionalProperties\":false}"}
org.example.SchemaRegistryTest checkCompatibilityTest
INFO: Registered schema version 2: {"id":2,"version":2,"guid":"c9f6d505-c190-76da-1e2a-dc84beb744c9","schemaType":"JSON","metadata":{"properties":{"confluent:version":"2"}},"schema":"{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\",\"format\":\"int64\",\"example\":1},\"name\":{\"type\":\"string\",\"example\":\"Dogs\"},\"s_newAwesomeField\":{\"type\":\"string\",\"example\":\"Some awesome free text\"},\"i_newAwesomeField\":{\"type\":\"integer\",\"example\":1234}},\"patternProperties\":{\"^s_\":{\"type\":\"string\"},\"^i_\":{\"type\":\"integer\"}},\"additionalProperties\":false}"}
```