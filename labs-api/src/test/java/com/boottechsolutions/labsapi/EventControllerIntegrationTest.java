package com.boottechsolutions.labsapi;

import com.boottechsolutions.labsapi.dto.EventRequest;
import com.boottechsolutions.labsapi.dto.EventResponse;
import com.boottechsolutions.labsapi.model.EventType;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import static org.assertj.core.api.Assertions.assertThat;

// EmbeddedKafka does not support SASL_SSL — it starts a plain in-process
// broker, so the "test" profile overrides security.protocol back to
// PLAINTEXT (see application-test.yml). This verifies the producer wiring
// and HTTP contract; it does NOT exercise SASL/TLS/ACL negotiation. That
// gets validated against the real docker-compose stack — see the "Testing"
// section of the article for the end-to-end smoke test.
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@EmbeddedKafka(
        partitions = 3,
        topics = {"labs.events", "labs.events.DLT"},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers"
)
@DirtiesContext
class EventControllerIntegrationTest {

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void publishEvent_returns_accepted_with_event_id() {
        var request = new EventRequest(EventType.ORDER_CREATED, "order payload", "integration-test");

        var response = restTemplate.postForEntity("/api/events", request, EventResponse.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().status()).isEqualTo("ACCEPTED");
        assertThat(response.getBody().eventId()).isNotBlank();
    }

    @Test
    void publishEvent_returns_bad_request_for_missing_type() {
        var request = new EventRequest(null, "some payload", null);

        var response = restTemplate.postForEntity("/api/events", request, String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void publishEvent_returns_bad_request_for_blank_payload() {
        var request = new EventRequest(EventType.USER_REGISTERED, "  ", null);

        var response = restTemplate.postForEntity("/api/events", request, String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }
}
