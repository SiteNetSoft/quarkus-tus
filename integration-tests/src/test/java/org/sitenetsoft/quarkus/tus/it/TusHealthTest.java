package org.sitenetsoft.quarkus.tus.it;

import static io.restassured.RestAssured.given;
import static org.hamcrest.CoreMatchers.containsString;

import org.junit.jupiter.api.Test;

import io.quarkus.test.junit.QuarkusTest;

@QuarkusTest
class TusHealthTest {

    @Test
    void testReadinessCheckIncludesTusStore() {
        given()
                .when().get("/q/health/ready")
                .then()
                .statusCode(200)
                .body(containsString("TUS Upload Store"))
                .body(containsString("UP"));
    }
}
