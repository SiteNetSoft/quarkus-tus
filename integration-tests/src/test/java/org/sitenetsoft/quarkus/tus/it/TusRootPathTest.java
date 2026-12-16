package org.sitenetsoft.quarkus.tus.it;

import static io.restassured.RestAssured.given;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Map;

import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.tus.client.runtime.TusClient;
import org.sitenetsoft.quarkus.tus.client.runtime.TusClientOptions;
import org.sitenetsoft.quarkus.tus.client.runtime.TusUploadRequest;
import org.sitenetsoft.quarkus.tus.client.runtime.model.TusUploadResult;
import org.sitenetsoft.quarkus.tus.client.runtime.source.UploadSource;

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.restassured.RestAssured;
import io.smallrye.mutiny.Multi;
import io.vertx.core.buffer.Buffer;

/**
 * With {@code quarkus.http.root-path} set, the endpoints live under it, and so must every
 * Location the server hands out. A Location without the prefix sent the client to a 404.
 */
@QuarkusTest
@TestProfile(TusRootPathTest.RootPathProfile.class)
class TusRootPathTest {

    public static class RootPathProfile implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of("quarkus.http.root-path", "/api");
        }
    }

    @Inject
    io.vertx.core.Vertx vertx;

    private static String url(String location) {
        return "http://localhost:" + RestAssured.port + location;
    }

    private static String create(int length, String concat) {
        var request = given()
                .header("Tus-Resumable", "1.0.0")
                .header("Upload-Length", String.valueOf(length));
        if (concat != null) {
            request.header("Upload-Concat", concat);
        }
        return request.when().post("/tus")
                .then().statusCode(201)
                .extract().header("Location");
    }

    private static void patch(String location, byte[] body) {
        given().basePath("")
                .header("Tus-Resumable", "1.0.0")
                .header("Upload-Offset", "0")
                .header("Content-Type", "application/offset+octet-stream")
                .body(body)
                .when().patch(url(location))
                .then().statusCode(204);
    }

    private static String offset(String location) {
        return given().basePath("")
                .header("Tus-Resumable", "1.0.0")
                .when().head(url(location))
                .then().statusCode(200)
                .extract().header("Upload-Offset");
    }

    @Test
    void creationLocationCarriesTheRootPath() {
        String location = create(10, null);
        assertTrue(location.startsWith("/api/tus/"), "Location without the root path: " + location);

        patch(location, new byte[10]);
        assertEquals("10", offset(location));
    }

    @Test
    void finalConcatenationLocationCarriesTheRootPath() {
        String a = create(4, "partial");
        String b = create(6, "partial");
        patch(a, new byte[4]);
        patch(b, new byte[6]);

        String location = given()
                .header("Tus-Resumable", "1.0.0")
                .header("Upload-Concat", "final;" + a + " " + b)
                .when().post("/tus")
                .then().statusCode(201)
                .extract().header("Location");
        assertTrue(location.startsWith("/api/tus/"), "Location without the root path: " + location);
        assertEquals("10", offset(location));
    }

    @Test
    void bundledClientUploadsThroughTheRootPath() {
        TusClient client = TusClient.create(vertx,
                TusClientOptions.builder("http://localhost:" + RestAssured.port + "/api/tus").build());
        try {
            byte[] body = "hello root path".getBytes();
            TusUploadResult result = client.upload(TusUploadRequest.builder(
                    UploadSource.oneShot(Multi.createFrom().item(Buffer.buffer(body)),
                            body.length))
                    .build())
                    .await().atMost(Duration.ofSeconds(10));
            assertTrue(result.url().contains("/api/tus/"), "client resolved to " + result.url());
            assertEquals(body.length,
                    client.protocol().offset(result.url()).await().atMost(Duration.ofSeconds(5)));
        } finally {
            client.close();
        }
    }
}
