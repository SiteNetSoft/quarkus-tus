package org.sitenetsoft.quarkus.tus.it;

import jakarta.inject.Inject;

import org.sitenetsoft.quarkus.tus.client.runtime.TusClient;

import io.quarkus.test.junit.QuarkusTest;

@QuarkusTest
class TusClientInjectionTest extends TusClientTestBase {

    @Inject
    TusClient tusClient;

    @Override
    protected TusClient client() {
        return tusClient;
    }
}
