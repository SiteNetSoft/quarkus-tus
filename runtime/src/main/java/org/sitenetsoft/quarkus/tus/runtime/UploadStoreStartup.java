package org.sitenetsoft.quarkus.tus.runtime;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;

import org.sitenetsoft.quarkus.tus.runtime.spi.UploadStore;

import io.quarkus.arc.ClientProxy;
import io.quarkus.runtime.StartupEvent;

/**
 * Creates the {@link UploadStore} at application startup. A store checks its configuration and
 * loads its records when it is created; done lazily, a bad configuration would only fail the
 * first request, and the loading would run on that request's event loop.
 */
@ApplicationScoped
public class UploadStoreStartup {

    void onStart(@Observes StartupEvent event, UploadStore uploadStore) {
        ClientProxy.unwrap(uploadStore);
    }
}
