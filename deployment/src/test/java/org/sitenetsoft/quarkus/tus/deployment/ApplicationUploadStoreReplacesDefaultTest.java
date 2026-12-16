package org.sitenetsoft.quarkus.tus.deployment;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import java.util.List;
import java.util.Optional;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.sitenetsoft.quarkus.tus.runtime.model.UploadInfo;
import org.sitenetsoft.quarkus.tus.runtime.spi.UploadStore;

import io.quarkus.arc.ClientProxy;
import io.quarkus.test.QuarkusExtensionTest;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.buffer.Buffer;

/**
 * A plain {@code @ApplicationScoped} store of the application replaces the bundled local file store,
 * without {@code @Alternative} or {@code @Priority}.
 */
public class ApplicationUploadStoreReplacesDefaultTest {

    @RegisterExtension
    static final QuarkusExtensionTest TEST = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClass(ApplicationStore.class));

    @Inject
    UploadStore store;

    @Test
    public void usesTheApplicationStore() {
        assertInstanceOf(ApplicationStore.class, ClientProxy.unwrap(store));
    }

    @ApplicationScoped
    public static class ApplicationStore implements UploadStore {

        @Override
        public Uni<Optional<UploadInfo>> findUploadInfo(String id) {
            return Uni.createFrom().item(Optional.empty());
        }

        @Override
        public Uni<String> createUpload(UploadInfo info) {
            return Uni.createFrom().failure(new UnsupportedOperationException());
        }

        @Override
        public Uni<Void> updateUploadInfo(String id, UploadInfo info) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Long> stageChunk(String id, long offset, Multi<Buffer> data, long expectedLength) {
            return Uni.createFrom().failure(new UnsupportedOperationException());
        }

        @Override
        public Uni<Void> commitChunk(String id, long offset, long bytesStaged) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Void> abortChunk(String id, long offset) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Void> concatenate(String finalId, List<String> sourceIds) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Boolean> discardUpload(String id) {
            return Uni.createFrom().item(false);
        }

        @Override
        public Uni<Boolean> acquireLock(String id) {
            return Uni.createFrom().item(true);
        }

        @Override
        public Uni<Void> releaseLock(String id) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<List<String>> cleanupExpiredUploads() {
            return Uni.createFrom().item(List.of());
        }
    }
}
