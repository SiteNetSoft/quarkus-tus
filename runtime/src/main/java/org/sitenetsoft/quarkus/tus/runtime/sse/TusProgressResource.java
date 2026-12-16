package org.sitenetsoft.quarkus.tus.runtime.sse;

import java.time.Duration;

import jakarta.inject.Inject;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.NotFoundException;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.SecurityContext;
import jakarta.ws.rs.sse.SseEventSink;

import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;
import org.sitenetsoft.quarkus.tus.runtime.TusUploadAuthorizer;
import org.sitenetsoft.quarkus.tus.runtime.TusUtils;
import org.sitenetsoft.quarkus.tus.runtime.UploadProgressService;
import org.sitenetsoft.quarkus.tus.runtime.model.UploadInfo;
import org.sitenetsoft.quarkus.tus.runtime.model.UploadProgress;
import org.sitenetsoft.quarkus.tus.runtime.spi.UploadStore;

import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;

@Path("/tus/progress")
public class TusProgressResource {

    private static final Logger LOG = Logger.getLogger(TusProgressResource.class);

    @ConfigProperty(name = "quarkus.tus.sse-enabled", defaultValue = "true")
    boolean sseEnabled;

    @Inject
    TusSseService sseService;

    @Inject
    UploadProgressService uploadProgressService;

    @Inject
    UploadStore uploadStore;

    @Inject
    TusUploadAuthorizer authorizer;

    private static final Duration STORE_TIMEOUT = Duration.ofSeconds(10);

    // The returned Uni keeps the response uncommitted until the lookup is done: a void sink method
    // would commit the 200 as soon as it returns, and a 404 could no longer be sent.
    @GET
    @Path("/{uploadID}")
    @Produces(MediaType.SERVER_SENT_EVENTS)
    public Uni<Void> streamProgress(
            @PathParam("uploadID") String uploadID,
            @Context SecurityContext securityContext,
            @Context SseEventSink eventSink) {
        if (!sseEnabled) {
            throw new NotFoundException();
        }

        // The stream reveals an upload's size and live byte counts, and registering a sink
        // displaces any existing subscriber — so an unknown or unowned ID must not get this
        // far. 404 rather than 403 keeps a denial indistinguishable from a missing upload.
        if (!TusUtils.isValidUuid(uploadID)) {
            throw new NotFoundException();
        }
        String currentUserId = authorizer.currentUserId(securityContext);
        var requestContext = Vertx.currentContext();
        return uploadStore.findUploadInfo(uploadID)
                .ifNoItem().after(STORE_TIMEOUT).fail()
                // A store may complete on any thread; the request goes on where it started.
                .emitOn(command -> requestContext.runOnContext(v -> command.run()))
                .invoke(found -> {
                    UploadInfo info = found.orElse(null);
                    if (info == null || authorizer.isDenied(info, currentUserId)) {
                        throw new NotFoundException();
                    }
                    openStream(uploadID, eventSink);
                })
                .replaceWithVoid();
    }

    private void openStream(String uploadID, SseEventSink eventSink) {
        LOG.infof("Registering SSE sink for uploadID=%s", uploadID);
        sseService.register(uploadID, eventSink);

        UploadProgress current = uploadProgressService.getProgress(uploadID);
        if (current != null) {
            sseService.sendProgress(uploadID, current);
        }
    }
}
