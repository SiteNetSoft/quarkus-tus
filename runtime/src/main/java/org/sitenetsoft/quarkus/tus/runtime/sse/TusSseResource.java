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
import jakarta.ws.rs.sse.Sse;
import jakarta.ws.rs.sse.SseEventSink;

import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;
import org.sitenetsoft.quarkus.tus.runtime.TusUploadAuthorizer;
import org.sitenetsoft.quarkus.tus.runtime.TusUtils;
import org.sitenetsoft.quarkus.tus.runtime.model.UploadInfo;
import org.sitenetsoft.quarkus.tus.runtime.spi.UploadStore;

import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;

@Path("/tus/events")
public class TusSseResource {

    private static final Logger LOG = Logger.getLogger(TusSseResource.class);

    @ConfigProperty(name = "quarkus.tus.sse-enabled", defaultValue = "true")
    boolean sseEnabled;

    @Inject
    TusSseService sseService;

    @Inject
    UploadStore uploadStore;

    @Inject
    TusUploadAuthorizer authorizer;

    @Inject
    Sse sse;

    private static final Duration STORE_TIMEOUT = Duration.ofSeconds(10);

    // The returned Uni keeps the response uncommitted until the lookup is done: a void sink method
    // would commit the 200 as soon as it returns, and a 404 could no longer be sent.
    @GET
    @Path("/{uploadId}")
    @Produces(MediaType.SERVER_SENT_EVENTS)
    public Uni<Void> streamUploadEvents(
            @PathParam("uploadId") String uploadId,
            @Context SecurityContext securityContext,
            @Context SseEventSink eventSink) {
        if (!sseEnabled) {
            throw new NotFoundException();
        }
        if (!TusUtils.isValidUuid(uploadId)) {
            try {
                eventSink.send(sse.newEventBuilder()
                        .name("error")
                        .data("{\"error\": \"Invalid upload ID format\"}")
                        .build());
                eventSink.close();
            } catch (Exception e) {
                LOG.debugf("Error sending error event: %s", e.getMessage());
            }
            return Uni.createFrom().voidItem();
        }

        String currentUserId = authorizer.currentUserId(securityContext);
        var requestContext = Vertx.currentContext();
        return uploadStore.findUploadInfo(uploadId)
                .ifNoItem().after(STORE_TIMEOUT).fail()
                // A store may complete on any thread; the request goes on where it started.
                .emitOn(command -> requestContext.runOnContext(v -> command.run()))
                .invoke(found -> {
                    // Registering a sink displaces any existing subscriber, so an unknown or unowned ID
                    // must not get this far. 404 rather than 403 keeps a denial indistinguishable from a
                    // missing upload.
                    UploadInfo info = found.orElse(null);
                    if (info == null || authorizer.isDenied(info, currentUserId)) {
                        throw new NotFoundException();
                    }
                    openStream(uploadId, eventSink);
                })
                .replaceWithVoid();
    }

    private void openStream(String uploadId, SseEventSink eventSink) {
        LOG.infof("SSE connection opened for upload: %s", uploadId);

        sseService.registerForUpload(uploadId, eventSink);

        try {
            eventSink.send(sse.newEventBuilder()
                    .name("connected")
                    .data("{\"uploadId\": \"" + uploadId + "\"}")
                    .build());
        } catch (Exception e) {
            LOG.debugf("Error sending initial SSE event for upload %s: %s", uploadId, e.getMessage());
            sseService.unregisterUpload(uploadId);
        }
    }
}
