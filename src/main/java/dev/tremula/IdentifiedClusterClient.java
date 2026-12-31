package dev.tremula;

import java.util.List;
import java.util.Objects;

/**
 * What {@link TremulaClusterClient#withIdentity(Object)} returns: the same client, but all requests have the identity.
 */
public final class IdentifiedClusterClient implements TremulaCommands {
    private final TremulaClusterClient client;
    private final Identity identity;

    IdentifiedClusterClient(TremulaClusterClient client, Object identity) {
        this.client = client;
        this.identity = new Identity(identity);
    }

    @Override
    public Object call(Request request) {
        Objects.requireNonNull(request, "request");
        return client.call(identity.on(request));
    }

    @Override
    public List<Object> pipeline(List<Request> requests) {
        Objects.requireNonNull(requests, "requests");
        return client.pipeline(identity.on(requests));
    }
}
