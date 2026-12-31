package dev.tremula;

import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * What {@link TremulaClient#withIdentity(Object)} returns: the same connection, but all requests have the identity. It
 * isn't a {@link TremulaClient}, so that nothing can be used by mistake that wouldn't add that.
 */
public final class IdentifiedClient extends TremulaConnection {
    private final TremulaClient client;
    private final Identity identity;

    IdentifiedClient(TremulaClient client, Object identity) {
        this.client = client;
        this.identity = new Identity(identity);
    }

    @Override
    public Object call(Request request, boolean forwarded, Duration timeout) {
        Objects.requireNonNull(request, "request");
        return client.call(identity.on(request), forwarded, timeout);
    }

    @Override
    public List<Object> pipeline(List<Request> requests) {
        Objects.requireNonNull(requests, "requests");
        return client.pipeline(identity.on(requests));
    }

    @Override
    public boolean unsubscribe(TremulaSubscription sub) {
        return client.unsubscribe(sub);
    }

    @Override
    void sendNoReply(Request request) {
        client.sendNoReply(identity.on(request));
    }

    @Override
    TremulaSubscription subscribe(Request request, int bufferSize, boolean forwarded) {
        return client.subscribe(identity.on(request), bufferSize, forwarded);
    }
}
