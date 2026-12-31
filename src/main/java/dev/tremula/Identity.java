package dev.tremula;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Somebody who uses the application, so that a client can do something on their behalf.
 */
final class Identity {
    static final String OPTION = "identity";

    private final Object value;

    /**
     * Throws without an identity, which would make this the application itself, and if the value can't be encoded.
     */
    Identity(Object value) {
        // A copy, so that nobody can change who this is afterwards.
        this.value = Cbor.decode(Cbor.encode(value));
        if (this.value == null) {
            throw new IllegalArgumentException(
                    "An identity can't be null. Without one, a request is from the application itself");
        }
    }

    /**
     * The same request on behalf of this user, whatever identity it had before.
     */
    Request on(Request request) {
        Map<String, Object> opts = request.getOpts() != null
                ? new LinkedHashMap<>(request.getOpts())
                : new LinkedHashMap<>();
        opts.put(OPTION, value);
        return request.withOpts(opts);
    }

    List<Request> on(List<Request> requests) {
        List<Request> out = new ArrayList<>(requests.size());
        for (Request request : requests) {
            out.add(on(request));
        }
        return out;
    }
}
