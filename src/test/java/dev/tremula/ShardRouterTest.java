package dev.tremula;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ShardRouterTest {

    @Test
    void officialFnv1aRoutingVectors() {
        ShardRouter router = new ShardRouter(256, 1, Map.of("sessions", 2));

        ShardRouter.RouteResult r1 = router.route("counter");
        assertTrue(r1.isSingleShard());
        assertEquals(99, r1.slot());
        assertEquals("counter", r1.ownerKey());

        ShardRouter.RouteResult r2 = router.route("users.42.name");
        assertTrue(r2.isSingleShard());
        assertEquals(51, r2.slot());
        assertEquals("users", r2.ownerKey());

        ShardRouter.RouteResult r3 = router.route("sessions.s1.user");
        assertTrue(r3.isSingleShard());
        assertEquals(140, r3.slot());
        assertEquals("sessions.s1", r3.ownerKey());

        ShardRouter.RouteResult r4 = router.route("sessions.s2");
        assertTrue(r4.isSingleShard());
        assertEquals(165, r4.slot());
        assertEquals("sessions.s2", r4.ownerKey());
    }

    @Test
    void scatterAndExpressionBoundaries() {
        ShardRouter router = new ShardRouter(256, 1, Map.of("sessions", 2));

        assertFalse(router.route(".").isSingleShard());
        assertNull(router.routeSlot(""));
        assertNull(router.routeSlot("sessions"));
        assertNull(router.routeSlot("*.name"));
        assertNull(router.routeSlot("sessions..user"));
        assertNull(router.routeSlot("sessions.*.user"));

        // Stops before bracket/filter expressions while preserving leading keys
        assertEquals(140, router.routeSlot("sessions.s1.cart[0].qty"));
        assertEquals(140, router.routeSlot("sessions.s1.cart[?(@.qty > 1)].sku"));
    }

    @Test
    void longestPrefixRuleWins() {
        ShardRouter router = new ShardRouter(256, 1, Map.of(
                "tenants", 2,
                "tenants.sessions", 3
        ));

        // Matches "tenants" -> depth 2
        ShardRouter.RouteResult r1 = router.route("tenants.acme.profile");
        assertEquals("tenants.acme", r1.ownerKey());

        // Matches "tenants.sessions" -> depth 3
        assertFalse(router.route("tenants.sessions").isSingleShard());
        ShardRouter.RouteResult r2 = router.route("tenants.sessions.abc.cart");
        assertEquals("tenants.sessions.abc", r2.ownerKey());
    }
}
