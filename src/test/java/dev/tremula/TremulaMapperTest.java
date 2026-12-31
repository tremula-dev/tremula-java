package dev.tremula;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Type;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class TremulaMapperTest {

    enum Role {
        ADMIN,
        MEMBER,
        GUEST
    }

    record CartItem(String sku, int qty, double price) {
    }

    record Session(
            @TremulaField("user_id") String userId,
            int views,
            Role role,
            List<CartItem> items,
            Set<String> tags,
            Map<String, CartItem> favorites,
            Optional<String> coupon,
            Optional<CartItem> featured,
            Instant createdAt,
            byte[] token,
            @TremulaField(ignore = true) String localOnly
    ) {
    }

    record NumericRecord(
            byte b,
            short s,
            int i,
            long l,
            float f,
            double d,
            boolean flag,
            char ch,
            Integer boxedInt,
            Double boxedDouble
    ) {
    }

    record ValidatedRecord(int positive) {
        ValidatedRecord {
            if (positive <= 0) {
                throw new IllegalArgumentException("positive must be > 0");
            }
        }
    }

    record Envelope<T>(String id, T payload, List<T> history) {
    }

    record WrappedOrder(Envelope<CartItem> envelope) {
    }

    record DuplicateWireRecord(
            @TremulaField("same") String a,
            @TremulaField("same") String b
    ) {
    }

    static class BaseEntity {
        @TremulaField("entity_id")
        private String id;

        public String getId() {
            return id;
        }

        public void setId(String id) {
            this.id = id;
        }
    }

    static class CustomerPojo extends BaseEntity {
        private String displayName;
        private int retries = 3;
        private Role role;
        private List<CartItem> orders;
        private Set<String> flags;
        private Map<String, CartItem> saved;
        private Optional<String> note;
        @TremulaField(ignore = true)
        private String secret;
        private transient String transientCache = "cached";

        public CustomerPojo() {
        }

        @TremulaField("display_name")
        public String getDisplayName() {
            return displayName;
        }

        public void setDisplayName(String displayName) {
            this.displayName = displayName;
        }

        public int getRetries() {
            return retries;
        }

        public void setRetries(int retries) {
            this.retries = retries;
        }

        public Role getRole() {
            return role;
        }

        public void setRole(Role role) {
            this.role = role;
        }

        public List<CartItem> getOrders() {
            return orders;
        }

        public void setOrders(List<CartItem> orders) {
            this.orders = orders;
        }

        public Set<String> getFlags() {
            return flags;
        }

        public void setFlags(Set<String> flags) {
            this.flags = flags;
        }

        public Map<String, CartItem> getSaved() {
            return saved;
        }

        public void setSaved(Map<String, CartItem> saved) {
            this.saved = saved;
        }

        public Optional<String> getNote() {
            return note;
        }

        public void setNote(Optional<String> note) {
            this.note = note;
        }

        public String getSecret() {
            return secret;
        }

        public void setSecret(String secret) {
            this.secret = secret;
        }

        public String getTransientCache() {
            return transientCache;
        }

        public void setTransientCache(String transientCache) {
            this.transientCache = transientCache;
        }
    }

    static class FieldOnlyPojo {
        String label;
        @TremulaField("item_count")
        int count;
        boolean active;
    }

    static class NoDefaultCtorPojo {
        final String name;

        NoDefaultCtorPojo(String name) {
            this.name = name;
        }
    }

    static class CyclicNode {
        String name;
        CyclicNode next;
    }

    abstract static class AbstractBean {
        String name;
    }

    @SuppressWarnings("unused")
    private List<CartItem> listOfCartItemsField;
    @SuppressWarnings("unused")
    private Set<String> setOfStringsField;
    @SuppressWarnings("unused")
    private Map<String, CartItem> mapOfCartItemsField;
    @SuppressWarnings("unused")
    private Map<Role, CartItem> enumKeyMapField;
    @SuppressWarnings("unused")
    private Optional<CartItem> optionalCartItemField;

    @Test
    void nestedRecordRoundTripsThroughCbor() {
        Instant created = Instant.parse("2026-05-01T12:34:56.123456789Z");
        byte[] token = new byte[]{0x01, 0x02, (byte) 0xfe, (byte) 0xff};
        Session original = new Session(
                "u-42",
                7,
                Role.ADMIN,
                List.of(new CartItem("SKU-1", 2, 19.99), new CartItem("SKU-2", 1, 5.50)),
                new LinkedHashSet<>(List.of("vip", "beta")),
                Map.of("primary", new CartItem("SKU-9", 4, 12.25)),
                Optional.of("SAVE20"),
                Optional.of(new CartItem("SKU-F", 1, 99.0)),
                created,
                token,
                "do-not-serialize"
        );

        Object raw = TremulaMapper.toValue(original);
        assertInstanceOf(Map.class, raw);
        @SuppressWarnings("unchecked")
        Map<String, Object> map = (Map<String, Object>) raw;

        // Wire naming & ignore
        assertEquals("u-42", map.get("user_id"));
        assertFalse(map.containsKey("userId"));
        assertFalse(map.containsKey("localOnly"));
        assertEquals("ADMIN", map.get("role"));
        assertEquals("SAVE20", map.get("coupon"));
        // Set preserved for CBOR Tag 258
        assertInstanceOf(Set.class, map.get("tags"));

        // Full CBOR wire round-trip (ints come back as Long, sets via Tag 258, Instant via Tag 0)
        byte[] encoded = Cbor.encode(raw);
        Object decoded = Cbor.decode(encoded);
        @SuppressWarnings("unchecked")
        Map<String, Object> decodedMap = (Map<String, Object>) decoded;
        assertEquals(7L, decodedMap.get("views"));
        assertInstanceOf(Set.class, decodedMap.get("tags"));
        assertEquals(created, decodedMap.get("createdAt"));

        Session hydrated = TremulaMapper.fromValue(decoded, Session.class);
        assertEquals("u-42", hydrated.userId());
        assertEquals(7, hydrated.views());
        assertEquals(Role.ADMIN, hydrated.role());
        assertEquals(original.items(), hydrated.items());
        assertEquals(Set.of("vip", "beta"), hydrated.tags());
        assertEquals(original.favorites(), hydrated.favorites());
        assertEquals(Optional.of("SAVE20"), hydrated.coupon());
        assertEquals(Optional.of(new CartItem("SKU-F", 1, 99.0)), hydrated.featured());
        assertEquals(created, hydrated.createdAt());
        assertArrayEquals(token, hydrated.token());
        assertNull(hydrated.localOnly());
    }

    @Test
    void recordDefaultsForMissingOptionalAndPrimitiveFields() {
        Map<String, Object> minimal = Map.of("user_id", "u-1");
        Session session = TremulaMapper.fromValue(minimal, Session.class);
        assertEquals("u-1", session.userId());
        assertEquals(0, session.views());
        assertNull(session.role());
        assertNull(session.items());
        assertNull(session.tags());
        assertEquals(Optional.empty(), session.coupon());
        assertEquals(Optional.empty(), session.featured());
        assertNull(session.createdAt());
        assertNull(session.token());
        assertNull(session.localOnly());

        // Empty Optional serializes to null and deserializes back to Optional.empty()
        Session withEmptyOptionals = new Session(
                "u-2", 0, Role.GUEST, List.of(), Set.of(), Map.of(),
                Optional.empty(), Optional.empty(), null, null, "ignored");
        Object cborRoundTripped = Cbor.decode(Cbor.encode(TremulaMapper.toValue(withEmptyOptionals)));
        Session back = TremulaMapper.fromValue(cborRoundTripped, Session.class);
        assertEquals(Optional.empty(), back.coupon());
        assertEquals(Optional.empty(), back.featured());
        assertEquals(Role.GUEST, back.role());
    }

    @Test
    void pojoWithGettersSettersInheritanceAndFieldOnlyInjection() {
        CustomerPojo customer = new CustomerPojo();
        customer.setId("cust-100");
        customer.setDisplayName("Ada Lovelace");
        customer.setRetries(5);
        customer.setRole(Role.MEMBER);
        customer.setOrders(List.of(new CartItem("BOOK-1", 1, 42.0)));
        customer.setFlags(new LinkedHashSet<>(List.of("verified", "early")));
        customer.setSaved(Map.of("wish", new CartItem("PEN-1", 3, 2.5)));
        customer.setNote(Optional.of("VIP customer"));
        customer.setSecret("top-secret");

        Object wire = TremulaMapper.toValue(customer);
        @SuppressWarnings("unchecked")
        Map<String, Object> wireMap = (Map<String, Object>) wire;
        assertEquals("cust-100", wireMap.get("entity_id"));
        assertEquals("Ada Lovelace", wireMap.get("display_name"));
        assertFalse(wireMap.containsKey("secret"));
        assertFalse(wireMap.containsKey("transientCache"));
        assertInstanceOf(Set.class, wireMap.get("flags"));

        Object decoded = Cbor.decode(Cbor.encode(wire));
        CustomerPojo hydrated = TremulaMapper.fromValue(decoded, CustomerPojo.class);
        assertEquals("cust-100", hydrated.getId());
        assertEquals("Ada Lovelace", hydrated.getDisplayName());
        assertEquals(5, hydrated.getRetries());
        assertEquals(Role.MEMBER, hydrated.getRole());
        assertEquals(List.of(new CartItem("BOOK-1", 1, 42.0)), hydrated.getOrders());
        assertEquals(Set.of("verified", "early"), hydrated.getFlags());
        assertEquals(Map.of("wish", new CartItem("PEN-1", 3, 2.5)), hydrated.getSaved());
        assertEquals(Optional.of("VIP customer"), hydrated.getNote());
        assertNull(hydrated.getSecret());
        assertEquals("cached", hydrated.getTransientCache());

        // Missing keys preserve POJO defaults & initialize null Optional to Optional.empty()
        CustomerPojo partial = TremulaMapper.fromValue(Map.of("display_name", "Grace"), CustomerPojo.class);
        assertEquals("Grace", partial.getDisplayName());
        assertEquals(3, partial.getRetries());
        assertEquals(Optional.empty(), partial.getNote());

        // Field-only POJO without getters/setters
        FieldOnlyPojo f = new FieldOnlyPojo();
        f.label = "box";
        f.count = 12;
        f.active = true;
        Object fWire = Cbor.decode(Cbor.encode(TremulaMapper.toValue(f)));
        FieldOnlyPojo fBack = TremulaMapper.fromValue(fWire, FieldOnlyPojo.class);
        assertEquals("box", fBack.label);
        assertEquals(12, fBack.count);
        assertTrue(fBack.active);
    }

    @Test
    void numericCoercionsAndPrimitives() {
        Map<String, Object> raw = new LinkedHashMap<>();
        raw.put("b", 12L);
        raw.put("s", 1234L);
        raw.put("i", 98765L);
        raw.put("l", 9_000_000_000L);
        raw.put("f", 2.5d);
        raw.put("d", 10L); // Long -> double
        raw.put("flag", Boolean.TRUE);
        raw.put("ch", "Z");
        raw.put("boxedInt", 42.0d); // integral double -> Integer
        raw.put("boxedDouble", 99L);

        NumericRecord nr = TremulaMapper.fromValue(raw, NumericRecord.class);
        assertEquals((byte) 12, nr.b());
        assertEquals((short) 1234, nr.s());
        assertEquals(98765, nr.i());
        assertEquals(9_000_000_000L, nr.l());
        assertEquals(2.5f, nr.f(), 1e-6f);
        assertEquals(10.0d, nr.d(), 1e-9d);
        assertTrue(nr.flag());
        assertEquals('Z', nr.ch());
        assertEquals(42, nr.boxedInt());
        assertEquals(99.0d, nr.boxedDouble(), 1e-9d);

        // Missing primitives get Java default values; missing wrappers stay null
        NumericRecord defaults = TremulaMapper.fromValue(Map.of(), NumericRecord.class);
        assertEquals((byte) 0, defaults.b());
        assertEquals((short) 0, defaults.s());
        assertEquals(0, defaults.i());
        assertEquals(0L, defaults.l());
        assertEquals(0.0f, defaults.f());
        assertEquals(0.0d, defaults.d());
        assertFalse(defaults.flag());
        assertEquals('\0', defaults.ch());
        assertNull(defaults.boxedInt());
        assertNull(defaults.boxedDouble());
    }

    @Test
    void genericTypesAndParameterizedRecords() throws Exception {
        Type listType = TremulaMapperTest.class.getDeclaredField("listOfCartItemsField").getGenericType();
        Type setType = TremulaMapperTest.class.getDeclaredField("setOfStringsField").getGenericType();
        Type mapType = TremulaMapperTest.class.getDeclaredField("mapOfCartItemsField").getGenericType();
        Type enumMapType = TremulaMapperTest.class.getDeclaredField("enumKeyMapField").getGenericType();
        Type optType = TremulaMapperTest.class.getDeclaredField("optionalCartItemField").getGenericType();

        List<Object> rawItems = List.of(
                Map.of("sku", "A", "qty", 1L, "price", 2.0d),
                Map.of("sku", "B", "qty", 3L, "price", 4.5d)
        );
        List<CartItem> items = TremulaMapper.fromValue(rawItems, listType);
        assertEquals(List.of(new CartItem("A", 1, 2.0), new CartItem("B", 3, 4.5)), items);

        // Set can be hydrated from either a Set (Tag 258) or a List
        Set<String> fromList = TremulaMapper.fromValue(List.of("x", "y", "x"), setType);
        assertEquals(Set.of("x", "y"), fromList);

        Map<String, CartItem> map = TremulaMapper.fromValue(
                Map.of("first", Map.of("sku", "K1", "qty", 2L, "price", 1.25d)),
                mapType
        );
        assertEquals(new CartItem("K1", 2, 1.25), map.get("first"));

        // Enum-keyed map round-trip
        Map<Role, CartItem> enumMap = Map.of(Role.ADMIN, new CartItem("VIP", 1, 0.0));
        Object wireEnumMap = Cbor.decode(Cbor.encode(TremulaMapper.toValue(enumMap)));
        Map<Role, CartItem> enumMapBack = TremulaMapper.fromValue(wireEnumMap, enumMapType);
        assertEquals(enumMap, enumMapBack);

        // Top-level Optional<CartItem>
        Optional<CartItem> present = TremulaMapper.fromValue(
                Map.of("sku", "O1", "qty", 1L, "price", 3.0d), optType);
        assertEquals(Optional.of(new CartItem("O1", 1, 3.0)), present);
        assertEquals(Optional.empty(), TremulaMapper.fromValue(null, optType));

        // Nested parameterized record Envelope<CartItem>
        WrappedOrder order = new WrappedOrder(new Envelope<>(
                "env-1",
                new CartItem("P1", 2, 10.0),
                List.of(new CartItem("P0", 1, 5.0))
        ));
        Object decodedOrder = Cbor.decode(Cbor.encode(TremulaMapper.toValue(order)));
        WrappedOrder hydratedOrder = TremulaMapper.fromValue(decodedOrder, WrappedOrder.class);
        assertEquals(order, hydratedOrder);

        // Instant parsed from RFC 3339 String as well as Instant instance
        Instant expectedInstant = Instant.parse("2026-07-04T10:20:30Z");
        assertEquals(expectedInstant, TremulaMapper.fromValue("2026-07-04T10:20:30Z", Instant.class));
        assertEquals(expectedInstant, TremulaMapper.fromValue(expectedInstant, Instant.class));

        // DAG (shared non-cyclic reference) is allowed
        CartItem shared = new CartItem("SHARED", 1, 1.0);
        List<CartItem> dag = new ArrayList<>();
        dag.add(shared);
        dag.add(shared);
        Object wireDag = TremulaMapper.toValue(dag);
        List<CartItem> dagBack = TremulaMapper.fromValue(wireDag, listType);
        assertEquals(dag, dagBack);
    }

    @Test
    void errorHandling() {
        // Null target types
        assertThrows(NullPointerException.class, () -> TremulaMapper.fromValue("x", (Class<?>) null));
        assertThrows(NullPointerException.class, () -> TremulaMapper.fromValue("x", (Type) null));

        // Unknown enum constant
        TremulaException badEnum = assertThrows(TremulaException.class,
                () -> TremulaMapper.fromValue("SUPERUSER", Role.class));
        assertTrue(badEnum.getMessage().contains("SUPERUSER"));

        // Numeric overflow / non-integral / wrong type
        assertThrows(TremulaException.class, () -> TremulaMapper.fromValue(Long.MAX_VALUE, int.class));
        assertThrows(TremulaException.class, () -> TremulaMapper.fromValue(1000L, byte.class));
        assertThrows(TremulaException.class, () -> TremulaMapper.fromValue(100_000L, short.class));
        assertThrows(TremulaException.class, () -> TremulaMapper.fromValue(3.14d, int.class));
        assertThrows(TremulaException.class, () -> TremulaMapper.fromValue("42", int.class));
        assertThrows(TremulaException.class, () -> TremulaMapper.fromValue(123L, String.class));
        assertThrows(TremulaException.class, () -> TremulaMapper.fromValue("not-a-date", Instant.class));

        // Structure mismatch
        assertThrows(TremulaException.class, () -> TremulaMapper.fromValue("not-a-map", CartItem.class));
        assertThrows(TremulaException.class, () -> TremulaMapper.fromValue("not-a-map", CustomerPojo.class));
        assertThrows(TremulaException.class, () -> TremulaMapper.fromValue("not-a-list", List.class));
        assertThrows(TremulaException.class, () -> TremulaMapper.fromValue("not-a-set", Set.class));
        assertThrows(TremulaException.class, () -> TremulaMapper.fromValue(List.of("a"), Map.class));

        // Non-string map keys on serialization
        assertThrows(TremulaException.class, () -> TremulaMapper.toValue(Map.of(123, "val")));

        // POJO missing no-arg constructor
        TremulaException noCtor = assertThrows(TremulaException.class,
                () -> TremulaMapper.fromValue(Map.of("name", "x"), NoDefaultCtorPojo.class));
        assertTrue(noCtor.getMessage().contains("no-arg constructor"));

        // Abstract class
        assertThrows(TremulaException.class,
                () -> TremulaMapper.fromValue(Map.of("name", "x"), AbstractBean.class));

        // Cyclic POJO
        CyclicNode a = new CyclicNode();
        a.name = "a";
        CyclicNode b = new CyclicNode();
        b.name = "b";
        a.next = b;
        b.next = a;
        TremulaException cycle = assertThrows(TremulaException.class, () -> TremulaMapper.toValue(a));
        assertTrue(cycle.getMessage().toLowerCase().contains("cyclic"));

        // Duplicate @TremulaField wire name
        assertThrows(TremulaException.class,
                () -> TremulaMapper.toValue(new DuplicateWireRecord("1", "2")));

        // Record compact constructor validation failure
        TremulaException invalid = assertThrows(TremulaException.class,
                () -> TremulaMapper.fromValue(Map.of("positive", -5L), ValidatedRecord.class));
        assertNotNull(invalid.getCause());
        assertInstanceOf(IllegalArgumentException.class, invalid.getCause());
        assertTrue(Objects.requireNonNull(invalid.getCause().getMessage()).contains("positive"));
    }
}
