package dev.tremula;

import java.lang.reflect.Array;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.InaccessibleObjectException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.RecordComponent;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Zero-dependency Java 17+ reflection mapper between Java domain objects (records, POJOs,
 * enums, collections, {@link Optional}, {@link Instant}, {@code byte[]}) and Tremula's
 * CBOR-native value tree ({@link Map}, {@link List}, {@link Set}, primitives/wrappers,
 * {@link String}, {@link Instant}, {@code byte[]}).
 */
public final class TremulaMapper {

    private static final double MIN_LONG_DOUBLE = -9223372036854775808.0d;
    private static final double MAX_LONG_EXCLUSIVE_DOUBLE = 9223372036854775808.0d;

    private static final ClassValue<RecordPlan> RECORD_PLANS = new ClassValue<>() {
        @Override
        protected RecordPlan computeValue(Class<?> type) {
            return buildRecordPlan(type);
        }
    };

    private static final ClassValue<PojoPlan> POJO_PLANS = new ClassValue<>() {
        @Override
        protected PojoPlan computeValue(Class<?> type) {
            return buildPojoPlan(type);
        }
    };

    private TremulaMapper() {
    }

    /**
     * Recursively converts a Java value, record, or POJO into a CBOR-encodable Tremula value tree.
     *
     * <p>{@link Set} instances are preserved as {@link LinkedHashSet} so {@link Cbor} encodes them
     * using CBOR Tag 258. {@link Optional} values are unwrapped or mapped to {@code null}.
     * {@link Enum} values are converted to {@link Enum#name()}.
     */
    public static Object toValue(Object obj) {
        if (obj == null) {
            return null;
        }
        return toValue(obj, new IdentityHashMap<>(), 0);
    }

    /**
     * Reconstructs an instance of {@code targetClass} from a raw Tremula CBOR value.
     */
    public static <T> T fromValue(Object raw, Class<T> targetClass) {
        Objects.requireNonNull(targetClass, "targetClass");
        return fromValue(raw, (Type) targetClass);
    }

    /**
     * Reconstructs an instance of {@code genericType} (including parameterized types such as
     * {@code List<Child>}, {@code Set<String>}, {@code Map<String, Child>}, or {@code Optional<T>})
     * from a raw Tremula CBOR value.
     */
    @SuppressWarnings("unchecked")
    public static <T> T fromValue(Object raw, Type genericType) {
        Objects.requireNonNull(genericType, "genericType");
        return (T) convertValue(raw, genericType, Map.of(), 0);
    }

    // -------------------------------------------------------------------------
    // Serialization (Java object -> CBOR-native value tree)
    // -------------------------------------------------------------------------

    private static Object toValue(Object obj, IdentityHashMap<Object, Boolean> visiting, int depth) {
        if (obj == null) {
            return null;
        }
        if (depth > Cbor.MAX_DEPTH) {
            throw new TremulaException("Object graph is nested too deeply (exceeded " + Cbor.MAX_DEPTH + ")");
        }

        // Direct CBOR-native scalars and byte arrays
        if (obj instanceof Boolean
                || obj instanceof String
                || obj instanceof Long
                || obj instanceof Integer
                || obj instanceof Short
                || obj instanceof Byte
                || obj instanceof Double
                || obj instanceof Float
                || obj instanceof Instant
                || obj instanceof byte[]) {
            return obj;
        }
        if (obj instanceof Character c) {
            return String.valueOf(c);
        }
        if (obj instanceof Enum<?> e) {
            return e.name();
        }
        if (obj instanceof Optional<?> opt) {
            return opt.isPresent() ? toValue(opt.get(), visiting, depth + 1) : null;
        }

        if (visiting.put(obj, Boolean.TRUE) != null) {
            throw new TremulaException("Cyclic reference detected while mapping " + obj.getClass().getName());
        }
        try {
            if (obj instanceof Set<?> set) {
                Set<Object> out = new LinkedHashSet<>(Math.max(16, (int) (set.size() / 0.75f) + 1));
                for (Object item : set) {
                    out.add(toValue(item, visiting, depth + 1));
                }
                return out;
            }
            if (obj instanceof Collection<?> collection) {
                List<Object> out = new ArrayList<>(collection.size());
                for (Object item : collection) {
                    out.add(toValue(item, visiting, depth + 1));
                }
                return out;
            }
            if (obj instanceof Map<?, ?> map) {
                Map<String, Object> out = new LinkedHashMap<>(Math.max(16, (int) (map.size() / 0.75f) + 1));
                for (Map.Entry<?, ?> entry : map.entrySet()) {
                    String key = toMapKey(entry.getKey());
                    out.put(key, toValue(entry.getValue(), visiting, depth + 1));
                }
                return out;
            }

            Class<?> clazz = obj.getClass();
            if (clazz.isArray()) {
                int len = Array.getLength(obj);
                List<Object> out = new ArrayList<>(len);
                for (int i = 0; i < len; i++) {
                    out.add(toValue(Array.get(obj, i), visiting, depth + 1));
                }
                return out;
            }
            if (clazz.isRecord()) {
                return recordToMap(obj, RECORD_PLANS.get(clazz), visiting, depth);
            }
            return pojoToMap(obj, POJO_PLANS.get(clazz), visiting, depth);
        } finally {
            visiting.remove(obj);
        }
    }

    private static String toMapKey(Object key) {
        if (key instanceof String s) {
            return s;
        }
        if (key instanceof Enum<?> e) {
            return e.name();
        }
        throw new TremulaException("Tremula map keys must be String (or Enum), got: "
                + (key == null ? "null" : key.getClass().getName()));
    }

    private static Map<String, Object> recordToMap(
            Object recordObj,
            RecordPlan plan,
            IdentityHashMap<Object, Boolean> visiting,
            int depth) {
        Map<String, Object> out = new LinkedHashMap<>();
        for (RecordComponentInfo comp : plan.components) {
            if (comp.ignored) {
                continue;
            }
            Object rawVal;
            try {
                rawVal = comp.accessor.invoke(recordObj);
            } catch (IllegalAccessException | InvocationTargetException e) {
                throw new TremulaException("Failed to read record component '" + comp.javaName
                        + "' on " + recordObj.getClass().getName(), unwrapInvocation(e));
            }
            out.put(comp.wireName, toValue(rawVal, visiting, depth + 1));
        }
        return out;
    }

    private static Map<String, Object> pojoToMap(
            Object pojo,
            PojoPlan plan,
            IdentityHashMap<Object, Boolean> visiting,
            int depth) {
        Map<String, Object> out = new LinkedHashMap<>();
        for (PojoProperty prop : plan.properties) {
            if (prop.ignored || !prop.isReadable()) {
                continue;
            }
            Object rawVal = prop.read(pojo);
            out.put(prop.wireName, toValue(rawVal, visiting, depth + 1));
        }
        return out;
    }

    // -------------------------------------------------------------------------
    // Deserialization (CBOR-native value tree -> Java object)
    // -------------------------------------------------------------------------

    private static Object convertValue(
            Object raw,
            Type targetType,
            Map<TypeVariable<?>, Type> typeBindings,
            int depth) {
        if (depth > Cbor.MAX_DEPTH) {
            throw new TremulaException("Target value is nested too deeply (exceeded " + Cbor.MAX_DEPTH + ")");
        }

        Type resolvedType = resolveType(targetType, typeBindings);
        if (resolvedType instanceof WildcardType wt) {
            Type[] upper = wt.getUpperBounds();
            return convertValue(raw, upper.length > 0 ? upper[0] : Object.class, typeBindings, depth);
        }
        if (resolvedType instanceof GenericArrayType gat) {
            if (raw == null) {
                return null;
            }
            return convertArray(raw, gat.getGenericComponentType(), typeBindings, depth);
        }

        Class<?> rawClass;
        ParameterizedType parameterized = null;
        if (resolvedType instanceof Class<?> c) {
            rawClass = c;
        } else if (resolvedType instanceof ParameterizedType pt && pt.getRawType() instanceof Class<?> c) {
            rawClass = c;
            parameterized = pt;
        } else {
            throw new TremulaException("Unsupported target type: " + resolvedType);
        }

        // Handle Optional<?> first (including null -> Optional.empty())
        if (rawClass == Optional.class) {
            if (raw == null) {
                return Optional.empty();
            }
            Object unwrapped = raw instanceof Optional<?> opt ? opt.orElse(null) : raw;
            if (unwrapped == null) {
                return Optional.empty();
            }
            Type innerType = (parameterized != null && parameterized.getActualTypeArguments().length == 1)
                    ? parameterized.getActualTypeArguments()[0]
                    : Object.class;
            return Optional.ofNullable(convertValue(unwrapped, innerType, typeBindings, depth + 1));
        }

        if (raw == null) {
            return defaultValueFor(rawClass);
        }

        if (rawClass == Object.class) {
            return raw;
        }
        if (rawClass == String.class) {
            if (raw instanceof String s) {
                return s;
            }
            if (raw instanceof Enum<?> e) {
                return e.name();
            }
            if (raw instanceof Character c) {
                return String.valueOf(c);
            }
            throw new TremulaException("Cannot convert " + raw.getClass().getName() + " to String");
        }
        if (rawClass == boolean.class || rawClass == Boolean.class) {
            if (raw instanceof Boolean b) {
                return b;
            }
            throw new TremulaException("Cannot convert " + raw.getClass().getName() + " to boolean");
        }
        if (rawClass == long.class || rawClass == Long.class) {
            return toLong(raw, rawClass);
        }
        if (rawClass == int.class || rawClass == Integer.class) {
            long v = toLong(raw, rawClass);
            if (v < Integer.MIN_VALUE || v > Integer.MAX_VALUE) {
                throw new TremulaException("Numeric value " + v + " is out of range for int");
            }
            return (int) v;
        }
        if (rawClass == short.class || rawClass == Short.class) {
            long v = toLong(raw, rawClass);
            if (v < Short.MIN_VALUE || v > Short.MAX_VALUE) {
                throw new TremulaException("Numeric value " + v + " is out of range for short");
            }
            return (short) v;
        }
        if (rawClass == byte.class || rawClass == Byte.class) {
            long v = toLong(raw, rawClass);
            if (v < Byte.MIN_VALUE || v > Byte.MAX_VALUE) {
                throw new TremulaException("Numeric value " + v + " is out of range for byte");
            }
            return (byte) v;
        }
        if (rawClass == double.class || rawClass == Double.class) {
            if (raw instanceof Number n) {
                return n.doubleValue();
            }
            throw new TremulaException("Cannot convert " + raw.getClass().getName() + " to double");
        }
        if (rawClass == float.class || rawClass == Float.class) {
            if (raw instanceof Number n) {
                return n.floatValue();
            }
            throw new TremulaException("Cannot convert " + raw.getClass().getName() + " to float");
        }
        if (rawClass == char.class || rawClass == Character.class) {
            if (raw instanceof Character c) {
                return c;
            }
            if (raw instanceof String s && s.length() == 1) {
                return s.charAt(0);
            }
            throw new TremulaException("Cannot convert " + raw.getClass().getName() + " to char");
        }
        if (rawClass == byte[].class) {
            if (raw instanceof byte[] bytes) {
                return Arrays.copyOf(bytes, bytes.length);
            }
            throw new TremulaException("Cannot convert " + raw.getClass().getName() + " to byte[]");
        }
        if (rawClass == Instant.class) {
            return convertInstant(raw);
        }
        if (rawClass.isEnum()) {
            return convertEnum(raw, rawClass);
        }
        if (Set.class.isAssignableFrom(rawClass)) {
            return convertSet(raw, rawClass, parameterized, typeBindings, depth);
        }
        if (Collection.class.isAssignableFrom(rawClass)) {
            return convertCollection(raw, rawClass, parameterized, typeBindings, depth);
        }
        if (Map.class.isAssignableFrom(rawClass)) {
            return convertMap(raw, rawClass, parameterized, typeBindings, depth);
        }
        if (rawClass.isArray()) {
            return convertArray(raw, rawClass.getComponentType(), typeBindings, depth);
        }

        if (rawClass.isInstance(raw)) {
            return raw;
        }

        Map<TypeVariable<?>, Type> childBindings = bindTypeArguments(rawClass, parameterized, typeBindings);
        if (rawClass.isRecord()) {
            return mapToRecord(raw, rawClass, RECORD_PLANS.get(rawClass), childBindings, depth);
        }
        return mapToPojo(raw, rawClass, POJO_PLANS.get(rawClass), childBindings, depth);
    }

    private static long toLong(Object raw, Class<?> target) {
        if (!(raw instanceof Number n)) {
            throw new TremulaException("Cannot convert " + raw.getClass().getName() + " to " + target.getName());
        }
        if (n instanceof Long || n instanceof Integer || n instanceof Short || n instanceof Byte) {
            return n.longValue();
        }
        double d = n.doubleValue();
        if (!Double.isFinite(d)
                || d != Math.rint(d)
                || d < MIN_LONG_DOUBLE
                || d >= MAX_LONG_EXCLUSIVE_DOUBLE) {
            throw new TremulaException("Cannot convert non-integral or out-of-range number "
                    + n + " to " + target.getName());
        }
        return (long) d;
    }

    private static Instant convertInstant(Object raw) {
        if (raw instanceof Instant instant) {
            return instant;
        }
        if (raw instanceof String s) {
            try {
                return OffsetDateTime.parse(s, DateTimeFormatter.ISO_OFFSET_DATE_TIME).toInstant();
            } catch (DateTimeParseException e) {
                throw new TremulaException("Invalid RFC 3339 Instant string: " + s, e);
            }
        }
        throw new TremulaException("Cannot convert " + raw.getClass().getName() + " to Instant");
    }

    @SuppressWarnings("unchecked")
    private static <E extends Enum<E>> E convertEnum(Object raw, Class<?> rawClass) {
        Class<E> enumClass = (Class<E>) rawClass;
        if (enumClass.isInstance(raw)) {
            return enumClass.cast(raw);
        }
        if (raw instanceof String name) {
            try {
                return Enum.valueOf(enumClass, name);
            } catch (IllegalArgumentException e) {
                throw new TremulaException("Unknown enum constant '" + name + "' for " + enumClass.getName(), e);
            }
        }
        throw new TremulaException("Cannot convert " + raw.getClass().getName() + " to enum " + enumClass.getName());
    }

    private static Set<Object> convertSet(
            Object raw,
            Class<?> rawClass,
            ParameterizedType parameterized,
            Map<TypeVariable<?>, Type> typeBindings,
            int depth) {
        Collection<?> source = asSourceCollection(raw, rawClass);
        Type elemType = (parameterized != null && parameterized.getActualTypeArguments().length == 1)
                ? parameterized.getActualTypeArguments()[0]
                : Object.class;
        Set<Object> target = instantiateSet(rawClass, source.size());
        for (Object item : source) {
            target.add(convertValue(item, elemType, typeBindings, depth + 1));
        }
        return target;
    }

    private static Collection<Object> convertCollection(
            Object raw,
            Class<?> rawClass,
            ParameterizedType parameterized,
            Map<TypeVariable<?>, Type> typeBindings,
            int depth) {
        Collection<?> source = asSourceCollection(raw, rawClass);
        Type elemType = (parameterized != null && parameterized.getActualTypeArguments().length == 1)
                ? parameterized.getActualTypeArguments()[0]
                : Object.class;
        Collection<Object> target = instantiateCollection(rawClass, source.size());
        for (Object item : source) {
            target.add(convertValue(item, elemType, typeBindings, depth + 1));
        }
        return target;
    }

    private static Collection<?> asSourceCollection(Object raw, Class<?> targetClass) {
        if (raw instanceof Collection<?> c) {
            return c;
        }
        if (raw.getClass().isArray()) {
            int len = Array.getLength(raw);
            List<Object> list = new ArrayList<>(len);
            for (int i = 0; i < len; i++) {
                list.add(Array.get(raw, i));
            }
            return list;
        }
        throw new TremulaException("Expected Collection to construct " + targetClass.getName()
                + ", got " + raw.getClass().getName());
    }

    private static Map<Object, Object> convertMap(
            Object raw,
            Class<?> rawClass,
            ParameterizedType parameterized,
            Map<TypeVariable<?>, Type> typeBindings,
            int depth) {
        if (!(raw instanceof Map<?, ?> source)) {
            throw new TremulaException("Expected Map to construct " + rawClass.getName()
                    + ", got " + raw.getClass().getName());
        }
        Type keyType = Object.class;
        Type valType = Object.class;
        if (parameterized != null && parameterized.getActualTypeArguments().length == 2) {
            keyType = parameterized.getActualTypeArguments()[0];
            valType = parameterized.getActualTypeArguments()[1];
        }
        Map<Object, Object> target = instantiateMap(rawClass, source.size());
        for (Map.Entry<?, ?> entry : source.entrySet()) {
            Object k = convertValue(entry.getKey(), keyType, typeBindings, depth + 1);
            Object v = convertValue(entry.getValue(), valType, typeBindings, depth + 1);
            target.put(k, v);
        }
        return target;
    }

    private static Object convertArray(
            Object raw,
            Type componentType,
            Map<TypeVariable<?>, Type> typeBindings,
            int depth) {
        Type resolvedComponent = resolveType(componentType, typeBindings);
        Class<?> componentRawClass = erasureOf(resolvedComponent);
        Collection<?> source = asSourceCollection(raw, componentRawClass.arrayType());
        Object array = Array.newInstance(componentRawClass, source.size());
        int idx = 0;
        for (Object item : source) {
            Array.set(array, idx++, convertValue(item, resolvedComponent, typeBindings, depth + 1));
        }
        return array;
    }

    private static Object mapToRecord(
            Object raw,
            Class<?> recordClass,
            RecordPlan plan,
            Map<TypeVariable<?>, Type> typeBindings,
            int depth) {
        if (!(raw instanceof Map<?, ?> map)) {
            throw new TremulaException("Expected Map to construct record " + recordClass.getName()
                    + ", got " + raw.getClass().getName());
        }
        Object[] args = new Object[plan.components.length];
        for (int i = 0; i < plan.components.length; i++) {
            RecordComponentInfo comp = plan.components[i];
            if (comp.ignored) {
                args[i] = defaultValueFor(comp.rawType);
            } else {
                Object fieldRaw = map.get(comp.wireName);
                args[i] = convertValue(fieldRaw, comp.genericType, typeBindings, depth + 1);
            }
        }
        try {
            return plan.canonicalConstructor.newInstance(args);
        } catch (IllegalAccessException | InstantiationException | InvocationTargetException | IllegalArgumentException e) {
            throw new TremulaException("Failed to instantiate record " + recordClass.getName(), unwrapInvocation(e));
        }
    }

    private static Object mapToPojo(
            Object raw,
            Class<?> pojoClass,
            PojoPlan plan,
            Map<TypeVariable<?>, Type> typeBindings,
            int depth) {
        if (pojoClass.isInterface() || Modifier.isAbstract(pojoClass.getModifiers())) {
            throw new TremulaException("Cannot instantiate abstract type or interface: " + pojoClass.getName());
        }
        if (!(raw instanceof Map<?, ?> map)) {
            throw new TremulaException("Expected Map to construct " + pojoClass.getName()
                    + ", got " + raw.getClass().getName());
        }
        if (plan.noArgConstructor == null) {
            throw new TremulaException("Class " + pojoClass.getName()
                    + " must declare a no-arg constructor"
                    + (pojoClass.isMemberClass() && !Modifier.isStatic(pojoClass.getModifiers())
                    ? " (nested classes must be static)" : ""));
        }

        Object instance;
        try {
            instance = plan.noArgConstructor.newInstance();
        } catch (IllegalAccessException | InstantiationException | InvocationTargetException e) {
            throw new TremulaException("Failed to instantiate " + pojoClass.getName(), unwrapInvocation(e));
        }

        for (PojoProperty prop : plan.properties) {
            if (prop.ignored || !prop.isWritable()) {
                continue;
            }
            if (!map.containsKey(prop.wireName)) {
                // Ensure uninitialized Optional fields default cleanly to Optional.empty()
                if (prop.rawType == Optional.class && prop.isReadable() && prop.read(instance) == null) {
                    prop.write(instance, Optional.empty());
                }
                continue;
            }
            Object rawVal = map.get(prop.wireName);
            Object converted = convertValue(rawVal, prop.writeGenericType(), typeBindings, depth + 1);
            prop.write(instance, converted);
        }
        return instance;
    }

    // -------------------------------------------------------------------------
    // Collection & Map instantiation helpers
    // -------------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    private static Set<Object> instantiateSet(Class<?> rawClass, int size) {
        if (rawClass == Set.class || rawClass == LinkedHashSet.class) {
            return new LinkedHashSet<>(Math.max(16, (int) (size / 0.75f) + 1));
        }
        if (rawClass == HashSet.class) {
            return new HashSet<>(Math.max(16, (int) (size / 0.75f) + 1));
        }
        if (rawClass == SortedSet.class || rawClass == NavigableSet.class || rawClass == TreeSet.class) {
            return new TreeSet<>();
        }
        return (Set<Object>) instantiateConcreteCollection(rawClass);
    }

    @SuppressWarnings("unchecked")
    private static Collection<Object> instantiateCollection(Class<?> rawClass, int size) {
        if (rawClass == List.class || rawClass == Collection.class || rawClass == ArrayList.class) {
            return new ArrayList<>(size);
        }
        if (rawClass == LinkedList.class) {
            return new LinkedList<>();
        }
        if (rawClass == Queue.class || rawClass == Deque.class || rawClass == ArrayDeque.class) {
            return new ArrayDeque<>(size);
        }
        return (Collection<Object>) instantiateConcreteCollection(rawClass);
    }

    @SuppressWarnings("unchecked")
    private static Map<Object, Object> instantiateMap(Class<?> rawClass, int size) {
        if (rawClass == Map.class || rawClass == LinkedHashMap.class) {
            return new LinkedHashMap<>(Math.max(16, (int) (size / 0.75f) + 1));
        }
        if (rawClass == HashMap.class) {
            return new HashMap<>(Math.max(16, (int) (size / 0.75f) + 1));
        }
        if (rawClass == SortedMap.class || rawClass == NavigableMap.class || rawClass == TreeMap.class) {
            return new TreeMap<>();
        }
        if (rawClass == ConcurrentMap.class || rawClass == ConcurrentHashMap.class) {
            return new ConcurrentHashMap<>(Math.max(16, (int) (size / 0.75f) + 1));
        }
        return (Map<Object, Object>) instantiateConcreteCollection(rawClass);
    }

    private static Object instantiateConcreteCollection(Class<?> rawClass) {
        if (rawClass.isInterface() || Modifier.isAbstract(rawClass.getModifiers())) {
            throw new TremulaException("Unsupported collection/map interface or abstract type: " + rawClass.getName());
        }
        try {
            Constructor<?> ctor = rawClass.getDeclaredConstructor();
            ctor.setAccessible(true);
            return ctor.newInstance();
        } catch (ReflectiveOperationException | InaccessibleObjectException e) {
            throw new TremulaException("Failed to instantiate " + rawClass.getName(), unwrapInvocation(e));
        }
    }

    // -------------------------------------------------------------------------
    // Generic type resolution helpers
    // -------------------------------------------------------------------------

    private static Type resolveType(Type type, Map<TypeVariable<?>, Type> bindings) {
        if (type instanceof TypeVariable<?> tv) {
            Type bound = bindings.get(tv);
            if (bound != null && bound != tv) {
                return resolveType(bound, bindings);
            }
            Type[] upper = tv.getBounds();
            return upper.length > 0 ? upper[0] : Object.class;
        }
        return type;
    }

    private static Map<TypeVariable<?>, Type> bindTypeArguments(
            Class<?> rawClass,
            ParameterizedType parameterized,
            Map<TypeVariable<?>, Type> parentBindings) {
        if (parameterized == null) {
            return parentBindings;
        }
        TypeVariable<?>[] params = rawClass.getTypeParameters();
        Type[] args = parameterized.getActualTypeArguments();
        if (params.length == 0 || params.length != args.length) {
            return parentBindings;
        }
        Map<TypeVariable<?>, Type> next = new HashMap<>(parentBindings);
        for (int i = 0; i < params.length; i++) {
            Type resolvedArg = args[i] instanceof TypeVariable<?> tv
                    ? resolveType(tv, parentBindings)
                    : args[i];
            if (resolvedArg != params[i]) {
                next.put(params[i], resolvedArg);
            }
        }
        return next;
    }

    private static Class<?> erasureOf(Type type) {
        if (type instanceof Class<?> c) {
            return c;
        }
        if (type instanceof ParameterizedType pt && pt.getRawType() instanceof Class<?> c) {
            return c;
        }
        if (type instanceof GenericArrayType gat) {
            return erasureOf(gat.getGenericComponentType()).arrayType();
        }
        if (type instanceof WildcardType wt && wt.getUpperBounds().length > 0) {
            return erasureOf(wt.getUpperBounds()[0]);
        }
        if (type instanceof TypeVariable<?> tv && tv.getBounds().length > 0) {
            return erasureOf(tv.getBounds()[0]);
        }
        return Object.class;
    }

    private static Object defaultValueFor(Class<?> rawClass) {
        if (rawClass == Optional.class) {
            return Optional.empty();
        }
        if (!rawClass.isPrimitive()) {
            return null;
        }
        if (rawClass == boolean.class) {
            return Boolean.FALSE;
        }
        if (rawClass == byte.class) {
            return (byte) 0;
        }
        if (rawClass == short.class) {
            return (short) 0;
        }
        if (rawClass == int.class) {
            return 0;
        }
        if (rawClass == long.class) {
            return 0L;
        }
        if (rawClass == float.class) {
            return 0.0f;
        }
        if (rawClass == double.class) {
            return 0.0d;
        }
        if (rawClass == char.class) {
            return '\0';
        }
        return null;
    }

    private static Throwable unwrapInvocation(Throwable t) {
        if (t instanceof InvocationTargetException ite && ite.getCause() != null) {
            return ite.getCause();
        }
        return t;
    }

    // -------------------------------------------------------------------------
    // Reflection plans (cached per class via ClassValue)
    // -------------------------------------------------------------------------

    private static RecordPlan buildRecordPlan(Class<?> recordClass) {
        RecordComponent[] rcs = recordClass.getRecordComponents();
        Class<?>[] paramTypes = new Class<?>[rcs.length];
        RecordComponentInfo[] infos = new RecordComponentInfo[rcs.length];
        Set<String> seenWireNames = new HashSet<>();

        for (int i = 0; i < rcs.length; i++) {
            RecordComponent rc = rcs[i];
            paramTypes[i] = rc.getType();
            Method accessor = rc.getAccessor();
            makeAccessible(accessor);

            TremulaField ann = rc.getAnnotation(TremulaField.class);
            if (ann == null) {
                ann = accessor.getAnnotation(TremulaField.class);
            }
            if (ann == null) {
                try {
                    Field backing = recordClass.getDeclaredField(rc.getName());
                    ann = backing.getAnnotation(TremulaField.class);
                } catch (NoSuchFieldException ignored) {
                    // Record components always have backing fields; ignore if not found
                }
            }

            boolean ignored = ann != null && ann.ignore();
            String wireName = (ann != null && !ann.value().isEmpty()) ? ann.value() : rc.getName();
            if (!ignored && !seenWireNames.add(wireName)) {
                throw new TremulaException("Duplicate @TremulaField wire name '" + wireName
                        + "' on record " + recordClass.getName());
            }
            infos[i] = new RecordComponentInfo(
                    rc.getName(),
                    wireName,
                    ignored,
                    rc.getType(),
                    rc.getGenericType(),
                    accessor);
        }

        Constructor<?> ctor;
        try {
            ctor = recordClass.getDeclaredConstructor(paramTypes);
            makeAccessible(ctor);
        } catch (NoSuchMethodException e) {
            throw new TremulaException("Cannot locate canonical constructor for record " + recordClass.getName(), e);
        }
        return new RecordPlan(ctor, infos);
    }

    private static PojoPlan buildPojoPlan(Class<?> pojoClass) {
        Constructor<?> noArgCtor = null;
        if (!pojoClass.isInterface() && !Modifier.isAbstract(pojoClass.getModifiers())) {
            try {
                noArgCtor = pojoClass.getDeclaredConstructor();
                makeAccessible(noArgCtor);
            } catch (NoSuchMethodException ignored) {
                // Allowed when only serializing via toValue; fromValue will report a clear error.
            }
        }

        // Collect class hierarchy from root superclass down to pojoClass
        List<Class<?>> hierarchy = new ArrayList<>();
        for (Class<?> c = pojoClass; c != null && c != Object.class; c = c.getSuperclass()) {
            hierarchy.add(c);
        }

        // 1. Collect declared instance fields (superclass first, subclass overrides)
        Map<String, PropertyBuilder> byName = new LinkedHashMap<>();
        Set<String> transientFields = new HashSet<>();
        boolean hasAnyFields = false;
        for (int i = hierarchy.size() - 1; i >= 0; i--) {
            Class<?> c = hierarchy.get(i);
            for (Field f : c.getDeclaredFields()) {
                int mods = f.getModifiers();
                if (Modifier.isStatic(mods) || f.isSynthetic()) {
                    continue;
                }
                hasAnyFields = true;
                if (Modifier.isTransient(mods)) {
                    transientFields.add(f.getName());
                    byName.remove(f.getName());
                    continue;
                }
                transientFields.remove(f.getName());
                makeAccessible(f);
                PropertyBuilder pb = byName.computeIfAbsent(f.getName(), PropertyBuilder::new);
                pb.field = f;
            }
        }

        // 2. Collect getters and setters from hierarchy
        Map<String, Method> getters = new LinkedHashMap<>();
        Map<String, Method> setters = new LinkedHashMap<>();
        for (int i = hierarchy.size() - 1; i >= 0; i--) {
            Class<?> c = hierarchy.get(i);
            for (Method m : c.getDeclaredMethods()) {
                int mods = m.getModifiers();
                if (Modifier.isStatic(mods) || m.isSynthetic() || m.isBridge()) {
                    continue;
                }
                String getterProp = getterPropertyName(m);
                if (getterProp != null) {
                    getters.put(getterProp, m);
                    continue;
                }
                String setterProp = setterPropertyName(m);
                if (setterProp != null) {
                    setters.put(setterProp, m);
                }
            }
        }

        // Attach matching getters/setters to existing fields
        for (Map.Entry<String, PropertyBuilder> entry : byName.entrySet()) {
            String propName = entry.getKey();
            PropertyBuilder pb = entry.getValue();
            Method g = getters.get(propName);
            if (g != null && (Modifier.isPublic(g.getModifiers()) || g.isAnnotationPresent(TremulaField.class))) {
                makeAccessible(g);
                pb.getter = g;
            }
            Method s = setters.get(propName);
            if (s != null && (Modifier.isPublic(s.getModifiers()) || s.isAnnotationPresent(TremulaField.class))) {
                makeAccessible(s);
                pb.setter = s;
            }
        }

        // Include virtual JavaBean properties (getter+setter pair, @TremulaField getter,
        // or public getter on a fieldless bean), skipping getters backed by transient fields
        // unless explicitly annotated with @TremulaField
        for (Map.Entry<String, Method> entry : getters.entrySet()) {
            String propName = entry.getKey();
            if (byName.containsKey(propName)) {
                continue;
            }
            Method g = entry.getValue();
            Method s = setters.get(propName);
            boolean hasAnn = g.isAnnotationPresent(TremulaField.class)
                    || (s != null && s.isAnnotationPresent(TremulaField.class));
            if (transientFields.contains(propName) && !hasAnn) {
                continue;
            }
            boolean isPublicGetter = Modifier.isPublic(g.getModifiers());
            boolean isBeanPair = isPublicGetter && s != null && Modifier.isPublic(s.getModifiers());
            if (hasAnn || isBeanPair || (!hasAnyFields && isPublicGetter)) {
                PropertyBuilder pb = new PropertyBuilder(propName);
                makeAccessible(g);
                pb.getter = g;
                if (s != null) {
                    makeAccessible(s);
                    pb.setter = s;
                }
                byName.put(propName, pb);
            }
        }

        // Also include setter-only properties explicitly annotated with @TremulaField
        for (Map.Entry<String, Method> entry : setters.entrySet()) {
            String propName = entry.getKey();
            if (byName.containsKey(propName)) {
                continue;
            }
            Method s = entry.getValue();
            if (s.isAnnotationPresent(TremulaField.class)) {
                PropertyBuilder pb = new PropertyBuilder(propName);
                makeAccessible(s);
                pb.setter = s;
                byName.put(propName, pb);
            }
        }

        List<PojoProperty> properties = new ArrayList<>(byName.size());
        Set<String> seenWireNames = new HashSet<>();
        for (PropertyBuilder pb : byName.values()) {
            PojoProperty prop = pb.build();
            if (!prop.ignored && !seenWireNames.add(prop.wireName)) {
                throw new TremulaException("Duplicate @TremulaField wire name '" + prop.wireName
                        + "' on " + pojoClass.getName());
            }
            properties.add(prop);
        }

        return new PojoPlan(noArgCtor, properties);
    }

    private static String getterPropertyName(Method m) {
        if (m.getParameterCount() != 0 || m.getReturnType() == void.class) {
            return null;
        }
        String name = m.getName();
        if ("getClass".equals(name)) {
            return null;
        }
        if (name.startsWith("get") && name.length() > 3 && Character.isUpperCase(name.charAt(3))) {
            return decapitalize(name.substring(3));
        }
        if (name.startsWith("is") && name.length() > 2 && Character.isUpperCase(name.charAt(2))
                && (m.getReturnType() == boolean.class || m.getReturnType() == Boolean.class)) {
            return decapitalize(name.substring(2));
        }
        return null;
    }

    private static String setterPropertyName(Method m) {
        if (m.getParameterCount() != 1) {
            return null;
        }
        String name = m.getName();
        if (name.startsWith("set") && name.length() > 3 && Character.isUpperCase(name.charAt(3))) {
            return decapitalize(name.substring(3));
        }
        return null;
    }

    private static String decapitalize(String name) {
        if (name.isEmpty()) {
            return name;
        }
        if (name.length() > 1 && Character.isUpperCase(name.charAt(0)) && Character.isUpperCase(name.charAt(1))) {
            return name;
        }
        return Character.toLowerCase(name.charAt(0)) + name.substring(1);
    }

    private static void makeAccessible(java.lang.reflect.AccessibleObject member) {
        try {
            member.setAccessible(true);
        } catch (InaccessibleObjectException e) {
            throw new TremulaException("Cannot access member " + member + " reflectively", e);
        }
    }

    private record RecordPlan(Constructor<?> canonicalConstructor, RecordComponentInfo[] components) {
    }

    private record RecordComponentInfo(
            String javaName,
            String wireName,
            boolean ignored,
            Class<?> rawType,
            Type genericType,
            Method accessor) {
    }

    private record PojoPlan(Constructor<?> noArgConstructor, List<PojoProperty> properties) {
    }

    private static final class PropertyBuilder {
        final String javaName;
        Field field;
        Method getter;
        Method setter;

        PropertyBuilder(String javaName) {
            this.javaName = javaName;
        }

        PojoProperty build() {
            TremulaField fieldAnn = field != null ? field.getAnnotation(TremulaField.class) : null;
            TremulaField getterAnn = getter != null ? getter.getAnnotation(TremulaField.class) : null;
            TremulaField setterAnn = setter != null ? setter.getAnnotation(TremulaField.class) : null;

            boolean ignored = (fieldAnn != null && fieldAnn.ignore())
                    || (getterAnn != null && getterAnn.ignore())
                    || (setterAnn != null && setterAnn.ignore());

            String wireName = javaName;
            if (fieldAnn != null && !fieldAnn.value().isEmpty()) {
                wireName = fieldAnn.value();
            } else if (getterAnn != null && !getterAnn.value().isEmpty()) {
                wireName = getterAnn.value();
            } else if (setterAnn != null && !setterAnn.value().isEmpty()) {
                wireName = setterAnn.value();
            }

            Class<?> rawType;
            if (field != null) {
                rawType = field.getType();
            } else if (setter != null) {
                rawType = setter.getParameterTypes()[0];
            } else {
                rawType = getter.getReturnType();
            }

            return new PojoProperty(javaName, wireName, ignored, rawType, field, getter, setter);
        }
    }

    private static final class PojoProperty {
        final String javaName;
        final String wireName;
        final boolean ignored;
        final Class<?> rawType;
        final Field field;
        final Method getter;
        final Method setter;

        PojoProperty(
                String javaName,
                String wireName,
                boolean ignored,
                Class<?> rawType,
                Field field,
                Method getter,
                Method setter) {
            this.javaName = javaName;
            this.wireName = wireName;
            this.ignored = ignored;
            this.rawType = rawType;
            this.field = field;
            this.getter = getter;
            this.setter = setter;
        }

        boolean isReadable() {
            return getter != null || field != null;
        }

        boolean isWritable() {
            return setter != null || field != null;
        }

        Type writeGenericType() {
            if (setter != null) {
                return setter.getGenericParameterTypes()[0];
            }
            return field.getGenericType();
        }

        Object read(Object target) {
            try {
                if (getter != null) {
                    return getter.invoke(target);
                }
                return field.get(target);
            } catch (IllegalAccessException | InvocationTargetException e) {
                throw new TremulaException("Failed to read property '" + javaName
                        + "' on " + target.getClass().getName(), unwrapInvocation(e));
            }
        }

        void write(Object target, Object value) {
            try {
                if (setter != null) {
                    setter.invoke(target, value);
                } else {
                    field.set(target, value);
                }
            } catch (IllegalAccessException | InvocationTargetException | IllegalArgumentException e) {
                throw new TremulaException("Failed to write property '" + javaName
                        + "' on " + target.getClass().getName(), unwrapInvocation(e));
            }
        }
    }
}
