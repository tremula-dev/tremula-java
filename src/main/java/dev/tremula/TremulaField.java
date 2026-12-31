package dev.tremula;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Customizes how a Java record component, POJO field, or getter/setter is mapped
 * to and from Tremula CBOR map fields by {@link TremulaMapper}.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.RECORD_COMPONENT, ElementType.FIELD, ElementType.METHOD})
public @interface TremulaField {

    /**
     * Optional wire field name to use in Tremula maps instead of the Java property name.
     */
    String value() default "";

    /**
     * When {@code true}, excludes the component/field/property from both serialization and deserialization.
     */
    boolean ignore() default false;
}
