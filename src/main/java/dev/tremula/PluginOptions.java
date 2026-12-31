package dev.tremula;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Options for {@link TremulaCommands#pluginAttach(String, String, PluginOptions)}. What isn't given isn't sent, and stays
 * as it is if there is such a plugin already.
 */
public final class PluginOptions {
    private final String component;
    private final String settings;
    private final Boolean report;
    private final Long instructions;
    private final Boolean isolated;
    private final boolean force;

    private PluginOptions(Builder b) {
        this.component = b.component;
        this.settings = b.settings;
        this.report = b.report;
        this.instructions = b.instructions;
        this.isolated = b.isolated;
        this.force = b.force;
    }

    public static Builder builder() {
        return new Builder();
    }

    public Map<String, Object> toMap() {
        Map<String, Object> map = new LinkedHashMap<>();
        if (component != null) {
            map.put("component", component);
        }
        if (settings != null) {
            map.put("settings", settings);
        }
        if (report != null) {
            map.put("mode", report ? "report" : "enforce");
        }
        if (instructions != null) {
            map.put("instructions", instructions);
        }
        if (isolated != null) {
            map.put("isolated", isolated);
        }
        if (force) {
            map.put("force", Boolean.TRUE);
        }
        return map;
    }

    public static final class Builder {
        private String component;
        private String settings;
        private Boolean report;
        private Long instructions;
        private Boolean isolated;
        private boolean force;

        private Builder() {
        }

        /**
         * The hash of the component from {@link TremulaCommands#pluginPut(byte[])}.
         */
        public Builder component(String component) {
            this.component = component;
            return this;
        }

        /**
         * The hash of the settings from {@link TremulaCommands#pluginPut(byte[])}. An empty text removes them.
         */
        public Builder settings(String settings) {
            this.settings = settings;
            return this;
        }

        /**
         * Whether it only counts what it would refuse, instead of refusing it.
         */
        public Builder report(boolean report) {
            this.report = report;
            return this;
        }

        /**
         * How many instructions a call may take.
         */
        public Builder instructions(long instructions) {
            this.instructions = instructions;
            return this;
        }

        /**
         * Whether each call gets a memory of its own.
         */
        public Builder isolated(boolean isolated) {
            this.isolated = isolated;
            return this;
        }

        /**
         * Attaches it even if it refuses what is there already.
         */
        public Builder force(boolean force) {
            this.force = force;
            return this;
        }

        public PluginOptions build() {
            return new PluginOptions(this);
        }
    }
}
