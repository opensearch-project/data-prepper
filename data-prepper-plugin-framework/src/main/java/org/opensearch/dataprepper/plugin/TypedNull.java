/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugin;

import org.opensearch.dataprepper.model.plugin.PluginFactory;

import java.util.Objects;

/**
 * Represents a null argument of a known type when loading a plugin through
 * {@link PluginFactory}. A plain null argument carries no type information,
 * so the plugin framework cannot know which constructor parameter it satisfies.
 * Passing a {@link TypedNull} allows the plugin framework to supply null for a
 * constructor parameter of the given type instead of failing to resolve it.
 *
 * @since 2.18
 */
public final class TypedNull {
    private final Class<?> type;

    public TypedNull(final Class<?> type) {
        this.type = Objects.requireNonNull(type, "TypedNull requires a non-null type.");
    }

    public Class<?> getType() {
        return type;
    }
}
