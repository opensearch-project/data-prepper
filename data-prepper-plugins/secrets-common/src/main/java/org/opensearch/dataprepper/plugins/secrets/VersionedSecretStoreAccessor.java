/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 */

package org.opensearch.dataprepper.plugins.secrets;

import io.micrometer.core.instrument.Counter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link SecretStoreAccessor} for secret stores that keep versions. An update adds a new version and then,
 * optionally, destroys the version it replaced. The metadata of each {@link SecretValue} is its version name.
 */
public abstract class VersionedSecretStoreAccessor implements SecretStoreAccessor {
    public static final String SECRETS_VERSION_DESTROY_FAILURE = "secretsVersionDestroyFailure";
    private static final Logger LOG = LoggerFactory.getLogger(VersionedSecretStoreAccessor.class);

    private final boolean destroyReplacedVersion;
    private final Counter destroyFailureCounter;

    /**
     * @param destroyReplacedVersion true to destroy the version an update replaces
     * @param destroyFailureCounter  incremented when destroying a replaced version fails
     */
    protected VersionedSecretStoreAccessor(final boolean destroyReplacedVersion, final Counter destroyFailureCounter) {
        this.destroyReplacedVersion = destroyReplacedVersion;
        this.destroyFailureCounter = destroyFailureCounter;
    }

    @Override
    public final SecretValue read(final String secretName) {
        final SecretVersion secretVersion = readLatestVersion(secretName);
        return new SecretValue(secretVersion.getPayload(), secretVersion.getVersionName());
    }

    /**
     * Adds a new version and, if configured, destroys the replaced one. A failed destroy is logged and counted,
     * and does not fail the update.
     */
    @Override
    public final Object update(final String secretName, final byte[] payload, final Object previousMetadata) {
        final String newVersionName = addVersion(secretName, payload);
        if (destroyReplacedVersion && previousMetadata != null) {
            final String replacedVersionName = (String) previousMetadata;
            try {
                destroyVersion(replacedVersionName);
            } catch (final RuntimeException e) {
                destroyFailureCounter.increment();
                LOG.warn("Unable to destroy replaced version {} of secret {}.", replacedVersionName, secretName, e);
            }
        }
        return newVersionName;
    }

    /**
     * Reads the latest version of a secret.
     *
     * @param secretName the cloud resource name of the secret
     * @return the latest version
     */
    protected abstract SecretVersion readLatestVersion(String secretName);

    /**
     * Adds a new version of a secret.
     *
     * @param secretName the cloud resource name of the secret
     * @param payload    the new secret value
     * @return the name of the new version
     */
    protected abstract String addVersion(String secretName, byte[] payload);

    /**
     * Permanently destroys one version of a secret.
     *
     * @param versionName the name of the version to destroy
     */
    protected abstract void destroyVersion(String versionName);
}
