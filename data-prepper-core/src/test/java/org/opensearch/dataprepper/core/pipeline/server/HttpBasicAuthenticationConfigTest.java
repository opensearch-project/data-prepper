package org.opensearch.dataprepper.core.pipeline.server;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class HttpBasicAuthenticationConfigTest {
    @Test
    void testValidateCredentials () {
        HttpBasicAuthenticationConfig httpBasicAuthenticationConfig = new HttpBasicAuthenticationConfig("username", "password");
        assertEquals("username", httpBasicAuthenticationConfig.getUsername());
        assertEquals("password", httpBasicAuthenticationConfig.getPassword());
    }

    @Test
    void testValidateCredentialsThrowsIllegalArgumentWhenCredentialsNull (){
        assertThrows(IllegalArgumentException.class, () -> new HttpBasicAuthenticationConfig("username", null));
        assertThrows(IllegalArgumentException.class, () -> new HttpBasicAuthenticationConfig(null, "password"));
    }
}
