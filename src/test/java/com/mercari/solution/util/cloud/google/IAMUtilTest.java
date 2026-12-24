package com.mercari.solution.util.cloud.google;

import com.google.auth.Credentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ImpersonatedCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.auth.oauth2.UserCredentials;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.KeyPairGenerator;
import java.util.List;

public class IAMUtilTest {

    @Test
    public void testServiceAccountOfCredentials() throws Exception {
        final Credentials person = UserCredentials.newBuilder()
                .setClientId("id").setClientSecret("secret").setRefreshToken("token").build();
        Assertions.assertNull(IAMUtil.getServiceAccount(person));

        final KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        final ServiceAccountCredentials key = ServiceAccountCredentials.newBuilder()
                .setClientEmail("key@project.iam.gserviceaccount.com")
                .setPrivateKey(generator.generateKeyPair().getPrivate())
                .build();
        Assertions.assertEquals("key@project.iam.gserviceaccount.com", IAMUtil.getServiceAccount(key));
        Assertions.assertEquals("target@project.iam.gserviceaccount.com", IAMUtil.getServiceAccount(ImpersonatedCredentials
                .create(key, "target@project.iam.gserviceaccount.com", null, List.of("scope"), 3600)));

        // the federated identity itself is no service account that a job could run as
        Assertions.assertEquals("federated@project.iam.gserviceaccount.com", IAMUtil.getServiceAccount(federated("""
                "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/federated@project.iam.gserviceaccount.com:generateAccessToken",
                """)));
        Assertions.assertNull(IAMUtil.getServiceAccount(federated("")));

        Assertions.assertNull(IAMUtil.getServiceAccount(null));
    }

    private static Credentials federated(final String impersonation) throws IOException {
        final String json = """
                {
                  "type": "external_account",
                  "audience": "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/pool/providers/provider",
                  "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
                  "token_url": "https://sts.googleapis.com/v1/token",
                  %s
                  "credential_source": {"file": "token.txt"}
                }
                """.formatted(impersonation);
        return GoogleCredentials.fromStream(new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)));
    }

}
