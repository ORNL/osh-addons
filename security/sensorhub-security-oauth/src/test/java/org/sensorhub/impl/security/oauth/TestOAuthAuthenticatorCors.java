/***************************** BEGIN LICENSE BLOCK ***************************

The contents of this file are subject to the Mozilla Public License, v. 2.0.
If a copy of the MPL was not distributed with this file, You can obtain one
at http://mozilla.org/MPL/2.0/.

Software distributed under the License is distributed on an "AS IS" basis,
WITHOUT WARRANTY OF ANY KIND, either express or implied. See the License
for the specific language governing rights and limitations under the License.

******************************* END LICENSE BLOCK ***************************/

package org.sensorhub.impl.security.oauth;

import static org.junit.Assert.*;
import java.lang.reflect.Proxy;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import org.eclipse.jetty.servlets.CrossOriginFilter;
import org.junit.Test;
import org.slf4j.LoggerFactory;


public class TestOAuthAuthenticatorCors
{
    @Test
    public void testWildcardOrEmptyAllowlistNeverReflectsCredentialedOrigin() throws Exception
    {
        OAuthAuthenticator wildcardAuth = newAuthenticator(List.of("*"));
        Map<String, String> headers = invokeCors(wildcardAuth, "https://attacker.example");
        assertTrue("Wildcard allowlist must not reflect Origin with credentials", headers.isEmpty());

        OAuthAuthenticator patternAuth = newAuthenticator(List.of("https://*.example.org"));
        assertTrue("Wildcard pattern must not reflect Origin with credentials",
            invokeCors(patternAuth, "https://site.example.org").isEmpty());

        OAuthAuthenticator defaultAuth = newAuthenticator(List.of());
        assertTrue("Empty allowlist must not reflect Origin with credentials",
            invokeCors(defaultAuth, "https://attacker.example").isEmpty());
    }


    @Test
    public void testExplicitAllowlistReflectsOnlyExactMatchingOrigin() throws Exception
    {
        OAuthAuthenticator auth = newAuthenticator(List.of("https://portal.example.org", "https://viewer.example.org"));

        Map<String, String> allowed = invokeCors(auth, "https://portal.example.org");
        assertEquals("https://portal.example.org", allowed.get(CrossOriginFilter.ACCESS_CONTROL_ALLOW_ORIGIN_HEADER));
        assertEquals("true", allowed.get(CrossOriginFilter.ACCESS_CONTROL_ALLOW_CREDENTIALS_HEADER));
        assertEquals("Origin", allowed.get("Vary"));

        assertTrue("Unlisted origin must be rejected",
            invokeCors(auth, "https://evil.example.org").isEmpty());
        assertTrue("Prefix-spoofed origin must be rejected",
            invokeCors(auth, "https://portal.example.org.evil.com").isEmpty());
        assertTrue("CRLF-injected origin must be rejected",
            invokeCors(auth, "https://portal.example.org\r\nX-Injected: 1").isEmpty());
    }


    private static OAuthAuthenticator newAuthenticator(List<String> allowedOrigins)
    {
        OAuthClientConfig cfg = new OAuthClientConfig();
        cfg.userIdField = "sub";
        cfg.bearerTokenConfig.jwksUri = "https://idp.example.org/jwks.json";
        return new OAuthAuthenticator(
            cfg,
            "https://oscar.example.org",
            true,
            allowedOrigins,
            null,
            LoggerFactory.getLogger(TestOAuthAuthenticatorCors.class));
    }


    private static Map<String, String> invokeCors(OAuthAuthenticator auth, String origin) throws Exception
    {
        Map<String, String> responseHeaders = new HashMap<>();

        HttpServletRequest req = (HttpServletRequest)Proxy.newProxyInstance(
            HttpServletRequest.class.getClassLoader(),
            new Class<?>[]{ HttpServletRequest.class },
            (proxy, method, args) -> {
                if ("getHeader".equals(method.getName()) && "Origin".equalsIgnoreCase((String)args[0]))
                    return origin;
                return null;
            });

        HttpServletResponse resp = (HttpServletResponse)Proxy.newProxyInstance(
            HttpServletResponse.class.getClassLoader(),
            new Class<?>[]{ HttpServletResponse.class },
            (proxy, method, args) -> {
                if ("setHeader".equals(method.getName()) || "addHeader".equals(method.getName()))
                {
                    responseHeaders.put((String)args[0], (String)args[1]);
                    return null;
                }
                return null;
            });

        auth.setCorsHeaders(req, resp);
        return responseHeaders;
    }
}
