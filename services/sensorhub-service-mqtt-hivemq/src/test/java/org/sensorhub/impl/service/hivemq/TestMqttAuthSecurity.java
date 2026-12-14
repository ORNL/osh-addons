/***************************** BEGIN LICENSE BLOCK ***************************

The contents of this file are subject to the Mozilla Public License, v. 2.0.
If a copy of the MPL was not distributed with this file, You can obtain one
at http://mozilla.org/MPL/2.0/.

Software distributed under the License is distributed on an "AS IS" basis,
WITHOUT WARRANTY OF ANY KIND, either express or implied. See the License
for the specific language governing rights and limitations under the License.

******************************* END LICENSE BLOCK ***************************/

package org.sensorhub.impl.service.hivemq;

import static org.junit.Assert.*;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.Proxy;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.sensorhub.api.security.IPermissionPath;
import org.sensorhub.api.security.ISecurityManager;
import org.sensorhub.api.security.IUserInfo;
import org.slf4j.LoggerFactory;
import com.hivemq.extension.sdk.api.auth.parameter.SimpleAuthInput;
import com.hivemq.extension.sdk.api.auth.parameter.SimpleAuthOutput;
import com.hivemq.extension.sdk.api.client.parameter.ConnectionAttributeStore;
import com.hivemq.extension.sdk.api.client.parameter.ConnectionInformation;
import com.hivemq.extension.sdk.api.packets.connect.ConnackReasonCode;
import com.hivemq.extension.sdk.api.packets.connect.ConnectPacket;


public class TestMqttAuthSecurity
{
    private InetAddress loopback;
    private InetAddress otherIp;


    @Before
    public void setup() throws Exception
    {
        WebSocketProxyAuth.clearForTest();
        loopback = InetAddress.getByName("127.0.0.1");
        otherIp = InetAddress.getByName("127.0.0.2");
    }


    @After
    public void tearDown()
    {
        WebSocketProxyAuth.clearForTest();
    }


    @Test
    public void testProxyTokensAreUniquePerConnectionSingleUseAndAddressBound()
    {
        String adminToken = WebSocketProxyAuth.register(loopback, "admin");
        String viewerToken = WebSocketProxyAuth.register(loopback, "viewer");

        assertNotNull(adminToken);
        assertNotNull(viewerToken);
        assertNotEquals(adminToken, viewerToken);
        assertTrue(WebSocketProxyAuth.isProxyToken(adminToken));
        assertTrue(WebSocketProxyAuth.isProxyToken(viewerToken));

        // Consuming viewer's token first must return viewer (never swap to admin as FIFO queue did)
        assertEquals("viewer", WebSocketProxyAuth.consume(viewerToken, loopback));
        // Single-use: replay must fail
        assertNull(WebSocketProxyAuth.consume(viewerToken, loopback));

        // Wrong peer address must fail AND consume/invalidate token
        assertNull(WebSocketProxyAuth.consume(adminToken, otherIp));
        assertNull(WebSocketProxyAuth.consume(adminToken, loopback));
    }


    @Test
    public void testProxyTokenRevokeAndTtlExpiration() throws Exception
    {
        String revokedToken = WebSocketProxyAuth.register(loopback, "admin");
        assertNotNull(revokedToken);
        WebSocketProxyAuth.revoke(revokedToken);
        assertNull(WebSocketProxyAuth.consume(revokedToken, loopback));

        String shortLived = WebSocketProxyAuth.register(loopback, "admin", 25L);
        assertNotNull(shortLived);
        Thread.sleep(60L);
        assertNull("Expired token must be rejected", WebSocketProxyAuth.consume(shortLived, loopback));
    }


    @Test
    public void testMqttConnectRewriteInjectsProxyTokenForMqtt311AndMqtt5WithoutTouchingExplicitAuth() throws Exception
    {
        byte[] mqtt311NoAuth = buildMqttConnectPacket(4, 0x02, "viewer-client", null, null, false);
        assertEquals(mqtt311NoAuth.length, WebSocketProxy.inspectMqttConnectPacketEnd(mqtt311NoAuth));

        String expectedToken = WebSocketProxyAuth.PROXY_TOKEN_PREFIX + "testtoken123";
        byte[] rewritten311 = WebSocketProxy.rewriteConnectWithProxyToken(mqtt311NoAuth, () -> expectedToken);
        assertEquals(rewritten311.length, WebSocketProxy.inspectMqttConnectPacketEnd(rewritten311));
        assertEquals(expectedToken, extractUsernameFromConnect(rewritten311));

        // MQTT 5.0 with properties
        byte[] mqtt5NoAuth = buildMqttConnectPacket(5, 0x02, "viewer-v5", null, null, true);
        byte[] rewritten5 = WebSocketProxy.rewriteConnectWithProxyToken(mqtt5NoAuth, () -> expectedToken);
        assertEquals(rewritten5.length, WebSocketProxy.inspectMqttConnectPacketEnd(rewritten5));
        assertEquals(expectedToken, extractUsernameFromConnect(rewritten5));

        // Explicit Basic/Bearer MQTT credentials MUST NOT be rewritten or mint a proxy token
        byte[] explicitAuthConnect = buildMqttConnectPacket(4, 0xC2, "basic-client", "operator", "secret", false);
        AtomicBoolean supplierCalled = new AtomicBoolean(false);
        byte[] untouched = WebSocketProxy.rewriteConnectWithProxyToken(explicitAuthConnect, () -> {
            supplierCalled.set(true);
            return "should-never-be-called";
        });
        assertFalse("Explicit-auth CONNECT must not register a proxy token", supplierCalled.get());
        assertArrayEquals(explicitAuthConnect, untouched);

        // Fragmented header inspection
        assertEquals(0, WebSocketProxy.inspectMqttConnectPacketEnd(new byte[]{ 0x10, 0x20, 0x00 }));
        assertEquals(-1, WebSocketProxy.inspectMqttConnectPacketEnd(new byte[]{ (byte)0x30, 0x02, 0x00, 0x00 }));
    }


    @Test
    public void testOshAuthenticatorEnforcesProxyTokensRejectsSvcFedBasicAndHonorsEnabledFlag()
    {
        Map<String, IUserInfo> users = new HashMap<>();
        users.put("operator", new StubUserInfo("operator", "op-pass", Collections.emptyMap()));
        users.put("disabled-user", new StubUserInfo("disabled-user", "dis-pass", Map.of("enabled", Boolean.FALSE)));
        users.put("empty-pass", new StubUserInfo("empty-pass", "", Collections.emptyMap()));
        users.put("svc-fed-abc123", new StubUserInfo("svc-fed-abc123", "oscar_fed_secret_token", Collections.emptyMap()));

        ISecurityManager secMgr = mockSecurityManager(users, true);
        OshAuthenticator auth = new OshAuthenticator(secMgr, () -> true, LoggerFactory.getLogger(TestMqttAuthSecurity.class));

        // 1. Valid single-use proxy token authenticates exact user (including Bearer-validated svc-fed-*)
        String fedToken = WebSocketProxyAuth.register(loopback, "svc-fed-abc123");
        AuthResult fedProxyRes = invokeAuth(auth, fedToken, null, loopback);
        assertTrue("Verified Bearer-proxied svc-fed-* session must succeed", fedProxyRes.succeeded);
        assertEquals("svc-fed-abc123", fedProxyRes.authenticatedUser);

        // Replay of the same proxy token must fail
        AuthResult replayRes = invokeAuth(auth, fedToken, null, loopback);
        assertFalse("Replayed proxy token must fail", replayRes.succeeded);

        // 2. Forged proxy token prefix must fail even when requireAuth is false
        OshAuthenticator openAuth = new OshAuthenticator(secMgr, () -> false, LoggerFactory.getLogger(TestMqttAuthSecurity.class));
        AuthResult forgedRes = invokeAuth(openAuth, WebSocketProxyAuth.PROXY_TOKEN_PREFIX + "forged", null, loopback);
        assertFalse("Forged proxy token must always fail", forgedRes.succeeded);

        // 3. Raw MQTT Basic credentials for svc-fed-* MUST be rejected (H-5)
        AuthResult rawFedRes = invokeAuth(auth, "svc-fed-abc123", "oscar_fed_secret_token", loopback);
        assertFalse("Raw MQTT Basic auth for svc-fed-* must be rejected", rawFedRes.succeeded);
        assertEquals(ConnackReasonCode.BAD_USER_NAME_OR_PASSWORD, rawFedRes.failureReason);

        AuthResult rawFedUpperRes = invokeAuth(auth, "SVC-FED-ABC123", "oscar_fed_secret_token", loopback);
        assertFalse("Case-variant svc-fed-* raw MQTT Basic auth must be rejected", rawFedUpperRes.succeeded);

        // 4. Disabled user MUST be rejected on both Basic and proxy-token paths (H-5)
        AuthResult disabledBasicRes = invokeAuth(auth, "disabled-user", "dis-pass", loopback);
        assertFalse("Disabled user must fail Basic MQTT auth", disabledBasicRes.succeeded);

        String disabledToken = WebSocketProxyAuth.register(loopback, "disabled-user");
        AuthResult disabledProxyRes = invokeAuth(auth, disabledToken, null, loopback);
        assertFalse("Disabled user must fail proxied MQTT auth", disabledProxyRes.succeeded);

        // 5. Empty stored password must not match empty password
        AuthResult emptyPassRes = invokeAuth(auth, "empty-pass", "", loopback);
        assertFalse("User with empty password must fail Basic auth", emptyPassRes.succeeded);

        // 6. Enabled normal user with valid password succeeds, wrong password fails
        AuthResult validBasicRes = invokeAuth(auth, "operator", "op-pass", loopback);
        assertTrue("Valid enabled user must authenticate", validBasicRes.succeeded);
        assertEquals("operator", validBasicRes.authenticatedUser);

        AuthResult wrongBasicRes = invokeAuth(auth, "operator", "wrong", loopback);
        assertFalse("Wrong password must fail", wrongBasicRes.succeeded);
    }


    @Test
    public void testOshAuthenticatorRateLimitsRepeatedFailedPasswordsAndRecoversAfterWindow()
    {
        Map<String, IUserInfo> users = new HashMap<>();
        users.put("operator", new StubUserInfo("operator", "op-pass", Collections.emptyMap()));
        ISecurityManager secMgr = mockSecurityManager(users, true);

        long[] now = new long[] { 1_000_000L };
        OshAuthenticator auth = new OshAuthenticator(
            secMgr, () -> true, LoggerFactory.getLogger(TestMqttAuthSecurity.class), () -> now[0]);

        for (int i = 0; i < OshAuthenticator.MAX_FAILED_PASSWORD_ATTEMPTS; i++)
        {
            AuthResult failed = invokeAuth(auth, "operator", "wrong-" + i, loopback);
            assertFalse("Wrong password attempt " + i + " must fail", failed.succeeded);
        }

        // Immediately after threshold, even the right password from same peer+user is temporarily throttled
        AuthResult throttled = invokeAuth(auth, "operator", "op-pass", loopback);
        assertFalse("Attempts over threshold within window must be throttled", throttled.succeeded);

        // Proxy-token authentication and a different peer IP remain unaffected
        String proxyToken = WebSocketProxyAuth.register(loopback, "operator");
        AuthResult proxyOk = invokeAuth(auth, proxyToken, null, loopback);
        assertTrue("Verified proxy token must not be blocked by password failures", proxyOk.succeeded);
        AuthResult otherPeerOk = invokeAuth(auth, "operator", "op-pass", otherIp);
        assertTrue("Distinct peer IP must not be blocked", otherPeerOk.succeeded);

        // After the rate-limit window elapses, valid password succeeds again and clears history
        now[0] += OshAuthenticator.FAILED_PASSWORD_WINDOW_MS + 1L;
        AuthResult recovered = invokeAuth(auth, "operator", "op-pass", loopback);
        assertTrue("Valid password must succeed after rate-limit window expires", recovered.succeeded);
    }


    private static byte[] buildMqttConnectPacket(int protoLevel, int flags, String clientId,
                                                 String username, String password, boolean mqtt5Props)
    {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        writeUtf8(body, "MQTT");
        body.write(protoLevel);
        body.write(flags);
        body.write(0x00);
        body.write(0x3C); // keep-alive 60s
        if (mqtt5Props)
        {
            body.write(0x00); // empty MQTT 5.0 properties
        }
        writeUtf8(body, clientId);
        if (username != null)
            writeUtf8(body, username);
        if (password != null)
            writeUtf8(body, password);

        byte[] bodyBytes = body.toByteArray();
        ByteArrayOutputStream packet = new ByteArrayOutputStream();
        packet.write(0x10);
        int len = bodyBytes.length;
        do
        {
            int enc = len % 128;
            len /= 128;
            if (len > 0)
                enc |= 0x80;
            packet.write(enc);
        }
        while (len > 0);
        packet.writeBytes(bodyBytes);
        return packet.toByteArray();
    }


    private static void writeUtf8(ByteArrayOutputStream out, String value)
    {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.write((bytes.length >> 8) & 0xFF);
        out.write(bytes.length & 0xFF);
        out.writeBytes(bytes);
    }


    private static String extractUsernameFromConnect(byte[] packet)
    {
        int idx = 1;
        while ((packet[idx++] & 0x80) != 0) {}
        int protoLen = ((packet[idx] & 0xFF) << 8) | (packet[idx + 1] & 0xFF);
        idx += 2 + protoLen;
        int protoLevel = packet[idx++] & 0xFF;
        int flags = packet[idx++] & 0xFF;
        assertTrue("User Name flag must be set", (flags & 0x80) != 0);
        idx += 2; // keep-alive
        if (protoLevel == 5)
        {
            int propLen = 0;
            int mult = 1;
            int b;
            do
            {
                b = packet[idx++] & 0xFF;
                propLen += (b & 0x7F) * mult;
                mult *= 128;
            }
            while ((b & 0x80) != 0);
            idx += propLen;
        }
        int clientIdLen = ((packet[idx] & 0xFF) << 8) | (packet[idx + 1] & 0xFF);
        idx += 2 + clientIdLen;
        int userLen = ((packet[idx] & 0xFF) << 8) | (packet[idx + 1] & 0xFF);
        idx += 2;
        return new String(packet, idx, userLen, StandardCharsets.UTF_8);
    }


    private static final class AuthResult
    {
        boolean succeeded;
        ConnackReasonCode failureReason;
        String authenticatedUser;
    }


    private static AuthResult invokeAuth(OshAuthenticator auth, String username, String password, InetAddress addr)
    {
        AuthResult result = new AuthResult();
        AtomicReference<String> storedUser = new AtomicReference<>();

        ConnectionAttributeStore attrStore = (ConnectionAttributeStore)Proxy.newProxyInstance(
            ConnectionAttributeStore.class.getClassLoader(),
            new Class<?>[]{ ConnectionAttributeStore.class },
            (proxy, method, args) -> {
                if ("putAsString".equals(method.getName()) && OshAuthenticator.MQTT_USER_PROP.equals(args[0]))
                {
                    storedUser.set((String)args[1]);
                    return null;
                }
                return null;
            });

        ConnectionInformation connInfo = (ConnectionInformation)Proxy.newProxyInstance(
            ConnectionInformation.class.getClassLoader(),
            new Class<?>[]{ ConnectionInformation.class },
            (proxy, method, args) -> {
                if ("getInetAddress".equals(method.getName()))
                    return Optional.ofNullable(addr);
                if ("getConnectionAttributeStore".equals(method.getName()))
                    return attrStore;
                return Optional.empty();
            });

        ConnectPacket connectPacket = (ConnectPacket)Proxy.newProxyInstance(
            ConnectPacket.class.getClassLoader(),
            new Class<?>[]{ ConnectPacket.class },
            (proxy, method, args) -> {
                if ("getUserName".equals(method.getName()))
                    return Optional.ofNullable(username);
                if ("getPassword".equals(method.getName()))
                    return password == null ? Optional.empty() : Optional.of(ByteBuffer.wrap(password.getBytes(StandardCharsets.UTF_8)));
                return Optional.empty();
            });

        SimpleAuthInput input = (SimpleAuthInput)Proxy.newProxyInstance(
            SimpleAuthInput.class.getClassLoader(),
            new Class<?>[]{ SimpleAuthInput.class },
            (proxy, method, args) -> {
                if ("getConnectPacket".equals(method.getName()))
                    return connectPacket;
                if ("getConnectionInformation".equals(method.getName()))
                    return connInfo;
                return null;
            });

        SimpleAuthOutput output = (SimpleAuthOutput)Proxy.newProxyInstance(
            SimpleAuthOutput.class.getClassLoader(),
            new Class<?>[]{ SimpleAuthOutput.class },
            (proxy, method, args) -> {
                if ("authenticateSuccessfully".equals(method.getName()))
                {
                    result.succeeded = true;
                    result.authenticatedUser = storedUser.get();
                    return null;
                }
                if ("failAuthentication".equals(method.getName()))
                {
                    result.succeeded = false;
                    if (args != null && args.length > 0 && args[0] instanceof ConnackReasonCode)
                        result.failureReason = (ConnackReasonCode)args[0];
                    return null;
                }
                return null;
            });

        auth.authenticateSync(input, output);
        return result;
    }


    private static ISecurityManager mockSecurityManager(Map<String, IUserInfo> users, boolean accessControlEnabled)
    {
        return (ISecurityManager)Proxy.newProxyInstance(
            ISecurityManager.class.getClassLoader(),
            new Class<?>[]{ ISecurityManager.class },
            (proxy, method, args) -> {
                if ("isAccessControlEnabled".equals(method.getName()))
                    return accessControlEnabled;
                if ("getUserInfo".equals(method.getName()))
                    return users.get(args[0]);
                throw new UnsupportedOperationException(method.getName());
            });
    }


    private static final class StubUserInfo implements IUserInfo
    {
        final String id;
        final String password;
        final Map<String, Object> attrs;

        StubUserInfo(String id, String password, Map<String, Object> attrs)
        {
            this.id = id;
            this.password = password;
            this.attrs = attrs;
        }

        @Override public String getId() { return id; }
        @Override public String getName() { return id; }
        @Override public String getDescription() { return null; }
        @Override public String getPassword() { return password; }
        @Override public Collection<String> getRoles() { return List.of("user"); }
        @Override public Map<String, Object> getAttributes() { return attrs; }
        @Override public Collection<IPermissionPath> getAllowList() { return Collections.emptyList(); }
        @Override public Collection<IPermissionPath> getDenyList() { return Collections.emptyList(); }
    }
}
