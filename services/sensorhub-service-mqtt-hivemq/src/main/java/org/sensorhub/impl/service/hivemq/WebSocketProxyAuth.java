/***************************** BEGIN LICENSE BLOCK ***************************

The contents of this file are subject to the Mozilla Public License, v. 2.0.
If a copy of the MPL was not distributed with this file, You can obtain one
at http://mozilla.org/MPL/2.0/.

Software distributed under the License is distributed on an "AS IS" basis,
WITHOUT WARRANTY OF ANY KIND, either express or implied. See the License
for the specific language governing rights and limitations under the License.
 
Copyright (C) 2026 Botts Innovative Research, Inc. All Rights Reserved.
 
******************************* END LICENSE BLOCK ***************************/

package org.sensorhub.impl.service.hivemq;

import java.net.InetAddress;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;


/**
 * Single-use, short-TTL cryptographic token registry correlating an authenticated
 * HTTP WebSocket upgrade in {@link WebSocketProxy} with its corresponding loopback
 * MQTT CONNECT packet in {@link OshAuthenticator}.
 * <p>
 * Replaces the previous shared loopback IP FIFO queue so concurrent sessions,
 * dropped upgrades, or mixed Basic/Bearer MQTT connections can never swap or
 * hijack another user's identity.
 * </p>
 */
class WebSocketProxyAuth
{
    static final String PROXY_TOKEN_PREFIX = "__osh_ws_proxy__:";
    static final long DEFAULT_TTL_MS = 10_000L;
    static final int MAX_PENDING_TOKENS = 4096;

    private static final int TOKEN_RANDOM_BYTES = 32;
    private static final SecureRandom SECURE_RANDOM = new SecureRandom();
    private static final ConcurrentMap<String, PendingToken> pendingTokens = new ConcurrentHashMap<>();

    private static final class PendingToken
    {
        final InetAddress clientAddress;
        final String userID;
        final long expiresAtNanos;

        PendingToken(InetAddress clientAddress, String userID, long expiresAtNanos)
        {
            this.clientAddress = clientAddress;
            this.userID = userID;
            this.expiresAtNanos = expiresAtNanos;
        }

        boolean isExpired(long nowNanos)
        {
            return nowNanos - expiresAtNanos > 0L;
        }
    }


    private WebSocketProxyAuth()
    {
    }


    static boolean isProxyToken(String username)
    {
        return username != null && username.startsWith(PROXY_TOKEN_PREFIX);
    }


    static String register(InetAddress mqttClientAddress, String userID)
    {
        return register(mqttClientAddress, userID, DEFAULT_TTL_MS);
    }


    static String register(InetAddress mqttClientAddress, String userID, long ttlMs)
    {
        if (mqttClientAddress == null || userID == null || userID.isEmpty() || ttlMs <= 0L)
            return null;

        long now = System.nanoTime();
        evictExpired(now);

        if (pendingTokens.size() >= MAX_PENDING_TOKENS)
            return null;

        byte[] randomBytes = new byte[TOKEN_RANDOM_BYTES];
        SECURE_RANDOM.nextBytes(randomBytes);
        String token = PROXY_TOKEN_PREFIX + Base64.getUrlEncoder().withoutPadding().encodeToString(randomBytes);
        long expiresAt = now + TimeUnit.MILLISECONDS.toNanos(ttlMs);

        pendingTokens.put(token, new PendingToken(mqttClientAddress, userID, expiresAt));
        return token;
    }


    static String consume(String token, InetAddress mqttClientAddress)
    {
        if (!isProxyToken(token) || mqttClientAddress == null)
            return null;

        long now = System.nanoTime();
        evictExpired(now);

        PendingToken entry = pendingTokens.remove(token);
        if (entry == null || entry.isExpired(now))
            return null;

        if (!entry.clientAddress.equals(mqttClientAddress))
            return null;

        return entry.userID;
    }


    static void revoke(String token)
    {
        if (token != null)
            pendingTokens.remove(token);
    }


    static int pendingCount()
    {
        evictExpired(System.nanoTime());
        return pendingTokens.size();
    }


    static void clearForTest()
    {
        pendingTokens.clear();
    }


    private static void evictExpired(long nowNanos)
    {
        pendingTokens.entrySet().removeIf(e -> e.getValue().isExpired(nowNanos));
    }
}
