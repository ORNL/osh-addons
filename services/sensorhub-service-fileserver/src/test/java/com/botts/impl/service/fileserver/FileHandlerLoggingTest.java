package com.botts.impl.service.fileserver;

import org.junit.Test;

import javax.servlet.http.HttpServletRequest;
import java.lang.reflect.Proxy;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class FileHandlerLoggingTest {

    @Test
    public void ignoresXForwardedForUnlessTrustedProxyPropertyEnabled() {
        String previous = System.getProperty(FileHandler.TRUST_PROXY_HEADERS_PROP);
        try {
            HttpServletRequest req = mockRequest("10.0.0.8", "198.51.100.22, 10.0.0.1");

            System.clearProperty(FileHandler.TRUST_PROXY_HEADERS_PROP);
            assertEquals("10.0.0.8", FileHandler.resolveLoggedClientIp(req));

            System.setProperty(FileHandler.TRUST_PROXY_HEADERS_PROP, "true");
            assertEquals("198.51.100.22", FileHandler.resolveLoggedClientIp(req));
        } finally {
            restoreProperty(FileHandler.TRUST_PROXY_HEADERS_PROP, previous);
        }
    }

    @Test
    public void stripsControlCharactersAndRedactsSensitiveQueryParameters() {
        String previous = System.getProperty(FileHandler.TRUST_PROXY_HEADERS_PROP);
        try {
            System.setProperty(FileHandler.TRUST_PROXY_HEADERS_PROP, "true");
            HttpServletRequest req = mockRequest("127.0.0.1", "203.0.113.4\r\ninjected");
            String ip = FileHandler.resolveLoggedClientIp(req);
            assertFalse(ip.contains("\r") || ip.contains("\n"));

            String redacted = FileHandler.redactSensitiveQueryParams(
                    "download=1&password=superSecret&access_token=tok99&view=inline");
            assertTrue(redacted.contains("download=1"));
            assertTrue(redacted.contains("view=inline"));
            assertTrue(redacted.contains("password=[REDACTED]"));
            assertTrue(redacted.contains("access_token=[REDACTED]"));
            assertFalse(redacted.contains("superSecret"));
            assertFalse(redacted.contains("tok99"));
        } finally {
            restoreProperty(FileHandler.TRUST_PROXY_HEADERS_PROP, previous);
        }
    }

    private static HttpServletRequest mockRequest(String remoteAddr, String xff) {
        Map<String, String> headers = xff != null ? Map.of("X-Forwarded-For", xff) : Map.of();
        return (HttpServletRequest) Proxy.newProxyInstance(
                HttpServletRequest.class.getClassLoader(),
                new Class<?>[]{HttpServletRequest.class},
                (proxy, method, args) -> {
                    if ("getRemoteAddr".equals(method.getName())) {
                        return remoteAddr;
                    }
                    if ("getHeader".equals(method.getName()) && args != null && args.length == 1) {
                        return headers.get(args[0]);
                    }
                    return null;
                });
    }

    private static void restoreProperty(String key, String previous) {
        if (previous == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, previous);
        }
    }
}
