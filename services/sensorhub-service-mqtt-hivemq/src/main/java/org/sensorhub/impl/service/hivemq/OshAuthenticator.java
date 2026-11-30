/***************************** BEGIN LICENSE BLOCK ***************************

The contents of this file are subject to the Mozilla Public License, v. 2.0.
If a copy of the MPL was not distributed with this file, You can obtain one
at http://mozilla.org/MPL/2.0/.

Software distributed under the License is distributed on an "AS IS" basis,
WITHOUT WARRANTY OF ANY KIND, either express or implied. See the License
for the specific language governing rights and limitations under the License.
 
Copyright (C) 2021 Sensia Software LLC. All Rights Reserved.
 
******************************* END LICENSE BLOCK ***************************/

package org.sensorhub.impl.service.hivemq;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.function.BooleanSupplier;
import org.eclipse.jetty.util.security.Credential;
import org.sensorhub.api.security.ISecurityManager;
import org.sensorhub.api.security.IUserInfo;
import org.slf4j.Logger;
import com.hivemq.extension.sdk.api.auth.SimpleAuthenticator;
import com.hivemq.extension.sdk.api.auth.parameter.SimpleAuthInput;
import com.hivemq.extension.sdk.api.auth.parameter.SimpleAuthOutput;
import com.hivemq.extension.sdk.api.packets.connect.ConnackReasonCode;
import com.hivemq.extension.sdk.api.services.Services;


public class OshAuthenticator implements SimpleAuthenticator
{
    final static String MQTT_USER_PROP = "MQTT_USER";
    final static int AUTH_TIMEOUT_MS = 5000;
    final static String FED_SERVICE_USER_PREFIX = "svc-fed-";
    
    final OshExtension oshExt;
    final ISecurityManager securityMgr;
    final BooleanSupplier requireAuthSupplier;
    final Logger log;
    
    
    OshAuthenticator(OshExtension oshExt)
    {
        this.oshExt = oshExt;
        this.securityMgr = oshExt.service.getParentHub().getSecurityManager();
        this.requireAuthSupplier = () -> oshExt.service.getConfiguration().requireAuth;
        this.log = oshExt.log;
    }


    OshAuthenticator(ISecurityManager securityMgr, BooleanSupplier requireAuthSupplier, Logger log)
    {
        this.oshExt = null;
        this.securityMgr = securityMgr;
        this.requireAuthSupplier = requireAuthSupplier;
        this.log = log;
    }


    @Override
    public void onConnect(SimpleAuthInput authInput, SimpleAuthOutput authOutput)
    {
        var async = authOutput.async(Duration.ofMillis(AUTH_TIMEOUT_MS));
        
        Services.extensionExecutorService().submit(() -> {
            try
            {
                authenticateSync(authInput, authOutput);
            }
            catch (Exception e)
            {
                if (log != null)
                    log.error("Error checking MQTT credentials", e);
                authOutput.failAuthentication(ConnackReasonCode.BAD_USER_NAME_OR_PASSWORD);
            }
            finally
            {
                async.resume();
            }
        });
    }


    void authenticateSync(SimpleAuthInput authInput, SimpleAuthOutput authOutput)
    {
        var userID = authInput.getConnectPacket().getUserName().orElse(null);
        char[] pwd = decodePassword(authInput.getConnectPacket().getPassword().orElse(null));
        try
        {
            // Single-use cryptographic token injected by WebSocketProxy after HTTP upgrade auth
            if (WebSocketProxyAuth.isProxyToken(userID))
            {
                var proxiedUserID = authInput.getConnectionInformation().getInetAddress()
                    .map(addr -> WebSocketProxyAuth.consume(userID, addr))
                    .orElse(null);
                var proxiedUser = proxiedUserID != null ? securityMgr.getUserInfo(proxiedUserID) : null;
                if (proxiedUser != null && isUserEnabled(proxiedUser))
                {
                    authInput.getConnectionInformation().getConnectionAttributeStore().putAsString(MQTT_USER_PROP, proxiedUserID);
                    authOutput.authenticateSuccessfully();
                    return;
                }

                authOutput.failAuthentication(ConnackReasonCode.BAD_USER_NAME_OR_PASSWORD);
                return;
            }

            if (userID != null && securityMgr.isAccessControlEnabled())
            {
                // Internal federation service accounts (svc-fed-*) are strictly scoped to
                // HTTP Bearer oscar_fed_* validation and must never authenticate via raw MQTT Basic credentials.
                if (isInternalFederationServiceUser(userID))
                {
                    if (log != null)
                        log.warn("Rejected raw MQTT Basic authentication attempt for internal federation service user '{}'", userID);
                    authOutput.failAuthentication(ConnackReasonCode.BAD_USER_NAME_OR_PASSWORD);
                    return;
                }

                var user = securityMgr.getUserInfo(userID);
                if (user != null && isUserEnabled(user))
                {
                    String storedPassword = user.getPassword();
                    if (storedPassword != null && !storedPassword.isEmpty() && pwd.length > 0)
                    {
                        Credential storedCredential = Credential.getCredential(storedPassword);
                        if (storedCredential != null && storedCredential.check(pwd))
                        {
                            authInput.getConnectionInformation().getConnectionAttributeStore().putAsString(MQTT_USER_PROP, userID);
                            authOutput.authenticateSuccessfully();
                            return;
                        }
                    }
                }
            }
            else if (!requireAuthSupplier.getAsBoolean())
            {
                authInput.getConnectionInformation().getConnectionAttributeStore().putAsString(MQTT_USER_PROP, ISecurityManager.ANONYMOUS_USER);
                authOutput.authenticateSuccessfully();
                return;
            }

            authOutput.failAuthentication(ConnackReasonCode.BAD_USER_NAME_OR_PASSWORD);
        }
        finally
        {
            Arrays.fill(pwd, '\0');
        }
    }


    static boolean isInternalFederationServiceUser(String userID)
    {
        return userID != null && userID.toLowerCase(Locale.ROOT).startsWith(FED_SERVICE_USER_PREFIX);
    }


    static boolean isUserEnabled(IUserInfo user)
    {
        if (user == null)
            return false;

        Map<String, Object> attrs = user.getAttributes();
        if (attrs != null && !attrs.isEmpty())
        {
            Object enabled = attrs.get("enabled");
            if (enabled instanceof Boolean && !((Boolean)enabled))
                return false;
            if (enabled instanceof String && "false".equalsIgnoreCase(((String)enabled).trim()))
                return false;

            Object disabled = attrs.get("disabled");
            if (disabled instanceof Boolean && ((Boolean)disabled))
                return false;
            if (disabled instanceof String && "true".equalsIgnoreCase(((String)disabled).trim()))
                return false;
        }
        return true;
    }


    private static char[] decodePassword(ByteBuffer passwordBuf)
    {
        if (passwordBuf == null || !passwordBuf.hasRemaining())
            return new char[0];

        CharBuffer decoded = StandardCharsets.UTF_8.decode(passwordBuf.asReadOnlyBuffer());
        char[] chars = new char[decoded.remaining()];
        decoded.get(chars);
        return chars;
    }

}
