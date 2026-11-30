/***************************** BEGIN LICENSE BLOCK ***************************

The contents of this file are subject to the Mozilla Public License, v. 2.0.
If a copy of the MPL was not distributed with this file, You can obtain one
at http://mozilla.org/MPL/2.0/.

Software distributed under the License is distributed on an "AS IS" basis,
WITHOUT WARRANTY OF ANY KIND, either express or implied. See the License
for the specific language governing rights and limitations under the License.
 
Copyright (C) 2022 Sensia Software LLC. All Rights Reserved.
 
******************************* END LICENSE BLOCK ***************************/

package org.sensorhub.impl.service.hivemq;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.channels.AsynchronousCloseException;
import java.nio.channels.AsynchronousSocketChannel;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.CompletionHandler;
import java.util.Arrays;
import java.util.Locale;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;

import org.eclipse.jetty.websocket.api.Session;
import org.eclipse.jetty.websocket.api.StatusCode;
import org.eclipse.jetty.websocket.api.WebSocketListener;
import org.sensorhub.impl.service.WebSocketUtils;
import org.slf4j.Logger;


/**
 * <p>
 * Simple proxy to forward MQTT over websocket packets to a local MQTT TCP port
 * </p>
 *
 * @author Alex Robin
 * @since Jun 9, 2022
 */
public class WebSocketProxy implements WebSocketListener
{
    private static final int MQTT_PACKET_TYPE_CONNECT = 0x10;
    private static final int MQTT_CONNECT_FLAG_USERNAME = 0x80;
    private static final int MQTT_CONNECT_FLAG_PASSWORD = 0x40;
    private static final int MAX_CONNECT_BUFFER_BYTES = 64 * 1024;

    final InetSocketAddress mqttHost;
    final Logger log;
    final String userID;
    Session session;
    volatile AsynchronousSocketChannel mqttSocket;
    volatile InetAddress localMqttAddress;
    volatile String activeProxyToken;
    ByteBuffer socketReadBuffer;
    CompletionHandler<Integer, Void> socketReadHandler;
    CompletionHandler<Integer, Void> socketWriteHandler;

    private final Queue<ByteBuffer> writeQueue = new ConcurrentLinkedQueue<>();
    private final AtomicBoolean writeInProgress = new AtomicBoolean(false);
    private final Object connectLock = new Object();
    private volatile boolean connectProcessed = false;
    private ByteArrayOutputStream connectBuffer;
    
    
    WebSocketProxy(InetSocketAddress mqttHost, String userID, Logger logger)
    {
        this.mqttHost = mqttHost;
        this.userID = userID;
        this.log = logger;
    }


    static boolean isExpectedDisconnect(Throwable error)
    {
        Throwable current = error;
        for (int depth = 0; current != null && depth < 16; depth++)
        {
            String className = current.getClass().getName();
            if (current instanceof AsynchronousCloseException ||
                current instanceof ClosedChannelException ||
                current instanceof EOFException ||
                "org.eclipse.jetty.io.EofException".equals(className) ||
                "org.eclipse.jetty.websocket.api.CloseException".equals(className))
            {
                return true;
            }
            if (current instanceof IOException || className.contains("WebSocketException"))
            {
                String message = current.getMessage();
                if (message != null)
                {
                    String lower = message.toLowerCase(Locale.ROOT);
                    if (lower.contains("broken pipe") ||
                        lower.contains("connection reset") ||
                        lower.contains("forcibly closed") ||
                        lower.contains("closed channel") ||
                        lower.contains("remoteendpoint unavailable") ||
                        lower.contains("session is closed"))
                    {
                        return true;
                    }
                }
            }
            current = current.getCause();
        }
        return false;
    }


    @Override
    public void onWebSocketConnect(Session session)
    {
        try
        {
            this.session = session;
            WebSocketUtils.logOpen(session, log);
            
            mqttSocket = AsynchronousSocketChannel.open();
            mqttSocket.setOption(StandardSocketOptions.TCP_NODELAY, true);
            try
            {
                mqttSocket.connect(mqttHost).get();
                SocketAddress localAddress = mqttSocket.getLocalAddress();
                if (localAddress instanceof InetSocketAddress)
                    this.localMqttAddress = ((InetSocketAddress)localAddress).getAddress();
            }
            catch (Exception e)
            {
                revokeActiveProxyToken();
                WebSocketUtils.closeSession(session, StatusCode.SERVER_ERROR, "Cannot connect to MQTT backend", log);
                return;
            }
            
            // prepare async socket read handler
            socketReadBuffer = ByteBuffer.allocate(1500); // max TCP MTU
            socketReadHandler = new CompletionHandler<>() {
                @Override
                public void completed(Integer readBytes, Void attachment)
                {
                    if (readBytes == null || readBytes < 0)
                        return;

                    if (readBytes > 0)
                    {
                        Session currentSession = WebSocketProxy.this.session;
                        if (currentSession == null || !currentSession.isOpen())
                            return;

                        try
                        {
                            socketReadBuffer.flip();
                            currentSession.getRemote().sendBytes(socketReadBuffer);
                        }
                        catch (Exception e)
                        {
                            if (isExpectedDisconnect(e) || !currentSession.isOpen())
                                log.debug("WebSocket session closed while forwarding MQTT packet: {}", e.toString());
                            else
                                log.error("Error forwarding data to websocket", e);
                            return;
                        }
                    }
                    
                    socketReadBuffer.clear();
                    readFromTcpSocket();
                }

                @Override
                public void failed(Throwable e, Void attachment)
                {
                    if (isExpectedDisconnect(e))
                        log.debug("MQTT TCP socket closed during read: {}", e.toString());
                    else
                        log.error("Error reading data from MQTT TCP socket", e);
                }
            };
            
            // start TCP socket read loop
            readFromTcpSocket();
        }
        catch (IOException e)
        {
            throw new IllegalStateException("Error connecting to MQTT server", e);
        }
    }
    
    
    protected void readFromTcpSocket()
    {
        AsynchronousSocketChannel sock = mqttSocket;
        if (sock != null && sock.isOpen())
        {
            try
            {
                sock.read(socketReadBuffer, null, socketReadHandler);
            }
            catch (RuntimeException e)
            {
                if (isExpectedDisconnect(e) || mqttSocket == null || !sock.isOpen())
                    log.debug("MQTT TCP socket already closed before read: {}", e.toString());
                else
                    log.error("Error starting MQTT TCP socket read", e);
            }
        }
    }
    

    @Override
    public void onWebSocketClose(int statusCode, String reason)
    {
        try
        {
            revokeActiveProxyToken();
            synchronized (connectLock)
            {
                connectBuffer = null;
                connectProcessed = true;
            }
            writeQueue.clear();
            AsynchronousSocketChannel sock = mqttSocket;
            mqttSocket = null;
            if (sock != null)
            {
                sock.close();
            }
            
            WebSocketUtils.logClose(session, statusCode, reason, log);
        }
        catch (IOException e)
        {
            if (isExpectedDisconnect(e))
                log.debug("MQTT TCP socket already closed on disconnect: {}", e.toString());
            else
                log.error("Error closing connection to MQTT server", e);
        }
    }


    private void revokeActiveProxyToken()
    {
        String token = activeProxyToken;
        if (token != null)
        {
            activeProxyToken = null;
            WebSocketProxyAuth.revoke(token);
        }
    }


    @Override
    public void onWebSocketBinary(byte[] payload, int offset, int len) {
        AsynchronousSocketChannel sock = mqttSocket;
        if (sock == null || !sock.isOpen() || len <= 0)
            return;

        if (!connectProcessed) {
            byte[] readyToSend = null;
            synchronized (connectLock) {
                if (!connectProcessed) {
                    if (connectBuffer == null)
                        connectBuffer = new ByteArrayOutputStream(Math.max(len, 256));
                    connectBuffer.write(payload, offset, len);
                    byte[] accumulated = connectBuffer.toByteArray();

                    int connectEnd = inspectMqttConnectPacketEnd(accumulated);
                    if (connectEnd == 0) {
                        // Incomplete MQTT CONNECT header/payload; wait for next frame unless oversized
                        if (accumulated.length > MAX_CONNECT_BUFFER_BYTES) {
                            readyToSend = accumulated;
                            connectBuffer = null;
                            connectProcessed = true;
                        } else {
                            return;
                        }
                    } else if (connectEnd < 0) {
                        // Not a valid CONNECT packet; forward as-is without injecting any proxy token
                        readyToSend = accumulated;
                        connectBuffer = null;
                        connectProcessed = true;
                    } else {
                        byte[] connectPacket = Arrays.copyOf(accumulated, connectEnd);
                        byte[] rewrittenConnect = injectProxyTokenIntoConnect(connectPacket);
                        if (connectEnd < accumulated.length) {
                            int trailingLen = accumulated.length - connectEnd;
                            readyToSend = new byte[rewrittenConnect.length + trailingLen];
                            System.arraycopy(rewrittenConnect, 0, readyToSend, 0, rewrittenConnect.length);
                            System.arraycopy(accumulated, connectEnd, readyToSend, rewrittenConnect.length, trailingLen);
                        } else {
                            readyToSend = rewrittenConnect;
                        }
                        connectBuffer = null;
                        connectProcessed = true;
                    }
                }
            }
            if (readyToSend != null) {
                writeQueue.add(ByteBuffer.wrap(readyToSend));
                tryWrite();
                return;
            }
        }

        ByteBuffer buf = ByteBuffer.wrap(Arrays.copyOfRange(payload, offset, offset + len));

        writeQueue.add(buf);
        tryWrite();
    }


    /**
     * Determines the byte length of an MQTT CONNECT packet at the start of {@code data}.
     *
     * @return total CONNECT packet length (&gt; 0) if complete, {@code 0} if more bytes are needed,
     *         or {@code -1} if the bytes do not represent a valid MQTT CONNECT packet.
     */
    static int inspectMqttConnectPacketEnd(byte[] data)
    {
        if (data == null || data.length < 2)
            return 0;

        if ((data[0] & 0xF0) != MQTT_PACKET_TYPE_CONNECT)
            return -1;

        int multiplier = 1;
        int remainingLength = 0;
        int idx = 1;
        while (true)
        {
            if (idx >= data.length)
                return 0;
            if (idx > 4)
                return -1;
            int encodedByte = data[idx++] & 0xFF;
            remainingLength += (encodedByte & 0x7F) * multiplier;
            if ((encodedByte & 0x80) == 0)
                break;
            multiplier *= 128;
        }

        long totalLen = (long)idx + remainingLength;
        if (totalLen > MAX_CONNECT_BUFFER_BYTES)
            return -1;
        if (data.length < totalLen)
            return 0;

        return (int)totalLen;
    }


    private byte[] injectProxyTokenIntoConnect(byte[] connectPacket)
    {
        if (userID == null || userID.isEmpty() || localMqttAddress == null)
            return connectPacket;

        return rewriteConnectWithProxyToken(connectPacket, () -> {
            String token = WebSocketProxyAuth.register(localMqttAddress, userID);
            if (token != null)
                this.activeProxyToken = token;
            return token;
        });
    }


    /**
     * Rewrites a username-less MQTT 3.1 / 3.1.1 / 5.0 CONNECT packet by setting the
     * User Name flag and appending a single-use proxy token as the MQTT username.
     * Leaves packets that already supply an explicit username or password untouched.
     */
    static byte[] rewriteConnectWithProxyToken(byte[] connectPacket, java.util.function.Supplier<String> tokenSupplier)
    {
        int totalLen = inspectMqttConnectPacketEnd(connectPacket);
        if (totalLen <= 0 || totalLen != connectPacket.length)
            return connectPacket;

        int remLenBytes = 0;
        int remainingLength = 0;
        int multiplier = 1;
        for (int i = 1; i <= 4 && i < connectPacket.length; i++)
        {
            int b = connectPacket[i] & 0xFF;
            remainingLength += (b & 0x7F) * multiplier;
            remLenBytes++;
            if ((b & 0x80) == 0)
                break;
            multiplier *= 128;
        }

        int varHdrOffset = 1 + remLenBytes;
        if (varHdrOffset + 2 > connectPacket.length)
            return connectPacket;

        int protoNameLen = ((connectPacket[varHdrOffset] & 0xFF) << 8) | (connectPacket[varHdrOffset + 1] & 0xFF);
        int flagsOffset = varHdrOffset + 2 + protoNameLen + 1;
        if (flagsOffset + 3 > connectPacket.length)
            return connectPacket;

        int connectFlags = connectPacket[flagsOffset] & 0xFF;
        // Only inject proxy identity when client did not provide MQTT username/password credentials.
        if ((connectFlags & (MQTT_CONNECT_FLAG_USERNAME | MQTT_CONNECT_FLAG_PASSWORD)) != 0)
            return connectPacket;

        String token = tokenSupplier.get();
        if (token == null || token.isEmpty())
            return connectPacket;

        byte[] tokenBytes = token.getBytes(StandardCharsets.UTF_8);
        if (tokenBytes.length > 0xFFFF)
            return connectPacket;

        int newRemainingLength = remainingLength + 2 + tokenBytes.length;
        byte[] newRemLenEncoded = encodeMqttVarInt(newRemainingLength);

        byte[] rewritten = new byte[1 + newRemLenEncoded.length + newRemainingLength];
        int pos = 0;
        rewritten[pos++] = connectPacket[0];
        System.arraycopy(newRemLenEncoded, 0, rewritten, pos, newRemLenEncoded.length);
        pos += newRemLenEncoded.length;

        int bodyStartInRewritten = pos;
        int oldBodyLen = connectPacket.length - varHdrOffset;
        System.arraycopy(connectPacket, varHdrOffset, rewritten, pos, oldBodyLen);
        rewritten[bodyStartInRewritten + (flagsOffset - varHdrOffset)] = (byte)(connectFlags | MQTT_CONNECT_FLAG_USERNAME);
        pos += oldBodyLen;

        rewritten[pos++] = (byte)((tokenBytes.length >> 8) & 0xFF);
        rewritten[pos++] = (byte)(tokenBytes.length & 0xFF);
        System.arraycopy(tokenBytes, 0, rewritten, pos, tokenBytes.length);
        return rewritten;
    }


    private static byte[] encodeMqttVarInt(int value)
    {
        byte[] tmp = new byte[4];
        int count = 0;
        int v = value;
        do
        {
            int encoded = v % 128;
            v /= 128;
            if (v > 0)
                encoded |= 0x80;
            tmp[count++] = (byte)encoded;
        }
        while (v > 0 && count < 4);
        return Arrays.copyOf(tmp, count);
    }

    private void tryWrite() {
        if (!writeInProgress.compareAndSet(false, true))
            return;

        AsynchronousSocketChannel sock = mqttSocket;
        if (sock == null || !sock.isOpen()) {
            writeQueue.clear();
            writeInProgress.set(false);
            return;
        }

        ByteBuffer first = writeQueue.poll();
        if (first == null) {
            writeInProgress.set(false);
            return;
        }

        // Wrapper so the handler can mutate the current buffer
        class State {
            ByteBuffer current = first;
        }

        State state = new State();

        try {
            sock.write(state.current, null, new CompletionHandler<Integer, Void>() {
                @Override
                public void completed(Integer result, Void attachment) {
                    AsynchronousSocketChannel activeSock = mqttSocket;
                    if (activeSock == null || !activeSock.isOpen()) {
                        writeQueue.clear();
                        writeInProgress.set(false);
                        return;
                    }

                    try {
                        // Write the remaining bytes
                        if (state.current.hasRemaining()) {
                            activeSock.write(state.current, null, this);
                            return;
                        }

                        // Get next buffer if finished
                        ByteBuffer next = writeQueue.poll();
                        if (next == null) {
                            writeInProgress.set(false);
                            return;
                        }

                        state.current = next;
                        activeSock.write(state.current, null, this);
                    } catch (RuntimeException e) {
                        writeQueue.clear();
                        writeInProgress.set(false);
                        if (isExpectedDisconnect(e) || mqttSocket == null || !activeSock.isOpen())
                            log.debug("MQTT TCP socket closed while draining write queue: {}", e.toString());
                        else
                            log.error("Error writing to MQTT TCP socket", e);
                    }
                }

                @Override
                public void failed(Throwable exc, Void attachment) {
                    writeInProgress.set(false);
                    AsynchronousSocketChannel activeSock = mqttSocket;
                    if (isExpectedDisconnect(exc) || activeSock == null || !activeSock.isOpen()) {
                        writeQueue.clear();
                        log.debug("MQTT TCP socket closed during write: {}", exc.toString());
                    } else {
                        log.error("Error writing to MQTT TCP socket", exc);
                    }
                }
            });
        } catch (RuntimeException e) {
            writeQueue.clear();
            writeInProgress.set(false);
            if (isExpectedDisconnect(e) || mqttSocket == null || !sock.isOpen())
                log.debug("MQTT TCP socket closed before write started: {}", e.toString());
            else
                log.error("Error writing to MQTT TCP socket", e);
        }
    }



    @Override
    public void onWebSocketText(String message)
    {
        WebSocketUtils.closeSession(session, StatusCode.BAD_DATA, WebSocketUtils.INPUT_NOT_SUPPORTED, log);
    }


    @Override
    public void onWebSocketError(Throwable cause)
    {
        revokeActiveProxyToken();
        if (isExpectedDisconnect(cause))
            log.debug("WebSocket client disconnected: {}", cause.toString());
        else
            log.error("Internal websocket proxy error", cause);
    }

}
