/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.transport.auto;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import javax.net.ssl.HandshakeCompletedEvent;
import javax.net.ssl.HandshakeCompletedListener;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import junit.framework.Test;
import junit.textui.TestRunner;

import org.apache.activemq.command.WireFormatInfo;
import org.apache.activemq.openwire.OpenWireFormat;
import org.apache.activemq.openwire.OpenWireFormatFactory;
import org.apache.activemq.transport.TransportBrokerTestSupport;
import org.apache.activemq.transport.tcp.TcpTransportServer;

public class AutoNIOSslTransportBrokerTest extends TransportBrokerTestSupport {

    public static final String KEYSTORE_TYPE = "jks";
    public static final String PASSWORD = "password";
    public static final String SERVER_KEYSTORE = "src/test/resources/server.keystore";
    public static final String TRUST_KEYSTORE = "src/test/resources/client.keystore";

    private String enabledCipherSuites = null;

    @Override
    protected String getBindLocation() {
        return "auto+nio+ssl://localhost:0?transport.soWriteTimeout=20000";
    }

    @Override
    protected URI getBindURI() throws URISyntaxException {
        String uri = "auto+nio+ssl://localhost:0?soWriteTimeout=20000";
        uri = enabledProtocols != null ? uri + "&socket.enabledProtocols=" + enabledProtocols : uri;
        uri = enabledCipherSuites != null ? uri + "&socket.enabledCipherSuites=" + enabledCipherSuites : uri;
        return new URI(uri);
    }

    @Override
    protected void setUp() throws Exception {
        System.setProperty("javax.net.ssl.trustStore", TRUST_KEYSTORE);
        System.setProperty("javax.net.ssl.trustStorePassword", PASSWORD);
        System.setProperty("javax.net.ssl.trustStoreType", KEYSTORE_TYPE);
        System.setProperty("javax.net.ssl.keyStore", SERVER_KEYSTORE);
        System.setProperty("javax.net.ssl.keyStorePassword", PASSWORD);
        System.setProperty("javax.net.ssl.keyStoreType", KEYSTORE_TYPE);

        maxWait = 10000;
        super.setUp();
    }

    public void testSslHandshakeRenegotiationTlsv12() throws Exception {
        testSslHandshakeRenegotiation("TLSv1.2");
    }

    public void testSslHandshakeRenegotiationTlsv13() throws Exception {
        // The build JVM limits the default protocols to TLSv1.2 (jdk.tls.client.protocols
        // and jdk.tls.server.protocols), which also leaves the TLSv1.3 cipher suites
        // disabled by default, so enable them on both the client and the connector
        enabledCipherSuites = "TLS_AES_128_GCM_SHA256";
        enableServerProtocols("TLSv1.3", enabledCipherSuites);
        testSslHandshakeRenegotiation("TLSv1.3");
    }

    // Renegotiate before any application data is sent so the handshake update
    // has to be handled while the protocol is still being detected
    public void testSslHandshakeRenegotiationDuringProtocolDetectionTlsv12() throws Exception {
        final SSLSocket socket = (SSLSocket) SSLSocketFactory.getDefault().createSocket(
            "localhost", connector.getServer().getSocketAddress().getPort());
        try {
            socket.setEnabledProtocols(new String[] {"TLSv1.2"});
            socket.startHandshake();
            assertEquals("TLSv1.2", socket.getSession().getProtocol());

            final CountDownLatch renegotiated = new CountDownLatch(1);
            socket.addHandshakeCompletedListener(new HandshakeCompletedListener() {
                @Override
                public void handshakeCompleted(HandshakeCompletedEvent event) {
                    renegotiated.countDown();
                }
            });

            // The client only processes the broker's handshake messages while reading
            final OpenWireFormat wireFormat = (OpenWireFormat) new OpenWireFormatFactory().createWireFormat();
            final AtomicReference<Object> received = new AtomicReference<Object>();
            Thread reader = new Thread(new Runnable() {
                @Override
                public void run() {
                    try {
                        received.set(wireFormat.unmarshal(new DataInputStream(socket.getInputStream())));
                    } catch (Exception e) {
                        received.set(e);
                    }
                }
            });
            reader.setDaemon(true);
            reader.start();

            socket.startHandshake();
            assertTrue("Renegotiation stalled during protocol detection",
                renegotiated.await(10, TimeUnit.SECONDS));

            // Protocol detection and the OpenWire connection must still work
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            wireFormat.marshal(wireFormat.getPreferedWireFormatInfo(), out);
            out.flush();

            reader.join(10000);
            assertTrue("Expected WireFormatInfo but got: " + received.get(),
                received.get() instanceof WireFormatInfo);
        } finally {
            socket.close();
        }
    }

    private void enableServerProtocols(String protocols, String cipherSuites) throws Exception {
        Map<String, Object> options = new HashMap<String, Object>();
        options.put("soWriteTimeout", "20000");
        options.put("enabledProtocols", protocols);
        options.put("enabledCipherSuites", cipherSuites);
        ((TcpTransportServer) connector.getServer()).setTransportOption(options);
    }

    public static Test suite() {
        return suite(AutoNIOSslTransportBrokerTest.class);
    }

    public static void main(String[] args) {
        TestRunner.run(suite());
    }

}
