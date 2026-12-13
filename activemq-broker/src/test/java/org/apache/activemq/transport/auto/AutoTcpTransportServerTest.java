/*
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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.net.URI;

import javax.net.ServerSocketFactory;

import org.apache.activemq.openwire.OpenWireFormatFactory;
import org.apache.activemq.transport.tcp.TcpTransportFactory;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class AutoTcpTransportServerTest {

    private AutoTcpTransportServer server;

    @Before
    public void setUp() throws Exception {
        server = new AutoTcpTransportServer(new TcpTransportFactory(), new URI("auto://localhost:0"),
                ServerSocketFactory.getDefault(), null, null);
    }

    @After
    public void tearDown() throws Exception {
        if (server != null) {
            server.stop();
        }
    }

    @Test
    public void testFindFactories() throws Exception {
        assertTrue(server.findWireFormatFactory("default", null) instanceof OpenWireFormatFactory);
        assertTrue(server.findTransportFactory("tcp", null) instanceof TcpTransportFactory);
    }

    // The wire format scheme must not be able to load a service outside of the wireformat directory
    @Test
    public void testWireFormatPathTraversal() throws Exception {
        assertWireFormatLoadFails("../transport/vm", "Provided key may not contain path separators");
        assertWireFormatLoadFails("../transport/tcp", "Provided key may not contain path separators");
        assertWireFormatLoadFails("..\\transport\\tcp", "Provided key may not contain path separators");
        assertWireFormatLoadFails("..", "Provided key escapes the FactoryFinder configured directory");
    }

    // The transport scheme must not be able to load a service outside of the transport directory
    @Test
    public void testTransportPathTraversal() throws Exception {
        assertTransportLoadFails("../groups/cached", "Provided key may not contain path separators");
        assertTransportLoadFails("../wireformat/default", "Provided key may not contain path separators");
        assertTransportLoadFails("..\\wireformat\\default", "Provided key may not contain path separators");
        assertTransportLoadFails("..", "Provided key escapes the FactoryFinder configured directory");
    }

    private void assertWireFormatLoadFails(String scheme, String reason) {
        try {
            server.findWireFormatFactory(scheme, null);
            fail("should have failed to load " + scheme);
        } catch (IOException e) {
            assertTrue("unexpected cause " + e.getCause(), e.getCause() instanceof InstantiationException);
            assertEquals(reason, e.getCause().getMessage());
        }
    }

    private void assertTransportLoadFails(String scheme, String reason) {
        try {
            server.findTransportFactory(scheme, null);
            fail("should have failed to load " + scheme);
        } catch (IOException e) {
            assertTrue("unexpected cause " + e.getCause(), e.getCause() instanceof InstantiationException);
            assertEquals(reason, e.getCause().getMessage());
        }
    }
}
