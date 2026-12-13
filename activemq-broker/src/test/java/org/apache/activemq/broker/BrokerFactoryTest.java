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
package org.apache.activemq.broker;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;

import org.junit.Test;

public class BrokerFactoryTest {

    @Test
    public void testCreateBrokerFactoryHandler() throws Exception {
        assertTrue(BrokerFactory.createBrokerFactoryHandler("broker") instanceof DefaultBrokerFactory);
        assertTrue(BrokerFactory.createBrokerFactoryHandler("properties") instanceof PropertiesBrokerFactory);
    }

    // The type must not be able to load a service outside of the broker factory directory
    @Test
    public void testPathTraversal() throws Exception {
        assertLoadFails("../groups/cached", "Provided key may not contain path separators");
        assertLoadFails("../../../../../../org/apache/activemq/groups/simple",
                "Provided key may not contain path separators");
        assertLoadFails("..\\groups\\cached", "Provided key may not contain path separators");
        assertLoadFails("..", "Provided key escapes the FactoryFinder configured directory");
    }

    // An unknown type that stays inside the broker factory directory still fails as before
    @Test
    public void testUnknownType() throws Exception {
        try {
            BrokerFactory.createBrokerFactoryHandler("abc");
            fail("should have failed");
        } catch (IOException e) {
            assertTrue(e.getMessage().startsWith("Could not load abc factory:"));
            assertTrue(e.getCause() instanceof IOException);
        }
    }

    private static void assertLoadFails(String type, String reason) {
        try {
            BrokerFactory.createBrokerFactoryHandler(type);
            fail("should have failed to load " + type);
        } catch (IOException e) {
            assertTrue("unexpected cause " + e.getCause(), e.getCause() instanceof InstantiationException);
            assertEquals(reason, e.getCause().getMessage());
        }
    }
}
