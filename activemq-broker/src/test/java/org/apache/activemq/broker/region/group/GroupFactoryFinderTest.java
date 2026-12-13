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
package org.apache.activemq.broker.region.group;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;

import org.junit.Test;

public class GroupFactoryFinderTest {

    @Test
    public void testCreateMessageGroupMapFactory() throws Exception {
        assertTrue(GroupFactoryFinder.createMessageGroupMapFactory("simple") instanceof SimpleMessageGroupMapFactory);
        assertTrue(GroupFactoryFinder.createMessageGroupMapFactory("bucket") instanceof MessageGroupHashBucketFactory);

        MessageGroupMapFactory factory = GroupFactoryFinder.createMessageGroupMapFactory("cached?cacheSize=10");
        assertTrue(factory instanceof CachedMessageGroupMapFactory);
        assertEquals(10, ((CachedMessageGroupMapFactory) factory).getCacheSize());
    }

    // The type must not be able to load a service outside of the groups directory
    @Test
    public void testPathTraversal() throws Exception {
        assertLoadFails("../broker/broker", "Provided key may not contain path separators");
        assertLoadFails("../broker/broker?cacheSize=10", "Provided key may not contain path separators");
        assertLoadFails("..\\broker\\broker", "Provided key may not contain path separators");
        assertLoadFails("..", "Provided key escapes the FactoryFinder configured directory");
        assertLoadFails("..?cacheSize=10", "Provided key escapes the FactoryFinder configured directory");
    }

    private static void assertLoadFails(String type, String reason) {
        try {
            GroupFactoryFinder.createMessageGroupMapFactory(type);
            fail("should have failed to load " + type);
        } catch (IOException e) {
            assertTrue("unexpected cause " + e.getCause(), e.getCause() instanceof InstantiationException);
            assertEquals(reason, e.getCause().getMessage());
        }
    }
}
