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
package org.apache.activemq.util.osgi;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.URL;
import java.nio.file.Paths;
import java.util.Collections;

import org.apache.activemq.broker.region.group.SimpleMessageGroupMapFactory;
import org.apache.activemq.util.FactoryFinder;
import org.apache.activemq.util.FactoryFinder.ObjectFactory;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.osgi.framework.Bundle;
import org.osgi.framework.BundleContext;
import org.osgi.framework.wiring.BundleWiring;

public class ActivatorTest {

    private static final String GROUP_FACTORY_PATH = "META-INF/services/org/apache/activemq/groups/";
    private static final String FRAME_TRANSLATOR_PATH = "META-INF/services/org/apache/activemq/transport/frametranslator/";

    private ObjectFactory originalObjectFactory;
    private BundleContext bundleContext;
    private Activator activator;

    @Before
    public void setUp() throws Exception {
        originalObjectFactory = FactoryFinder.getObjectFactory();
        bundleContext = createBundleContext(createBundle());
        activator = new Activator();
        activator.start(bundleContext);
        // The activator replaces the default FactoryFinder strategy
        assertSame(activator, FactoryFinder.getObjectFactory());
    }

    @After
    public void tearDown() throws Exception {
        try {
            activator.stop(bundleContext);
        } finally {
            FactoryFinder.setObjectFactory(originalObjectFactory);
        }
    }

    @Test
    public void testCreate() throws Exception {
        assertTrue(activator.create(GROUP_FACTORY_PATH + "simple") instanceof SimpleMessageGroupMapFactory);
        // cached lookup
        assertTrue(activator.create(GROUP_FACTORY_PATH + "simple") instanceof SimpleMessageGroupMapFactory);
        assertTrue(new FactoryFinder(GROUP_FACTORY_PATH).newInstance("simple") instanceof SimpleMessageGroupMapFactory);

        try {
            activator.create(GROUP_FACTORY_PATH + "abc");
            fail("should have failed");
        } catch (IOException e) {
            assertTrue(e.getMessage().startsWith("Service not found"));
        }
    }

    // A path that traverses out of the service directory it was built from must
    // be rejected even if a bundle is able to resolve it
    @Test
    public void testPathTraversal() throws Exception {
        assertCreateFails(FRAME_TRANSLATOR_PATH + "../../groups/simple");
        assertCreateFails(FRAME_TRANSLATOR_PATH + "..\\..\\groups\\simple");
        assertCreateFails(FRAME_TRANSLATOR_PATH + "..");

        // Every FactoryFinder lookup goes through the activator in OSGi
        try {
            new FactoryFinder(FRAME_TRANSLATOR_PATH).newInstance("../../groups/simple");
            fail("should have failed");
        } catch (InstantiationException e) {
            assertEquals("Provided key escapes the FactoryFinder configured directory", e.getMessage());
        }

        // valid lookups still work afterwards
        assertTrue(activator.create(GROUP_FACTORY_PATH + "simple") instanceof SimpleMessageGroupMapFactory);
    }

    private void assertCreateFails(String path) throws Exception {
        try {
            activator.create(path);
            fail("should have failed to create " + path);
        } catch (InstantiationException e) {
            assertEquals("Provided key escapes the FactoryFinder configured directory", e.getMessage());
        }
    }

    /**
     * A bundle that resolves any relative segments of the requested resource
     * name and serves it from the test class path.
     */
    private static Bundle createBundle() {
        final ClassLoader classLoader = ActivatorTest.class.getClassLoader();
        final BundleWiring wiring = (BundleWiring) Proxy.newProxyInstance(classLoader,
                new Class<?>[] {BundleWiring.class}, new InvocationHandler() {
            @Override
            public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                if (method.getName().equals("getCapabilities") || method.getName().equals("getRequiredWires")) {
                    return Collections.emptyList();
                }
                return handleObjectMethod(proxy, method, args, "test-wiring");
            }
        });
        return (Bundle) Proxy.newProxyInstance(classLoader, new Class<?>[] {Bundle.class}, new InvocationHandler() {
            @Override
            public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                String name = method.getName();
                if (name.equals("getBundleId")) {
                    return 1L;
                } else if (name.equals("getState")) {
                    return Bundle.ACTIVE;
                } else if (name.equals("adapt")) {
                    return BundleWiring.class.equals(args[0]) ? wiring : null;
                } else if (name.equals("getResource")) {
                    String resource = Paths.get(((String) args[0]).replace('\\', '/')).normalize()
                            .toString().replace('\\', '/');
                    URL url = classLoader.getResource(resource);
                    return url;
                } else if (name.equals("loadClass")) {
                    return classLoader.loadClass((String) args[0]);
                }
                return handleObjectMethod(proxy, method, args, "test-bundle");
            }
        });
    }

    private static BundleContext createBundleContext(final Bundle bundle) {
        return (BundleContext) Proxy.newProxyInstance(ActivatorTest.class.getClassLoader(),
                new Class<?>[] {BundleContext.class}, new InvocationHandler() {
            @Override
            public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                String name = method.getName();
                if (name.equals("getBundle") && (args == null || args.length == 0)) {
                    return bundle;
                } else if (name.equals("getBundles")) {
                    return new Bundle[] {bundle};
                }
                return handleObjectMethod(proxy, method, args, "test-bundle-context");
            }
        });
    }

    private static Object handleObjectMethod(Object proxy, Method method, Object[] args, String description) {
        String name = method.getName();
        if (name.equals("toString")) {
            return description;
        } else if (name.equals("hashCode")) {
            return System.identityHashCode(proxy);
        } else if (name.equals("equals")) {
            return proxy == args[0];
        }
        return null;
    }
}
