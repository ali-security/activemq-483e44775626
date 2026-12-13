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
package org.apache.activemq.util;

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Objects;

/**
 * Finds and creates objects of a required type using the {@link FactoryFinder}
 * object factory strategy.
 * <p>
 * The key used to look up an implementation is resolved against the configured
 * service directory and is rejected if it contains path separators or if it
 * would escape that directory, so it cannot be used to traverse the classpath.
 * Created objects are validated to be instances of the required type.
 *
 * @param <T> the type that any created object must implement
 * @see <a href="https://activemq.apache.org/security-advisories.data/CVE-2026-33227-announcement.txt">CVE-2026-33227</a>
 */
public class TypedFactoryFinder<T> {

    private final String path;
    private final Class<T> requiredType;

    /**
     *
     * @param path The path to search for impls
     * @param requiredType Required interface type that any impl must implement
     */
    public TypedFactoryFinder(String path, Class<T> requiredType) {
        this.path = Objects.requireNonNull(path);
        this.requiredType = Objects.requireNonNull(requiredType);
    }

    /**
     * Creates a new instance of the given key
     *
     * @param key is the key to add to the path to find a text file containing
     *                the factory name
     * @return a newly created instance
     */
    public T newInstance(String key) throws IllegalAccessException, InstantiationException, IOException, ClassNotFoundException {
        final Object instance = FactoryFinder.getObjectFactory().create(resolvePath(key));
        if (instance != null) {
            validateClass(instance.getClass(), requiredType);
        }
        return requiredType.cast(instance);
    }

    Class<T> getRequiredType() {
        return requiredType;
    }

    String resolvePath(final String key) throws InstantiationException {
        // Validate the key has no path separators
        if (containsPathSeparators(key)) {
            throw new InstantiationException("Provided key may not contain path separators");
        }

        // Normalize the base path with the given key. This
        // will resolve/remove any relative ".." sections of the path.
        // Example: "/dir1/dir2/dir3/../file" becomes "/dir1/dir2/file"
        final Path resolvedPath = Paths.get(path).resolve(key).normalize();

        // Validate the resolved path is still within the original defined
        // root path and throw an error of it is not.
        if (!resolvedPath.startsWith(path)) {
            throw new InstantiationException("Provided key escapes the FactoryFinder configured directory");
        }

        // replace any backslashes with forward slashes (may happen in some Windows versions)
        return resolvedPath.toString().replace("\\", "/");
    }

    public static boolean containsPathSeparators(String str) {
        // Check for forward and backslash
        return str.contains("/") || str.contains("\\");
    }

    /**
     * Validates that a full service path, made of a service directory and a
     * key, does not contain any relative ".." segments that would escape the
     * directory it was built from. Both forward and back slashes are treated
     * as path separators.
     *
     * @param servicePath the full service path
     * @throws InstantiationException if the path contains a ".." segment
     */
    public static void validateServicePath(String servicePath) throws InstantiationException {
        if (servicePath == null) {
            return;
        }
        for (String segment : servicePath.split("[/\\\\]")) {
            if ("..".equals(segment)) {
                throw new InstantiationException("Provided key escapes the FactoryFinder configured directory");
            }
        }
    }

    public static void validateClass(Class<?> clazz, Class<?> requiredType) throws InstantiationException {
        // Validate the loaded class is a subclass of the right type
        if (!requiredType.isAssignableFrom(clazz)) {
            throw new InstantiationException("Class " + clazz + " is not assignable to " + requiredType);
        }
    }
}
