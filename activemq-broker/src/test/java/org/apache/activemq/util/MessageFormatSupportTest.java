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
package org.apache.activemq.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.zip.DeflaterOutputStream;

import javax.jms.JMSException;
import javax.jms.MessageFormatException;

import org.apache.activemq.command.ActiveMQBytesMessage;
import org.apache.activemq.command.ActiveMQMapMessage;
import org.apache.activemq.command.ActiveMQMessage;
import org.apache.activemq.command.ActiveMQStreamMessage;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.apache.activemq.util.MessageFormatSupport.UnmarshalEOFException;
import org.junit.Test;

/**
 * Tests that crafted marshalled properties and bodies declaring sizes larger than
 * the data they carry are rejected before they are unmarshaled by the broker.
 */
public class MessageFormatSupportTest {

    private interface Writer {
        void write(DataOutputStream out) throws IOException;
    }

    private static byte[] bytes(Writer writer) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        writer.write(out);
        out.close();
        return baos.toByteArray();
    }

    private static byte[] deflate(byte[] data) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DeflaterOutputStream out = new DeflaterOutputStream(baos);
        out.write(data);
        out.close();
        return baos.toByteArray();
    }

    private static ActiveMQMessage messageWithProperties(byte[] marshalledProperties) {
        ActiveMQMessage message = new ActiveMQMessage();
        message.setMarshalledProperties(new ByteSequence(marshalledProperties));
        return message;
    }

    private static void assertPropertiesRejected(byte[] marshalledProperties) {
        try {
            MessageFormatSupport.validateMarshalledProperties(messageWithProperties(marshalledProperties));
            fail("Should have rejected the marshalled properties");
        } catch (UnmarshalEOFException expected) {
        }
    }

    private static void assertContentRejected(org.apache.activemq.command.Message message) {
        try {
            MessageFormatSupport.validateMarshalledContent(message);
            fail("Should have rejected the marshalled body");
        } catch (UnmarshalEOFException expected) {
        }
    }

    @Test
    public void testValidPropertiesAccepted() throws Exception {
        final Map<String, Object> nested = new HashMap<String, Object>();
        nested.put("list", new ArrayList<Object>(Arrays.asList("a", 1, null, new byte[] {1, 2})));
        nested.put("text", "nested");
        final Map<String, Object> properties = new HashMap<String, Object>();
        properties.put("boolean", true);
        properties.put("byte", (byte) 1);
        properties.put("char", 'c');
        properties.put("short", (short) 2);
        properties.put("int", 3);
        properties.put("long", 4L);
        properties.put("float", 5.5f);
        properties.put("double", 6.5d);
        properties.put("string", "value");
        properties.put("bytes", new byte[] {1, 2, 3});
        properties.put("null", null);
        properties.put("map", nested);
        StringBuilder big = new StringBuilder();
        for (int i = 0; i < Short.MAX_VALUE; i++) {
            big.append('x');
        }
        properties.put("big", big.toString());

        ActiveMQMessage message = messageWithProperties(bytes(new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                MarshallingSupport.marshalPrimitiveMap(properties, out);
            }
        }));
        MessageFormatSupport.validateMarshalledProperties(message);
        assertEquals(properties.size(), message.getProperties().size());

        // a null map and no properties at all are fine too
        MessageFormatSupport.validateMarshalledProperties(messageWithProperties(new byte[] {-1, -1, -1, -1}));
        MessageFormatSupport.validateMarshalledProperties(new ActiveMQMessage());
        MessageFormatSupport.validateMarshalledProperties(null);
    }

    @Test
    public void testMapSizeLargerThanDataRejected() throws Exception {
        // a map declaring Integer.MAX_VALUE entries makes MarshallingSupport pre-size a
        // HashMap for 2^30 buckets on the first entry
        assertPropertiesRejected(bytes(new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                out.writeInt(Integer.MAX_VALUE);
                out.writeUTF("key");
                MarshallingSupport.marshalInt(out, 1);
            }
        }));

        // the number of entries is more than the remaining bytes
        assertPropertiesRejected(bytes(new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                out.writeInt(1024 * 1024);
                out.writeUTF("key");
                MarshallingSupport.marshalInt(out, 1);
            }
        }));

        // fewer entries than declared
        assertPropertiesRejected(bytes(new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                out.writeInt(3);
                out.writeUTF("key");
                MarshallingSupport.marshalInt(out, 1);
                out.writeUTF("other");
                MarshallingSupport.marshalString(out, "value");
            }
        }));
    }

    @Test
    public void testNestedSizesLargerThanDataRejected() throws Exception {
        // byte array value with an excessive length
        assertPropertiesRejected(bytes(new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                out.writeInt(1);
                out.writeUTF("key");
                out.writeByte(MarshallingSupport.BYTE_ARRAY_TYPE);
                out.writeInt(Integer.MAX_VALUE - 8);
            }
        }));

        // negative byte array length
        assertPropertiesRejected(bytes(new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                out.writeInt(1);
                out.writeUTF("key");
                out.writeByte(MarshallingSupport.BYTE_ARRAY_TYPE);
                out.writeInt(-1);
            }
        }));

        // big string value with an excessive length
        assertPropertiesRejected(bytes(new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                out.writeInt(1);
                out.writeUTF("key");
                out.writeByte(MarshallingSupport.BIG_STRING_TYPE);
                out.writeInt(Integer.MAX_VALUE - 8);
            }
        }));

        // nested list declaring Integer.MAX_VALUE elements, ArrayList is pre-sized eagerly
        assertPropertiesRejected(bytes(new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                out.writeInt(1);
                out.writeUTF("key");
                out.writeByte(MarshallingSupport.LIST_TYPE);
                out.writeInt(Integer.MAX_VALUE);
                MarshallingSupport.marshalNull(out);
            }
        }));

        // nested map with an excessive size
        assertPropertiesRejected(bytes(new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                out.writeInt(1);
                out.writeUTF("key");
                out.writeByte(MarshallingSupport.MAP_TYPE);
                out.writeInt(Integer.MAX_VALUE);
                out.writeUTF("inner");
                MarshallingSupport.marshalNull(out);
            }
        }));

        // key length larger than the data
        assertPropertiesRejected(bytes(new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                out.writeInt(1);
                out.writeShort(0xFFFF);
                out.writeByte('k');
            }
        }));

        // unknown type
        assertPropertiesRejected(bytes(new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                out.writeInt(1);
                out.writeUTF("key");
                out.writeByte(99);
            }
        }));
    }

    @Test
    public void testNestingDepthLimited() throws Exception {
        assertPropertiesRejected(bytes(nestedLists(10000)));
        assertPropertiesRejected(bytes(nestedLists(MessageFormatSupport.MAX_UNMARSHAL_DEPTH + 1)));
        MessageFormatSupport.validateMarshalledProperties(
            messageWithProperties(bytes(nestedLists(MessageFormatSupport.MAX_UNMARSHAL_DEPTH))));
    }

    // a properties map holding lists nested to the given depth
    private static Writer nestedLists(final int depth) {
        return new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                out.writeInt(1);
                out.writeUTF("key");
                for (int i = 0; i < depth; i++) {
                    out.writeByte(MarshallingSupport.LIST_TYPE);
                    out.writeInt(1);
                }
                MarshallingSupport.marshalNull(out);
            }
        };
    }

    @Test
    public void testTextBody() throws Exception {
        ActiveMQTextMessage message = new ActiveMQTextMessage();
        message.setText("hello");
        message.storeContent();
        MessageFormatSupport.validateMarshalledContent(message);

        // declared text length larger than the data
        message = new ActiveMQTextMessage();
        message.setContent(new ByteSequence(bytes(new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                out.writeInt(Integer.MAX_VALUE - 8);
                out.writeBytes("hello");
            }
        })));
        assertContentRejected(message);

        // the same lie hidden in a compressed body
        message = new ActiveMQTextMessage();
        message.setCompressed(true);
        message.setContent(new ByteSequence(deflate(bytes(new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                out.writeInt(Integer.MAX_VALUE - 8);
                out.writeBytes("hello");
            }
        }))));
        assertContentRejected(message);

        // valid compressed body
        message = new ActiveMQTextMessage();
        message.setCompressed(true);
        message.setContent(new ByteSequence(deflate(bytes(new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                MarshallingSupport.writeUTF8(out, "hello");
            }
        }))));
        MessageFormatSupport.validateMarshalledContent(message);
        assertEquals("hello", message.getText());

        // invalid compressed data
        message = new ActiveMQTextMessage();
        message.setCompressed(true);
        message.setContent(new ByteSequence(new byte[] {1, 2, 3, 4, 5}));
        assertContentRejected(message);
    }

    @Test
    public void testMapBody() throws Exception {
        ActiveMQMapMessage message = new ActiveMQMapMessage();
        message.setString("key", "value");
        message.setBytes("bytes", new byte[] {1, 2});
        message.storeContent();
        MessageFormatSupport.validateMarshalledContent(message);

        // declared map size larger than the data
        message = new ActiveMQMapMessage();
        message.setContent(new ByteSequence(bytes(new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                out.writeInt(Integer.MAX_VALUE);
                out.writeUTF("key");
                MarshallingSupport.marshalNull(out);
            }
        })));
        assertContentRejected(message);

        // the same lie hidden in a compressed body, the number of entries is checked by reading them
        message = new ActiveMQMapMessage();
        message.setCompressed(true);
        message.setContent(new ByteSequence(deflate(bytes(new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                out.writeInt(Integer.MAX_VALUE);
                out.writeUTF("key");
                MarshallingSupport.marshalNull(out);
            }
        }))));
        assertContentRejected(message);
    }

    @Test
    public void testStreamBody() throws Exception {
        ActiveMQStreamMessage message = new ActiveMQStreamMessage();
        message.writeBytes(new byte[] {1, 2, 3});
        message.writeString("value");
        message.writeInt(1);
        message.writeObject(null);
        message.reset();
        MessageFormatSupport.validateMarshalledContent(message);

        // declared byte array length larger than the data
        message = new ActiveMQStreamMessage();
        message.setContent(new ByteSequence(bytes(new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                out.writeByte(MarshallingSupport.BYTE_ARRAY_TYPE);
                out.writeInt(Integer.MAX_VALUE - 8);
                out.writeByte(1);
            }
        })));
        assertContentRejected(message);

        // unknown type
        message = new ActiveMQStreamMessage();
        message.setContent(new ByteSequence(new byte[] {99}));
        assertContentRejected(message);
    }

    @Test
    public void testOtherBodiesIgnored() throws Exception {
        ActiveMQBytesMessage message = new ActiveMQBytesMessage();
        message.setContent(new ByteSequence(new byte[] {0x7f, -1, -1, -1}));
        MessageFormatSupport.validateMarshalledContent(message);
        MessageFormatSupport.validateMarshalledContent(null);
    }

    @Test
    public void testCreateMessageFormatException() throws Exception {
        UnmarshalEOFException unmarshalError = new UnmarshalEOFException("bad");
        JMSException wrapped = JMSExceptionSupport.create(unmarshalError);
        BrokerMessageFormatException formatError = MessageFormatSupport.createMessageFormatException(wrapped);
        assertNotNull(formatError);
        assertSame(wrapped, formatError.getCause());
        assertSame(formatError, MessageFormatSupport.createMessageFormatException(formatError));
        assertNotNull(MessageFormatSupport.createMessageFormatException(new IOException(unmarshalError)));
        assertNotNull(MessageFormatSupport.createMessageFormatException(new MessageFormatException("bad")));

        // generic I/O errors such as a closed socket are not message format errors
        assertNull(MessageFormatSupport.createMessageFormatException(new EOFException()));
        assertNull(MessageFormatSupport.createMessageFormatException(new IOException("closed")));
        assertNull(MessageFormatSupport.createMessageFormatException(null));
    }

    @Test
    public void testSelectorRejectsCorruptProperties() throws Exception {
        ActiveMQMessage message = messageWithProperties(bytes(new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                out.writeInt(Integer.MAX_VALUE);
                out.writeUTF("stringProperty");
                MarshallingSupport.marshalString(out, "a");
            }
        }));
        org.apache.activemq.filter.MessageEvaluationContext context =
            new org.apache.activemq.filter.NonCachedMessageEvaluationContext();
        context.setMessageReference(message);
        try {
            MessageFormatSupport.matches(
                org.apache.activemq.selector.SelectorParser.parse("stringProperty = 'a'"), context);
            fail("Should have rejected the marshalled properties");
        } catch (JMSException expected) {
            assertNotNull(MessageFormatSupport.createMessageFormatException(expected));
        }

        final Map<String, Object> properties = new HashMap<String, Object>();
        properties.put("stringProperty", "a");
        message = messageWithProperties(bytes(new Writer() {
            @Override
            public void write(DataOutputStream out) throws IOException {
                MarshallingSupport.marshalPrimitiveMap(properties, out);
            }
        }));
        context.setMessageReference(message);
        assertTrue(MessageFormatSupport.matches(
            org.apache.activemq.selector.SelectorParser.parse("stringProperty = 'a'"), context));
    }
}
