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

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.InflaterInputStream;

import javax.jms.JMSException;
import javax.jms.MessageEOFException;
import javax.jms.MessageFormatException;

import org.apache.activemq.command.ActiveMQMapMessage;
import org.apache.activemq.command.ActiveMQStreamMessage;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.apache.activemq.command.Message;
import org.apache.activemq.filter.BooleanExpression;
import org.apache.activemq.filter.MessageEvaluationContext;

/**
 * Broker side checks for the marshalled form of a message.
 * <p>
 * The primitive map, list, string and byte array decoders of {@link MarshallingSupport}
 * pre-allocate buffers and collections using the sizes declared in the encoded data.
 * A crafted message that declares sizes far larger than the data it carries makes the
 * broker allocate huge amounts of memory as soon as it unmarshals the message properties
 * (selector evaluation, subscription recovery policies, scheduling, DLQ processing...)
 * or the message body (XPath selectors, protocol conversion, JMX browsing).
 * <p>
 * The validation methods walk the encoded data without allocating anything sized from
 * it. They reject any declared size that is larger than the data that is actually left,
 * negative sizes the decoder cannot handle, unknown types and nesting deeper than
 * {@link #MAX_UNMARSHAL_DEPTH}, so that the decoder is only ever run on data it can read
 * within the bounds of the received message.
 */
public final class MessageFormatSupport {

    /**
     * The maximum nesting depth of maps and lists in a marshalled primitive map.
     */
    public static final int MAX_UNMARSHAL_DEPTH = Byte.MAX_VALUE;

    private MessageFormatSupport() {
    }

    /**
     * Validates the marshalled properties of the given message, if they are present.
     *
     * @param message the message to check (can be null)
     * @throws UnmarshalEOFException if the marshalled properties cannot be unmarshalled safely
     */
    public static void validateMarshalledProperties(Message message) throws UnmarshalEOFException {
        if (message == null) {
            return;
        }
        ByteSequence marshalledProperties = message.getMarshalledProperties();
        if (marshalledProperties == null) {
            return;
        }
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(marshalledProperties.getData(),
                marshalledProperties.getOffset(), marshalledProperties.getLength()));
        try {
            validatePrimitiveMap(in, true, false, 0);
        } catch (UnmarshalEOFException e) {
            throw e;
        } catch (IOException e) {
            throw new UnmarshalEOFException("Invalid marshalled message properties: " + e);
        }
    }

    /**
     * Validates the marshalled body of the given message if it is a text, map or stream
     * message and the body is present.
     *
     * @param message the message to check (can be null)
     * @throws UnmarshalEOFException if the marshalled body cannot be unmarshalled safely
     */
    public static void validateMarshalledContent(Message message) throws UnmarshalEOFException {
        if (message == null) {
            return;
        }
        if (!(message instanceof ActiveMQTextMessage || message instanceof ActiveMQMapMessage
                || message instanceof ActiveMQStreamMessage)) {
            return;
        }
        ByteSequence content = message.getContent();
        if (content == null) {
            return;
        }

        // Compressed content is inflated on the fly, which means the remaining number of
        // bytes is unknown and every declared size has to be read through instead
        final boolean exact = !message.isCompressed();
        InputStream is = new ByteArrayInputStream(content.getData(), content.getOffset(), content.getLength());
        if (!exact) {
            is = new InflaterInputStream(is);
        }
        DataInputStream in = new DataInputStream(is);
        try {
            if (message instanceof ActiveMQTextMessage) {
                validateUTF8(in, exact, true);
            } else if (message instanceof ActiveMQMapMessage) {
                validatePrimitiveMap(in, exact, false, 0);
            } else {
                validateStream(in, exact);
            }
        } catch (UnmarshalEOFException e) {
            throw e;
        } catch (IOException e) {
            throw new UnmarshalEOFException("Invalid marshalled message body: " + e);
        } finally {
            try {
                in.close();
            } catch (IOException ignore) {
            }
        }
    }

    /**
     * Evaluates the given selector expression after checking that the properties of the
     * message it is evaluated against can be unmarshalled safely.
     *
     * @param expression the selector expression
     * @param context the evaluation context holding the message
     * @return the result of the evaluation
     * @throws JMSException if the message is corrupt or the selector failed to evaluate
     */
    public static boolean matches(BooleanExpression expression, MessageEvaluationContext context) throws JMSException {
        try {
            if (!context.isDropped()) {
                validateMarshalledProperties(context.getMessage());
            }
        } catch (IOException e) {
            throw JMSExceptionSupport.create(e);
        }
        return expression.matches(context);
    }

    /**
     * Creates a new BrokerMessageFormatException by wrapping the existing throwable.
     * This will only wrap the exception if the throwable contains a message format
     * error as the root cause
     *
     * @param error original exception
     * @return BrokerMessageFormatException if a message format error, else null
     */
    public static BrokerMessageFormatException createMessageFormatException(Throwable error) {
        if (error instanceof BrokerMessageFormatException) {
            return (BrokerMessageFormatException) error;
        } else if (containsMessageFormatError(error)) {
            return new BrokerMessageFormatException(error);
        }
        return null;
    }

    /*
     * Check if this throwable contains a message format error.
     * This will check the root cause and any linked exceptions as well
     * if the exception is a JMSException
     */
    private static boolean containsMessageFormatError(Throwable error) {
        if (error == null) {
            return false;
        }

        Throwable cause = getRootCause(error);
        return isMessageFormatError(cause) ||
                error instanceof JMSException && isMessageFormatError(((JMSException) error).getLinkedException());
    }

    /*
     * Checks if the error is considered an error with the format of the message.
     * This checks for the UnmarshalEOFException thrown by the validation of this
     * class as well as JMS specific exceptions that indicated corruption/read
     * problems such as MessageFormatException and MessageEOFException.
     */
    private static boolean isMessageFormatError(Throwable error) {
        if (error == null) {
            return false;
        }

        return error instanceof UnmarshalEOFException ||
                error instanceof MessageFormatException ||
                error instanceof MessageEOFException;
    }

    private static Throwable getRootCause(final Throwable throwable) {
        final List<Throwable> list = new ArrayList<Throwable>();
        Throwable current = throwable;
        while (current != null && !list.contains(current)) {
            list.add(current);
            current = current.getCause();
        }
        return list.isEmpty() ? null : list.get(list.size() - 1);
    }

    // Mirrors MarshallingSupport.unmarshalPrimitiveMap
    private static void validatePrimitiveMap(DataInputStream in, boolean exact, boolean force, int depth) throws IOException {
        validateDepth(depth);

        int size = in.readInt();
        if (size < 0) {
            return;
        }
        // The number of entries can never be more than the remaining bytes
        validateBufferSize(in, exact, size);
        for (int i = 0; i < size; i++) {
            // key written with writeUTF
            skipFully(in, exact, in.readUnsignedShort());
            validatePrimitive(in, exact, force, depth);
        }
    }

    // Mirrors MarshallingSupport.unmarshalPrimitiveList
    private static void validatePrimitiveList(DataInputStream in, boolean exact, int depth) throws IOException {
        validateDepth(depth);

        int size = in.readInt();
        if (size < 0) {
            throw new UnmarshalEOFException("Invalid primitive list size: " + size);
        }
        // The number of elements can never be more than the remaining bytes
        validateBufferSize(in, exact, size);
        for (int i = 0; i < size; i++) {
            validatePrimitive(in, exact, true, depth);
        }
    }

    // Mirrors MarshallingSupport.unmarshalPrimitive
    private static void validatePrimitive(DataInputStream in, boolean exact, boolean force, int depth) throws IOException {
        byte type = in.readByte();
        switch (type) {
        case MarshallingSupport.NULL:
            break;
        case MarshallingSupport.BYTE_TYPE:
        case MarshallingSupport.BOOLEAN_TYPE:
            skipFully(in, exact, 1);
            break;
        case MarshallingSupport.CHAR_TYPE:
        case MarshallingSupport.SHORT_TYPE:
            skipFully(in, exact, 2);
            break;
        case MarshallingSupport.INTEGER_TYPE:
        case MarshallingSupport.FLOAT_TYPE:
            skipFully(in, exact, 4);
            break;
        case MarshallingSupport.LONG_TYPE:
        case MarshallingSupport.DOUBLE_TYPE:
            skipFully(in, exact, 8);
            break;
        case MarshallingSupport.BYTE_ARRAY_TYPE:
            validateByteArray(in, exact);
            break;
        case MarshallingSupport.STRING_TYPE:
            skipFully(in, exact, in.readUnsignedShort());
            break;
        case MarshallingSupport.BIG_STRING_TYPE:
            // read with readUTF8 when forced (negative length is a null string)
            // or into a buffer of the given length otherwise
            validateUTF8(in, exact, force);
            break;
        case MarshallingSupport.MAP_TYPE:
            validatePrimitiveMap(in, exact, true, depth + 1);
            break;
        case MarshallingSupport.LIST_TYPE:
            validatePrimitiveList(in, exact, depth + 1);
            break;
        default:
            throw new UnmarshalEOFException("Unknown primitive type: " + type);
        }
    }

    // Mirrors the reading done by ActiveMQStreamMessage.readObject
    private static void validateStream(DataInputStream in, boolean exact) throws IOException {
        int type;
        while ((type = in.read()) != -1) {
            switch (type) {
            case MarshallingSupport.NULL:
                break;
            case MarshallingSupport.BYTE_TYPE:
            case MarshallingSupport.BOOLEAN_TYPE:
                skipFully(in, exact, 1);
                break;
            case MarshallingSupport.CHAR_TYPE:
            case MarshallingSupport.SHORT_TYPE:
                skipFully(in, exact, 2);
                break;
            case MarshallingSupport.INTEGER_TYPE:
            case MarshallingSupport.FLOAT_TYPE:
                skipFully(in, exact, 4);
                break;
            case MarshallingSupport.LONG_TYPE:
            case MarshallingSupport.DOUBLE_TYPE:
                skipFully(in, exact, 8);
                break;
            case MarshallingSupport.BYTE_ARRAY_TYPE:
                validateByteArray(in, exact);
                break;
            case MarshallingSupport.STRING_TYPE:
                skipFully(in, exact, in.readUnsignedShort());
                break;
            case MarshallingSupport.BIG_STRING_TYPE:
                validateUTF8(in, exact, true);
                break;
            default:
                throw new UnmarshalEOFException("Unknown stream message type: " + type);
            }
        }
    }

    private static void validateByteArray(DataInputStream in, boolean exact) throws IOException {
        int length = in.readInt();
        if (length < 0) {
            throw new UnmarshalEOFException("Invalid byte array length: " + length);
        }
        skipFully(in, exact, length);
    }

    // Mirrors MarshallingSupport.readUTF8 (nullable) and MarshallingSupport.readUTF
    private static void validateUTF8(DataInputStream in, boolean exact, boolean nullable) throws IOException {
        int length = in.readInt();
        if (length < 0) {
            if (nullable) {
                return;
            }
            throw new UnmarshalEOFException("Invalid string length: " + length);
        }
        skipFully(in, exact, length);
    }

    private static void validateBufferSize(DataInputStream in, boolean exact, int size) throws IOException {
        // The size should never be more than what is left to read
        if (exact && size > in.available()) {
            throw new UnmarshalEOFException("Read of " + size + " is greater than remaining available data in the stream");
        }
    }

    private static void skipFully(DataInputStream in, boolean exact, long length) throws IOException {
        validateBufferSize(in, exact, (int) Math.min(Integer.MAX_VALUE, length));
        long remaining = length;
        while (remaining > 0) {
            long skipped = in.skip(remaining);
            if (skipped <= 0) {
                if (in.read() == -1) {
                    throw new UnmarshalEOFException("Read of " + length + " is greater than remaining available data in the stream");
                }
                skipped = 1;
            }
            remaining -= skipped;
        }
    }

    private static void validateDepth(int depth) throws UnmarshalEOFException {
        if (depth > MAX_UNMARSHAL_DEPTH) {
            throw new UnmarshalEOFException("Max unmarshaling depth: " + MAX_UNMARSHAL_DEPTH + " exceeded, depth: " + depth);
        }
    }

    /**
     * Thrown when the marshalled form of a message cannot be unmarshalled safely.
     */
    public static class UnmarshalEOFException extends EOFException {

        private static final long serialVersionUID = 3962893004683596128L;

        public UnmarshalEOFException(String message) {
            super(message);
        }
    }
}
