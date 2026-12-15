package ru.khasanov;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.khasanov.exceptions.ParseException;
import ru.khasanov.http.*;
import ru.khasanov.http.handlers.RequestHandler;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;

/**
 * Created by bulat on 07.01.17.
 */
public class ClientSocketHandler {
    private static final Logger logger = LoggerFactory.getLogger(ClientSocketHandler.class);
    private static final int BUFFER_SIZE = 8000;
    private static final int MAX_REQUEST_SIZE = 64 * 1024;
    private static final String CONTENT_LENGTH = "Content-Length";
    private final SelectionKey selectionKey;
    private SocketChannel clientSocketChannel;
    private ByteBuffer byteBuffer = ByteBuffer.allocate(BUFFER_SIZE);
    private volatile ByteBuffer responseBytes;
    private ByteArrayOutputStream requestByteArrayOutputStream = new ByteArrayOutputStream();

    public ClientSocketHandler(SelectionKey selectionKey) {
        this.selectionKey = selectionKey;
        this.clientSocketChannel = (SocketChannel) selectionKey.channel();
    }

    public enum ReadResult {
        /** The client closed the connection before sending a complete request. */
        CLOSED,
        /** More bytes are needed: keep waiting for OP_READ. */
        INCOMPLETE,
        /** Headers and the Content-Length body are fully received. */
        COMPLETE,
        /** The request is too large or its Content-Length is malformed. */
        INVALID
    }

    private int headersEnd = -1;
    private long expectedSize = -1;

    public ReadResult read() throws IOException {
        boolean endOfStream = false;
        while (true) {
            int readNumber = clientSocketChannel.read(byteBuffer);
            if (readNumber < 0) {
                endOfStream = true;
                break;
            } else if (readNumber == 0) {
                break;
            }
            requestByteArrayOutputStream.write(byteBuffer.array(), 0, byteBuffer.position());
            byteBuffer.clear();
            if (requestByteArrayOutputStream.size() > MAX_REQUEST_SIZE) {
                logger.error("Request too large from " + clientSocketChannel.getRemoteAddress());
                return ReadResult.INVALID;
            }
        }
        ReadResult result = checkComplete();
        if (endOfStream && result == ReadResult.INCOMPLETE) {
            logger.error("Connection closed before request completed " + clientSocketChannel.getRemoteAddress());
            return ReadResult.CLOSED;
        }
        return result;
    }

    private ReadResult checkComplete() {
        byte[] data = requestByteArrayOutputStream.toByteArray();
        if (headersEnd < 0) {
            headersEnd = findHeadersEnd(data);
            if (headersEnd < 0) {
                return ReadResult.INCOMPLETE;
            }
            long contentLength;
            try {
                contentLength = parseContentLength(new String(data, 0, headersEnd, StandardCharsets.ISO_8859_1));
            } catch (NumberFormatException e) {
                logger.error("Invalid " + CONTENT_LENGTH + ": " + e.getMessage());
                return ReadResult.INVALID;
            }
            expectedSize = headersEnd + contentLength;
            if (contentLength < 0 || expectedSize > MAX_REQUEST_SIZE) {
                logger.error("Invalid " + CONTENT_LENGTH + ": " + contentLength);
                return ReadResult.INVALID;
            }
        }
        return data.length >= expectedSize ? ReadResult.COMPLETE : ReadResult.INCOMPLETE;
    }

    /**
     * Returns the index just past the empty line that ends the headers, or -1 if it has not arrived yet.
     * Accepts both CRLF and bare LF line endings, like RequestParser does.
     */
    private static int findHeadersEnd(byte[] data) {
        for (int i = 0; i < data.length; i++) {
            if (data[i] != '\n') {
                continue;
            }
            if (i + 1 < data.length && data[i + 1] == '\n') {
                return i + 2;
            }
            if (i + 2 < data.length && data[i + 1] == '\r' && data[i + 2] == '\n') {
                return i + 3;
            }
        }
        return -1;
    }

    private static long parseContentLength(String headers) {
        for (String line : headers.split("\r?\n")) {
            String[] parts = line.split(":", 2);
            if (parts.length == 2 && parts[0].trim().equalsIgnoreCase(CONTENT_LENGTH)) {
                return Long.parseLong(parts[1].trim());
            }
        }
        return 0;
    }

    public void process(RequestHandler requestHandler) {
        final String rawString = requestByteArrayOutputStream.toString();
        logger.info(rawString);
        Response response;
        try {
            Request request = RequestParser.parse(rawString);
            response = requestHandler.dispatch(request);
        } catch (ParseException e) {
            response = new Response(StatusCode._400);
        }
        respond(response);
    }

    public void respond(Response response) {
        responseBytes = ResponseRenderer.build(response);
        // Set the key's interest to WRITE operation
        selectionKey.interestOps(SelectionKey.OP_WRITE);
        selectionKey.selector().wakeup();
    }

    public void write() throws IOException {
        clientSocketChannel.write(responseBytes);
    }
}
