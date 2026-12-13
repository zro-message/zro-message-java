package io.zromessage.client;

public class ZroException extends RuntimeException {
    public ZroException(String message) {
        super(message);
    }

    public ZroException(String message, Throwable cause) {
        super(message, cause);
    }
}
