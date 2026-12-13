package io.zromessage.client;

public class BrokerException extends ZroException {
    private final int statusCode;

    public BrokerException(int statusCode) {
        this(statusCode, "zromessage broker returned error code " + statusCode);
    }

    public BrokerException(int statusCode, String message) {
        super(message);
        this.statusCode = statusCode;
    }

    public int statusCode() {
        return statusCode;
    }
}
