package io.zromessage.client;

public class NotLeaderException extends ZroException {
    private final int leaderId;
    private final String leaderAddr;

    public NotLeaderException(int leaderId, String leaderAddr) {
        super("zromessage node is not leader (leaderId=" + leaderId + ", leaderAddr=" + leaderAddr + ")");
        this.leaderId = leaderId;
        this.leaderAddr = leaderAddr;
    }

    public int leaderId() {
        return leaderId;
    }

    public String leaderAddr() {
        return leaderAddr;
    }
}
