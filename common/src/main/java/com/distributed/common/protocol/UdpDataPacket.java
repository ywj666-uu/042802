package com.distributed.common.protocol;

import java.io.Serializable;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;

public class UdpDataPacket implements Serializable {
    private static final long serialVersionUID = 1L;
    
    public static final int HEADER_SIZE = 28;
    public static final int DEFAULT_BLOCK_SIZE = 65536;
    public static final int MAX_PACKET_SIZE = DEFAULT_BLOCK_SIZE + HEADER_SIZE;
    
    private int magicNumber = 0xCAFEF00D;
    private int version = 1;
    private String sessionId;
    private int blockNumber;
    private int totalBlocks;
    private long offset;
    private int dataLength;
    private byte[] data;
    private boolean isLast;
    private boolean isAck;
    private boolean isNack;
    private int checksum;
    
    private transient InetSocketAddress sender;
    private transient InetSocketAddress recipient;

    public UdpDataPacket() {
    }

    public UdpDataPacket(String sessionId, int blockNumber, int totalBlocks, long offset, byte[] data) {
        this.sessionId = sessionId;
        this.blockNumber = blockNumber;
        this.totalBlocks = totalBlocks;
        this.offset = offset;
        this.data = data;
        this.dataLength = data != null ? data.length : 0;
        this.isLast = blockNumber == totalBlocks - 1;
        this.checksum = calculateChecksum();
    }

    public static UdpDataPacket createAck(String sessionId, int blockNumber) {
        UdpDataPacket packet = new UdpDataPacket();
        packet.setSessionId(sessionId);
        packet.setBlockNumber(blockNumber);
        packet.setAck(true);
        return packet;
    }

    public static UdpDataPacket createNack(String sessionId, int blockNumber) {
        UdpDataPacket packet = new UdpDataPacket();
        packet.setSessionId(sessionId);
        packet.setBlockNumber(blockNumber);
        packet.setNack(true);
        return packet;
    }

    public byte[] toByteArray() {
        ByteBuffer buffer = ByteBuffer.allocate(HEADER_SIZE + (data != null ? data.length : 0));
        
        buffer.putInt(magicNumber);
        buffer.putInt(version);
        
        if (sessionId != null) {
            byte[] sessionIdBytes = sessionId.getBytes();
            buffer.putInt(sessionIdBytes.length);
            buffer.put(sessionIdBytes);
            int padding = 16 - sessionIdBytes.length;
            if (padding > 0) {
                buffer.put(new byte[padding]);
            }
        } else {
            buffer.putInt(0);
            buffer.put(new byte[16]);
        }
        
        buffer.putInt(blockNumber);
        buffer.putInt(totalBlocks);
        buffer.putLong(offset);
        buffer.putInt(dataLength);
        
        byte flags = 0;
        if (isLast) flags |= 0x01;
        if (isAck) flags |= 0x02;
        if (isNack) flags |= 0x04;
        buffer.put(flags);
        
        buffer.put((byte) 0);
        buffer.put((byte) 0);
        buffer.put((byte) 0);
        
        buffer.putInt(checksum);
        
        if (data != null && data.length > 0) {
            buffer.put(data);
        }
        
        return buffer.array();
    }

    public static UdpDataPacket fromByteArray(byte[] array) {
        if (array == null || array.length < HEADER_SIZE) {
            return null;
        }
        
        ByteBuffer buffer = ByteBuffer.wrap(array);
        UdpDataPacket packet = new UdpDataPacket();
        
        packet.setMagicNumber(buffer.getInt());
        
        if (packet.getMagicNumber() != 0xCAFEF00D) {
            return null;
        }
        
        packet.setVersion(buffer.getInt());
        
        int sessionIdLength = buffer.getInt();
        if (sessionIdLength > 0 && sessionIdLength <= 16) {
            byte[] sessionIdBytes = new byte[sessionIdLength];
            buffer.get(sessionIdBytes);
            packet.setSessionId(new String(sessionIdBytes));
            buffer.position(buffer.position() + (16 - sessionIdLength));
        } else {
            buffer.position(buffer.position() + 16);
        }
        
        packet.setBlockNumber(buffer.getInt());
        packet.setTotalBlocks(buffer.getInt());
        packet.setOffset(buffer.getLong());
        packet.setDataLength(buffer.getInt());
        
        byte flags = buffer.get();
        packet.setLast((flags & 0x01) != 0);
        packet.setAck((flags & 0x02) != 0);
        packet.setNack((flags & 0x04) != 0);
        
        buffer.position(buffer.position() + 3);
        
        packet.setChecksum(buffer.getInt());
        
        int expectedLength = packet.getDataLength();
        if (expectedLength > 0 && array.length >= HEADER_SIZE + expectedLength) {
            byte[] data = new byte[expectedLength];
            buffer.get(data);
            packet.setData(data);
        }
        
        return packet;
    }

    private int calculateChecksum() {
        int checksum = 0;
        if (data != null) {
            for (byte b : data) {
                checksum += (b & 0xFF);
            }
        }
        return checksum;
    }

    public boolean validateChecksum() {
        return checksum == calculateChecksum();
    }

    public int getMagicNumber() {
        return magicNumber;
    }

    public void setMagicNumber(int magicNumber) {
        this.magicNumber = magicNumber;
    }

    public int getVersion() {
        return version;
    }

    public void setVersion(int version) {
        this.version = version;
    }

    public String getSessionId() {
        return sessionId;
    }

    public void setSessionId(String sessionId) {
        this.sessionId = sessionId;
    }

    public int getBlockNumber() {
        return blockNumber;
    }

    public void setBlockNumber(int blockNumber) {
        this.blockNumber = blockNumber;
    }

    public int getTotalBlocks() {
        return totalBlocks;
    }

    public void setTotalBlocks(int totalBlocks) {
        this.totalBlocks = totalBlocks;
    }

    public long getOffset() {
        return offset;
    }

    public void setOffset(long offset) {
        this.offset = offset;
    }

    public int getDataLength() {
        return dataLength;
    }

    public void setDataLength(int dataLength) {
        this.dataLength = dataLength;
    }

    public byte[] getData() {
        return data;
    }

    public void setData(byte[] data) {
        this.data = data;
        this.dataLength = data != null ? data.length : 0;
    }

    public boolean isLast() {
        return isLast;
    }

    public void setLast(boolean last) {
        isLast = last;
    }

    public boolean isAck() {
        return isAck;
    }

    public void setAck(boolean ack) {
        isAck = ack;
    }

    public boolean isNack() {
        return isNack;
    }

    public void setNack(boolean nack) {
        isNack = nack;
    }

    public int getChecksum() {
        return checksum;
    }

    public void setChecksum(int checksum) {
        this.checksum = checksum;
    }

    public InetSocketAddress getSender() {
        return sender;
    }

    public void setSender(InetSocketAddress sender) {
        this.sender = sender;
    }

    public InetSocketAddress getRecipient() {
        return recipient;
    }

    public void setRecipient(InetSocketAddress recipient) {
        this.recipient = recipient;
    }

    @Override
    public String toString() {
        return "UdpDataPacket{" +
                "sessionId='" + sessionId + '\'' +
                ", blockNumber=" + blockNumber +
                ", totalBlocks=" + totalBlocks +
                ", offset=" + offset +
                ", dataLength=" + dataLength +
                ", isLast=" + isLast +
                ", isAck=" + isAck +
                ", isNack=" + isNack +
                '}';
    }
}
