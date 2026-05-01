package com.distributed.common.transfer;

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

public interface FileBlockTransferAdapter {
    
    int MAGIC_NUMBER = 0xCAFEF00D;
    int VERSION = 1;
    int HEADER_SIZE = 32;
    
    void sendBlock(Channel channel, FileBlock block, String sessionId) throws IOException;
    
    FileBlock receiveBlock(ByteBuf buffer) throws IOException;
    
    default void sendAck(Channel channel, String sessionId, int blockNumber) {
        sendControlPacket(channel, sessionId, ControlType.ACK, blockNumber, 0, null);
    }
    
    default void sendNack(Channel channel, String sessionId, int blockNumber, int reason) {
        sendControlPacket(channel, sessionId, ControlType.NACK, blockNumber, reason, null);
    }
    
    default void sendHeartbeat(Channel channel, String sessionId) {
        sendControlPacket(channel, sessionId, ControlType.HEARTBEAT, -1, 0, null);
    }
    
    default void sendStatusUpdate(Channel channel, String sessionId, TransferTask.TransferStatus status) {
        sendControlPacket(channel, sessionId, ControlType.STATUS, status.ordinal(), 0, null);
    }
    
    void sendControlPacket(Channel channel, String sessionId, ControlType type, 
                           int value, int extra, byte[] data);
    
    ControlPacket receiveControlPacket(ByteBuf buffer);
    
    void setBlockReceivedHandler(BiConsumer<String, FileBlock> handler);
    
    void setControlPacketHandler(Consumer<ControlPacket> handler);
    
    class FileBlock implements java.io.Serializable {
        private static final long serialVersionUID = 1L;
        
        private final int blockNumber;
        private final int totalBlocks;
        private final long fileOffset;
        private final int dataLength;
        private final byte[] data;
        private final boolean isLast;
        private final int checksum;
        
        public FileBlock(int blockNumber, int totalBlocks, long fileOffset, 
                         int dataLength, byte[] data, boolean isLast) {
            this.blockNumber = blockNumber;
            this.totalBlocks = totalBlocks;
            this.fileOffset = fileOffset;
            this.dataLength = dataLength;
            this.data = data != null ? data.clone() : new byte[0];
            this.isLast = isLast;
            this.checksum = calculateChecksum();
        }
        
        private int calculateChecksum() {
            int sum = 0;
            if (data != null) {
                for (byte b : data) {
                    sum += (b & 0xFF);
                }
            }
            return sum;
        }
        
        public boolean validateChecksum() {
            return checksum == calculateChecksum();
        }
        
        public int getBlockNumber() {
            return blockNumber;
        }
        
        public int getTotalBlocks() {
            return totalBlocks;
        }
        
        public long getFileOffset() {
            return fileOffset;
        }
        
        public int getDataLength() {
            return dataLength;
        }
        
        public byte[] getData() {
            return data.clone();
        }
        
        public boolean isLast() {
            return isLast;
        }
        
        public int getChecksum() {
            return checksum;
        }
    }
    
    class ControlPacket {
        private final String sessionId;
        private final ControlType type;
        private final int value;
        private final int extra;
        private final byte[] data;
        
        public ControlPacket(String sessionId, ControlType type, int value, int extra, byte[] data) {
            this.sessionId = sessionId;
            this.type = type;
            this.value = value;
            this.extra = extra;
            this.data = data;
        }
        
        public String getSessionId() {
            return sessionId;
        }
        
        public ControlType getType() {
            return type;
        }
        
        public int getValue() {
            return value;
        }
        
        public int getExtra() {
            return extra;
        }
        
        public byte[] getData() {
            return data;
        }
    }
    
    enum ControlType {
        ACK(1),
        NACK(2),
        HEARTBEAT(3),
        STATUS(4),
        WINDOW_UPDATE(5),
        RESUME(6),
        PAUSE(7),
        CANCEL(8),
        RETRY_REQUEST(9),
        CHECKSUM_ERROR(10);
        
        private final int code;
        
        ControlType(int code) {
            this.code = code;
        }
        
        public int getCode() {
            return code;
        }
        
        public static ControlType fromCode(int code) {
            for (ControlType type : values()) {
                if (type.code == code) {
                    return type;
                }
            }
            return null;
        }
    }
    
    interface BlockWriteListener {
        void onBlockWritten(String sessionId, int blockNumber, long offset, int length);
        void onWriteComplete(String sessionId);
        void onWriteError(String sessionId, int blockNumber, String error);
    }
    
    interface BlockReadListener {
        void onBlockRead(String sessionId, FileBlock block);
        void onReadComplete(String sessionId);
        void onReadError(String sessionId, int blockNumber, String error);
    }
    
    class DefaultFileBlockTransferAdapter implements FileBlockTransferAdapter {
        private static final org.apache.logging.log4j.Logger logger = 
            org.apache.logging.log4j.LogManager.getLogger(DefaultFileBlockTransferAdapter.class);
        
        private BiConsumer<String, FileBlock> blockReceivedHandler;
        private Consumer<ControlPacket> controlPacketHandler;
        
        @Override
        public void sendBlock(Channel channel, FileBlock block, String sessionId) throws IOException {
            if (channel == null || !channel.isActive()) {
                throw new IOException("Channel is not active");
            }
            
            ByteBuf buffer = channel.alloc().buffer(HEADER_SIZE + block.getDataLength() + 16);
            
            try {
                buffer.writeInt(MAGIC_NUMBER);
                buffer.writeInt(VERSION);
                buffer.writeByte(PacketType.DATA.getCode());
                
                writeSessionId(buffer, sessionId);
                
                buffer.writeInt(block.getBlockNumber());
                buffer.writeInt(block.getTotalBlocks());
                buffer.writeLong(block.getFileOffset());
                buffer.writeInt(block.getDataLength());
                buffer.writeBoolean(block.isLast());
                buffer.writeInt(block.getChecksum());
                
                if (block.getDataLength() > 0) {
                    buffer.writeBytes(block.getData());
                }
                
                channel.writeAndFlush(buffer);
                
            } catch (Exception e) {
                buffer.release();
                throw e;
            }
        }
        
        @Override
        public FileBlock receiveBlock(ByteBuf buffer) throws IOException {
            if (buffer.readableBytes() < HEADER_SIZE) {
                return null;
            }
            
            int magic = buffer.readInt();
            if (magic != MAGIC_NUMBER) {
                return null;
            }
            
            int version = buffer.readInt();
            int packetTypeCode = buffer.readByte();
            PacketType packetType = PacketType.fromCode(packetTypeCode);
            
            if (packetType != PacketType.DATA) {
                return null;
            }
            
            String sessionId = readSessionId(buffer);
            int blockNumber = buffer.readInt();
            int totalBlocks = buffer.readInt();
            long fileOffset = buffer.readLong();
            int dataLength = buffer.readInt();
            boolean isLast = buffer.readBoolean();
            int checksum = buffer.readInt();
            
            byte[] data = null;
            if (dataLength > 0 && buffer.readableBytes() >= dataLength) {
                data = new byte[dataLength];
                buffer.readBytes(data);
            } else {
                data = new byte[0];
            }
            
            FileBlock block = new FileBlock(blockNumber, totalBlocks, fileOffset, dataLength, data, isLast);
            
            if (blockReceivedHandler != null && dataLength > 0) {
                blockReceivedHandler.accept(sessionId, block);
            }
            
            return block;
        }
        
        @Override
        public void sendControlPacket(Channel channel, String sessionId, ControlType type, 
                                       int value, int extra, byte[] data) {
            if (channel == null || !channel.isActive()) {
                logger.warn("Cannot send control packet: channel is not active");
                return;
            }
            
            int dataLength = data != null ? data.length : 0;
            ByteBuf buffer = channel.alloc().buffer(HEADER_SIZE + dataLength);
            
            try {
                buffer.writeInt(MAGIC_NUMBER);
                buffer.writeInt(VERSION);
                buffer.writeByte(PacketType.CONTROL.getCode());
                
                writeSessionId(buffer, sessionId);
                
                buffer.writeInt(type.getCode());
                buffer.writeInt(value);
                buffer.writeInt(extra);
                buffer.writeInt(dataLength);
                
                if (dataLength > 0) {
                    buffer.writeBytes(data);
                }
                
                channel.writeAndFlush(buffer);
                
            } catch (Exception e) {
                buffer.release();
                logger.error("Failed to send control packet", e);
            }
        }
        
        @Override
        public ControlPacket receiveControlPacket(ByteBuf buffer) {
            if (buffer.readableBytes() < HEADER_SIZE) {
                return null;
            }
            
            int magic = buffer.readInt();
            if (magic != MAGIC_NUMBER) {
                return null;
            }
            
            int version = buffer.readInt();
            int packetTypeCode = buffer.readByte();
            PacketType packetType = PacketType.fromCode(packetTypeCode);
            
            if (packetType != PacketType.CONTROL) {
                return null;
            }
            
            String sessionId = readSessionId(buffer);
            int typeCode = buffer.readInt();
            int value = buffer.readInt();
            int extra = buffer.readInt();
            int dataLength = buffer.readInt();
            
            byte[] data = null;
            if (dataLength > 0 && buffer.readableBytes() >= dataLength) {
                data = new byte[dataLength];
                buffer.readBytes(data);
            }
            
            ControlType type = ControlType.fromCode(typeCode);
            ControlPacket packet = new ControlPacket(sessionId, type, value, extra, data);
            
            if (controlPacketHandler != null) {
                controlPacketHandler.accept(packet);
            }
            
            return packet;
        }
        
        private void writeSessionId(ByteBuf buffer, String sessionId) {
            byte[] sessionBytes = sessionId != null ? sessionId.getBytes() : new byte[0];
            int length = Math.min(sessionBytes.length, 16);
            buffer.writeShort(length);
            buffer.writeBytes(sessionBytes, 0, length);
            if (length < 16) {
                buffer.writeBytes(new byte[16 - length]);
            }
        }
        
        private String readSessionId(ByteBuf buffer) {
            int length = buffer.readShort();
            if (length > 0 && length <= 16) {
                byte[] bytes = new byte[length];
                buffer.readBytes(bytes);
                if (length < 16) {
                    buffer.skipBytes(16 - length);
                }
                return new String(bytes);
            }
            buffer.skipBytes(16);
            return "";
        }
        
        @Override
        public void setBlockReceivedHandler(BiConsumer<String, FileBlock> handler) {
            this.blockReceivedHandler = handler;
        }
        
        @Override
        public void setControlPacketHandler(Consumer<ControlPacket> handler) {
            this.controlPacketHandler = handler;
        }
    }
    
    enum PacketType {
        DATA(1),
        CONTROL(2);
        
        private final int code;
        
        PacketType(int code) {
            this.code = code;
        }
        
        public int getCode() {
            return code;
        }
        
        public static PacketType fromCode(int code) {
            for (PacketType type : values()) {
                if (type.code == code) {
                    return type;
                }
            }
            return null;
        }
    }
    
    static FileBlockTransferAdapter createDefault() {
        return new DefaultFileBlockTransferAdapter();
    }
}
