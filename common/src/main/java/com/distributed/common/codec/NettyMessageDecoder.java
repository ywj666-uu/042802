package com.distributed.common.codec;

import com.distributed.common.protocol.MessageType;
import com.distributed.common.protocol.NettyMessage;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;

import java.io.ByteArrayInputStream;
import java.io.ObjectInputStream;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class NettyMessageDecoder extends ByteToMessageDecoder {
    
    private static final int MAGIC_NUMBER = 0xCAFEBABE;
    private static final int VERSION = 1;
    private static final int MIN_FRAME_LENGTH = 20;

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) throws Exception {
        if (in.readableBytes() < MIN_FRAME_LENGTH) {
            return;
        }
        
        in.markReaderIndex();
        
        int magicNumber = in.readInt();
        if (magicNumber != MAGIC_NUMBER) {
            in.resetReaderIndex();
            return;
        }
        
        int version = in.readInt();
        
        int typeOrdinal = in.readInt();
        MessageType type = typeOrdinal >= 0 ? MessageType.values()[typeOrdinal] : null;
        
        int sequence = in.readInt();
        
        int headerLength = in.readInt();
        Map<String, Object> headers = null;
        if (headerLength > 0) {
            if (in.readableBytes() < headerLength) {
                in.resetReaderIndex();
                return;
            }
            byte[] headerBytes = new byte[headerLength];
            in.readBytes(headerBytes);
            headers = deserializeMap(headerBytes);
        }
        
        int bodyLength = in.readInt();
        Object body = null;
        if (bodyLength > 0) {
            if (in.readableBytes() < bodyLength) {
                in.resetReaderIndex();
                return;
            }
            byte[] bodyBytes = new byte[bodyLength];
            in.readBytes(bodyBytes);
            body = deserializeObject(bodyBytes);
        }
        
        NettyMessage message = new NettyMessage();
        message.setMagicNumber(magicNumber);
        message.setVersion(version);
        message.setType(type);
        message.setSequence(sequence);
        if (headers != null) {
            message.setHeaders(headers);
        }
        message.setBody(body);
        
        out.add(message);
    }
    
    @SuppressWarnings("unchecked")
    private Map<String, Object> deserializeMap(byte[] bytes) {
        try (ByteArrayInputStream bais = new ByteArrayInputStream(bytes);
             ObjectInputStream ois = new ObjectInputStream(bais)) {
            return (Map<String, Object>) ois.readObject();
        } catch (Exception e) {
            return new HashMap<>();
        }
    }
    
    private Object deserializeObject(byte[] bytes) {
        try (ByteArrayInputStream bais = new ByteArrayInputStream(bytes);
             ObjectInputStream ois = new ObjectInputStream(bais)) {
            return ois.readObject();
        } catch (Exception e) {
            return null;
        }
    }
}
