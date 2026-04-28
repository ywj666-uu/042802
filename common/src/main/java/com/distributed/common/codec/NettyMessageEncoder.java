package com.distributed.common.codec;

import com.distributed.common.protocol.NettyMessage;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;
import java.util.Map;

public class NettyMessageEncoder extends MessageToByteEncoder<NettyMessage> {
    
    @Override
    protected void encode(ChannelHandlerContext ctx, NettyMessage msg, ByteBuf out) throws Exception {
        out.writeInt(msg.getMagicNumber());
        out.writeInt(msg.getVersion());
        
        out.writeInt(msg.getType() != null ? msg.getType().ordinal() : -1);
        out.writeInt(msg.getSequence());
        
        writeHeaders(out, msg.getHeaders());
        
        byte[] bodyBytes = serializeObject(msg.getBody());
        out.writeInt(bodyBytes != null ? bodyBytes.length : 0);
        if (bodyBytes != null && bodyBytes.length > 0) {
            out.writeBytes(bodyBytes);
        }
    }
    
    private void writeHeaders(ByteBuf out, Map<String, Object> headers) throws Exception {
        if (headers == null || headers.isEmpty()) {
            out.writeInt(0);
            return;
        }
        
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        ObjectOutputStream oos = new ObjectOutputStream(baos);
        oos.writeObject(headers);
        oos.flush();
        
        byte[] headerBytes = baos.toByteArray();
        out.writeInt(headerBytes.length);
        out.writeBytes(headerBytes);
        
        oos.close();
        baos.close();
    }
    
    private byte[] serializeObject(Object obj) {
        if (obj == null) {
            return null;
        }
        
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             ObjectOutputStream oos = new ObjectOutputStream(baos)) {
            oos.writeObject(obj);
            oos.flush();
            return baos.toByteArray();
        } catch (Exception e) {
            return null;
        }
    }
}
