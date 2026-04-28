package com.distributed.common.codec;

import com.distributed.common.protocol.UdpDataPacket;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.socket.DatagramPacket;
import io.netty.handler.codec.MessageToMessageCodec;

import java.util.List;

public class UdpPacketCodec extends MessageToMessageCodec<DatagramPacket, UdpDataPacket> {

    @Override
    protected void encode(ChannelHandlerContext ctx, UdpDataPacket msg, List<Object> out) throws Exception {
        byte[] data = msg.toByteArray();
        ByteBuf buffer = ctx.alloc().buffer(data.length);
        buffer.writeBytes(data);
        out.add(buffer);
    }

    @Override
    protected void decode(ChannelHandlerContext ctx, DatagramPacket msg, List<Object> out) throws Exception {
        ByteBuf content = msg.content();
        byte[] data = new byte[content.readableBytes()];
        content.readBytes(data);
        
        UdpDataPacket packet = UdpDataPacket.fromByteArray(data);
        if (packet != null) {
            packet.setSender(msg.sender());
            packet.setRecipient(msg.recipient());
            out.add(packet);
        }
    }
}
