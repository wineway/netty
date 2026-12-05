/*
 * Copyright 2026 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package io.netty.channel.uring;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.IoHandlerFactory;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.microbench.util.AbstractMicrobenchmark;
import io.netty.util.NetUtil;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.TearDown;

import java.io.DataInputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.util.concurrent.TimeUnit;

@BenchmarkMode({ Mode.Throughput, Mode.SampleTime })
public class IoUringSqPollBenchmark extends AbstractMicrobenchmark {
    @Param({ "false", "true" })
    public boolean sqPoll;

    @Param({ "1", "16" })
    public int writesPerFlush;

    @Param({ "0", "10" })
    public int idleMillisBetweenRequests;

    private boolean effectiveSqPoll;
    private EventLoopGroup group;
    private Socket client;
    private DataInputStream input;
    private OutputStream output;
    private byte[] response;

    @Setup
    public void setup() throws Exception {
        IoHandlerFactory factory = IoUringIoHandler.newFactory(
                new IoUringIoHandlerConfig().setSqPoll(sqPoll).setSqPollIdleMillis(1));
        group = new MultiThreadIoEventLoopGroup(1, executor -> {
            IoUringIoHandler handler = (IoUringIoHandler) factory.newHandler(executor);
            effectiveSqPoll = handler.isSqPoll();
            return handler;
        });
        client = new Socket();
        try {
            if (effectiveSqPoll != sqPoll) {
                throw new IllegalStateException("SQPOLL is unavailable for this benchmark");
            }
            Channel server = new ServerBootstrap().group(group).channel(IoUringServerSocketChannel.class)
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    .childHandler(new ChannelInitializer<Channel>() {
                        @Override
                        protected void initChannel(Channel channel) {
                            channel.pipeline().addLast(new SimpleChannelInboundHandler<ByteBuf>() {
                                @Override
                                protected void channelRead0(ChannelHandlerContext ctx, ByteBuf request) {
                                    for (int i = 0; i < writesPerFlush; i++) {
                                        ctx.write(request.retainedDuplicate(), ctx.voidPromise());
                                    }
                                    ctx.flush();
                                }
                            });
                        }
                    }).bind(NetUtil.LOCALHOST4, 0).sync().channel();
            client.setTcpNoDelay(true);
            client.setSoTimeout(30000);
            client.connect(server.localAddress());
            input = new DataInputStream(client.getInputStream());
            output = client.getOutputStream();
            response = new byte[writesPerFlush];
        } catch (Exception e) {
            tearDown();
            throw e;
        }
    }

    @Setup(Level.Invocation)
    public void idleBetweenRequests() throws InterruptedException {
        if (idleMillisBetweenRequests != 0) {
            Thread.sleep(idleMillisBetweenRequests);
        }
    }

    @Benchmark
    public void loopback() throws Exception {
        output.write(1);
        input.readFully(response);
    }

    @TearDown
    public void tearDown() throws Exception {
        try {
            client.close();
        } finally {
            group.shutdownGracefully(0, 0, TimeUnit.SECONDS).sync();
        }
    }
}
