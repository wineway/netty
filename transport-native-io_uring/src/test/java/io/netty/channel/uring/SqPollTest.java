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

import io.netty.channel.IoHandlerFactory;
import io.netty.channel.unix.Buffer;
import io.netty.channel.unix.FileDescriptor;
import io.netty.util.NetUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledForJreRange;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.JRE;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.UncheckedIOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

@EnabledForJreRange(min = JRE.JAVA_9)
public class SqPollTest {
    @Test
    public void configurationDefaults() {
        IoUringIoHandlerConfig config = new IoUringIoHandlerConfig();
        assertThat(config.sqPoll()).isFalse();
        assertThat(config.sqPollIdleMillis()).isZero();
        assertThatIllegalArgumentException().isThrownBy(() -> config.setSqPollIdleMillis(-1));
    }

    @Test
    public void publicationAndConsumptionAreIndependent() {
        ByteBuffer head = word(Integer.MAX_VALUE);
        ByteBuffer tail = word(Integer.MAX_VALUE);
        ByteBuffer flags = word(0);
        SubmissionQueue queue = queue(1, head, tail, flags);
        queue.addNop((byte) 0, 1);
        assertThat(queue.submitAndGetNow()).isOne();
        assertThat(tail.getInt(0)).isEqualTo(Integer.MIN_VALUE);
        assertThat(queue.count()).isZero();
        assertThat(queue.remaining()).isZero();
        assertThat(queue.submit()).isZero();
        flags.putInt(0, Native.IORING_SQ_NEED_WAKEUP);
        assertThat(queue.needsWakeup(queue.flags())).isTrue();
        head.putInt(0, Integer.MIN_VALUE);
        assertThat(queue.remaining()).isOne();
        assertThat(queue.needsWakeup(queue.flags())).isFalse();
        queue.addNop((byte) 0, 2);
        assertThat(queue.count()).isOne();
    }

    @Test
    public void drainUsesLastFreeSlot() {
        ByteBuffer head = word(0);
        ByteBuffer tail = word(0);
        SubmissionQueue queue = queue(2, head, tail, word(0));
        queue.addNop((byte) 0, 1);
        queue.submit();
        assertThat(queue.remaining()).isOne();
        queue.ensureSqPollSpace();
        queue.addNop((byte) Native.IOSQE_IO_DRAIN, 2);
        assertThat(queue.submit()).isOne();
        assertThat(tail.getInt(0)).isEqualTo(2);
        assertThat(queue.remaining()).isZero();
    }

    @Test
    @EnabledOnOs(OS.LINUX)
    public void failedWakeupLeavesTailPublished() {
        // A loaded JNI library suffices; this test does not need permission to create a kernel ring.
        ByteBuffer head = word(0);
        ByteBuffer tail = word(0);
        SubmissionQueue queue = queue(1, head, tail, word(Native.IORING_SQ_NEED_WAKEUP));
        queue.addNop((byte) 0, 1);
        assertThatThrownBy(queue::submit).isInstanceOf(UncheckedIOException.class);
        assertThat(queue.count()).isZero();
        assertThat(tail.getInt(0)).isOne();
        assertThatThrownBy(queue::submit).isInstanceOf(UncheckedIOException.class);
        assertThat(tail.getInt(0)).isOne();
        assertThat(queue.remaining()).isZero();
    }

    private static SubmissionQueue queue(int entries, ByteBuffer head, ByteBuffer tail, ByteBuffer flags) {
        ByteBuffer sqes = ByteBuffer.allocateDirect(entries * SubmissionQueue.SQE_SIZE).order(ByteOrder.nativeOrder());
        return new SubmissionQueue(head, tail, entries - 1, entries, flags, sqes, 0, 0, -1, true);
    }

    private static ByteBuffer word(int value) {
        return ByteBuffer.allocateDirect(Integer.BYTES).order(ByteOrder.nativeOrder()).putInt(0, value);
    }

    static IoHandlerFactory newFactory(boolean sqPoll) {
        if (sqPoll) {
            assumeTrue(IoUring.SQPOLL_FEATURES_SUPPORTED &&
                    Native.ioUringSetupSupportsFlags(Native.IORING_SETUP_SQPOLL));
        }
        IoHandlerFactory factory = IoUringIoHandler.newFactory(new IoUringIoHandlerConfig().setSqPoll(sqPoll));
        return executor -> {
            IoUringIoHandler handler = (IoUringIoHandler) factory.newHandler(executor);
            assertThat(handler.isSqPoll()).isEqualTo(sqPoll);
            return handler;
        };
    }

    @Test
    public void fallbackHandlesSocketIo() throws Exception {
        // COOP_TASKRUN works on an ordinary ring, but the kernel rejects it together with SQPOLL.
        int flags = Native.IORING_SETUP_R_DISABLED | (1 << 8);
        assumeTrue(IoUring.isAvailable() && IoUring.SQPOLL_FEATURES_SUPPORTED &&
                Native.ioUringSetupSupportsFlags(flags));
        RingBuffer ring = Native.createRingBuffer(4, 8, flags, 1);
        try (DatagramSocket peer = new DatagramSocket(0, NetUtil.LOCALHOST4)) {
            ring.enable();
            SubmissionQueue queue = ring.ioUringSubmissionQueue();
            assertThat(queue.sqPoll).isFalse();
            LinuxSocket sender = LinuxSocket.newSocketDgram(false);
            try {
                sender.connect(peer.getLocalSocketAddress());
                ByteBuffer data = ByteBuffer.allocateDirect(1).put(0, (byte) 42);
                queue.enqueueSqe(Native.IORING_OP_SEND, (byte) 0, (short) 0, sender.intValue(),
                        0, Buffer.memoryAddress(data), 1, 0, 1, (short) 0, (short) 0, 0, 0);
                queue.submitAndGet();
                assertThat(ring.ioUringCompletionQueue().count()).isOne();
                ring.ioUringCompletionQueue().process((res, cqFlags, token, extra) -> {
                    assertThat(res).isOne();
                    assertThat(token).isOne();
                    return true;
                });
                peer.setSoTimeout(5000);
                DatagramPacket packet = new DatagramPacket(new byte[1], 1);
                peer.receive(packet);
                assertThat(packet.getData()[0]).isEqualTo(data.get(0));
            } finally {
                sender.close();
            }
        } finally {
            ring.close();
        }
    }

    @Test
    public void failedFallbackPreservesSqPollSetupError() {
        assumeTrue(IoUring.isAvailable() && IoUring.SQPOLL_FEATURES_SUPPORTED);
        // An unknown setup flag causes both attempts to fail.
        assertThatThrownBy(() -> Native.createRingBuffer(4, 8, Integer.MIN_VALUE, 1))
                .isInstanceOf(RuntimeException.class)
                .satisfies(error -> {
                    assertThat(error.getSuppressed()).hasSize(1);
                    assertThat(error.getSuppressed()[0]).hasMessageContaining("io_uring_setup(SQPOLL)");
                });
    }

    @Test
    @Timeout(20)
    public void timedWaitLeavesSingleSlotDrainPending() throws Exception {
        assumeTrue(IoUring.isAvailable() && IoUring.SQPOLL_FEATURES_SUPPORTED &&
                Native.ioUringSetupSupportsFlags(Native.IORING_SETUP_SQPOLL));
        RingBuffer ring = Native.createRingBuffer(1, 2, Native.IORING_SETUP_R_DISABLED, 1);
        try {
            ring.enable();
            SubmissionQueue queue = ring.ioUringSubmissionQueue();
            assertThat(queue.sqPoll).isTrue();
            FileDescriptor fd = Native.newBlockingEventFd();
            try {
                queue.enqueueSqe(Native.IORING_OP_POLL_ADD, (byte) 0, (short) 0, fd.intValue(), 0, 0, 0,
                        Native.POLLIN, 1, (short) 0, (short) 0, 0, 0);
                queue.addNop((byte) Native.IOSQE_IO_DRAIN, 2);
                queue.submitSqPoll(1, 0);
                CompletionQueue cq = ring.ioUringCompletionQueue();
                assertThat(cq.hasCompletions()).isFalse();
                Native.eventFdWrite(fd.intValue(), 1);
                Set<Long> tokens = new HashSet<>();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (tokens.size() < 2) {
                    long remaining = deadline - System.nanoTime();
                    assertThat(remaining).isPositive();
                    queue.submitSqPoll(1, remaining);
                    cq.process((res, flags, token, extra) -> {
                        assertThat(token).isIn(1L, 2L);
                        assertThat(res).isEqualTo(token == 1 ? Native.POLLIN : 0);
                        assertThat(tokens.add(token)).isTrue();
                        return true;
                    });
                }
            } finally {
                fd.close();
            }
        } finally {
            ring.close();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 1, 2, 4 })
    @Timeout(20)
    public void sleepingPollerAndQueuePressure(int size) {
        assumeTrue(IoUring.isAvailable() && IoUring.SQPOLL_FEATURES_SUPPORTED);
        assumeTrue(Native.ioUringSetupSupportsFlags(Native.IORING_SETUP_SQPOLL));
        RingBuffer ring = Native.createRingBuffer(size, 64, Native.setupFlags(true) | Native.IORING_SETUP_CQSIZE, 1);
        try {
            ring.enable();
            SubmissionQueue queue = ring.ioUringSubmissionQueue();
            assertThat(queue.sqPoll).isTrue();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while ((queue.flags() & Native.IORING_SQ_NEED_WAKEUP) == 0 && deadline - System.nanoTime() > 0) {
                Thread.yield();
            }
            assertThat(queue.flags() & Native.IORING_SQ_NEED_WAKEUP).isNotZero();
            for (int i = 1; i <= 32; i++) {
                queue.addNop((byte) 0, i);
            }
            Set<Long> completed = new HashSet<>();
            deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (completed.size() < 32) {
                long remaining = deadline - System.nanoTime();
                assertThat(remaining).isPositive();
                queue.submitSqPoll(1, remaining);
                ring.ioUringCompletionQueue().process((res, flags, data, extra) -> {
                    assertThat(res).isZero();
                    assertThat(data).isBetween(1L, 32L);
                    assertThat(completed.add(data)).isTrue();
                    return true;
                });
            }
        } finally {
            ring.close();
        }
    }
}
