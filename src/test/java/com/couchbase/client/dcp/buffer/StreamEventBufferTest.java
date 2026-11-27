/*
 * Copyright 2026 Couchbase, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.couchbase.client.dcp.buffer;

import com.couchbase.client.core.deps.io.netty.buffer.ByteBuf;
import com.couchbase.client.core.deps.io.netty.buffer.Unpooled;
import com.couchbase.client.core.deps.io.netty.channel.embedded.EmbeddedChannel;
import com.couchbase.client.core.deps.io.netty.util.AttributeKey;
import com.couchbase.client.dcp.Client;
import com.couchbase.client.dcp.core.event.EventBus;
import com.couchbase.client.dcp.events.StreamEndEvent;
import com.couchbase.client.dcp.message.DcpMutationMessage;
import com.couchbase.client.dcp.message.MessageUtil;
import com.couchbase.client.dcp.message.StreamEndReason;
import com.couchbase.client.dcp.transport.netty.ChannelFlowControllerImpl;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;

class StreamEventBufferTest {
  private static final int VBUCKET = 479;

  private final List<Long> delivered = new ArrayList<>();
  private StreamEventBuffer buffer;

  // Two connections, as during a rebalance: the node the partition is leaving, and the node it moved to
  private EmbeddedChannel oldNode;
  private EmbeddedChannel newNode;
  private ChannelFlowControllerImpl oldNodeFlowController;
  private ChannelFlowControllerImpl newNodeFlowController;

  @BeforeEach
  void setUp() {
    buffer = new StreamEventBuffer(mock(EventBus.class));
    buffer.setDataEventHandler((flowController, event) -> {
      delivered.add(DcpMutationMessage.bySeqno(event));
      event.release();
    });

    // Deep stubs answer false for bufferAckEnabled(), so the flow controllers never try to send acks
    Client.Environment env = mock(Client.Environment.class, RETURNS_DEEP_STUBS);
    oldNode = connection("old node");
    newNode = connection("new node");
    oldNodeFlowController = new ChannelFlowControllerImpl(oldNode, env);
    newNodeFlowController = new ChannelFlowControllerImpl(newNode, env);
  }

  @AfterEach
  void tearDown() {
    oldNode.finishAndReleaseAll();
    newNode.finishAndReleaseAll();
  }

  @Test
  void closingOldConnectionKeepsEventsFromNewNode() {
    // The partition's stream has moved to the new node, which sends seqno 3
    buffer.onEvent(newNodeFlowController, mutation(3));

    // The old node's connection drops and reconnects. It never got a stream end for the partition,
    // so it still thinks it has the stream open, and clears the buffer for it.
    buffer.clear(VBUCKET, oldNode);

    // The stream on the new node carries on
    buffer.onEvent(newNodeFlowController, mutation(4));
    buffer.onSeqnoPersisted(VBUCKET, 4);

    assertEquals(Arrays.asList(3L, 4L), delivered);
  }

  @Test
  void closingConnectionDiscardsItsOwnEvents() {
    buffer.onEvent(oldNodeFlowController, mutation(3));
    buffer.onEvent(newNodeFlowController, mutation(4));

    buffer.clear(VBUCKET, oldNode);
    buffer.onSeqnoPersisted(VBUCKET, 4);

    assertEquals(Collections.singletonList(4L), delivered);
  }

  @Test
  void earlyStreamEndOnOldConnectionKeepsEventsFromNewNode() {
    buffer.onEvent(newNodeFlowController, mutation(3));

    buffer.onStreamEnd(new StreamEndEvent(VBUCKET, StreamEndReason.STATE_CHANGED), oldNodeFlowController);

    buffer.onEvent(newNodeFlowController, mutation(4));
    buffer.onSeqnoPersisted(VBUCKET, 4);

    assertEquals(Arrays.asList(3L, 4L), delivered);
  }

  @Test
  void earlyStreamEndDiscardsThatStreamsEvents() {
    buffer.onEvent(oldNodeFlowController, mutation(3));

    buffer.onStreamEnd(new StreamEndEvent(VBUCKET, StreamEndReason.STATE_CHANGED), oldNodeFlowController);
    buffer.onSeqnoPersisted(VBUCKET, 3);

    assertEquals(Collections.emptyList(), delivered);
  }

  private static EmbeddedChannel connection(String description) {
    EmbeddedChannel channel = new EmbeddedChannel();
    // DcpPipeline sets this on real connections, and the flow controller reads it
    channel.attr(AttributeKey.valueOf("desc")).set(description);
    return channel;
  }

  private static ByteBuf mutation(long seqno) {
    ByteBuf event = Unpooled.buffer();
    MessageUtil.initRequest(MessageUtil.DCP_MUTATION_OPCODE, event);
    MessageUtil.setVbucket(VBUCKET, event);
    ByteBuf extras = Unpooled.buffer().writeLong(seqno).writeLong(0); // bySeqno, revSeqno
    MessageUtil.setExtras(extras, event);
    extras.release();
    return event;
  }
}
