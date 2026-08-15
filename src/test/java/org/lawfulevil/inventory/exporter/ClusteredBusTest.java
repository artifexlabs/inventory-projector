/*
 * @formatter:off
 * Copyright © 2019 admin (admin@infrastructurebuilder.org)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 * @formatter:on
 */
package org.lawfulevil.inventory.exporter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.lawfulevil.inventory.api.DefaultAuditEvent;
import org.lawfulevil.inventory.api.events.InventoryEvents;
import org.lawfulevil.inventory.impl.Ulid;

import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.cluster.infinispan.InfinispanClusterManager;

/**
 * Stage 6 fabric gate (VERTICLES.md): two clustered Vert.x nodes — the same
 * vertx-infinispan + TCPPING stack the compose services use, over loopback —
 * form a cluster, and a fact published on one arrives on the other within
 * the sub-second budget.
 */
public class ClusteredBusTest {

  @Test
  @Timeout(value = 90, unit = TimeUnit.SECONDS)
  public void factPublishedOnOneNodeArrivesOnTheOtherSubSecond() throws Exception {
    System.setProperty("jgroups.bind.address", "127.0.0.1");
    Vertx producer = null;
    Vertx consumer = null;
    try {
      producer = clusteredNode();
      consumer = clusteredNode();

      BlockingQueue<JsonObject> received = new LinkedBlockingQueue<>();
      CompletableFuture<Void> registered = new CompletableFuture<>();
      consumer.eventBus().<JsonObject>consumer(InventoryEvents.ADDRESS, m -> received.add(m.body()))
          .completionHandler(ar -> {
            if (ar.succeeded())
              registered.complete(null);
            else
              registered.completeExceptionally(ar.cause());
          });
      registered.get(30, TimeUnit.SECONDS);

      var fact = new DefaultAuditEvent(Ulid.next(), Instant.now(), "cluster-test", "item.create",
          "target-1", new JsonObject().put("name", "clustered"));
      long publishedAt = System.nanoTime();
      producer.eventBus().publish(InventoryEvents.ADDRESS, InventoryEvents.toWire(fact));

      JsonObject wire = received.poll(10, TimeUnit.SECONDS);
      long latencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - publishedAt);
      assertNotNull(wire, "fact must cross the clustered bus");
      assertEquals(fact.getId(), wire.getString("id"));
      assertEquals(InventoryEvents.VERSION, wire.getInteger("v"));
      assertTrue(latencyMs < 1000, "live latency budget is sub-second, was " + latencyMs + "ms");
    } finally {
      if (consumer != null)
        close(consumer);
      if (producer != null)
        close(producer);
    }
  }

  private static Vertx clusteredNode() throws Exception {
    CompletableFuture<Vertx> up = new CompletableFuture<>();
    Vertx.clusteredVertx(new VertxOptions().setClusterManager(new InfinispanClusterManager()), ar -> {
      if (ar.succeeded())
        up.complete(ar.result());
      else
        up.completeExceptionally(ar.cause());
    });
    return up.get(60, TimeUnit.SECONDS);
  }

  private static void close(Vertx vertx) throws Exception {
    CompletableFuture<Void> done = new CompletableFuture<>();
    vertx.close(ar -> done.complete(null));
    done.get(30, TimeUnit.SECONDS);
  }
}
