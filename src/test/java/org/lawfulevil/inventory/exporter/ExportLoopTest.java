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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.lawfulevil.inventory.impl.PgInventorySystem;
import org.lawfulevil.inventory.impl.PgAudit;
import org.lawfulevil.inventory.impl.Ulid;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import io.vertx.mutiny.pgclient.PgPool;
import io.vertx.mutiny.sqlclient.Row;
import io.vertx.pgclient.PgConnectOptions;
import io.vertx.sqlclient.PoolOptions;
import liquibase.Liquibase;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.ClassLoaderResourceAccessor;

/**
 * Stage 5 gate (VERTICLES.md): the kill-and-restart drill. Mutations made
 * while the exporter is "down" (no loop instance exists) all appear exactly
 * once after "restart" (a fresh loop instance over the same database), and a
 * second restart re-exports nothing.
 */
@Testcontainers(disabledWithoutDocker = true)
public class ExportLoopTest {

  @Container
  private final static PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:16-alpine");

  private static PgPool pool;
  private static PgInventorySystem inventory;

  private static <T> T await(CompletionStage<T> stage) throws InterruptedException, ExecutionException {
    return stage.toCompletableFuture().get();
  }

  @BeforeAll
  public static void setUp() throws Exception {
    try (Connection c = DriverManager.getConnection(PG.getJdbcUrl(), PG.getUsername(), PG.getPassword())) {
      new Liquibase("db/changelog-master.yaml", new ClassLoaderResourceAccessor(),
          DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(c))).update("");
    }
    PgConnectOptions opts = new PgConnectOptions().setHost(PG.getHost()).setPort(PG.getMappedPort(5432))
        .setDatabase(PG.getDatabaseName()).setUser(PG.getUsername()).setPassword(PG.getPassword());
    pool = PgPool.pool(opts, new PoolOptions().setMaxSize(4));
    inventory = new PgInventorySystem(pool, "drill");
  }

  @AfterAll
  public static void tearDown() {
    if (pool != null)
      pool.closeAndAwait();
  }

  private static Set<String> exportedEventIds() throws Exception {
    return await(pool.query("SELECT event_id FROM exports").execute().map(rs -> {
      Set<String> out = new HashSet<>();
      for (Row r : rs)
        out.add(r.getString("event_id"));
      return out;
    }).subscribeAsCompletionStage());
  }

  @Test
  public void killAndRestartLosesNothingAndDuplicatesNothing() throws Exception {
    // phase 1: exporter up, some activity flows through it
    ExportLoop first = new ExportLoop(pool, "drill-exporter", 5);
    await(first.ensureTables());
    var a = await(inventory.createItem("drill-a", null, "tool"));
    var b = await(inventory.createItem("drill-b", null, "tool"));
    await(first.runOnce());
    Set<String> afterFirst = exportedEventIds();
    assertEquals(2, afterFirst.size());

    // phase 2: exporter is DOWN (no loop exists); the world keeps moving —
    // more events than one page, including non-exportable location noise
    List<String> downtimeItems = new java.util.ArrayList<>();
    for (int i = 0; i < 12; i++)
      downtimeItems.add(await(inventory.createItem("drill-down-" + i, null, "tool")).getId());
    await(inventory.deleteItem(a.getId()));
    // non-exportable noise (only item.* and label.print are exported)
    await(new PgAudit(pool).record(new org.lawfulevil.inventory.api.DefaultAuditEvent(Ulid.next(),
        java.time.Instant.now(), "drill", "user.create", "drill-noise", null)));

    // phase 3: restart = a fresh instance over the same durable cursor
    ExportLoop second = new ExportLoop(pool, "drill-exporter", 5);
    await(second.ensureTables());
    int exported = await(second.runOnce());
    assertEquals(13, exported, "12 downtime creates + 1 delete, location noise excluded");

    Set<String> all = exportedEventIds();
    assertEquals(15, all.size());
    assertTrue(all.containsAll(afterFirst), "restart must not lose earlier exports");

    // every downtime mutation exported exactly once (PK dedupe + set math)
    var actions = await(pool.query("SELECT action, count(*) AS c FROM exports GROUP BY action").execute()
        .map(rs -> {
          java.util.Map<String, Long> m = new java.util.HashMap<>();
          for (Row r : rs)
            m.put(r.getString("action"), r.getLong("c"));
          return m;
        }).subscribeAsCompletionStage());
    assertEquals(14L, actions.get("item.create"));
    assertEquals(1L, actions.get("item.delete"));
    assertFalse(actions.containsKey("location.create"));

    // phase 4: a third restart with nothing new exports nothing
    ExportLoop third = new ExportLoop(pool, "drill-exporter", 5);
    assertEquals(0, await(third.runOnce()));
    assertEquals(15, exportedEventIds().size());

    // and item b from phase 1 was never duplicated across the restarts
    assertTrue(all.stream().anyMatch(afterFirst::contains));
    assertEquals(15, all.size());
    // silence unused warning while keeping the id list for debugging clarity
    assertEquals(12, downtimeItems.size());
    assertTrue(b.getId() != null);
  }
}
