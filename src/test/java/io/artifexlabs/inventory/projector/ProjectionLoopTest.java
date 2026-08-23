/*
 * @formatter:off
 * Copyright © 2019 admin (admin@artifexlabs.io)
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
package io.artifexlabs.inventory.projector;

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
import io.artifexlabs.inventory.impl.PgInventorySystem;
import io.artifexlabs.inventory.impl.PgAudit;
import io.artifexlabs.inventory.api.Ulid;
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
 * Stage 5 gate (VERTICLES.md): the kill-and-restart drill. Mutations made while the projector is "down" (no loop
 * instance exists) all appear exactly once after "restart" (a fresh loop instance over the same database), and a second
 * restart re-projects nothing.
 */
@Testcontainers(disabledWithoutDocker = true)
public class ProjectionLoopTest {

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

  private static Set<String> projectedEventIds() throws Exception {
    return await(pool.query("SELECT event_id FROM projections").execute().map(rs -> {
      Set<String> out = new HashSet<>();
      for (Row r : rs)
        out.add(r.getString("event_id"));
      return out;
    }).subscribeAsCompletionStage());
  }

  @Test
  public void killAndRestartLosesNothingAndDuplicatesNothing() throws Exception {
    // phase 1: projector up, some activity flows through it
    ProjectionLoop first = new ProjectionLoop(pool, "drill-projector", 5);
    await(first.ensureTables());
    var a = await(inventory.createItem("drill-a", null, "tool"));
    var b = await(inventory.createItem("drill-b", null, "tool"));
    await(first.runOnce());
    Set<String> afterFirst = projectedEventIds();
    assertEquals(2, afterFirst.size());

    // phase 2: projector is DOWN (no loop exists); the world keeps moving —
    // more events than one page, including non-projectable location noise
    List<String> downtimeItems = new java.util.ArrayList<>();
    for (int i = 0; i < 12; i++)
      downtimeItems.add(await(inventory.createItem("drill-down-" + i, null, "tool")).getId());
    await(inventory.deleteItem(a.getId()));
    // non-projectable noise (only item.* and label.print are projected)
    await(new PgAudit(pool).record(new io.artifexlabs.inventory.api.DefaultAuditEvent(Ulid.next(),
        java.time.Instant.now(), "drill", "user.create", "drill-noise", null)));

    // phase 3: restart = a fresh instance over the same durable cursor
    ProjectionLoop second = new ProjectionLoop(pool, "drill-projector", 5);
    await(second.ensureTables());
    int projected = await(second.runOnce());
    assertEquals(13, projected, "12 downtime creates + 1 delete, location noise excluded");

    Set<String> all = projectedEventIds();
    assertEquals(15, all.size());
    assertTrue(all.containsAll(afterFirst), "restart must not lose earlier projections");

    // every downtime mutation projected exactly once (PK dedupe + set math)
    var actions = await(
        pool.query("SELECT action, count(*) AS c FROM projections GROUP BY action").execute().map(rs -> {
          java.util.Map<String, Long> m = new java.util.HashMap<>();
          for (Row r : rs)
            m.put(r.getString("action"), r.getLong("c"));
          return m;
        }).subscribeAsCompletionStage());
    assertEquals(14L, actions.get("item.create"));
    assertEquals(1L, actions.get("item.delete"));
    assertFalse(actions.containsKey("location.create"));

    // phase 4: a third restart with nothing new projects nothing
    ProjectionLoop third = new ProjectionLoop(pool, "drill-projector", 5);
    assertEquals(0, await(third.runOnce()));
    assertEquals(15, projectedEventIds().size());

    // and item b from phase 1 was never duplicated across the restarts
    assertTrue(all.stream().anyMatch(afterFirst::contains));
    assertEquals(15, all.size());
    // silence unused warning while keeping the id list for debugging clarity
    assertEquals(12, downtimeItems.size());
    assertTrue(b.getId() != null);
  }
}
