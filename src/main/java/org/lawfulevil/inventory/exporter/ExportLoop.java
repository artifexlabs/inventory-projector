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

import static java.util.Objects.requireNonNull;

import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;

import org.lawfulevil.inventory.api.AuditReader;
import org.lawfulevil.inventory.impl.PgAudit;

import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.sqlclient.Pool;
import io.vertx.mutiny.sqlclient.Row;
import io.vertx.mutiny.sqlclient.Tuple;

/**
 * The consumer pattern from VERTICLES.md, reduced to its essentials: a
 * durable cursor over {@code audit_events.seq}, drained in pages; every
 * exportable fact ({@code item.*}, {@code label.print}) lands in the
 * {@code exports} table exactly once ({@code event_id} is the primary key,
 * insert is ON CONFLICT DO NOTHING); the cursor advances in the SAME
 * transaction as the batch it covers, so a kill at any point replays at most
 * one already-idempotent batch. The event bus never feeds data into this loop
 * — it only wakes it early ({@link #nudge()}); the table is the truth.
 */
public class ExportLoop {

  /** Consumer-private state; created on start, no shared migration needed. */
  private final static String CURSOR_TABLE = """
      CREATE TABLE IF NOT EXISTS consumer_cursors (
        consumer text PRIMARY KEY, seq bigint NOT NULL)""";
  private final static String EXPORTS_TABLE = """
      CREATE TABLE IF NOT EXISTS exports (
        event_id text PRIMARY KEY, seq bigint NOT NULL, action text NOT NULL,
        target_id text NOT NULL, exported_at timestamptz NOT NULL DEFAULT now())""";

  private final Pool pool;
  private final PgAudit audit;
  private final String consumer;
  private final int pageSize;
  private final AtomicBoolean running = new AtomicBoolean();

  public ExportLoop(Pool pool, String consumer, int pageSize) {
    this.pool = requireNonNull(pool, "pool");
    this.audit = new PgAudit(pool);
    this.consumer = requireNonNull(consumer, "consumer");
    this.pageSize = pageSize;
  }

  public CompletionStage<Void> ensureTables() {
    return this.pool.query(CURSOR_TABLE).execute()
        .flatMap(v -> this.pool.query(EXPORTS_TABLE).execute())
        .replaceWithVoid().subscribeAsCompletionStage();
  }

  static boolean exportable(String action) {
    return action.startsWith("item.") || action.equals("label.print");
  }

  /**
   * Drain everything past the cursor; returns how many facts were exported.
   * Reentrant calls while a drain is in flight return 0 immediately — the
   * running drain will see their rows anyway.
   */
  public CompletionStage<Integer> runOnce() {
    if (!this.running.compareAndSet(false, true))
      return java.util.concurrent.CompletableFuture.completedStage(0);
    return drain(0).subscribeAsCompletionStage()
        .whenComplete((r, t) -> this.running.set(false));
  }

  private Uni<Integer> drain(int exportedSoFar) {
    return cursor().flatMap(cur -> Uni.createFrom()
        .completionStage(this.audit.since(cur, this.pageSize))
        .flatMap(page -> page.isEmpty() ? Uni.createFrom().item(exportedSoFar)
            : exportBatch(page).flatMap(n -> page.size() < this.pageSize
                ? Uni.createFrom().item(exportedSoFar + n)
                : drain(exportedSoFar + n))));
  }

  private Uni<Long> cursor() {
    return this.pool.preparedQuery("SELECT seq FROM consumer_cursors WHERE consumer=$1")
        .execute(Tuple.of(this.consumer)).map(rs -> {
          for (Row r : rs)
            return r.getLong("seq");
          return 0L;
        });
  }

  /** One page: idempotent export inserts + cursor advance, one transaction. */
  private Uni<Integer> exportBatch(List<AuditReader.SequencedEvent> page) {
    long last = page.get(page.size() - 1).seq();
    List<Tuple> rows = page.stream().filter(se -> exportable(se.event().getAction()))
        .map(se -> Tuple.of(se.event().getId(), se.seq(), se.event().getAction(), se.event().getTargetId()))
        .toList();
    return this.pool.withTransaction(conn -> (rows.isEmpty()
        ? Uni.createFrom().voidItem()
        : conn.preparedQuery("""
            INSERT INTO exports (event_id, seq, action, target_id)
            VALUES ($1, $2, $3, $4) ON CONFLICT (event_id) DO NOTHING""").executeBatch(rows).replaceWithVoid())
        .flatMap(v -> conn.preparedQuery("""
            INSERT INTO consumer_cursors (consumer, seq) VALUES ($1, $2)
            ON CONFLICT (consumer) DO UPDATE SET seq = GREATEST(consumer_cursors.seq, EXCLUDED.seq)""")
            .execute(Tuple.of(this.consumer, last)))
        .map(v -> rows.size()));
  }

  /** A bus message arrived: something committed — wake the drain early. */
  public void nudge() {
    runOnce();
  }
}
