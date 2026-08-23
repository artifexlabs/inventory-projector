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

import io.artifexlabs.inventory.api.events.InventoryEvents;

import io.quarkus.runtime.StartupEvent;
import io.vertx.core.Vertx;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;

/**
 * Wires the loop: periodic poll (the correctness path — poll-only mode needs nothing else) plus, when
 * {@code inventory.events.bus} is not {@code none}, a bus subscription that merely nudges the loop early. Live messages
 * carry no data into the projection path; the audit table is the truth.
 */
@ApplicationScoped
public class ProjectorLifecycle {

  private static String config(String name, String defaultValue) {
    return org.eclipse.microprofile.config.ConfigProvider.getConfig().getOptionalValue(name, String.class)
        .orElse(defaultValue);
  }

  @Inject
  io.vertx.mutiny.sqlclient.Pool pool;

  @Produces
  @Singleton
  public ProjectionLoop projectionLoop() {
    return new ProjectionLoop(this.pool, config("inventory.projector.consumer", "inventory-projector"),
        Integer.parseInt(config("inventory.projector.page-size", "200")));
  }

  void onStart(@Observes StartupEvent ev, ProjectionLoop loop, Vertx vertx) {
    loop.ensureTables().toCompletableFuture().join();
    long interval = Long.parseLong(config("inventory.projector.poll-interval-ms", "2000"));
    vertx.setPeriodic(interval, t -> loop.runOnce());
    if (!"none".equals(config("inventory.events.bus", "none")))
      vertx.eventBus().consumer(InventoryEvents.ADDRESS, m -> loop.nudge());
  }
}
