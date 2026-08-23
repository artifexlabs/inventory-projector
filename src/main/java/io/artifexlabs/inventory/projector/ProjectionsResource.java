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

import java.util.concurrent.CompletionStage;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.mutiny.sqlclient.Pool;
import io.vertx.mutiny.sqlclient.Row;
import io.vertx.mutiny.sqlclient.Tuple;
import jakarta.inject.Inject;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;

/**
 * Observability over what has been projected — newest first. This service is internal (private network); it exposes no
 * mutations and holds no secrets.
 */
@Path("/projections")
@Produces(MediaType.APPLICATION_JSON)
public class ProjectionsResource {

  @Inject
  Pool pool;

  @GET
  public CompletionStage<String> recent(@QueryParam("limit") @DefaultValue("50") int limit) {
    return this.pool
        .preparedQuery(
            "SELECT event_id, seq, action, target_id, projected_at FROM projections " + "ORDER BY seq DESC LIMIT $1")
        .execute(Tuple.of(Math.max(1, Math.min(limit, 500)))).map(rs -> {
          JsonArray out = new JsonArray();
          for (Row r : rs)
            out.add(new JsonObject().put("eventId", r.getString("event_id")).put("seq", r.getLong("seq"))
                .put("action", r.getString("action")).put("targetId", r.getString("target_id"))
                .put("projectedAt", r.getOffsetDateTime("projected_at").toString()));
          return out.encode();
        }).subscribeAsCompletionStage();
  }
}
