package org.folio.rest.util;

import io.vertx.core.Future;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowStream;
import java.util.function.Function;

/** A read-only query whose result rows are consumed as a {@link RowStream}. */
public interface RowStreamQuery {

  /**
   * Runs the query and passes its row stream to {@code consumer}. When the future returned by
   * {@code consumer} completes, the stream is closed if that future failed, and the database
   * connection is released. The future must not succeed before the stream has ended.
   *
   * @return the result of {@code consumer}
   */
  <T> Future<T> consume(Function<RowStream<Row>, Future<T>> consumer);
}
