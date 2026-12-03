package org.folio.rest.util;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowStream;
import io.vertx.sqlclient.Tuple;
import java.util.function.Function;
import org.folio.rest.persist.Conn;
import org.folio.rest.persist.PostgresClient;

/** Streams the rows of an SQL query in a read-only transaction. */
public final class ReadOnlyRowStreamQuery implements RowStreamQuery {

  private static final int FETCH_SIZE = 1;

  private final PostgresClient postgresClient;
  private final String sql;

  public ReadOnlyRowStreamQuery(PostgresClient postgresClient, String sql) {
    this.postgresClient = postgresClient;
    this.sql = sql;
  }

  @Override
  public <T> Future<T> consume(Function<RowStream<Row>, Future<T>> consumer) {
    return postgresClient.withReadTrans(conn -> consume(conn, sql, consumer));
  }

  /**
   * Streams the rows of {@code sql} on {@code conn} to {@code consumer}. If {@code consumer} fails
   * or throws, the stream is closed before the returned future fails with the same error.
   */
  static <T> Future<T> consume(
      Conn conn, String sql, Function<RowStream<Row>, Future<T>> consumer) {
    Promise<T> result = Promise.promise();
    conn.selectStream(
            sql,
            Tuple.tuple(),
            FETCH_SIZE,
            rowStream ->
                Future.<T>future(promise -> consumer.apply(rowStream).onComplete(promise))
                    .recover(t -> rowStream.close().transform(v -> Future.failedFuture(t)))
                    .onSuccess(result::tryComplete)
                    .onFailure(result::tryFail))
        .onFailure(result::tryFail);
    return result.future();
  }
}
