package org.folio.rest.util;

import static org.assertj.core.api.Assertions.assertThat;

import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowStream;
import io.vertx.sqlclient.Tuple;
import java.util.function.Function;
import org.folio.rest.persist.Conn;
import org.junit.jupiter.api.Test;

class ReadOnlyRowStreamQueryTest {

  private final RowStreamStub rowStream = new RowStreamStub();

  @Test
  void testThatSuccessReturnsResultAndLeavesStreamOpen() {
    Future<String> result = consume(stream -> Future.succeededFuture("merged"));

    assertThat(result.result()).isEqualTo("merged");
    assertThat(rowStream.closed).isFalse();
  }

  @Test
  void testThatFailureClosesStreamBeforeFailing() {
    IllegalStateException failure = new IllegalStateException("cannot merge");
    Promise<Void> closing = Promise.promise();
    rowStream.closeOutcome = closing.future();

    Future<String> result = consume(stream -> Future.failedFuture(failure));

    assertThat(rowStream.closed).isTrue();
    assertThat(result.isComplete()).isFalse();

    closing.complete();
    assertThat(result.cause()).isSameAs(failure);
  }

  @Test
  void testThatFailedCloseKeepsOriginalFailure() {
    IllegalStateException failure = new IllegalStateException("cannot merge");
    rowStream.closeOutcome = Future.failedFuture("already closed");

    Future<String> result = consume(stream -> Future.failedFuture(failure));

    assertThat(result.cause()).isSameAs(failure);
  }

  @Test
  void testThatThrowingConsumerClosesStreamAndFails() {
    IllegalStateException failure = new IllegalStateException("consumer threw");

    Future<String> result =
        consume(
            stream -> {
              throw failure;
            });

    assertThat(rowStream.closed).isTrue();
    assertThat(result.cause()).isSameAs(failure);
  }

  @Test
  void testThatQueryFailureFailsWithoutCallingConsumer() {
    IllegalStateException failure = new IllegalStateException("syntax error");
    Conn conn =
        new Conn(null, null) {
          @Override
          public Future<Void> selectStream(
              String sql, Tuple params, int chunkSize, Handler<RowStream<Row>> handler) {
            return Future.failedFuture(failure);
          }
        };

    Future<String> result =
        ReadOnlyRowStreamQuery.consume(
            conn,
            "SELECT 1",
            stream -> {
              throw new AssertionError("consumer must not be called");
            });

    assertThat(result.cause()).isSameAs(failure);
  }

  /**
   * Consumes {@link #rowStream} through a connection whose {@code selectStream} never completes,
   * like RMB's after the stream is closed.
   */
  private Future<String> consume(Function<RowStream<Row>, Future<String>> consumer) {
    Conn conn =
        new Conn(null, null) {
          @Override
          public Future<Void> selectStream(
              String sql, Tuple params, int chunkSize, Handler<RowStream<Row>> handler) {
            handler.handle(rowStream);
            return Future.future(promise -> {});
          }
        };
    return ReadOnlyRowStreamQuery.consume(conn, "SELECT 1", consumer);
  }

  private static final class RowStreamStub implements RowStream<Row> {

    private boolean closed;
    private Future<Void> closeOutcome = Future.succeededFuture();

    @Override
    public Future<Void> close() {
      closed = true;
      return closeOutcome;
    }

    @Override
    public RowStream<Row> exceptionHandler(Handler<Throwable> handler) {
      return this;
    }

    @Override
    public RowStream<Row> handler(Handler<Row> handler) {
      return this;
    }

    @Override
    public RowStream<Row> pause() {
      return this;
    }

    @Override
    public RowStream<Row> resume() {
      return this;
    }

    @Override
    public RowStream<Row> endHandler(Handler<Void> endHandler) {
      return this;
    }

    @Override
    public RowStream<Row> fetch(long amount) {
      return this;
    }
  }
}
