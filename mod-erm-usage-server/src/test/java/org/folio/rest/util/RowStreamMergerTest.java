package org.folio.rest.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.rest.util.RowStreamMerger.MERGED_REPORT_IS_NULL;

import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import io.vertx.sqlclient.RowStream;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import org.folio.rest.util.RowStreamMerger.ThrowingFunction;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(VertxExtension.class)
class RowStreamMergerTest {

  private Context context;

  @BeforeEach
  void setUp(Vertx vertx) {
    context = vertx.getOrCreateContext();
  }

  /** Merges by concatenation, so the result shows which rows were merged and in which order. */
  private Future<String> merge(FakeRowStream rowStream, ThrowingFunction<String, String> mapper) {
    Promise<String> promise = Promise.promise();
    context.runOnContext(
        v -> {
          RowStreamMerger.merge(context, rowStream, mapper, (merged, next) -> merged + next)
              .onSuccess(promise::complete)
              .onFailure(promise::fail);
          rowStream.start();
        });
    return promise.future();
  }

  @Test
  void testThatRowsAreMergedInStreamOrder(VertxTestContext testContext) {
    FakeRowStream rowStream = new FakeRowStream(context, List.of("a", "b", "c"), null);
    merge(rowStream, String::toUpperCase)
        .onComplete(
            testContext.succeeding(
                result ->
                    testContext.verify(
                        () -> {
                          assertThat(result).isEqualTo("ABC");
                          assertThat(rowStream.pauseCount).isEqualTo(3);
                          assertThat(rowStream.resumeCount).isEqualTo(3);
                          assertThat(rowStream.closed).isFalse();
                          testContext.completeNow();
                        })));
  }

  @Test
  void testThatEmptyStreamFails(VertxTestContext testContext) {
    FakeRowStream rowStream = new FakeRowStream(context, List.of(), null);
    merge(rowStream, row -> row)
        .onComplete(
            testContext.failing(
                t ->
                    testContext.verify(
                        () -> {
                          assertThat(t).hasMessage(MERGED_REPORT_IS_NULL);
                          testContext.completeNow();
                        })));
  }

  @Test
  void testThatOnlyNullReportsFail(VertxTestContext testContext) {
    FakeRowStream rowStream = new FakeRowStream(context, List.of("a", "b"), null);
    merge(rowStream, row -> null)
        .onComplete(
            testContext.failing(
                t ->
                    testContext.verify(
                        () -> {
                          assertThat(t).hasMessage(MERGED_REPORT_IS_NULL);
                          testContext.completeNow();
                        })));
  }

  @Test
  void testThatReportFollowingNullReportIsTakenAsIs(VertxTestContext testContext) {
    FakeRowStream rowStream = new FakeRowStream(context, List.of("null", "b", "c"), null);
    merge(rowStream, row -> "null".equals(row) ? null : row)
        .onComplete(
            testContext.succeeding(
                result ->
                    testContext.verify(
                        () -> {
                          assertThat(result).isEqualTo("bc");
                          testContext.completeNow();
                        })));
  }

  @Test
  void testThatNullReportIsPassedToMerger(VertxTestContext testContext) {
    FakeRowStream rowStream = new FakeRowStream(context, List.of("a", "null", "c"), null);
    merge(rowStream, row -> "null".equals(row) ? null : row)
        .onComplete(
            testContext.succeeding(
                result ->
                    testContext.verify(
                        () -> {
                          assertThat(result).isEqualTo("anullc");
                          testContext.completeNow();
                        })));
  }

  @Test
  void testThatMergeFailureFailsAndDrainsStream(VertxTestContext testContext) {
    FakeRowStream rowStream = new FakeRowStream(context, List.of("a", "b", "c"), null);
    IllegalStateException failure = new IllegalStateException("cannot merge");
    Promise<String> promise = Promise.promise();
    context.runOnContext(
        v -> {
          RowStreamMerger.<String, String>merge(
                  context,
                  rowStream,
                  row -> row,
                  (merged, next) -> {
                    throw failure;
                  })
              .onSuccess(promise::complete)
              .onFailure(promise::fail);
          rowStream.start();
        });
    promise
        .future()
        .onComplete(
            testContext.failing(
                t ->
                    testContext.verify(
                        () -> {
                          assertThat(t).isSameAs(failure);
                          assertThatStreamIsDrained(testContext, rowStream, () -> {});
                        })));
  }

  @Test
  void testThatProcessingFailureFailsAndDrainsStreamWithoutProcessingRemainingRows(
      VertxTestContext testContext) {
    FakeRowStream rowStream = new FakeRowStream(context, List.of("a", "b", "c"), null);
    IllegalStateException failure = new IllegalStateException("cannot parse b");
    List<String> mapped = new ArrayList<>();
    merge(
            rowStream,
            row -> {
              if ("b".equals(row)) {
                throw failure;
              }
              mapped.add(row);
              return row;
            })
        .onComplete(
            testContext.failing(
                t ->
                    testContext.verify(
                        () -> {
                          assertThat(t).isSameAs(failure);
                          // the remaining row "c" is read but not mapped
                          assertThatStreamIsDrained(
                              testContext,
                              rowStream,
                              () -> assertThat(mapped).containsExactly("a"));
                        })));
  }

  @Test
  void testThatStreamExceptionFails(VertxTestContext testContext) {
    IllegalStateException failure = new IllegalStateException("connection lost");
    FakeRowStream rowStream = new FakeRowStream(context, List.of("a"), failure);
    merge(rowStream, row -> row)
        .onComplete(
            testContext.failing(
                t ->
                    testContext.verify(
                        () -> {
                          assertThat(t).isSameAs(failure);
                          testContext.completeNow();
                        })));
  }

  /**
   * Asserts that the stream is read to its end instead of being closed, because RMB releases the
   * connection of a stream only when it ends. {@code afterDrain} runs once the stream has ended, so
   * it sees every row the merger processed.
   */
  private static void assertThatStreamIsDrained(
      VertxTestContext testContext, FakeRowStream rowStream, Runnable afterDrain) {
    rowStream
        .ended
        .future()
        .onComplete(
            testContext.succeeding(
                v ->
                    testContext.verify(
                        () -> {
                          assertThat(rowStream.rows).isEmpty();
                          assertThat(rowStream.closed).isFalse();
                          afterDrain.run();
                          testContext.completeNow();
                        })));
  }

  /**
   * A {@link RowStream} that emits its rows on a Vert.x context, honors {@link #pause()} and {@link
   * #resume()}, and then either ends or reports {@code failure}.
   */
  private static final class FakeRowStream implements RowStream<String> {

    private final Context context;
    private final Deque<String> rows;
    private final Throwable failure;
    private final Promise<Void> ended = Promise.promise();
    private Handler<String> handler;
    private Handler<Void> endHandler;
    private Handler<Throwable> exceptionHandler;
    private boolean paused;
    private boolean finished;
    private boolean closed;
    private int pauseCount;
    private int resumeCount;

    FakeRowStream(Context context, List<String> rows, Throwable failure) {
      this.context = context;
      this.rows = new ArrayDeque<>(rows);
      this.failure = failure;
    }

    void start() {
      context.runOnContext(v -> emit());
    }

    private void emit() {
      while (!paused && !closed && !rows.isEmpty()) {
        handler.handle(rows.poll());
      }
      if (!paused && !closed && !finished && rows.isEmpty()) {
        finished = true;
        if (failure == null) {
          endHandler.handle(null);
        } else {
          exceptionHandler.handle(failure);
        }
        ended.complete();
      }
    }

    @Override
    public RowStream<String> exceptionHandler(Handler<Throwable> handler) {
      this.exceptionHandler = handler;
      return this;
    }

    @Override
    public RowStream<String> handler(Handler<String> handler) {
      this.handler = handler;
      return this;
    }

    @Override
    public RowStream<String> pause() {
      paused = true;
      pauseCount++;
      return this;
    }

    @Override
    public RowStream<String> resume() {
      paused = false;
      resumeCount++;
      context.runOnContext(v -> emit());
      return this;
    }

    @Override
    public RowStream<String> endHandler(Handler<Void> endHandler) {
      this.endHandler = endHandler;
      return this;
    }

    @Override
    public RowStream<String> fetch(long amount) {
      return this;
    }

    @Override
    public Future<Void> close() {
      closed = true;
      return Future.succeededFuture();
    }
  }
}
