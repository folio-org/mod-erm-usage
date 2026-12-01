package org.folio.rest.util;

import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.sqlclient.RowStream;

/**
 * Merges the rows of a {@link RowStream} into a single report.
 *
 * <p>The stream is always read to its end, also after a row failed. RMB releases the stream's
 * database connection only when the stream ends or reports an error; {@link RowStream#close()} does
 * neither, so closing the stream early would leak the connection.
 */
final class RowStreamMerger {

  static final String MERGED_REPORT_IS_NULL = "Merged report is null";

  private RowStreamMerger() {}

  /**
   * Maps every row of {@code rowStream} to a report, which may be {@code null}, and merges the
   * reports in stream order.
   *
   * <p>The returned future
   *
   * <ul>
   *   <li>completes with the merged report when the stream ends,
   *   <li>fails with {@value #MERGED_REPORT_IS_NULL} if the stream ends and no row mapped to a
   *       non-null report,
   *   <li>fails with the first mapping or merge error; the remaining rows are read but not
   *       processed, or
   *   <li>fails with the stream error.
   * </ul>
   */
  static <R, T> Future<T> merge(
      Context vertxContext,
      RowStream<R> rowStream,
      ThrowingFunction<R, T> mapper,
      ThrowingBinaryOperator<T> merger) {
    Promise<T> promise = Promise.promise();
    Accumulator<T> accumulator = new Accumulator<>();

    rowStream
        .endHandler(
            v -> {
              if (accumulator.merged == null) {
                promise.tryFail(MERGED_REPORT_IS_NULL);
              } else {
                promise.tryComplete(accumulator.merged);
              }
            })
        .exceptionHandler(promise::tryFail)
        .handler(
            row -> {
              if (promise.future().isComplete()) {
                return;
              }
              rowStream.pause();
              vertxContext
                  .executeBlocking(
                      () -> {
                        T next = mapper.apply(row);
                        accumulator.merged =
                            accumulator.merged == null
                                ? next
                                : merger.apply(accumulator.merged, next);
                        return null;
                      })
                  .onSuccess(v -> rowStream.resume())
                  .onFailure(
                      t -> {
                        promise.tryFail(t);
                        rowStream.resume();
                      });
            });

    return promise.future();
  }

  private static final class Accumulator<T> {
    private T merged;
  }
}
