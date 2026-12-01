package org.folio.rest.util;

import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.sqlclient.RowStream;

/**
 * Merges the rows of a {@link RowStream} into a single report.
 *
 * <p>Each row is mapped and merged on a worker thread with an ordered {@code executeBlocking}, so
 * rows are processed one after another. The stream is paused while a row is processed and resumed
 * afterwards.
 *
 * <p>The stream is always read to its end, also after a row failed. RMB releases the stream's
 * database connection only when the stream ends or reports an error; {@link RowStream#close()} does
 * neither, so closing the stream early would leak the connection.
 */
public final class RowStreamMerger {

  static final String MERGED_REPORT_IS_NULL = "Merged report is null";

  private RowStreamMerger() {}

  /**
   * Maps every row of {@code rowStream} to a report and merges the reports in stream order.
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
   *
   * @param vertxContext context used to run the blocking mapping and merging
   * @param rowStream stream of rows to merge
   * @param mapper maps a row to a report, may return {@code null}
   * @param merger merges the reports merged so far with the next report
   * @return a future holding the merged report
   */
  public static <R, T> Future<T> merge(
      Context vertxContext,
      RowStream<R> rowStream,
      ThrowingFunction<R, T> mapper,
      ThrowingBinaryOperator<T> merger) {
    Promise<T> promise = Promise.promise();
    Accumulator<T> accumulator = new Accumulator<>();

    rowStream
        .handler(
            row -> {
              if (promise.future().isComplete()) {
                return; // a row failed; drain the rest so that the stream ends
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
                        // drain instead of close(), so RMB releases the connection
                        rowStream.resume();
                      });
            })
        .endHandler(
            v -> {
              if (accumulator.merged == null) {
                promise.tryFail(MERGED_REPORT_IS_NULL);
              } else {
                promise.tryComplete(accumulator.merged);
              }
            })
        .exceptionHandler(promise::tryFail);

    return promise.future();
  }

  /** A function that may throw a checked exception. */
  @FunctionalInterface
  public interface ThrowingFunction<T, R> {
    R apply(T t) throws Exception;
  }

  /** A binary operator that may throw a checked exception. */
  @FunctionalInterface
  public interface ThrowingBinaryOperator<T> {
    T apply(T left, T right) throws Exception;
  }

  private static final class Accumulator<T> {
    private T merged;
  }
}
