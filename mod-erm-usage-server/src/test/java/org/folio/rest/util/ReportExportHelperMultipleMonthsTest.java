package org.folio.rest.util;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.rest.util.ReportExportHelper.createExportMultipleMonthsResponse;

import com.google.common.io.Resources;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.unit.Async;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.RunTestOnContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowStream;
import io.vertx.sqlclient.Tuple;
import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.function.Function;
import java.util.stream.Stream;
import javax.ws.rs.core.Response;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;

@RunWith(VertxUnitRunner.class)
public class ReportExportHelperMultipleMonthsTest {

  private static final String SAMPLE_DATA = "sample-data/counter-reports/";
  private static final JsonObject INVALID_REPORT = new JsonObject().put("abc", "123");
  private static final String UNKNOWN_REPORT_TYPE_IN_2022_02 =
      "Report for month 2022-02 cannot be read: Error converting report. Unknown report type: XYZ";

  @Rule public RunTestOnContext rule = new RunTestOnContext();

  @Test
  public void testCounter4ReportsAreMerged(TestContext context) {
    RowStreamStub rowStream =
        rowStream(
            "d5-d32-R4-JR1-2019-01.json",
            "d5-d32-R4-JR1-2019-02.json",
            "d5-d32-R4-JR1-2019-03.json");

    exportCsv(rowStream, "JR1", "4")
        .onComplete(
            context.asyncAssertSuccess(
                csv ->
                    assertThat(csv)
                        .contains(
                            "International Journal of Internet of Things and Cyber-Assurance",
                            "Progress in Industrial Ecology, an International Journal",
                            "International Journal of Comparative Management")));
  }

  @Test
  public void testCounter4ReportsIgnoreTheReportName(TestContext context) {
    String month = "d5-d32-R4-JR1-2019-01.json";

    exportCsv(rowStream(month), "JR1", "4")
        .compose(
            masterCsv ->
                exportCsv(rowStream(month), "TR_J1", "4").map(csv -> List.of(masterCsv, csv)))
        .onComplete(
            context.asyncAssertSuccess(csvs -> assertThat(csvs.get(1)).isEqualTo(csvs.get(0))));
  }

  @Test
  public void testCounter5ReportsAreMerged(TestContext context) {
    exportCsv(counter5RowStream(), "TR", "5")
        .onComplete(
            context.asyncAssertSuccess(
                csv ->
                    assertMergedFirstQuarter2022(
                        csv,
                        "TR",
                        "Journal 11,Publisher 111,,PPDelta,,ppdelta:11,,2042-5163,2042-5139,,"
                            + "Journal,Article,2022,OA_Gold,Regular,Total_Item_Investigations,"
                            + "15,6,5,4")));
  }

  @Test
  public void testCounter5ReportsKeepHeaderOfFirstRow(TestContext context) {
    JsonObject laterMonth = jsonb("63-d71-R5-TR-2022-02.json");
    laterMonth
        .getJsonObject("report")
        .getJsonObject("Report_Header")
        .put("Institution_Name", "Other Institution");
    RowStreamStub rowStream =
        new RowStreamStub(List.of(row("63-d71-R5-TR-2022-01.json"), new JsonbRow(laterMonth)));

    exportCsv(rowStream, "TR", "5")
        .onComplete(
            context.asyncAssertSuccess(
                csv -> assertThat(csv.lines()).contains("Institution_Name,Client Demo Site")));
  }

  @Test
  public void testCounter5ReportsAreConvertedToStandardView(TestContext context) {
    exportCsv(counter5RowStream(), "TR_J1", "5")
        .onComplete(
            context.asyncAssertSuccess(
                csv -> {
                  assertMergedFirstQuarter2022(
                      csv,
                      "TR_J1",
                      "Journal 10,Publisher 111,,PPDelta,,ppdelta:10,2042-5813,2042-5872,,"
                          + "Total_Item_Requests,25,6,9,10");
                  assertThat(csv).doesNotContain("Book 1715");
                }));
  }

  @Test
  public void testCounter51ReportsAreMerged(TestContext context) {
    exportCsv(counter51RowStream(), "TR", "5.1")
        .onComplete(
            context.asyncAssertSuccess(
                csv ->
                    assertMergedFirstQuarter2022(
                        csv,
                        "TR",
                        "Title 3,Sample Publisher,ISNI:4321432143214321,Platform 1,"
                            + "10.9999/xxxxt03,P1:T03,,,1234-4321,https://doi.org/10.9999/xxxxt03,"
                            + "Journal,2022,Controlled,Regular,Limit_Exceeded,220,87,88,45")));
  }

  @Test
  public void testCounter51ReportsAreConvertedToStandardView(TestContext context) {
    exportCsv(counter51RowStream(), "TR_J3", "5.1")
        .onComplete(
            context.asyncAssertSuccess(
                csv ->
                    assertMergedFirstQuarter2022(
                        csv,
                        "TR_J3",
                        "Title 3,Sample Publisher,ISNI:4321432143214321,Platform 1,"
                            + "10.9999/xxxxt03,P1:T03,,1234-4321,https://doi.org/10.9999/xxxxt03,"
                            + "Open,Total_Item_Investigations,6597,1565,2537,2495")));
  }

  @Test
  public void testCounter5StandardViewNameIsMatchedCaseInsensitively(TestContext context) {
    exportCsv(counter5RowStream(), "tr_j1", "5")
        .onComplete(
            context.asyncAssertSuccess(csv -> assertThat(csv.lines()).contains("Report_ID,TR_J1")));
  }

  @Test
  public void testCounter5UnsupportedReportNameIsNotConverted(TestContext context) {
    exportCsv(counter5RowStream(), "XYZ", "5")
        .onComplete(
            context.asyncAssertSuccess(csv -> assertThat(csv.lines()).contains("Report_ID,TR")));
  }

  @Test
  public void testUnreadableCounter4MonthFailsAtEveryPosition(TestContext context) {
    Row unreadable = row("2019-02", new JsonObject().put("customer", "abc"));
    List<Row> readable =
        List.of(row("d5-d32-R4-JR1-2019-01.json"), row("d5-d32-R4-JR1-2019-03.json"));

    assertFailsAtEveryPosition(
            unreadable,
            readable,
            "JR1",
            "4",
            "Report for month 2019-02 cannot be read: Cannot read COUNTER 4 report: Cannot"
                + " deserialize value of type"
                + " `java.util.ArrayList<org.niso.schemas.counter.Report$Customer>` from String"
                + " value (token `JsonToken.VALUE_STRING`)\n"
                + " at [Source: REDACTED (`StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION` disabled);"
                + " line: 1, column: 13] (through reference chain:"
                + " org.niso.schemas.counter.Report[\"customer\"])")
        .onComplete(context.asyncAssertSuccess());
  }

  @Test
  public void testUnreadableCounter5MonthFailsAtEveryPosition(TestContext context) {
    assertFailsAtEveryPosition(
            unreadableCounter5Month("2022-02"),
            List.of(row("63-d71-R5-TR-2022-01.json"), row("63-d71-R5-TR-2022-03.json")),
            "TR",
            "5",
            UNKNOWN_REPORT_TYPE_IN_2022_02)
        .onComplete(context.asyncAssertSuccess());
  }

  @Test
  public void testUnreadableCounter5MonthFailsAsStandardView(TestContext context) {
    assertFailsAtEveryPosition(
            unreadableCounter5Month("2022-02"),
            List.of(row("63-d71-R5-TR-2022-01.json"), row("63-d71-R5-TR-2022-03.json")),
            "TR_J1",
            "5",
            UNKNOWN_REPORT_TYPE_IN_2022_02)
        .onComplete(context.asyncAssertSuccess());
  }

  @Test
  public void testAllUnreadableMonthsNameTheFirstMonthRead(TestContext context) {
    Row firstRead = unreadableCounter5Month("2022-02");
    Row secondRead = unreadableCounter5Month("2022-01");

    assertFailsInAllFormats(
            List.of(firstRead, secondRead), "TR", "5", UNKNOWN_REPORT_TYPE_IN_2022_02)
        .onComplete(context.asyncAssertSuccess());
  }

  @Test
  public void testCounter4ReportWithoutVersionAndTitleFails(TestContext context) {
    assertFailsInAllFormats(
            List.of(row("2019-01", new JsonObject())),
            "JR1",
            "4",
            "Report missing report version and/or title")
        .onComplete(context.asyncAssertSuccess());
  }

  @Test
  public void testCounter4ReportThatCannotBeConvertedFails(TestContext context) {
    List<Row> rows =
        Stream.of("d5-d32-R4-JR1-2019-01.json", "d5-d32-R4-JR1-2019-02.json")
            .map(ReportExportHelperMultipleMonthsTest::counter4RowWithoutReportItems)
            .toList();

    assertFailsInAllFormats(
            rows,
            "JR1",
            "4",
            "Cannot convert COUNTER 4 report to CSV: no reporting period, the report has no "
                + "report items with usage")
        .onComplete(context.asyncAssertSuccess());
  }

  @Test
  public void testCounter5CsvFailureKeepsTheLibraryMessage(TestContext context) {
    JsonObject report =
        new JsonObject().put("Report_Header", new JsonObject().put("Report_ID", "TR"));

    assertFailsInAllFormats(
            List.of(row("2022-01", report)),
            "TR",
            "5",
            "Cannot convert COUNTER 5 report to CSV: no reporting period, Begin_Date or End_Date "
                + "missing, or Begin_Date after End_Date")
        .onComplete(context.asyncAssertSuccess());
  }

  @Test
  public void testCounter51CsvFailureKeepsTheLibraryMessage(TestContext context) {
    assertFailsInAllFormats(
            List.of(row("2022-01", INVALID_REPORT)), "TR", "5.1", "Could not find 'reportId'")
        .onComplete(context.asyncAssertSuccess());
  }

  /**
   * Characterizes a dependency bug: the library throws a {@link NullPointerException} instead of
   * naming the missing filters. Update the message when the library fixes it.
   */
  @Test
  public void testCounter5ReportWithoutReportFiltersAnswersTheLibraryMessage(TestContext context) {
    JsonObject report =
        new JsonObject()
            .put(
                "Report_Header", new JsonObject().put("Report_ID", "TR").putNull("Report_Filters"));

    assertFailsInAllFormats(
            List.of(row("2022-01", report)),
            "TR",
            "5",
            "Cannot invoke \"java.util.List.stream()\" because \"reportFilters\" is null")
        .onComplete(context.asyncAssertSuccess());
  }

  @Test
  public void testEmptyRowStreamFails(TestContext context) {
    export(new RowStreamStub(List.of()), "TR", "5", "csv")
        .onComplete(
            context.asyncAssertSuccess(
                response -> assertServerError(response, "Merged report is null")));
  }

  @Test
  public void testCounter5MonthWithoutHeaderFails(TestContext context) {
    assertFailsInAllFormats(
            List.of(row("63-d71-R5-TR-2022-01.json"), row("2022-03", INVALID_REPORT)),
            "TR",
            "5",
            "Report for month 2022-03 cannot be read: Cannot read COUNTER 5 report: "
                + "Report_Header missing")
        .onComplete(context.asyncAssertSuccess());
  }

  @Test
  public void testUnreadableMonthFailsWithoutReadingRemainingRows(TestContext context) {
    RowStreamStub rowStream =
        new RowStreamStub(
            List.of(
                row("63-d71-R5-TR-2022-01.json"),
                row("2022-03", INVALID_REPORT),
                row("63-d71-R5-TR-2022-02.json")));

    Async stoppedReading = context.async();
    export(rowStream, "TR", "5", "csv")
        .onComplete(
            context.asyncAssertSuccess(
                response -> {
                  assertServerError(
                      response,
                      "Report for month 2022-03 cannot be read: Cannot read COUNTER 5 report: "
                          + "Report_Header missing");
                  // a resume() after the failure would deliver the third row in a queued event
                  Context vertxContext = Vertx.currentContext();
                  vertxContext.runOnContext(
                      v ->
                          vertxContext.runOnContext(
                              w -> {
                                context.verify(
                                    x -> {
                                      assertThat(rowStream.paused).isTrue();
                                      assertThat(rowStream.deliveredRows).isEqualTo(2);
                                    });
                                stoppedReading.complete();
                              }));
                }));
  }

  @Test
  public void testRowStreamExceptionFails(TestContext context) {
    RuntimeException exception = new RuntimeException("stream failed");
    RowStreamStub rowStream = counter5RowStream();
    rowStream.failure = exception;

    export(rowStream, "TR", "5", "csv")
        .onComplete(
            context.asyncAssertSuccess(response -> assertServerError(response, "stream failed")));
  }

  private Future<Response> export(
      RowStream<Row> rowStream, String reportName, String version, String format) {
    RowStreamQuery query =
        new RowStreamQuery() {
          @Override
          public <T> Future<T> consume(Function<RowStream<Row>, Future<T>> consumer) {
            return consumer.apply(rowStream);
          }
        };
    return createExportMultipleMonthsResponse(
        rule.vertx().getOrCreateContext(), reportName, version, format, query);
  }

  private Future<String> exportCsv(RowStream<Row> rowStream, String reportName, String version) {
    return export(rowStream, reportName, version, "csv")
        .map(
            response -> {
              assertThat(response.getStatus()).isEqualTo(200);
              return (String) response.getEntity();
            });
  }

  private Future<?> assertFailsAtEveryPosition(
      Row failing, List<Row> others, String reportName, String version, String message) {
    List<Row> first = Stream.concat(Stream.of(failing), others.stream()).toList();
    List<Row> middle = List.of(others.get(0), failing, others.get(1));
    List<Row> last = Stream.concat(others.stream(), Stream.of(failing)).toList();
    List<Row> alone = List.of(failing);
    return Future.all(
        Stream.of(first, middle, last, alone)
            .map(rows -> assertFailsInAllFormats(rows, reportName, version, message))
            .toList());
  }

  private Future<?> assertFailsInAllFormats(
      List<Row> rows, String reportName, String version, String message) {
    return Future.all(
        Stream.of("csv", "xlsx")
            .map(
                format ->
                    export(new RowStreamStub(rows), reportName, version, format)
                        .map(
                            response -> {
                              assertServerError(response, message);
                              return response;
                            }))
            .toList());
  }

  private static void assertServerError(Response response, String message) {
    assertThat(response.getStatus()).isEqualTo(500);
    assertThat(response.getEntity()).isEqualTo(message);
  }

  private static void assertMergedFirstQuarter2022(String csv, String reportId, String row) {
    assertThat(csv.lines())
        .contains(
            "Report_ID," + reportId,
            "Reporting_Period,Begin_Date=2022-01-01; End_Date=2022-03-31",
            row);
  }

  private static Row unreadableCounter5Month(String yearMonth) {
    return row(
        yearMonth, new JsonObject().put("Report_Header", new JsonObject().put("Report_ID", "XYZ")));
  }

  private static Row counter4RowWithoutReportItems(String fileName) {
    JsonObject jsonb = jsonb(fileName);
    jsonb
        .getJsonObject("report")
        .getJsonArray("customer")
        .forEach(customer -> ((JsonObject) customer).remove("reportItems"));
    return new JsonbRow(jsonb);
  }

  private static RowStreamStub counter5RowStream() {
    return rowStream(
        "63-d71-R5-TR-2022-01.json", "63-d71-R5-TR-2022-02.json", "63-d71-R5-TR-2022-03.json");
  }

  private static RowStreamStub counter51RowStream() {
    return rowStream(
        "63-d71-R51-TR-2022-01.json", "63-d71-R51-TR-2022-02.json", "63-d71-R51-TR-2022-03.json");
  }

  private static RowStreamStub rowStream(String... fileNames) {
    return new RowStreamStub(
        Stream.of(fileNames).map(ReportExportHelperMultipleMonthsTest::row).toList());
  }

  private static Row row(String fileName) {
    return new JsonbRow(jsonb(fileName));
  }

  private static Row row(String yearMonth, JsonObject report) {
    return new JsonbRow(new JsonObject().put("yearMonth", yearMonth).put("report", report));
  }

  private static JsonObject jsonb(String fileName) {
    try {
      return new JsonObject(
          Resources.toString(Resources.getResource(SAMPLE_DATA + fileName), UTF_8));
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  private record JsonbRow(JsonObject jsonb) implements Row {

    @Override
    public String getColumnName(int pos) {
      return "jsonb";
    }

    @Override
    public int getColumnIndex(String column) {
      return 0;
    }

    @Override
    public Object getValue(int pos) {
      return jsonb;
    }

    @Override
    public Tuple addValue(Object value) {
      throw new UnsupportedOperationException();
    }

    @Override
    public int size() {
      return 1;
    }

    @Override
    public void clear() {
      throw new UnsupportedOperationException();
    }

    @Override
    public List<Class<?>> types() {
      return List.of(JsonObject.class);
    }
  }

  /**
   * Delivers its rows on the current context until it is paused, like a database row stream, then
   * ends or fails with {@link #failure}.
   */
  private static class RowStreamStub implements RowStream<Row> {

    private final Iterator<Row> rows;
    private Context context;
    private Handler<Row> handler;
    private Handler<Void> endHandler;
    private Handler<Throwable> exceptionHandler;
    private Throwable failure;
    private boolean paused;
    private int deliveredRows;

    RowStreamStub(List<Row> rows) {
      this.rows = rows.iterator();
    }

    @Override
    public RowStream<Row> handler(Handler<Row> handler) {
      this.handler = handler;
      context = Vertx.currentContext();
      context.runOnContext(v -> deliver());
      return this;
    }

    @Override
    public RowStream<Row> endHandler(Handler<Void> endHandler) {
      this.endHandler = endHandler;
      return this;
    }

    @Override
    public RowStream<Row> exceptionHandler(Handler<Throwable> exceptionHandler) {
      this.exceptionHandler = exceptionHandler;
      return this;
    }

    @Override
    public RowStream<Row> pause() {
      paused = true;
      return this;
    }

    @Override
    public RowStream<Row> resume() {
      paused = false;
      context.runOnContext(v -> deliver());
      return this;
    }

    @Override
    public RowStream<Row> fetch(long amount) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Future<Void> close() {
      return Future.succeededFuture();
    }

    private void deliver() {
      while (!paused && rows.hasNext()) {
        deliveredRows++;
        handler.handle(rows.next());
      }
      if (paused) {
        return;
      }
      if (failure == null) {
        endHandler.handle(null);
      } else {
        exceptionHandler.handle(failure);
      }
    }
  }
}
