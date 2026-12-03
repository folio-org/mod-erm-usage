package org.folio.rest.util;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.folio.rest.util.ClockProvider.FIXED_CLOCK_STRING;
import static org.folio.rest.util.ReportExportHelper.CREATED_BY_SUFFIX;
import static org.folio.rest.util.ReportExportHelper.NO_CSV_MAPPER_AVAILABLE;
import static org.folio.rest.util.ReportExportHelper.UNSUPPORTED_COUNTER_VERSION_MSG;
import static org.folio.rest.util.ReportExportHelper.UNSUPPORTED_FORMAT_MSG;
import static org.folio.rest.util.ReportExportHelper.createDownloadResponseByReportVersion;
import static org.folio.rest.util.ReportExportHelper.createExportMultipleMonthsResponse;
import static org.folio.rest.util.ReportExportHelper.createExportResponse;
import static org.folio.rest.util.ReportExportHelper.replaceCreated;
import static org.folio.rest.util.ReportExportHelper.replaceCreatedBy;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.json.Json;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowStream;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import org.folio.rest.jaxrs.model.CounterReport;
import org.folio.rest.jaxrs.model.Report;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.olf.erm.usage.counter41.Counter4Utils;
import org.olf.erm.usage.counter50.Counter5Utils;

public class ReportExportHelperTest {

  private static Vertx vertx;

  @BeforeClass
  public static void beforeClass() {
    vertx = Vertx.vertx();
  }

  @AfterClass
  public static void afterClass() throws Exception {
    ClockProvider.resetClock();
    vertx.close().toCompletionStage().toCompletableFuture().get(5, SECONDS);
  }

  @Test
  public void testReplaceCreatedBy() {
    assertThat(replaceCreatedBy("Created_By,Provider"))
        .isEqualTo("Created_By,Provider " + CREATED_BY_SUFFIX);
    assertThat(replaceCreatedBy("\n\nCreated_By,Provider\n"))
        .isEqualTo("\n\nCreated_By,Provider " + CREATED_BY_SUFFIX + "\n");
    assertThat(replaceCreatedBy("Created_By,Provider " + CREATED_BY_SUFFIX))
        .isEqualTo("Created_By,Provider " + CREATED_BY_SUFFIX);
    assertThat(replaceCreatedBy("Created_By,\"Provider, named abc\""))
        .isEqualTo("Created_By,\"Provider, named abc " + CREATED_BY_SUFFIX + "\"");
    assertThat(replaceCreatedBy("Created_By,\"Provider, named abc " + CREATED_BY_SUFFIX + "\""))
        .isEqualTo("Created_By,\"Provider, named abc " + CREATED_BY_SUFFIX + "\"");
    assertThat(replaceCreatedBy("Created_By,\"\"Provider, named abc\"\""))
        .isEqualTo("Created_By,\"\"Provider, named abc\" " + CREATED_BY_SUFFIX + "\"");
    assertThat(replaceCreatedBy("Created_By,\"\"\"Provider, named abc\"\"\""))
        .isEqualTo("Created_By,\"\"\"Provider, named abc\"\" " + CREATED_BY_SUFFIX + "\"");
    assertThat(replaceCreatedBy("Created_By,\"Provider \"\"\""))
        .isEqualTo("Created_By,\"Provider \"\" " + CREATED_BY_SUFFIX + "\"");
    assertThat(replaceCreatedBy("Created_By,")).isEqualTo("Created_By, " + CREATED_BY_SUFFIX);
    assertThat(replaceCreatedBy("Created_by,")).isEqualTo("Created_by,");
    assertThat(replaceCreatedBy(null)).isNull();
  }

  @Test
  public void testReplaceCreated() {
    ClockProvider.setFixedClock();
    assertThat(replaceCreated("abc\nCreated,2021-01-02T14:24:34Z\nabc\n"))
        .isEqualTo("abc\nCreated," + FIXED_CLOCK_STRING + "\nabc\n");
    // only replace string if line starts with "Created,"
    assertThat(replaceCreated("abc\nabcCreated,2021-01-02T14:24:34Z\nabc\n"))
        .isEqualTo("abc\nabcCreated,2021-01-02T14:24:34Z\nabc\n");
  }

  @Test
  public void testCreateDownloadResponseByReportVersion() {
    assertThat(
            createDownloadResponseByReportVersion(
                new CounterReport().withRelease("4").withReport(new Report())))
        .satisfies(
            response -> {
              assertThat(response.getMediaType()).isEqualTo(MediaType.APPLICATION_XML_TYPE);
              assertThat(response.getEntity()).isEqualTo(Counter4Utils.toXML("{}"));
            });

    assertThat(
            createDownloadResponseByReportVersion(
                new CounterReport().withRelease("4").withReport(null)))
        .isNull();

    assertThat(
            createDownloadResponseByReportVersion(
                new CounterReport().withRelease("5").withReport(new Report())))
        .satisfies(
            response -> {
              assertThat(response.getMediaType()).isEqualTo(MediaType.APPLICATION_JSON_TYPE);
              assertThat(response.getEntity()).isEqualTo("{ }");
            });

    assertThat(
            createDownloadResponseByReportVersion(
                new CounterReport().withRelease("5").withReport(null)))
        .isNull();
  }

  @Test
  public void testThatInvalidMultipleMonthsRequestsDoNotQueryTheDatabase() {
    RowStreamQuery noQuery =
        new RowStreamQuery() {
          @Override
          public <T> Future<T> consume(Function<RowStream<Row>, Future<T>> consumer) {
            throw new AssertionError("The database must not be queried");
          }
        };

    assertResponse(
        createExportMultipleMonthsResponse(null, "TR", "5", "tsv", noQuery),
        400,
        UNSUPPORTED_FORMAT_MSG.formatted("tsv"));
    assertResponse(
        createExportMultipleMonthsResponse(null, "TR", "3", "csv", noQuery),
        400,
        UNSUPPORTED_COUNTER_VERSION_MSG.formatted("3"));
    assertResponse(
        createExportMultipleMonthsResponse(null, "XYZ", "5.1", "xlsx", noQuery),
        500,
        "No enum constant org.olf.erm.usage.counter51.ReportType.XYZ");
  }

  @Test
  public void testThatExportByIdOfR5ReportOfUnknownTypeAnswersNoCsvMapper() throws Exception {
    Report report =
        new Report().withAdditionalProperty("Report_Header", Map.of("Report_ID", "XYZ"));

    for (String format : List.of("csv", "xlsx")) {
      assertResponse(exportById("5", report, format), 500, NO_CSV_MAPPER_AVAILABLE, format);
    }
  }

  @Test
  public void testThatR5ReportWithoutHeaderByIdAnswersTheLibraryExceptionMessage()
      throws Exception {
    Report report = Json.decodeValue("{\"abc\":\"123\"}", Report.class);
    Throwable expected = catchThrowable(() -> Counter5Utils.fromJSON(Json.encode(report)));
    assertThat(expected).isNotNull();

    Response response = exportById("5", report, "csv");

    assertThat(response.getStatus()).isEqualTo(500);
    assertThat(response.getEntity()).isEqualTo(expected.getMessage());
  }

  @Test
  public void testThatExportByIdOfR4ReportWithoutCsvMapperAnswersNoCsvMapper() throws Exception {
    for (String format : List.of("csv", "xlsx")) {
      assertResponse(exportById("4", new Report(), format), 500, NO_CSV_MAPPER_AVAILABLE, format);
    }
  }

  private static Response exportById(String release, Report report, String format)
      throws Exception {
    CounterReport counterReport = new CounterReport().withRelease(release).withReport(report);
    return createExportResponse(vertx.getOrCreateContext(), counterReport, format)
        .toCompletionStage()
        .toCompletableFuture()
        .get(5, SECONDS);
  }

  private static void assertResponse(Response response, int status, String body, String format) {
    assertThat(response.getStatus()).as(format).isEqualTo(status);
    assertThat(response.getEntity()).as(format).isEqualTo(body);
  }

  private static void assertResponse(Future<Response> future, int status, String body) {
    assertThat(future.succeeded()).isTrue();
    assertThat(future.result().getStatus()).isEqualTo(status);
    assertThat(future.result().getEntity()).isEqualTo(body);
  }
}
