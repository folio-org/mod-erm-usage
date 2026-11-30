package org.folio.rest.util;

import static io.vertx.core.Future.succeededFuture;

import com.google.common.io.ByteStreams;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.json.Json;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import javax.ws.rs.core.Response;
import org.folio.rest.jaxrs.model.CounterReport;
import org.folio.rest.jaxrs.resource.CounterReports.GetCounterReportsDownloadByIdResponse;
import org.folio.rest.jaxrs.resource.CounterReports.GetCounterReportsExportByIdResponse;
import org.folio.rest.jaxrs.resource.CounterReports.GetCounterReportsExportProviderReportVersionFromToByIdAndNameAndAversionAndBeginAndEndResponse;
import org.folio.rest.persist.Criteria.Criteria;
import org.folio.rest.persist.Criteria.Criterion;
import org.folio.rest.persist.cql.CQLWrapper;
import org.folio.rest.tools.utils.BinaryOutStream;
import org.olf.erm.usage.counter.common.ExcelUtil;
import org.olf.erm.usage.counter41.Counter4Utils;

public class ReportExportHelper {

  public static final String CREATED_BY_SUFFIX = "via FOLIO eUsage app";
  public static final List<String> SUPPORTED_VIEWS = ReportExportRelease.R5_SUPPORTED_VIEWS;
  public static final String UNSUPPORTED_FORMAT_MSG = "Requested format \"%s\" is not supported.";
  public static final String NO_REPORT_DATA = "Entity does not contain report data";
  public static final String NO_CSV_MAPPER_AVAILABLE = "No csv mapper available";
  public static final String UNSUPPORTED_COUNTER_VERSION_MSG =
      "Requested counter version \"%s\" is not supported.";
  private static final List<String> SUPPORTED_FORMATS = List.of("csv", "xlsx");
  private static final String XLSX_ERR_MSG = "An error occured while creating xlsx data: %s";
  private static final ExportResponses BY_ID =
      new ExportResponses(
          GetCounterReportsExportByIdResponse::respond200WithTextCsv,
          GetCounterReportsExportByIdResponse
              ::respond200WithApplicationVndOpenxmlformatsOfficedocumentSpreadsheetmlSheet,
          GetCounterReportsExportByIdResponse::respond500WithTextPlain);
  private static final ExportResponses BY_PROVIDER =
      new ExportResponses(
          GetCounterReportsExportProviderReportVersionFromToByIdAndNameAndAversionAndBeginAndEndResponse
              ::respond200WithTextCsv,
          GetCounterReportsExportProviderReportVersionFromToByIdAndNameAndAversionAndBeginAndEndResponse
              ::respond200WithApplicationVndOpenxmlformatsOfficedocumentSpreadsheetmlSheet,
          GetCounterReportsExportProviderReportVersionFromToByIdAndNameAndAversionAndBeginAndEndResponse
              ::respond500WithTextPlain);

  private ReportExportHelper() {}

  public static CQLWrapper createGetMultipleReportsCQL(
      String providerId,
      String reportName,
      String reportVersion,
      String beginMonth,
      String endMonth) {
    // fetch the master report if a view is requested
    reportName = reportName.split("_", 2)[0];
    Criteria providerCrit =
        new Criteria()
            .addField(Constants.FIELD_NAME_PROVIDER_ID)
            .setOperation(Constants.OPERATOR_EQUALS)
            .setVal(providerId);
    Criteria reportNameCrit =
        new Criteria()
            .addField(Constants.FIELD_NAME_REPORT_NAME)
            .setOperation(Constants.OPERATOR_EQUALS)
            .setVal(reportName);
    Criteria releaseCrit =
        new Criteria()
            .addField(Constants.FIELD_NAME_RELEASE)
            .setOperation(Constants.OPERATOR_EQUALS)
            .setVal(reportVersion);
    Criteria reportCrit =
        new Criteria().addField("jsonb").setJSONB(false).setOperation("?").setVal("report");
    Criteria yearMonthBeginCrit =
        new Criteria()
            .addField(Constants.FIELD_NAME_YEAR_MONTH)
            .setOperation(">=")
            .setVal(beginMonth);
    Criteria yearMonthEndCrit =
        new Criteria()
            .addField(Constants.FIELD_NAME_YEAR_MONTH)
            .setOperation("<=")
            .setVal(endMonth);
    Criterion criterion =
        new Criterion()
            .addCriterion(providerCrit)
            .addCriterion(reportNameCrit)
            .addCriterion(releaseCrit)
            .addCriterion(reportCrit)
            .addCriterion(yearMonthBeginCrit)
            .addCriterion(yearMonthEndCrit);
    return new CQLWrapper(criterion);
  }

  public static Response createDownloadResponseByReportVersion(CounterReport report) {
    if (report.getRelease().equals("4")) {
      return Optional.ofNullable(report.getReport())
          .map(Json::encode)
          .map(Counter4Utils::toXML)
          .map(GetCounterReportsDownloadByIdResponse::respond200WithApplicationXml)
          .orElse(null);
    }
    return Optional.ofNullable(report.getReport())
        .map(Json::encodePrettily)
        .map(GetCounterReportsDownloadByIdResponse::respond200WithApplicationJson)
        .orElse(null);
  }

  public static String replaceCreatedBy(String csvReport) {
    if (csvReport == null) return null;
    return csvReport.replaceFirst(
        "(?!.*" + CREATED_BY_SUFFIX + ".*)(Created_By,)(\"?)(.*(?=\")|.*)(\"?)",
        "$1$2$3 " + CREATED_BY_SUFFIX + "$4");
  }

  public static String replaceCreated(String csvReport) {
    if (csvReport == null) return null;
    return csvReport.replaceFirst("(?m)^Created,.*$", "Created," + ClockProvider.nowFormatted());
  }

  /**
   * Creates the export response for a single stored report. CSV writing and XLSX rendering run on a
   * worker thread.
   *
   * @param vertxContext context used to run the blocking export
   * @param cr the stored report, {@code null} if it was not found
   * @param format the requested format, {@code csv} or {@code xlsx}
   * @return a future holding the response; it never fails
   */
  public static Future<Response> createExportResponse(
      Context vertxContext, CounterReport cr, String format) {
    return vertxContext
        .executeBlocking(() -> createExportResponseByFormat(cr, format))
        .recover(t -> succeededFuture(BY_ID.serverError().apply(t.getMessage())));
  }

  private static Response createExportResponseByFormat(CounterReport cr, String format) {
    if (!SUPPORTED_FORMATS.contains(format)) {
      return GetCounterReportsExportByIdResponse.respond400WithTextPlain(
          String.format(UNSUPPORTED_FORMAT_MSG, format));
    }

    if (cr == null) {
      return GetCounterReportsExportByIdResponse.respond404();
    }

    if (cr.getReport() == null) {
      return GetCounterReportsExportByIdResponse.respond422WithTextPlain(NO_REPORT_DATA);
    }

    Optional<ReportExportRelease> release = ReportExportRelease.fromVersion(cr.getRelease());
    if (release.isEmpty()) {
      return GetCounterReportsExportByIdResponse.respond500WithTextPlain(NO_CSV_MAPPER_AVAILABLE);
    }

    String csv;
    try {
      csv = stamp(release.get(), release.get().storedReportToCsv(cr.getReport()));
    } catch (Exception e) {
      return GetCounterReportsExportByIdResponse.respond500WithTextPlain(e.getMessage());
    }

    if (csv == null) {
      return GetCounterReportsExportByIdResponse.respond500WithTextPlain(NO_CSV_MAPPER_AVAILABLE);
    }
    return render(csv, format, BY_ID);
  }

  /**
   * Creates the export response for the monthly reports of a provider, merged into one report and
   * optionally converted into a Standard View.
   *
   * <p>The format, the release, and the report name are validated before {@code rowStreamSupplier}
   * is called, so an invalid request opens no {@link RowStream}.
   *
   * @param vertxContext context used to run the blocking parsing, merging, and rendering
   * @param reportName the requested report name, a Master Report or a Standard View
   * @param version the requested COUNTER release
   * @param format the requested format, {@code csv} or {@code xlsx}
   * @param rowStreamSupplier opens the stream of matching {@code counter_reports} rows
   * @return a future holding the response; it never fails
   */
  public static Future<Response> createExportMultipleMonthsResponse(
      Context vertxContext,
      String reportName,
      String version,
      String format,
      Supplier<Future<RowStream<Row>>> rowStreamSupplier) {
    if (!SUPPORTED_FORMATS.contains(format)) {
      return succeededFuture(
          GetCounterReportsExportProviderReportVersionFromToByIdAndNameAndAversionAndBeginAndEndResponse
              .respond400WithTextPlain(String.format(UNSUPPORTED_FORMAT_MSG, format)));
    }

    Optional<ReportExportRelease> optionalRelease = ReportExportRelease.fromVersion(version);
    if (optionalRelease.isEmpty()) {
      return succeededFuture(
          GetCounterReportsExportProviderReportVersionFromToByIdAndNameAndAversionAndBeginAndEndResponse
              .respond400WithTextPlain(String.format(UNSUPPORTED_COUNTER_VERSION_MSG, version)));
    }
    ReportExportRelease release = optionalRelease.get();

    UnaryOperator<Object> viewConverter;
    try {
      viewConverter = release.viewConverter(reportName);
    } catch (RuntimeException e) {
      return succeededFuture(BY_PROVIDER.serverError().apply(e.getMessage()));
    }

    return rowStreamSupplier
        .get()
        .compose(
            rowStream ->
                RowStreamMerger.merge(
                    vertxContext,
                    rowStream,
                    row -> viewConverter.apply(release.parse(toCounterReport(row).getReport())),
                    release::merge))
        .compose(
            merged ->
                vertxContext.executeBlocking(
                    () -> render(toCsv(release, merged), format, BY_PROVIDER)))
        .recover(t -> succeededFuture(BY_PROVIDER.serverError().apply(t.getMessage())));
  }

  private static CounterReport toCounterReport(Row row) {
    return row.getJsonObject(0).mapTo(CounterReport.class);
  }

  private static String toCsv(ReportExportRelease release, Object report) {
    try {
      return stamp(release, release.writeCsv(report));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Stamps {@code Created} and {@code Created_By} for releases that require it. */
  private static String stamp(ReportExportRelease release, String csv) {
    return release.isStamped() ? replaceCreated(replaceCreatedBy(csv)) : csv;
  }

  /** Renders CSV as the requested format, {@code csv} or {@code xlsx}. */
  private static Response render(String csv, String format, ExportResponses responses) {
    if (!"xlsx".equals(format)) {
      return responses.csv().apply(csv);
    }
    try {
      InputStream in = ExcelUtil.fromCSV(csv);
      BinaryOutStream bos = new BinaryOutStream();
      bos.setData(ByteStreams.toByteArray(in));
      return responses.xlsx().apply(bos);
    } catch (IOException e) {
      return responses.serverError().apply(String.format(XLSX_ERR_MSG, e.getMessage()));
    }
  }

  /** The generated response factories of one export endpoint. */
  private record ExportResponses(
      Function<Object, Response> csv,
      Function<Object, Response> xlsx,
      Function<Object, Response> serverError) {}
}
