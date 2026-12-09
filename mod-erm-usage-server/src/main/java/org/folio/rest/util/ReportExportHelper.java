package org.folio.rest.util;

import static io.vertx.core.Future.succeededFuture;

import com.google.common.io.ByteStreams;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.json.Json;
import io.vertx.sqlclient.Row;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import javax.ws.rs.core.Response;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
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

  private static final Logger log = LogManager.getLogger();

  public static final String CREATED_BY_SUFFIX = "via FOLIO eUsage app";
  public static final String UNSUPPORTED_FORMAT_MSG = "Requested format \"%s\" is not supported.";
  public static final String NO_REPORT_DATA = "Entity does not contain report data";
  public static final String NO_CSV_MAPPER_AVAILABLE = "No csv mapper available";
  public static final String UNSUPPORTED_COUNTER_VERSION_MSG =
      "Requested counter version \"%s\" is not supported.";
  private static final String UNREADABLE_REPORT_MSG = "Report for month %s cannot be read: %s";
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
   * Creates the export response for a single stored report: 400 for an unsupported format, 404 if
   * the report was not found, 422 if it has no report data, 500 for an unknown release or if no CSV
   * can be written.
   *
   * @param counterReport the stored report, {@code null} if it was not found
   * @return a future holding the response; it never fails
   */
  public static Future<Response> createExportResponse(
      Context vertxContext, CounterReport counterReport, String format) {
    return vertxContext
        .executeBlocking(() -> createExportResponseBlocking(counterReport, format))
        .recover(t -> succeededFuture(BY_ID.serverError().apply(t.getMessage())));
  }

  private static Response createExportResponseBlocking(CounterReport counterReport, String format) {
    if (!SUPPORTED_FORMATS.contains(format)) {
      return GetCounterReportsExportByIdResponse.respond400WithTextPlain(
          String.format(UNSUPPORTED_FORMAT_MSG, format));
    }

    if (counterReport == null) {
      return GetCounterReportsExportByIdResponse.respond404();
    }

    if (counterReport.getReport() == null) {
      return GetCounterReportsExportByIdResponse.respond422WithTextPlain(NO_REPORT_DATA);
    }

    Optional<ReportExportRelease<?>> release =
        ReportExportRelease.fromVersion(counterReport.getRelease());
    if (release.isEmpty()) {
      return BY_ID.serverError().apply(NO_CSV_MAPPER_AVAILABLE);
    }
    return exportById(release.get(), counterReport.getReport(), format);
  }

  private static <T> Response exportById(
      ReportExportRelease<T> release, Object reportData, String format) {
    String csv;
    try {
      csv = writeCsv(release, release.parser().apply(reportData));
    } catch (RuntimeException e) {
      return BY_ID.serverError().apply(e.getMessage());
    }
    return toResponse(csv, format, BY_ID);
  }

  /**
   * Creates the export response for the monthly reports of a provider, merged into one report and
   * optionally converted into a Standard View.
   *
   * <p>The format, the release, and the report name are validated before {@code reportRows} is run,
   * so an invalid request does not query the database.
   *
   * <p>Answers 400 for an unsupported format or release, and 500 if no export can be created, for
   * example because a monthly report cannot be read.
   *
   * @param reportName a Master Report or a Standard View; COUNTER 4 ignores it
   * @return a future holding the response; it never fails
   */
  public static Future<Response> createExportMultipleMonthsResponse(
      Context vertxContext,
      String reportName,
      String version,
      String format,
      RowStreamQuery reportRows) {
    if (!SUPPORTED_FORMATS.contains(format)) {
      return succeededFuture(
          GetCounterReportsExportProviderReportVersionFromToByIdAndNameAndAversionAndBeginAndEndResponse
              .respond400WithTextPlain(String.format(UNSUPPORTED_FORMAT_MSG, format)));
    }

    Optional<ReportExportRelease<?>> release = ReportExportRelease.fromVersion(version);
    if (release.isEmpty()) {
      return succeededFuture(
          GetCounterReportsExportProviderReportVersionFromToByIdAndNameAndAversionAndBeginAndEndResponse
              .respond400WithTextPlain(String.format(UNSUPPORTED_COUNTER_VERSION_MSG, version)));
    }
    return exportByProvider(release.get(), vertxContext, reportName, format, reportRows);
  }

  private static <T> Future<Response> exportByProvider(
      ReportExportRelease<T> release,
      Context vertxContext,
      String reportName,
      String format,
      RowStreamQuery reportRows) {
    UnaryOperator<T> viewConverter;
    try {
      viewConverter = release.viewConverterFor().apply(reportName);
    } catch (RuntimeException e) {
      return succeededFuture(BY_PROVIDER.serverError().apply(e.getMessage()));
    }

    return reportRows
        .consume(
            rowStream ->
                RowStreamMerger.merge(
                    vertxContext,
                    rowStream,
                    row -> viewConverter.apply(parseReport(release, toCounterReport(row))),
                    release.mergeReports()))
        .compose(
            mergedReport ->
                vertxContext.executeBlocking(
                    () -> toResponse(writeCsv(release, mergedReport), format, BY_PROVIDER)))
        .recover(t -> succeededFuture(BY_PROVIDER.serverError().apply(t.getMessage())));
  }

  private static CounterReport toCounterReport(Row row) {
    return row.getJsonObject(0).mapTo(CounterReport.class);
  }

  private static <T> T parseReport(ReportExportRelease<T> release, CounterReport counterReport) {
    try {
      return release.parser().apply(counterReport.getReport());
    } catch (RuntimeException e) {
      String message =
          String.format(UNREADABLE_REPORT_MSG, counterReport.getYearMonth(), e.getMessage());
      log.error("{}, report id: {}", message, counterReport.getId(), e);
      throw new IllegalStateException(message, e);
    }
  }

  private static <T> String writeCsv(ReportExportRelease<T> release, T report) {
    String csv = release.csvWriter().apply(report);
    return release.overwritesCreatedHeaders() ? replaceCreated(replaceCreatedBy(csv)) : csv;
  }

  private static Response toResponse(String csv, String format, ExportResponses responses) {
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

  private record ExportResponses(
      Function<Object, Response> csv,
      Function<Object, Response> xlsx,
      Function<Object, Response> serverError) {}
}
