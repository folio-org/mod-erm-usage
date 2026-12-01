package org.folio.rest.util;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.vertx.core.json.Json;
import java.io.StringWriter;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import org.niso.schemas.counter.Report;
import org.olf.erm.usage.counter41.Counter4Utils;
import org.olf.erm.usage.counter50.Counter5Utils;
import org.olf.erm.usage.counter50.converter.Converter;
import org.olf.erm.usage.counter50.converter.ReportConverter;
import org.olf.erm.usage.counter51.Counter51Utils;
import org.olf.erm.usage.counter51.ReportType;

/**
 * The release-specific steps of the COUNTER report export, typed by the report type of the release
 * library.
 *
 * @param parser parses the {@code report} field of a {@code CounterReport}; may return {@code null}
 * @param viewConverter returns the conversion applied to each report before merging, for the
 *     requested report name; throws {@link IllegalArgumentException} if the release cannot resolve
 *     the name
 * @param csvWriter writes a report as CSV; may return {@code null}
 * @param stamped whether the CSV gets {@code Created} and {@code Created_By} stamped
 */
record ReportExportRelease<T>(
    ReportReleaseVersion version,
    ThrowingFunction<Object, T> parser,
    Function<String, UnaryOperator<T>> viewConverter,
    ThrowingBinaryOperator<T> merger,
    ThrowingFunction<T, String> csvWriter,
    boolean stamped) {

  private static final List<String> R5_SUPPORTED_VIEWS =
      List.of("DR_D1", "TR_B1", "TR_B3", "TR_J1", "TR_J3", "TR_J4");

  static final ReportExportRelease<Report> R4 =
      new ReportExportRelease<>(
          ReportReleaseVersion.R4,
          reportData -> Counter4Utils.fromJSON(Json.encode(reportData)),
          reportName -> UnaryOperator.identity(),
          Counter4Utils::merge,
          Counter4Utils::toCSV,
          false);

  static final ReportExportRelease<Object> R5 =
      new ReportExportRelease<>(
          ReportReleaseVersion.R5,
          reportData -> Counter5Utils.fromJSON(Json.encode(reportData)),
          ReportExportRelease::r5ViewConverter,
          (merged, next) -> Counter5Utils.merge(List.of(merged, next)),
          Counter5Utils::toCSV,
          true);

  static final ReportExportRelease<ObjectNode> R51 =
      new ReportExportRelease<>(
          ReportReleaseVersion.R51,
          reportData -> Counter51Utils.getDefaultObjectMapper().valueToTree(reportData),
          ReportExportRelease::r51ViewConverter,
          (merged, next) -> Counter51Utils.mergeReports(List.of(merged, next)),
          report -> {
            StringWriter stringWriter = new StringWriter();
            Counter51Utils.writeReportAsCsv(report, stringWriter);
            return stringWriter.toString();
          },
          true);

  private static final List<ReportExportRelease<?>> ALL = List.of(R4, R5, R51);

  static Optional<ReportExportRelease<?>> fromVersion(String version) {
    return ALL.stream()
        .filter(release -> release.version().getVersion().equals(version))
        .findFirst();
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private static UnaryOperator<Object> r5ViewConverter(String reportName) {
    if (!R5_SUPPORTED_VIEWS.contains(reportName.toUpperCase())) {
      return UnaryOperator.identity();
    }
    return report -> {
      Converter converter = ReportConverter.create(reportName);
      return converter.convert(report);
    };
  }

  private static UnaryOperator<ObjectNode> r51ViewConverter(String reportName) {
    ReportType reportType = ReportType.valueOf(reportName);
    if (!reportType.isStandardView()) {
      return UnaryOperator.identity();
    }
    return report -> Counter51Utils.convertReport(report, reportType);
  }
}
