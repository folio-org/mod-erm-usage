package org.folio.rest.util;

import static org.folio.rest.util.ReportExportHelper.SUPPORTED_VIEWS;
import static org.folio.rest.util.ReportExportHelper.replaceCreated;
import static org.folio.rest.util.ReportExportHelper.replaceCreatedBy;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.vertx.core.json.Json;
import java.io.IOException;
import java.io.StringWriter;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.function.UnaryOperator;
import org.niso.schemas.counter.Report;
import org.olf.erm.usage.counter41.Counter4Utils;
import org.olf.erm.usage.counter50.Counter5Utils;
import org.olf.erm.usage.counter50.Counter5Utils.Counter5UtilsException;
import org.olf.erm.usage.counter50.converter.Converter;
import org.olf.erm.usage.counter50.converter.ReportConverter;
import org.olf.erm.usage.counter51.Counter51Utils;
import org.olf.erm.usage.counter51.ReportType;

/**
 * Release-specific steps of the COUNTER report export: parsing stored report data, converting it
 * into a Standard View, merging reports, and writing them as CSV.
 *
 * <p>Reports are passed around as {@code Object}, the type the COUNTER 5 libraries use.
 */
public enum ReportExportRelease {
  R4(ReportReleaseVersion.R4, false) {
    @Override
    Object parse(Object reportData) {
      return Counter4Utils.fromJSON(Json.encode(reportData));
    }

    @Override
    UnaryOperator<Object> viewConverter(String reportName) {
      return UnaryOperator.identity();
    }

    @Override
    Object merge(Object merged, Object next) throws Exception {
      return Counter4Utils.merge((Report) merged, (Report) next);
    }

    @Override
    String writeCsv(Object report) {
      return Counter4Utils.toCSV((Report) report);
    }
  },

  R5(ReportReleaseVersion.R5, true) {
    @Override
    Object parse(Object reportData) throws Counter5UtilsException {
      return Counter5Utils.fromJSON(Json.encode(reportData));
    }

    @Override
    @SuppressWarnings({"rawtypes", "unchecked"})
    UnaryOperator<Object> viewConverter(String reportName) {
      if (!SUPPORTED_VIEWS.contains(reportName.toUpperCase())) {
        return UnaryOperator.identity();
      }
      // a new converter per report, as before
      return report -> {
        Converter converter = ReportConverter.create(reportName);
        return converter.convert(report);
      };
    }

    @Override
    Object merge(Object merged, Object next) throws Exception {
      return Counter5Utils.merge(List.of(merged, next));
    }

    @Override
    String writeCsv(Object report) {
      return Counter5Utils.toCSV(report);
    }

    @Override
    String storedReportToCsv(Object reportData) throws IOException {
      Object report;
      try {
        report = parse(reportData);
      } catch (Counter5UtilsException e) {
        throw new ReportParseException(e);
      }
      return report == null ? null : toCsv(report);
    }
  },

  R51(ReportReleaseVersion.R51, true) {
    @Override
    Object parse(Object reportData) {
      return Counter51Utils.getDefaultObjectMapper().valueToTree(reportData);
    }

    @Override
    UnaryOperator<Object> viewConverter(String reportName) {
      ReportType reportType = ReportType.valueOf(reportName);
      if (!reportType.isStandardView()) {
        return UnaryOperator.identity();
      }
      return report -> Counter51Utils.convertReport((ObjectNode) report, reportType);
    }

    @Override
    @SuppressWarnings("unchecked")
    Object merge(Object merged, Object next) {
      return Counter51Utils.mergeReports(List.of((ObjectNode) merged, (ObjectNode) next));
    }

    @Override
    String writeCsv(Object report) throws IOException {
      StringWriter stringWriter = new StringWriter();
      // report is statically typed Object, which selects writeReportAsCsv(Object, Appendable)
      Counter51Utils.writeReportAsCsv(report, stringWriter);
      return stringWriter.toString();
    }

    @Override
    String storedReportToCsv(Object reportData) throws IOException {
      return toCsv(reportData);
    }
  };

  private final ReportReleaseVersion releaseVersion;
  private final boolean stamped;

  ReportExportRelease(ReportReleaseVersion releaseVersion, boolean stamped) {
    this.releaseVersion = releaseVersion;
    this.stamped = stamped;
  }

  /**
   * Returns the export release for a COUNTER release string such as {@code "5.1"}.
   *
   * @param version the release string
   * @return the matching release, or an empty {@code Optional} if the release is not supported
   */
  public static Optional<ReportExportRelease> fromVersion(String version) {
    return Arrays.stream(values())
        .filter(release -> release.releaseVersion.getVersion().equals(version))
        .findFirst();
  }

  /**
   * Parses stored report data into the type of the release library.
   *
   * @param reportData the {@code report} field of a {@code CounterReport}
   * @return the parsed report, or {@code null} if the library returns {@code null}
   */
  abstract Object parse(Object reportData) throws Exception;

  /**
   * Returns the conversion applied to each report before merging, for the requested report name.
   *
   * @param reportName the requested report name, a Master Report or a Standard View
   * @return the conversion, the identity if no conversion applies
   * @throws IllegalArgumentException if the release cannot resolve the report name
   */
  abstract UnaryOperator<Object> viewConverter(String reportName);

  /** Merges two reports with the release library. */
  abstract Object merge(Object merged, Object next) throws Exception;

  /** Writes a report as CSV with the release library. */
  abstract String writeCsv(Object report) throws IOException;

  /**
   * Writes a report as CSV and, for COUNTER 5 and later, stamps {@code Created} and {@code
   * Created_By}.
   */
  String toCsv(Object report) throws IOException {
    String csv = writeCsv(report);
    return stamped ? replaceCreated(replaceCreatedBy(csv)) : csv;
  }

  /**
   * Writes a single stored report as CSV, used by the export of one report by id.
   *
   * @param reportData the {@code report} field of a {@code CounterReport}
   * @return the CSV, or {@code null} if the report could not be parsed
   */
  String storedReportToCsv(Object reportData) throws Exception {
    Object report = parse(reportData);
    return report == null ? null : toCsv(report);
  }

  /**
   * Wraps a parse failure of the export by id. Its message is the cause's {@code toString()}, which
   * becomes the response body.
   */
  static final class ReportParseException extends RuntimeException {

    ReportParseException(Throwable cause) {
      super(cause);
    }
  }
}
