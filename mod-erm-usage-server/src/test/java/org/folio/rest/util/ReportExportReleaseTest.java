package org.folio.rest.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import java.util.stream.Stream;
import org.folio.rest.util.ReportExportRelease.ReportExportException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.niso.schemas.counter.Report;

class ReportExportReleaseTest {

  static Stream<Arguments> testFromVersion() {
    return Stream.of(
        Arguments.of("4", ReportExportRelease.R4),
        Arguments.of("5", ReportExportRelease.R5),
        Arguments.of("5.1", ReportExportRelease.R51));
  }

  @ParameterizedTest
  @MethodSource
  void testFromVersion(String version, ReportExportRelease<?> expected) {
    assertThat(ReportExportRelease.fromVersion(version)).containsSame(expected);
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"3", "5.0", "51", ""})
  void testFromVersionWithUnsupportedVersion(String version) {
    assertThat(ReportExportRelease.fromVersion(version)).isEmpty();
  }

  @Test
  void testThatR4ReportWithUnknownFieldFailsToParse() {
    Object reportData = Map.of("abc", "123");
    var parser = ReportExportRelease.R4.parser();
    assertThatThrownBy(() -> parser.apply(reportData))
        .isInstanceOf(ReportExportException.class)
        .hasMessage(
            "Cannot read COUNTER 4 report: Unrecognized field \"abc\" (class"
                + " org.niso.schemas.counter.Report), not marked as ignorable (7 known properties:"
                + " \"vendor\", \"id\", \"customer\", \"created\", \"name\", \"version\","
                + " \"title\")\n"
                + " at [Source: REDACTED (`StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION` disabled);"
                + " line: 1, column: 9] (through reference chain: "
                + "org.niso.schemas.counter.Report[\"abc\"])");
  }

  @Test
  void testThatR4ReportWithoutVersionAndTitleFailsToWriteCsv() {
    var csvWriter = ReportExportRelease.R4.csvWriter();
    Report report = new Report();
    assertThatThrownBy(() -> csvWriter.apply(report))
        .isInstanceOf(ReportExportException.class)
        .hasMessage("Report missing report version and/or title");
  }

  @Test
  void testThatR5ReportOfUnknownTypeFailsToParse() {
    Object reportData = Map.of("Report_Header", Map.of("Report_ID", "XYZ"));
    var parser = ReportExportRelease.R5.parser();
    assertThatThrownBy(() -> parser.apply(reportData))
        .isInstanceOf(ReportExportException.class)
        .hasMessage("Error converting report. Unknown report type: XYZ");
  }
}
