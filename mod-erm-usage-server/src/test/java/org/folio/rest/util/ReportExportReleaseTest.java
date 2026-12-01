package org.folio.rest.util;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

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
    assertThat(ReportExportRelease.fromVersion(version)).isEqualTo(Optional.empty());
  }

  @Test
  void testThatR5ReportOfUnknownTypeParsesToNull() throws Exception {
    Object reportData = Map.of("Report_Header", Map.of("Report_ID", "XYZ"));
    assertThat(ReportExportRelease.R5.parser().apply(reportData)).isNull();
  }
}
