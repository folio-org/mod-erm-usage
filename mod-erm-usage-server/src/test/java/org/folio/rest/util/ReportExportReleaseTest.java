package org.folio.rest.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.io.Resources;
import io.vertx.core.json.JsonObject;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Optional;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.olf.erm.usage.counter50.Counter5Utils;

class ReportExportReleaseTest {

  private static final String R5_TR = "/sample-data/counter-reports/63-d71-R5-TR-2022-01.json";
  private static final String R51_TR = "/sample-data/counter-reports/63-d71-R51-TR-2022-01.json";

  private static Object readReportData(String resource) throws IOException {
    String json =
        Resources.toString(
            ReportExportReleaseTest.class.getResource(resource), StandardCharsets.UTF_8);
    return new JsonObject(json).getJsonObject("report").getMap();
  }

  @ParameterizedTest
  @CsvSource({"4, R4", "5, R5", "5.1, R51"})
  void testFromVersion(String version, ReportExportRelease expected) {
    assertThat(ReportExportRelease.fromVersion(version)).contains(expected);
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"3", "5.0", "51", ""})
  void testFromVersionWithUnsupportedVersion(String version) {
    assertThat(ReportExportRelease.fromVersion(version)).isEqualTo(Optional.empty());
  }

  @Test
  void testThatR4NeverConverts() {
    Object report = new Object();
    assertThat(ReportExportRelease.R4.viewConverter("JR1").apply(report)).isSameAs(report);
    assertThat(ReportExportRelease.R4.viewConverter("TR_J1").apply(report)).isSameAs(report);
  }

  @Test
  void testThatR5MasterReportIsNotConverted() throws Exception {
    Object report = ReportExportRelease.R5.parse(readReportData(R5_TR));
    assertThat(ReportExportRelease.R5.viewConverter("TR").apply(report)).isSameAs(report);
  }

  @Test
  void testThatR5StandardViewIsConverted() throws Exception {
    Object report = ReportExportRelease.R5.parse(readReportData(R5_TR));
    UnaryOperator<Object> viewConverter = ReportExportRelease.R5.viewConverter("TR_J1");

    Object converted = viewConverter.apply(report);

    assertThat(converted).isNotSameAs(report);
    assertThat(Counter5Utils.toCSV(converted)).contains("Report_ID,TR_J1");
  }

  @Test
  void testThatR51MasterReportIsNotConverted() throws Exception {
    Object report = ReportExportRelease.R51.parse(readReportData(R51_TR));
    assertThat(ReportExportRelease.R51.viewConverter("TR").apply(report)).isSameAs(report);
  }

  @Test
  void testThatR51StandardViewIsConverted() throws Exception {
    Object report = ReportExportRelease.R51.parse(readReportData(R51_TR));
    UnaryOperator<Object> viewConverter = ReportExportRelease.R51.viewConverter("TR_J3");

    JsonNode converted = (JsonNode) viewConverter.apply(report);

    assertThat(converted.at("/Report_Header/Report_ID").asText()).isEqualTo("TR_J3");
  }

  @ParameterizedTest
  @ValueSource(strings = {"XYZ", "tr_j3"})
  void testThatInvalidR51ReportNameIsRejected(String reportName) {
    assertThatThrownBy(() -> ReportExportRelease.R51.viewConverter(reportName))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("No enum constant org.olf.erm.usage.counter51.ReportType." + reportName);
  }

  /**
   * {@code Counter5Utils.fromJSON} catches its own {@code Counter5UtilsException} and returns
   * {@code null} for an unknown report type, so the export by id answers 500 {@code No csv mapper
   * available}.
   */
  @Test
  void testThatR5StoredReportOfUnknownTypeYieldsNoCsv() throws Exception {
    Object reportData = Map.of("Report_Header", Map.of("Report_ID", "XYZ"));
    assertThat(ReportExportRelease.R5.storedReportToCsv(reportData)).isNull();
  }
}
