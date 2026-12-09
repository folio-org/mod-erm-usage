package org.folio.rest.impl3;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.rest.impl3.CounterReportExportIT.ExportFormat.CSV;
import static org.folio.rest.impl3.CounterReportExportIT.ExportFormat.XLSX;
import static org.folio.rest.util.ClockProvider.FIXED_CLOCK_STRING;
import static org.folio.rest.util.ReportExportHelper.CREATED_BY_SUFFIX;
import static org.folio.rest.util.ReportExportHelper.NO_CSV_MAPPER_AVAILABLE;
import static org.folio.rest.util.ReportExportHelper.NO_REPORT_DATA;
import static org.folio.rest.util.ReportExportHelper.UNSUPPORTED_COUNTER_VERSION_MSG;
import static org.folio.rest.util.ReportExportHelper.UNSUPPORTED_FORMAT_MSG;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.startsWith;

import com.google.common.base.CharMatcher;
import com.google.common.io.Resources;
import com.google.common.net.HttpHeaders;
import com.google.common.net.MediaType;
import io.restassured.response.Response;
import io.restassured.specification.RequestSpecification;
import io.vertx.core.json.Json;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.folio.rest.Setup;
import org.folio.rest.SetupTenant;
import org.folio.rest.TestUtils;
import org.folio.rest.jaxrs.model.CounterReport;
import org.folio.rest.jaxrs.model.Report;
import org.folio.rest.util.ClockProvider;
import org.hamcrest.Matcher;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.olf.erm.usage.counter.common.ExcelUtil;

@Setup
@SetupTenant(loadSample = true)
class CounterReportExportIT {
  static final String BASE_PATH = "/counter-reports";
  static final String PATH_EXPORT_REPORT_ID = "/export/{id}";
  static final String PATH_EXPORT_PROVIDER_ID =
      "/export/provider/{id}/report/{name}/version/{version}/from/{begin}/to/{end}";
  private static final String NON_EXISTENT_REPORT_ID = "13aa6f47-509b-4fe2-affb-c5a58cce69b4";
  private static final Report INVALID_REPORT =
      Json.decodeValue("{ \"abc\": \"123\" }", Report.class);
  private static final String EXPECTED_DIR = "/export/expected/";
  private static final String SAMPLE_DATA_DIR = "sample-data/counter-reports/";
  private static final String R4_RUN_DATE_PLACEHOLDER = "<run date>";
  private static final String MERGED_REPORT_IS_NULL = "Merged report is null";
  private static final String NO_ENUM_CONSTANT_MSG =
      "No enum constant org.olf.erm.usage.counter51.ReportType.%s";

  @BeforeAll
  static void beforeAll() {
    ClockProvider.setFixedClock();
    TestUtils.setupRestAssured(BASE_PATH, false);
  }

  @AfterAll
  static void afterAll() {
    ClockProvider.resetClock();
  }

  public static Stream<Arguments> provideTestDataAndExportFormatCombinations() {
    return Arrays.stream(TestData.values())
        .flatMap(
            testData ->
                Arrays.stream(ExportFormat.values())
                    .map(exportFormat -> Arguments.of(testData, exportFormat)));
  }

  private static List<String> getExpectedCsvStrings(
      String release, String... additionalCsvStrings) {
    ArrayList<String> strings = new ArrayList<>(Arrays.asList(additionalCsvStrings));
    if (!"4".equals(release)) {
      strings.add(CREATED_BY_SUFFIX);
      strings.add("Created," + FIXED_CLOCK_STRING);
    }
    return strings;
  }

  private static void postCounterReport(CounterReport counterReport) {
    given()
        .header(HttpHeaders.CONTENT_TYPE, MediaType.JSON_UTF_8.toString())
        .body(counterReport)
        .post()
        .then()
        .statusCode(201);
  }

  private static CounterReport createCounterReport(
      String reportId, String release, String reportName, String providerId, Report report) {
    return createCounterReport(reportId, release, reportName, providerId, report, "2020-01");
  }

  private static CounterReport createCounterReport(
      String reportId,
      String release,
      String reportName,
      String providerId,
      Report report,
      String yearMonth) {
    return new CounterReport()
        .withId(reportId)
        .withRelease(release)
        .withReportName(reportName)
        .withDownloadTime(Date.from(Instant.now()))
        .withProviderId(providerId)
        .withYearMonth(yearMonth)
        .withReport(report);
  }

  private static void postR5TrReport(String providerId, String yearMonth, Report report) {
    postCounterReport(
        createCounterReport(
            UUID.randomUUID().toString(), "5", "TR", providerId, report, yearMonth));
  }

  private static Report readSampleReport(String fileName) {
    try {
      String json =
          Resources.toString(
              Resources.getResource(SAMPLE_DATA_DIR + fileName), StandardCharsets.UTF_8);
      return Json.decodeValue(json, CounterReport.class).getReport();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static Response getExportByProviderId(TestData testData, ExportFormat exportFormat) {
    return getExportByProviderId(
        testData.providerId,
        testData.reportName,
        testData.release,
        testData.beginDate,
        testData.endDate,
        exportFormat.format);
  }

  private static Response getExportByProviderId(TestData testData, String exportFormat) {
    return getExportByProviderId(
        testData.providerId,
        testData.reportName,
        testData.release,
        testData.beginDate,
        testData.endDate,
        exportFormat);
  }

  private static Response getExportByProviderId(
      String providerId,
      String reportName,
      String version,
      String beginDate,
      String endDate,
      String exportFormat) {
    RequestSpecification requestSpecification =
        given()
            .pathParam("id", providerId)
            .pathParam("name", reportName)
            .pathParam("version", version)
            .pathParam("begin", beginDate)
            .pathParam("end", endDate);

    if (exportFormat != null) {
      requestSpecification.queryParam("format", exportFormat);
    }

    return requestSpecification.get(PATH_EXPORT_PROVIDER_ID);
  }

  private static Response getExportByReportId(String id, ExportFormat exportFormat) {
    return getExportByReportId(id, exportFormat.format);
  }

  private static Response getExportByReportId(String id, String exportFormat) {
    RequestSpecification requestSpecification = given().pathParam("id", id);

    if (exportFormat != null) {
      requestSpecification.queryParam("format", exportFormat);
    }

    return requestSpecification.get(PATH_EXPORT_REPORT_ID);
  }

  /** Normalizes line endings and drops trailing newlines. */
  private static String normalize(String csv) {
    return CharMatcher.is('\n').trimTrailingFrom(csv.replace("\r\n", "\n").replace("\r", "\n"));
  }

  /**
   * R4 CSV contains a {@code Date run} row followed by a row holding {@code LocalDate.now()}, which
   * {@link ClockProvider} does not control. Replace that row with a fixed placeholder.
   */
  private static String maskR4RunDate(String csv) {
    List<String> lines = new ArrayList<>(Arrays.asList(normalize(csv).split("\n", -1)));
    for (int i = 0; i < lines.size() - 1; i++) {
      if (lines.get(i).startsWith("Date run")) {
        lines.set(i + 1, R4_RUN_DATE_PLACEHOLDER);
      }
    }
    return String.join("\n", lines);
  }

  private static String prepareForComparison(String release, String csv) {
    return "4".equals(release) ? maskR4RunDate(csv) : normalize(csv);
  }

  private static String readExpected(String fileName) {
    String resource = EXPECTED_DIR + fileName;
    try (InputStream in = CounterReportExportIT.class.getResourceAsStream(resource)) {
      if (in == null) {
        throw new IllegalStateException("Expected output file not found: " + resource);
      }
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static void assertMatchesExpected(String release, String fileName, String actualCsv) {
    assertThat(prepareForComparison(release, actualCsv))
        .isEqualTo(prepareForComparison(release, readExpected(fileName)));
  }

  /**
   * Compares a multi-month export with its expected output file. The SQL query has no {@code ORDER
   * BY}, so the header block (up to and including the column header row) must match exactly, while
   * the item rows are compared as a sorted list.
   */
  private static void assertMatchesExpectedIgnoringItemOrder(
      String release, String fileName, String actualCsv) {
    List<String> actualLines = List.of(prepareForComparison(release, actualCsv).split("\n", -1));
    List<String> expectedLines =
        List.of(prepareForComparison(release, readExpected(fileName)).split("\n", -1));
    int headerEnd = headerBlockEnd(expectedLines);
    assertThat(actualLines).hasSameSizeAs(expectedLines);
    assertThat(actualLines.subList(0, headerEnd)).isEqualTo(expectedLines.subList(0, headerEnd));
    assertThat(sorted(actualLines.subList(headerEnd, actualLines.size())))
        .isEqualTo(sorted(expectedLines.subList(headerEnd, expectedLines.size())));
  }

  private static List<String> sorted(List<String> lines) {
    return lines.stream().sorted().toList();
  }

  private static int headerBlockEnd(List<String> lines) {
    for (int i = 0; i < lines.size(); i++) {
      if (lines.get(i).startsWith("Journal,") || lines.get(i).startsWith("Title,")) {
        return i + 1;
      }
    }
    throw new IllegalStateException("No column header row found");
  }

  private static Matcher<String> invalidReportDataBody(TestData testData) {
    return switch (testData) {
      case REPORT_4_JR1 ->
          equalTo(
              "Cannot read COUNTER 4 report: Unrecognized field \"abc\" (class"
                  + " org.niso.schemas.counter.Report), not marked as ignorable (7 known"
                  + " properties: \"vendor\", \"id\", \"customer\", \"created\", \"name\","
                  + " \"version\", \"title\")\n"
                  + " at [Source: REDACTED (`StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION`"
                  + " disabled); line: 1, column: 9] (through reference chain: "
                  + "org.niso.schemas.counter.Report[\"abc\"])");
      case REPORT_5_TR -> equalTo("Cannot read COUNTER 5 report: Report_Header missing");
      case REPORT_51_TR -> equalTo("Could not find 'reportId'");
    };
  }

  @ParameterizedTest
  @EnumSource(TestData.class)
  void testThatExportByReportIdReturnsCsv(TestData testData) {
    String csv =
        getExportByReportId(testData.reportId, CSV)
            .then()
            .statusCode(200)
            .contentType(CSV.contentType)
            .extract()
            .asString();
    assertThat(csv)
        .contains(getExpectedCsvStrings(testData.release, testData.expectedByReportIdCsvLine));
  }

  @ParameterizedTest
  @EnumSource(TestData.class)
  void testThatExportByReportIdReturnsCsvByDefault(TestData testData) {
    String csv =
        getExportByReportId(testData.reportId, (String) null)
            .then()
            .statusCode(200)
            .contentType(CSV.contentType)
            .extract()
            .asString();
    assertThat(csv)
        .contains(getExpectedCsvStrings(testData.release, testData.expectedByReportIdCsvLine));
  }

  @ParameterizedTest
  @EnumSource(TestData.class)
  void testThatExportByReportIdReturnsXlsx(TestData testData) throws IOException {
    InputStream inputStream =
        getExportByReportId(testData.reportId, XLSX)
            .then()
            .statusCode(200)
            .contentType(XLSX.contentType)
            .extract()
            .asInputStream();
    String csv = ExcelUtil.toCSV(inputStream);
    assertThat(csv)
        .contains(getExpectedCsvStrings(testData.release, testData.expectedByReportIdCsvLine));
  }

  @ParameterizedTest
  @EnumSource(TestData.class)
  void testExportByReportIdWithUnsupportedExportFormat(TestData testData) {
    String requestedFormat = "tsv";
    getExportByReportId(testData.reportId, requestedFormat)
        .then()
        .statusCode(400)
        .body(equalTo(UNSUPPORTED_FORMAT_MSG.formatted(requestedFormat)));
  }

  @ParameterizedTest
  @MethodSource("provideTestDataAndExportFormatCombinations")
  void testExportByReportIdWithMissingReportData(TestData testData, ExportFormat format) {
    getExportByReportId(testData.failedReportId, format)
        .then()
        .statusCode(422)
        .body(equalTo(NO_REPORT_DATA));
  }

  @ParameterizedTest
  @EnumSource(ExportFormat.class)
  void testExportByReportIdWithUnsupportedReleaseVersion(ExportFormat exportFormat) {
    String reportId = UUID.randomUUID().toString();
    String providerId = UUID.randomUUID().toString();
    CounterReport counterReport =
        createCounterReport(reportId, "3", "TR", providerId, new Report());

    postCounterReport(counterReport);
    getExportByReportId(reportId, exportFormat)
        .then()
        .statusCode(500)
        .body(equalTo(NO_CSV_MAPPER_AVAILABLE));
  }

  @ParameterizedTest
  @MethodSource("provideTestDataAndExportFormatCombinations")
  void testExportByReportIdWithInvalidReportData(TestData testData, ExportFormat exportFormat) {
    String reportId = UUID.randomUUID().toString();
    String providerId = UUID.randomUUID().toString();
    CounterReport counterReport =
        createCounterReport(
            reportId, testData.release, testData.reportName, providerId, INVALID_REPORT);

    postCounterReport(counterReport);
    getExportByReportId(reportId, exportFormat)
        .then()
        .statusCode(500)
        .body(invalidReportDataBody(testData));
  }

  @ParameterizedTest
  @EnumSource(ExportFormat.class)
  void testExportByReportIdWithNonExistentReportId(ExportFormat exportFormat) {
    getExportByReportId(NON_EXISTENT_REPORT_ID, exportFormat).then().statusCode(404);
  }

  @ParameterizedTest
  @EnumSource(TestData.class)
  void testThatExportByProviderIdReturnsCsv(TestData testData) {
    String csv =
        getExportByProviderId(testData, CSV)
            .then()
            .statusCode(200)
            .contentType(CSV.contentType)
            .extract()
            .asString();
    assertThat(csv)
        .contains(getExpectedCsvStrings(testData.release, testData.expectedByProviderIdCsvLine));
  }

  @ParameterizedTest
  @EnumSource(TestData.class)
  void testThatExportByProviderIdReturnsCsvByDefault(TestData testData) {
    String csv =
        getExportByProviderId(testData, (String) null)
            .then()
            .statusCode(200)
            .contentType(CSV.contentType)
            .extract()
            .asString();
    assertThat(csv)
        .contains(getExpectedCsvStrings(testData.release, testData.expectedByProviderIdCsvLine));
  }

  @ParameterizedTest
  @EnumSource(TestData.class)
  void testThatExportByProviderIdReturnsXlsx(TestData testData) throws IOException {
    InputStream inputStream =
        getExportByProviderId(testData, XLSX)
            .then()
            .statusCode(200)
            .contentType(XLSX.contentType)
            .extract()
            .asInputStream();

    String csv = ExcelUtil.toCSV(inputStream);
    assertThat(csv)
        .contains(getExpectedCsvStrings(testData.release, testData.expectedByProviderIdCsvLine));
  }

  @ParameterizedTest
  @EnumSource(TestData.class)
  void testExportByProviderIdWithUnsupportedExportFormat(TestData testData) {
    String requestedFormat = "tsv";
    getExportByProviderId(testData, requestedFormat)
        .then()
        .statusCode(400)
        .body(equalTo(UNSUPPORTED_FORMAT_MSG.formatted(requestedFormat)));
  }

  @ParameterizedTest
  @MethodSource("provideTestDataAndExportFormatCombinations")
  void testExportByProviderIdWithUnsupportedVersion(TestData testData, ExportFormat exportFormat) {
    String version = "3";
    getExportByProviderId(
            testData.providerId,
            testData.reportName,
            version,
            testData.beginDate,
            testData.endDate,
            exportFormat.format)
        .then()
        .statusCode(400)
        .body(equalTo(UNSUPPORTED_COUNTER_VERSION_MSG.formatted(version)));
  }

  @ParameterizedTest
  @EnumSource(ExportFormat.class)
  void testExportByProviderIdWithNonExistentProviderId(ExportFormat exportFormat) {
    getExportByProviderId("1234", "TR", "5", "2022-01", "2022-12", exportFormat.format)
        .then()
        .statusCode(500)
        .body(equalTo(MERGED_REPORT_IS_NULL));
  }

  @ParameterizedTest
  @EnumSource(TestData.class)
  void testThatExportByReportIdMatchesExpectedFile(TestData testData) {
    String csv =
        getExportByReportId(testData.reportId, CSV)
            .then()
            .statusCode(200)
            .contentType(CSV.contentType)
            .extract()
            .asString();
    assertMatchesExpected(testData.release, testData.byReportIdExpectedFile(), csv);
  }

  @ParameterizedTest
  @EnumSource(ProviderExpectedData.class)
  void testThatExportByProviderIdMatchesExpectedFile(ProviderExpectedData data) {
    TestData testData = data.testData;
    String csv =
        getExportByProviderId(
                testData.providerId,
                data.reportName,
                testData.release,
                testData.beginDate,
                testData.endDate,
                CSV.format)
            .then()
            .statusCode(200)
            .contentType(CSV.contentType)
            .extract()
            .asString();
    assertMatchesExpectedIgnoringItemOrder(testData.release, data.expectedFile, csv);
  }

  /**
   * Pins current behavior: the master report name is derived from the view name as given, so {@code
   * tr_j1} queries report name {@code tr}, finds no rows, and returns 500.
   */
  @ParameterizedTest
  @EnumSource(ExportFormat.class)
  void testExportByProviderIdWithLowerCaseR5ViewNameFindsNoReports(ExportFormat exportFormat) {
    TestData testData = TestData.REPORT_5_TR;
    getExportByProviderId(
            testData.providerId,
            "tr_j1",
            testData.release,
            testData.beginDate,
            testData.endDate,
            exportFormat.format)
        .then()
        .statusCode(500)
        .body(equalTo(MERGED_REPORT_IS_NULL));
  }

  @ParameterizedTest
  @ValueSource(strings = {"XYZ", "tr_j3"})
  void testExportByProviderIdWithInvalidR51ReportName(String reportName) {
    TestData testData = TestData.REPORT_51_TR;
    getExportByProviderId(
            testData.providerId,
            reportName,
            testData.release,
            testData.beginDate,
            testData.endDate,
            CSV.format)
        .then()
        .statusCode(500)
        .body(equalTo(NO_ENUM_CONSTANT_MSG.formatted(reportName)));
  }

  @Test
  void testExportByProviderIdWithUnsupportedVersionAndUnsupportedFormat() {
    TestData testData = TestData.REPORT_5_TR;
    String requestedFormat = "tsv";
    getExportByProviderId(
            testData.providerId,
            testData.reportName,
            "3",
            testData.beginDate,
            testData.endDate,
            requestedFormat)
        .then()
        .statusCode(400)
        .body(equalTo(UNSUPPORTED_FORMAT_MSG.formatted(requestedFormat)));
  }

  @Test
  void testThatR4ExportsKeepTheirCreatedHeaders() {
    TestData testData = TestData.REPORT_4_JR1;
    String byReportId =
        getExportByReportId(testData.reportId, CSV).then().statusCode(200).extract().asString();
    String byProviderId =
        getExportByProviderId(testData, CSV).then().statusCode(200).extract().asString();
    assertThat(List.of(byReportId, byProviderId))
        .allSatisfy(
            csv ->
                assertThat(csv)
                    .doesNotContain(CREATED_BY_SUFFIX)
                    .doesNotContain("Created," + FIXED_CLOCK_STRING));
  }

  /**
   * An export whose monthly reports fail to merge must release its database connection. The pool
   * has four connections, so more failed exports than that would exhaust it if each one leaked; a
   * leaking export then waits 30 s for a connection and answers with a different 500 body.
   *
   * <p>The merge fails on the second of three months, so the export fails before the third row is
   * read.
   */
  @Test
  @Timeout(value = 20, unit = TimeUnit.SECONDS)
  void testThatFailedExportsByProviderIdReleaseTheirConnection() {
    String providerId = UUID.randomUUID().toString();
    for (String yearMonth : List.of("2020-01", "2020-02", "2020-03")) {
      postCounterReport(
          createCounterReport(
              UUID.randomUUID().toString(), "5.1", "TR", providerId, INVALID_REPORT, yearMonth));
    }

    for (int i = 0; i < 6; i++) {
      getExportByProviderId(providerId, "TR", "5.1", "2020-01", "2020-03", CSV.format)
          .then()
          .statusCode(500)
          .body(startsWith("Error merging report"));
    }
    getExportByProviderId(TestData.REPORT_51_TR, CSV).then().statusCode(200);
  }

  /**
   * An unreadable month must fail the export and release its database connection, see {@link
   * #testThatFailedExportsByProviderIdReleaseTheirConnection()}. The second of three months is
   * unreadable.
   */
  @Test
  @Timeout(value = 20, unit = TimeUnit.SECONDS)
  void testThatExportByProviderIdOfUnreadableMonthFails() {
    String providerId = UUID.randomUUID().toString();
    Report unreadable =
        Json.decodeValue("{ \"Report_Header\": { \"Report_ID\": \"XYZ\" } }", Report.class);
    postR5TrReport(providerId, "2022-01", readSampleReport("63-d71-R5-TR-2022-01.json"));
    postR5TrReport(providerId, "2022-02", unreadable);
    postR5TrReport(providerId, "2022-03", readSampleReport("63-d71-R5-TR-2022-03.json"));

    for (int i = 0; i < 3; i++) {
      for (ExportFormat exportFormat : ExportFormat.values()) {
        getExportByProviderId(providerId, "TR", "5", "2022-01", "2022-03", exportFormat.format)
            .then()
            .statusCode(500)
            .contentType(MediaType.PLAIN_TEXT_UTF_8.withoutParameters().toString())
            .body(
                equalTo(
                    "Report for month 2022-02 cannot be read: Error converting report. Unknown "
                        + "report type: XYZ"));
      }
    }
    getExportByProviderId(TestData.REPORT_5_TR, CSV).then().statusCode(200);
  }

  @ParameterizedTest
  @EnumSource(ExportFormat.class)
  void testThatExportByProviderIdOfR4ReportWithoutVersionAndTitleFails(ExportFormat exportFormat) {
    String providerId = UUID.randomUUID().toString();
    postCounterReport(
        createCounterReport(
            UUID.randomUUID().toString(), "4", "JR1", providerId, new Report(), "2020-01"));

    getExportByProviderId(providerId, "JR1", "4", "2020-01", "2020-01", exportFormat.format)
        .then()
        .statusCode(500)
        .body(equalTo("Report missing report version and/or title"));
  }

  enum TestData {
    REPORT_4_JR1(
        "4",
        "JR1",
        "1ad95437-4f1b-4f3b-9654-622ff28d271d",
        "c65805a8-dd3d-4740-82b9-54744fe4f3e5",
        "International Journal of Internet of Things and Cyber-Assurance,Inderscience Publishers,"
            + "Inderscience Publishers,10.1504/ijitca,ijitca,2059-7967,2059-7975,1,,1,1",
        "d54f9d37-7759-44b6-a621-f950e6332d32",
        "2019-01",
        "2019-12",
        "International Journal of Agile Systems and Management,Inderscience Publishers,"
            + "Inderscience Publishers,10.1504/ijasm,ijasm,1741-9174,1741-9182,1,,1,,,,,,1,,,,,,"),
    REPORT_5_TR(
        "5",
        "TR",
        "f4e81505-cd81-4dda-946e-fcdda8b6059c",
        "c71fa962-587d-4443-910e-4ff2aa6525aa",
        "Book 1715,Publisher 109,,PPDelta,,"
            + "ppdelta:1715,978-0-300-94426-6,,,,Book,Book,2012,Controlled,Regular,No_License,1,"
            + "1",
        "63c056c2-9e56-4148-8002-2a8649827d71",
        "2022-01",
        "2022-12",
        "Book 1715,Publisher 109,,PPDelta,,ppdelta:1715,978-0-300-94426-6,,,,Book,,2012,"
            + "Controlled,Regular,Unique_Title_Investigations,5,0,0,5"),
    REPORT_51_TR(
        "5.1",
        "TR",
        "ae030429-6d98-42bc-9d01-5104b995fa6b",
        "7200c0bc-6d16-4442-a7f9-b589190af7de",
        "Title 1,Sample Publisher,ISNI:4321432143214321,Platform 1,10.9999/xxxxt01,P1:T01,"
            + "979-8-88888-888-8,,,https://doi.org/10.9999/xxxxt01,Book,2022,Controlled,Regular,"
            + "No_License,50,50",
        "63c056c2-9e56-4148-8002-2a8649827d71",
        "2022-01",
        "2022-12",
        "Title 3,Sample Publisher,ISNI:4321432143214321,Platform 1,10.9999/xxxxt03,P1:T03,,,"
            + "1234-4321,https://doi.org/10.9999/xxxxt03,Journal,2022,Controlled,Regular,"
            + "No_License,638,48,80,37,42,37,76,47,80,42,30,74,45"),
    ;

    public final String release;
    public final String reportName;
    public final String reportId;
    public final String failedReportId;
    public final String expectedByReportIdCsvLine;
    public final String providerId;
    public final String beginDate;
    public final String endDate;
    public final String expectedByProviderIdCsvLine;

    TestData(
        String release,
        String reportName,
        String reportId,
        String failedReportId,
        String expectedByReportIdCsvLine,
        String providerId,
        String beginDate,
        String endDate,
        String expectedByProviderIdCsvLine) {
      this.release = release;
      this.reportName = reportName;
      this.reportId = reportId;
      this.failedReportId = failedReportId;
      this.expectedByReportIdCsvLine = expectedByReportIdCsvLine;
      this.providerId = providerId;
      this.beginDate = beginDate;
      this.endDate = endDate;
      this.expectedByProviderIdCsvLine = expectedByProviderIdCsvLine;
    }

    String byReportIdExpectedFile() {
      return "by-id-r" + release.replace(".", "") + "-" + reportName.toLowerCase() + ".csv";
    }
  }

  enum ProviderExpectedData {
    REPORT_4_JR1(TestData.REPORT_4_JR1, "JR1"),
    REPORT_5_TR(TestData.REPORT_5_TR, "TR"),
    REPORT_51_TR(TestData.REPORT_51_TR, "TR"),
    REPORT_5_TR_J1(TestData.REPORT_5_TR, "TR_J1"),
    REPORT_51_TR_J3(TestData.REPORT_51_TR, "TR_J3");

    public final TestData testData;
    public final String reportName;
    public final String expectedFile;

    ProviderExpectedData(TestData testData, String reportName) {
      this.testData = testData;
      this.reportName = reportName;
      this.expectedFile =
          "by-provider-r"
              + testData.release.replace(".", "")
              + "-"
              + reportName.toLowerCase().replace("_", "-")
              + ".csv";
    }
  }

  enum ExportFormat {
    CSV("csv", MediaType.CSV_UTF_8.withoutParameters().toString()),
    XLSX("xlsx", MediaType.OOXML_SHEET.toString());

    public final String format;
    public final String contentType;

    ExportFormat(String format, String contentType) {
      this.format = format;
      this.contentType = contentType;
    }
  }
}
