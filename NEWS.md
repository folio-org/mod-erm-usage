# 6.0.0 (IN PROGRESS)
* [MODEUS-225](https://folio-org.atlassian.net/browse/MODEUS-225) Allow both registry domains for `Registry_Record` in COUNTER 5.1 report uploads
* [MODEUS-224](https://folio-org.atlassian.net/browse/MODEUS-224) Remove optional `version` property from RAML files
* [MODEUS-234](https://folio-org.atlassian.net/browse/MODEUS-234) Add grouped Dependabot configuration
* [MODEUS-237](https://folio-org.atlassian.net/browse/MODEUS-237) Harden `PostgresContainerRule` against early class initialization and setup failures
* [MODEUS-242](https://folio-org.atlassian.net/browse/MODEUS-242) Add `/usage-data-providers/sushi-config/service-types` endpoint and `fullTextIndex` for `harvestingConfig.sushiConfig.serviceType`
* Disable the dependency-reduced POM of `maven-shade-plugin`
* [MODEUS-243](https://folio-org.atlassian.net/browse/MODEUS-243) *BREAKING* Remove aggregator settings and aggregator UDP fields
* [MODEUS-244](https://folio-org.atlassian.net/browse/MODEUS-244) Set harvesting status to `inactive` for UDPs with service type `cs41`
* [MODEUS-245](https://folio-org.atlassian.net/browse/MODEUS-245) Remove the SUSHI configuration (service type `cs41`) from the sample UDP `Sample Provider R4`
* [MODEUS-241](https://folio-org.atlassian.net/browse/MODEUS-241) Validate status and harvesting fields of UDPs on POST and PUT, returning 422 instead of 500; `serviceUrl` must start with lowercase `http://` or `https://`; existing UDPs with active harvesting must satisfy the new rules before they can be updated
* [MODEUS-246](https://folio-org.atlassian.net/browse/MODEUS-246) *BREAKING* Remove the unused UDP `notes` field; existing values are deleted on upgrade
* [MODEUS-247](https://folio-org.atlassian.net/browse/MODEUS-247) Add optional `apiExceptions` field to `CounterReport` type
* [MODEUS-248](https://folio-org.atlassian.net/browse/MODEUS-248) Back-fill `apiExceptions` from `failedReason` on upgrade
* [MODEUS-235](https://folio-org.atlassian.net/browse/MODEUS-235) Add `DeployConfig.json` (ADR-0013 Configuration Management)
* [MODEUS-236](https://folio-org.atlassian.net/browse/MODEUS-236) Return `REPORTS_ALREADY_PRESENT` (400) on report upload only for existing reports; other persistence failures return `OTHER` (500)
* [MODEUS-206](https://folio-org.atlassian.net/browse/MODEUS-206) Add `fullTextIndex` for `reportReleases` of UDPs, used by the report releases filter
* [MODEUS-217](https://folio-org.atlassian.net/browse/MODEUS-217) Replace `RowStreamHandler` classes with a generic row stream merge in `ReportExportHelper`
* [MODEUS-228](https://folio-org.atlassian.net/browse/MODEUS-228) Name `TestResources` entries consistently and cover the invalid XLSX report upload in `CounterReportR5UploadIT`
* [MODEUS-193](https://folio-org.atlassian.net/browse/MODEUS-193) Refactor COUNTER report export endpoints
* [MODEUS-253](https://folio-org.atlassian.net/browse/MODEUS-253) Upgrade to `erm-usage-counter` 7.0.0: exports of COUNTER 4 and 5 reports that cannot be read or converted to CSV answer the library's reason instead of `No csv mapper available`, an empty CSV, or, for a COUNTER 5 report without `Report_Header`, a `NullPointerException` message
* [MODEUS-253](https://folio-org.atlassian.net/browse/MODEUS-253) Name the month and the library's reason when a month of the multi-month export cannot be read

# 5.2.0
* [MODEUS-204](https://folio-org.atlassian.net/browse/MODEUS-204) Add `status` field to UDP schema
* [MODEUS-205](https://folio-org.atlassian.net/browse/MODEUS-205) Add `fullTextIndex` for `status`
* [MODEUS-207](https://folio-org.atlassian.net/browse/MODEUS-207) Support upload of R5.1 reports in CSV, TSV and XLSX format
* [MODEUS-208](https://folio-org.atlassian.net/browse/MODEUS-208) Return structured JSON error object on failed report uploads
* [MODEUS-216](https://folio-org.atlassian.net/browse/MODEUS-216) Upgrade to latest `erm-usage-counter` version
* [MODEUS-211](https://folio-org.atlassian.net/browse/MODEUS-211) Upgrade module to Vert.x 5.0
* [MODEUS-218](https://folio-org.atlassian.net/browse/MODEUS-218) Use GitHub Workflows for Maven
* [MODEUS-220](https://folio-org.atlassian.net/browse/MODEUS-220) Use order-insensitive comparison for R5.0 pipe-delimited report attribute values
* [MODEUS-202](https://folio-org.atlassian.net/browse/MODEUS-202) Ensure pretty-printed JSON format for downloaded reports
* [MODEUS-219](https://folio-org.atlassian.net/browse/MODEUS-219) Fix `udp_report_releases` to guarantee sorted array ordering

# 5.1.0
* [MODEUS-200](https://folio-org.atlassian.net/browse/MODEUS-200) Update `maven-surefire-plugin` and `maven-failsafe-plugin`
* [MODEUS-199](https://folio-org.atlassian.net/browse/MODEUS-199) Upgrade to Java 21
* [MODEUS-198](https://folio-org.atlassian.net/browse/MODEUS-198) Support R51 JSON upload
* [MODEUS-197](https://folio-org.atlassian.net/browse/MODEUS-197) Refactor file upload
* [MODEUS-196](https://folio-org.atlassian.net/browse/MODEUS-196) Update JAXB import
* [MODEUS-194](https://folio-org.atlassian.net/browse/MODEUS-194) Set `Created` date when exporting reports as CSV/XLSX
* [MODEUS-192](https://folio-org.atlassian.net/browse/MODEUS-192) Update export endpoints to support COUNTER 5.1 CSV/XSLX
* [MODEUS-181](https://folio-org.atlassian.net/browse/MODEUS-181) Provide sample data for COUNTER 5.1 providers
* Add `spotless-maven-plugin` and update `CONTRIBUTING.md`
* [MODEUS-189](https://folio-org.atlassian.net/browse/MODEUS-189) Bump interface version for keywords
* [MODEUS-189](https://folio-org.atlassian.net/browse/MODEUS-189) Add keywords search (label, description, aggregator name) for Usage Data Providers
* [MODEUS-188](https://folio-org.atlassian.net/browse/MODEUS-188) Update `createDownloadResponseByReportVersion` in `ReportExportHelper`

# 5.0.0
* [APPDESCRIP-28](https://folio-org.atlassian.net/browse/APPDESCRIP-28) Update erm-usage/files interface id to be valid for Eureka platform
* [MODEUS-178](https://folio-org.atlassian.net/browse/MODEUS-178) Review and cleanup Module Descriptor for mod-erm-usage
* [MODEUS-179](https://folio-org.atlassian.net/browse/MODEUS-179) Change 'reportRelease' data type in 'udprovider' schema to string
* [MODEUS-182](https://folio-org.atlassian.net/browse/MODEUS-182) Add report releases summary to UDP schema
* [MODEUS-183](https://folio-org.atlassian.net/browse/MODEUS-183) Add reports/releases endpoint
* [MODEUS-184](https://folio-org.atlassian.net/browse/MODEUS-184) Remove /counter-reports/upload/provider/{id} endpoint
* [MODEUS-185](https://folio-org.atlassian.net/browse/MODEUS-185) Upgrade RMB to v35.3.0

# 4.8.0
* Upgrade to RMB v35.2.2, vert.x v4.5.7 
* [MODEUS-175](https://folio-org.atlassian.net/browse/MODEUS-175) Implement multipart/form-data upload for counter reports
* [MODEUS-170](https://folio-org.atlassian.net/browse/MODEUS-170) Upload of R5 TR report fails
* [MODEUS-177](https://folio-org.atlassian.net/browse/MODEUS-177) Change table structure of files table
* [MODEUS-174](https://folio-org.atlassian.net/browse/MODEUS-174) Upload of non-counter reports fails for large files 

# 4.7.0
* [MODEUS-171](https://folio-org.atlassian.net/browse/MODEUS-171) Upgrade RMB to v35.2.0

# 4.6.0
* [MODEUS-167](https://issues.folio.org/browse/MODEUS-167) RMB v35.1.x update
* [MODEUS-166](https://issues.folio.org/browse/MODEUS-166) Invalid sample report
* [MODEUS-165](https://issues.folio.org/browse/MODEUS-165) High memory consumption during multi month export
* [MODEUS-164](https://issues.folio.org/browse/MODEUS-164) Update to Java 17

# 4.5.3
* [MODEUS-158](https://issues.folio.org/browse/MODEUS-158) Upgrade counter dependency to v3, fixes a few issues with csv/xlsx output of counter reports
* [MODEUS-159](https://issues.folio.org/browse/MODEUS-159) Limit upload of counter5 reports to specific master reports

# 4.5.2
* [MODEUS-157](https://issues.folio.org/browse/MODEUS-157) RMB 35.0.6, Vert.x 4.3.8, latest erm-usage-counter
* [MODEUS-155](https://issues.folio.org/browse/MODEUS-155) RMB 35.0.5, Vert.x 4.3.7

# 4.5.1
* [MODEUS-151](https://issues.folio.org/browse/MODEUS-151) Possible to export csv for unsupported report types via api
* [MODEUS-150](https://issues.folio.org/browse/MODEUS-150) XML import fails for several R4 report types

# 4.5.0
* [MODEUS-147](https://issues.folio.org/browse/MODEUS-147) Upgrade to RMB v35
* [MODEUS-148](https://issues.folio.org/browse/MODEUS-148) Remove required attributes from udp schema

# 4.4.1
* [MODEUS-153](https://issues.folio.org/browse/MODEUS-153) XML import fails for several R4 report types (MG backport)

# 4.4.0
* [MODEUS-145](https://issues.folio.org/browse/MODEUS-145) RMB v34 upgrade - Morning Glory 2022 R2 module release
* [MODEUS-144](https://issues.folio.org/browse/MODEUS-144) Publish javadoc and sources to maven repository
* [MODEUS-143](https://issues.folio.org/browse/MODEUS-143) Update dependencies

# 4.3.0
* [MODEUS-140](https://issues.folio.org/browse/MODEUS-140) Update to the latest RMB 33.* release

# 4.2.1
* [MODEUS-134](https://issues.folio.org/browse/MODEUS-134) Update to RMB 32.2.2 fixing remote exectution (CVE-2021-44228)
* [MODEUS-133](https://issues.folio.org/browse/MODEUS-133) Update to RMB 32.2.1 fixing remote exectution (CVE-2021-44228)

# 4.2.0
* Incorrect cell formatting in xlsx downloads (MODEUS-113)
* Support download of Standard Report Views (MODEUS-116)
* Replace ErmUsageFile POJO by RAML type (MODEUS-118)
* Upload of CSV report fails if the first line contains quotes (MODEUS-120)
* OutOfMemoryError when uploading CSV files (MODEUS-121)
* Update required attributes in UDP JSON schema  (MODEUS-123)
* Counter 5 SUSHI error codes not included in /counter-reports/error/codes (MODEUS-126)
* Schema upgrade test (MODEUS-127)
* Duplicate error codes in usage data provider (MODEUS-129)
* Add FOLIO info to Created_By value in exported files (MODEUS-130)
* Missing data in download files for reports with YOP (MODEUS-132)

# 4.1.0 (2021-06-11)
* Upgrade RMB to v33 (MODEUS-112)
* Multiple reports can be deleted with one request (MODEUS-111)

# 4.0.0 (2021-03-17)
* Upgrade to RMB 32 (MODEUS-101)
* Add endpoint to get all available report types (MODEUS-103)
* Counter reports can be marked as edited manually (MODEUS-99, MODEUS-104)
* Add available report types to udp (MODEUS-100)
* Custom reports can be specified by link (MODEUS-98)

# 3.0.2 (2020-11-04)
* Upgrade to RMB 31.1.5 and Vert.x 3.9.4 (MODEUS-95)

# 3.0.1 (2020-10-23)
* Bugfix: Module logging error "ERROR StatusLogger Unrecognized format specifier" (MODEUS-92)
* Upgrade to junit 4.13.1
* Bugfix: Some database migration scripts between Goldenrod & Honeysuckle not executed (MODEUS-93)

# 3.0.0
* Unsupported reports causing sql errors on upload (MODEUS-89)
* Report download seems to block the event loop (MODEUS-88)
* Remove deprecated /counter-reports/csv endpoint (MODEUS-62)
* Upgrade to RAML Module Builder 31.x (MODEUS-82)
* Update module to JDK 11 ([MODEUS-81])

# 2.10.0
Add endpoint to manage custom-reports (MODEUS-58)
* Add property to UDP schema for storing last harvesting datetime (MODEUS-73)
* mod-erm-usage crashes when manually uploading certain COUNTER reports (MODEUS-76)
* Latest statistics sometimes has incorrect value (MODEUS-77)
* Add endpoint for downloading reports in their original format (MODEUS-78)

# 2.9.0
* Support xlsx download of udp credentials (MODEUS-63)
* Create endpoint for exporting counter reports in different formats (MODEUS-61)
* Add endpoint to manage custom-report files (MODEUS-59)
* Upgrade to RMB v30 (MODEUS-57)
* Complete documentation (MODEUS-49)
* Mapping from Counter 5 CSV to corresponding reports (MODEUS-54)
* Create missing indexes (MODEUS-56)
* Make downloading multi month CSV reports faster (MODEUS-52)
* Code refactoring
* Download stored reports for a range of several month (CSV, CoP 5) (UIEUS-162)

# 2.8.2
* Bugfix: Delete deprecated DB functions and triggers on migration (MODEUS-50)

# 2.8.1
* Bugfix: Update version of endpoint 'counter-reports'

# 2.8.0
* Ability to download COP5 csv reports for single month (UIEUS-106)
* Add endpoint to return sorted counter-reports (by year, month & report type) (UIEUS-134)

# 2.7.0
* Renamed some permissions in accordance to other FOLIO modules (UIEUS-83 & UIEUS-126)
* Manage harvesting errors: filter providers by error type (UIEUS-117)
* Add indexes for full-text search (MODEUS-37)

# 2.6.0
* Update to RMB version 29.1.0
* Use new base docker image && new JAVA_OPTIONS (FOLIO-2358)
* Add database migration script
* Update jackson-databind version to 2.10.0
* Support upload of csv reports (UIEUS-105)
* Update UDP schema: add `hasFailedReport`

# 2.5.0
* Update RMB version to 26.2.4
* Update jackson-databind version to 2.9.9.3
* Some fixes in tests

# 2.4.1
* Remove hardcoded 'diku' from db_scripts and use different tenant for tests (MODEUS-32)

# 2.4.0
* Update jackson-databind to 2.9.9.1 CVE-2019-12814
* Add null checks when getting providers metadata during credentials CSV export
* Add tests for SQL triggers
* Add SQL triggers to autoupdate aggregator names stored in usage data providers when aggregator label changes
* Resolve aggregator label by querying the database (MODEUS-27)
* Remove `organizations-storage` from required interfaces (MODEUS-26)
* Add SQL trigger to delete counter-reports if provider gets deleted (MODEUS-29)

# 2.3.1
* Bump erm-usage-counter version to incorporate bugfix (MODEUS-24)

# 2.3.0
* Update models & sample data
* Upload Counter5 reports

# 2.2.0
* Add `createdDate`/`updatedDate` metadata to credentials csv export (MODEUS-18)
* Use latest `mod-erm-usage-counter` version
* Replace `mod-vendors` with `mod-organizations-storage` (MODEUS-19)
* Add reports to sample data

# 2.1.0
* Fix vendor permissions (MODEUS-14)
* Use RMBs PgUtil
* Use loadSample parameter in tenant init to load sample data (MODEUS-12)

# 2.0.0
* Added endpoint for exporting the sushi credentials that are associated with an aggregator (MODEUS-7)
* Added endpoint for exporting counter reports as CSV (MODEUS-5)
* Added endpoint for uploading counter reports from file
* Added database triggers to set `latestReport` and `earliestReport` properties
* Report content is stored as JSON object
* Store vendor and aggregator names in usage data provider
* Updated data model

# 1.0.0
* Move harvester to mod-erm-usage-harvester project

# 0.1.0
* CRUD usage data providers holding information to access counter statistics
* Ability to assign usage data providers to aggregators

## 0.0.3
* First release
