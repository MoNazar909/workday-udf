CREATE FUNCTION IF NOT EXISTS `{{CATALOG}}`.`{{DATABASE}}`.workdayeoidataconversion
AS 'com.standardinsurance.eoi.flink.udf.WorkdayEOIDataConversionUDF'
LANGUAGE JAVA
USING JAR 'confluent-artifact://{{ARTIFACT_ID}}';
