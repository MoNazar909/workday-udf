package com.standardinsurance.eoi.flink.udf;

import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.annotation.DataTypeHint;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.time.Instant;

/**
 * Confluent Cloud Flink Scalar UDF: workdayeoidataconversion
 *
 * Converts a nested Avro-encoded EOI event JSON string into a
 * Workday Put_Evidence_of_Insurability_Request SOAP XML payload.
 *
 * Field extraction and mapping is delegated to {@link WorkdayFieldMapper}.
 *
 * Input: flattenedEvent column from standard-eda-bentechdata-flink-workday
 *        (flink_common.avsc, Avro JSON encoding, camelCase)
 *
 * Return JSON shape on success:
 * {
 *   "flattenedEvent":       "<original input string>",
 *   "exception":            null,
 *   "targetBentechPayload": "<SOAP XML string>",
 *   "targetBentech":        "Workday",
 *   "groupId":              "WMT-12345",
 *   "eventType":            "BenefitsEOI",
 *   "correlationId":        "abc123-xyz"
 * }
 *
 * Return JSON shape on failure (routed to DLQ):
 * {
 *   "flattenedEvent":       "<original input string>",
 *   "exception":            "{\"error_code\":\"...\", \"error_message\":\"...\", \"caused_by\":\"...\", ...}",
 *   "targetBentechPayload": null
 * }
 *
 * Returns null only on catastrophic failure (input is not parseable JSON at all).
 */
public class WorkdayEOIDataConversionUDF extends ScalarFunction {

    private static final Logger LOG = LoggerFactory.getLogger(WorkdayEOIDataConversionUDF.class);

    // ObjectMapper is thread-safe for concurrent reads; safe as a static field.
    private static final ObjectMapper MAPPER = new ObjectMapper();

    // Per-instance counters (one UDF instance per parallelism slot).
    private transient long recordsConsumed  = 0;
    private transient long recordsProcessed = 0;
    private transient long recordsFailed    = 0;

    @DataTypeHint("STRING")
    public String eval(@DataTypeHint("STRING") String flattenedEventJson) {
        recordsConsumed++;

        if (flattenedEventJson == null || flattenedEventJson.isBlank()) {
            LOG.warn("[WorkdayDataConversion] Record #{}: null or empty input — skipping", recordsConsumed);
            recordsFailed++;
            return null;
        }

        // Parse once upfront; unparseable JSON is a catastrophic failure.
        JsonNode root;
        try {
            root = MAPPER.readTree(flattenedEventJson);
        } catch (Exception parseEx) {
            recordsFailed++;
            LOG.error("[WorkdayDataConversion] Record #{}: unparseable JSON — consumed={}, processed={}, failed={}",
                    recordsConsumed, recordsConsumed, recordsProcessed, recordsFailed, parseEx);
            return null;
        }

        try {
            WorkdayFieldMapper.MappedFields fields = WorkdayFieldMapper.map(root);

            LOG.info("[WorkdayDataConversion] Processing #{}: correlationId={}, workerId={}, groupId={}",
                    recordsConsumed, fields.correlationId, fields.workerId, fields.groupId);

            String soapXml = buildSoapXml(fields);

            ObjectNode out = MAPPER.createObjectNode();
            out.put("flattenedEvent",       flattenedEventJson);
            out.putNull("exception");
            out.put("targetBentechPayload", soapXml);
            out.put("targetBentech",        fields.targetBentech);
            out.put("groupId",              fields.groupId);
            out.put("eventType",            fields.eventType);
            out.put("correlationId",        fields.correlationId);

            recordsProcessed++;
            LOG.info("[WorkdayDataConversion] Processed #{}: correlationId={} — consumed={}, processed={}, failed={}",
                    recordsConsumed, fields.correlationId, recordsConsumed, recordsProcessed, recordsFailed);

            return out.toString();

        } catch (Exception e) {
            recordsFailed++;
            LOG.error("[WorkdayDataConversion] Failed #{}: {} — consumed={}, processed={}, failed={}",
                    recordsConsumed, e.getMessage(), recordsConsumed, recordsProcessed, recordsFailed, e);

            try {
                // Best-effort metadata extraction for the error envelope.
                // These may be null if the failure occurred before or during metadata extraction.
                String correlationId = safeMetaStr(root, "correlationId");
                String groupId       = safeMetaStr(root, "groupId");
                String eventType     = safeMetaStr(root, "eventType");

                ObjectNode exceptionNode = MAPPER.createObjectNode();
                exceptionNode.put("error_code",    "JSON_TO_XML_TRANSFORM_FAILURE");
                exceptionNode.put("error_message", e.getMessage());
                exceptionNode.put("caused_by",     buildCausedByChain(e));
                exceptionNode.put("stack_trace",   stackTrace(e));
                if (correlationId != null) exceptionNode.put("correlationId", correlationId);
                if (groupId       != null) exceptionNode.put("groupId",       groupId);
                if (eventType     != null) exceptionNode.put("eventType",     eventType);
                exceptionNode.put("timestamp", Instant.now().toString());

                ObjectNode out = MAPPER.createObjectNode();
                out.put("flattenedEvent",       flattenedEventJson);
                out.put("exception",            exceptionNode.toString());
                out.putNull("targetBentechPayload");

                return out.toString();

            } catch (Exception innerEx) {
                LOG.error("[WorkdayDataConversion] Could not build error envelope for record #{}",
                        recordsConsumed, innerEx);
                return null;
            }
        }
    }

    // -------------------------------------------------------------------------
    // SOAP XML builder
    // -------------------------------------------------------------------------

    private String buildSoapXml(WorkdayFieldMapper.MappedFields f) {
        StringBuilder xml = new StringBuilder(512);
        xml.append("<?xml version=\"1.0\" encoding=\"utf-8\"?>");
        xml.append("<soap:Envelope")
           .append(" xmlns:soap=\"http://schemas.xmlsoap.org/soap/envelope/\"")
           .append(" xmlns:bsvc=\"urn:com.workday/bsvc\">");
        xml.append("<soap:Body>");
        xml.append("<bsvc:Put_Evidence_of_Insurability_Request bsvc:version=\"")
           .append(escapeXml(f.messageVersion)).append("\">");
        xml.append("<bsvc:Evidence_of_Insurability_Data>");

        // Worker Reference — type is always Employee_ID for this integration
        xml.append("<bsvc:Worker_Reference bsvc:Descriptor=\"string\">");
        xml.append("<bsvc:ID bsvc:type=\"Employee_ID\">")
           .append(escapeXml(f.workerId)).append("</bsvc:ID>");
        xml.append("</bsvc:Worker_Reference>");

        // Benefit Plan Reference — type is always Benefit_Plan_ID for this integration
        xml.append("<bsvc:Benefit_Plan_Reference bsvc:Descriptor=\"string\">");
        xml.append("<bsvc:ID bsvc:type=\"Benefit_Plan_ID\">")
           .append(escapeXml(f.benefitPlanId)).append("</bsvc:ID>");
        xml.append("</bsvc:Benefit_Plan_Reference>");

        // EOI decision fields — derived from underwritingDecisionCode via WorkdayFieldMapper
        xml.append("<bsvc:Approve_for_selected>").append(f.approveForSelected).append("</bsvc:Approve_for_selected>");
        xml.append("<bsvc:Deny_for_selected>").append(f.denyForSelected).append("</bsvc:Deny_for_selected>");
        xml.append("<bsvc:EOI_Approve_Or_Deny_Date>").append(escapeXml(f.eoiDecisionDate)).append("</bsvc:EOI_Approve_Or_Deny_Date>");

        xml.append("</bsvc:Evidence_of_Insurability_Data>");
        xml.append("</bsvc:Put_Evidence_of_Insurability_Request>");
        xml.append("</soap:Body>");
        xml.append("</soap:Envelope>");

        return xml.toString();
    }

    // -------------------------------------------------------------------------
    // Exception helpers
    // -------------------------------------------------------------------------

    /** Builds a human-readable caused-by chain: "ExType: msg\nCaused by: ExType: msg\n..." */
    private static String buildCausedByChain(Throwable t) {
        StringBuilder sb = new StringBuilder();
        Throwable current = t;
        boolean first = true;
        while (current != null) {
            if (!first) sb.append("\nCaused by: ");
            sb.append(current.getClass().getName()).append(": ").append(current.getMessage());
            first = false;
            current = current.getCause();
        }
        return sb.toString();
    }

    /** Returns the full stack trace as a string, identical to what appears in logs. */
    private static String stackTrace(Throwable t) {
        StringWriter sw = new StringWriter();
        t.printStackTrace(new PrintWriter(sw));
        return sw.toString().trim();
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    /**
     * Best-effort extraction of a metadata string from eventMetaData for the error envelope.
     * Returns null on any failure — never throws.
     */
    private static String safeMetaStr(JsonNode root, String field) {
        try {
            JsonNode meta = WorkdayFieldMapper.typeUnwrap(root.path("eventMetaData"), WorkdayFieldMapper.NS_META);
            return WorkdayFieldMapper.requireStr(meta, field, field);
        } catch (Exception e) {
            return null;
        }
    }

    /** Escapes the five XML special characters. */
    private static String escapeXml(String s) {
        if (s == null) return "";
        return s.replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;")
                .replace("'", "&apos;");
    }
}
