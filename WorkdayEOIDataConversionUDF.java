package com.standardinsurance.eoi.flink.udf;

import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.FunctionHint;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Confluent Cloud Flink Scalar UDF: workdayeoidataconversion
 *
 * Converts a nested EOI event JSON string into one Workday
 * Put_Evidence_of_Insurability_Request SOAP XML payload per
 * employer/employee/coverage combination found in the event.
 *
 * Returns ARRAY<STRING> — one JSON string per coverage.
 * The calling SQL uses CROSS JOIN UNNEST(...) to expand the array into rows.
 *
 * Field extraction and mapping is delegated to {@link WorkdayFieldMapper}.
 *
 * Each array element is a JSON string:
 *
 * Success:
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
 * Failure (routed to DLQ):
 * {
 *   "flattenedEvent":       "<original input string>",
 *   "exception":            "{\"error_code\":\"...\", \"error_message\":\"...\", \"caused_by\":\"...\", ...}",
 *   "targetBentechPayload": null
 * }
 *
 * Always returns at least one element — failures return a single-element array
 * containing an error envelope so the DLQ SQL filter can route them correctly.
 */
@FunctionHint(
    input  = @DataTypeHint("STRING"),
    output = @DataTypeHint("ARRAY<STRING NOT NULL>")
)
public class WorkdayEOIDataConversionUDF extends ScalarFunction {

    private static final Logger LOG = LoggerFactory.getLogger(WorkdayEOIDataConversionUDF.class);

    // ObjectMapper is thread-safe for concurrent reads; safe as a static field.
    private static final ObjectMapper MAPPER = new ObjectMapper();

    // Per-instance counters (one UDF instance per parallelism slot).
    private transient long recordsConsumed  = 0;
    private transient long recordsProcessed = 0;
    private transient long recordsFailed    = 0;

    public String[] eval(String flattenedEventJson) {
        recordsConsumed++;

        // --- Null / blank input -------------------------------------------
        if (flattenedEventJson == null || flattenedEventJson.isBlank()) {
            LOG.warn("[WorkdayDataConversion] Record #{}: null or empty input", recordsConsumed);
            recordsFailed++;
            return new String[]{buildErrorEnvelope(flattenedEventJson, "NULL_OR_BLANK_INPUT",
                    "Input flattenedEvent is null or blank", null, null, null, null, null)};
        }

        // --- Parse JSON ---------------------------------------------------
        JsonNode root;
        try {
            root = MAPPER.readTree(flattenedEventJson);
        } catch (Exception parseEx) {
            recordsFailed++;
            LOG.error("[WorkdayDataConversion] Record #{}: unparseable JSON", recordsConsumed, parseEx);
            return new String[]{buildErrorEnvelope(flattenedEventJson, "UNPARSEABLE_JSON",
                    "Input is not valid JSON: " + parseEx.getMessage(),
                    parseEx, null, null, null, null)};
        }

        // --- Map all employer/employee/coverage combos --------------------
        List<WorkdayFieldMapper.MappedFields> allFields;
        try {
            allFields = WorkdayFieldMapper.mapAll(root);
        } catch (Exception mappingEx) {
            recordsFailed++;
            LOG.error("[WorkdayDataConversion] Record #{}: field mapping failed — {}",
                    recordsConsumed, mappingEx.getMessage(), mappingEx);
            String correlationId = safeMetaStr(root, "correlationId");
            String groupId       = safeMetaStr(root, "groupId");
            String eventType     = safeMetaStr(root, "eventType");
            return new String[]{buildErrorEnvelope(flattenedEventJson, "JSON_TO_XML_TRANSFORM_FAILURE",
                    mappingEx.getMessage(), mappingEx, correlationId, groupId, eventType, null)};
        }

        // --- Build one result per coverage --------------------------------
        List<String> results = new ArrayList<>(allFields.size());
        for (WorkdayFieldMapper.MappedFields fields : allFields) {
            try {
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
                LOG.info("[WorkdayDataConversion] Built coverage: correlationId={}, workerId={}, benefitPlanId={} — consumed={}, processed={}, failed={}",
                        fields.correlationId, fields.workerId, fields.benefitPlanId,
                        recordsConsumed, recordsProcessed, recordsFailed);

                results.add(out.toString());

            } catch (Exception e) {
                recordsFailed++;
                LOG.error("[WorkdayDataConversion] Record #{}: SOAP build failed for workerId={}, benefitPlanId={}",
                        recordsConsumed, fields.workerId, fields.benefitPlanId, e);
                results.add(buildErrorEnvelope(flattenedEventJson, "JSON_TO_XML_TRANSFORM_FAILURE",
                        e.getMessage(), e, fields.correlationId, fields.groupId, fields.eventType, fields.workerId));
            }
        }

        return results.toArray(new String[0]);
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

        xml.append("<bsvc:Worker_Reference bsvc:Descriptor=\"string\">");
        xml.append("<bsvc:ID bsvc:type=\"Employee_ID\">")
           .append(escapeXml(f.workerId)).append("</bsvc:ID>");
        xml.append("</bsvc:Worker_Reference>");

        xml.append("<bsvc:Benefit_Plan_Reference bsvc:Descriptor=\"string\">");
        xml.append("<bsvc:ID bsvc:type=\"Benefit_Plan_ID\">")
           .append(escapeXml(f.benefitPlanId)).append("</bsvc:ID>");
        xml.append("</bsvc:Benefit_Plan_Reference>");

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
    // Error envelope builder
    // -------------------------------------------------------------------------

    private String buildErrorEnvelope(String flattenedEventJson, String errorCode,
                                      String errorMessage, Throwable cause,
                                      String correlationId, String groupId,
                                      String eventType, String workerId) {
        try {
            ObjectNode exceptionNode = MAPPER.createObjectNode();
            exceptionNode.put("error_code",    errorCode);
            exceptionNode.put("error_message", errorMessage);
            if (cause != null) {
                exceptionNode.put("caused_by",   buildCausedByChain(cause));
                exceptionNode.put("stack_trace", stackTrace(cause));
            }
            if (correlationId != null) exceptionNode.put("correlationId", correlationId);
            if (groupId       != null) exceptionNode.put("groupId",       groupId);
            if (eventType     != null) exceptionNode.put("eventType",     eventType);
            if (workerId      != null) exceptionNode.put("workerId",      workerId);
            exceptionNode.put("timestamp", Instant.now().toString());

            ObjectNode out = MAPPER.createObjectNode();
            if (flattenedEventJson != null) out.put("flattenedEvent", flattenedEventJson);
            else                            out.putNull("flattenedEvent");
            out.put("exception",            exceptionNode.toString());
            out.putNull("targetBentechPayload");

            return out.toString();

        } catch (Exception inner) {
            return "{\"exception\":\"{\\\"error_code\\\":\\\"ENVELOPE_BUILD_FAILURE\\\"}\","
                 + "\"targetBentechPayload\":null}";
        }
    }

    // -------------------------------------------------------------------------
    // Exception helpers
    // -------------------------------------------------------------------------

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

    private static String stackTrace(Throwable t) {
        StringWriter sw = new StringWriter();
        t.printStackTrace(new PrintWriter(sw));
        return sw.toString().trim();
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private static String safeMetaStr(JsonNode root, String field) {
        try {
            JsonNode meta = WorkdayFieldMapper.typeUnwrap(root.path("eventMetaData"), WorkdayFieldMapper.NS_META);
            return WorkdayFieldMapper.requireStr(meta, field, field);
        } catch (Exception e) {
            return null;
        }
    }

    private static String escapeXml(String s) {
        if (s == null) return "";
        return s.replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;")
                .replace("'", "&apos;");
    }
}
