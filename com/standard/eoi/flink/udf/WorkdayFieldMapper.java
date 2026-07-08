package com.standard.eoi.flink.udf;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.MissingNode;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;

/**
 * Extracts and maps fields from the nested EOI event JSON to the values needed
 * to build Workday Put_Evidence_of_Insurability SOAP payloads.
 *
 * Source → Target mappings
 * ─────────────────────────────────────────────────────────────────────────────
 * eventMetaData.messageVersion
 *   → SOAP bsvc:version attribute
 * eventMetaData.correlationId / groupId / targetBentech / eventType
 *   → output envelope fields (shared across all coverages in the event)
 * eventData.transmission.employer[i].employee[j].employeeIdentifier
 *   → Worker_Reference ID (bsvc:type="Employee_ID")
 * eventData.transmission.employer[i].employee[j].coverage[k].benefitPlanIdentifier
 *   → Benefit_Plan_Reference ID (bsvc:type="Benefit_Plan_ID")
 * eventData.transmission.employer[i].employee[j].coverage[k]
 *     .underwritingStatus.underwritingDecisionCode
 *   → Approve_for_selected / Deny_for_selected (see translateDecisionCode)
 * eventData.transmission.employer[i].employee[j].coverage[k]
 *     .underwritingStatus.underwritingDecisionEffectiveDate
 *   → EOI_Approve_Or_Deny_Date
 *
 * One MappedFields is produced per employer/employee/coverage combination.
 *
 * Avro JSON encoding conventions handled here:
 *   Union string fields  : {"string": "value"} or plain string
 *   Named-type wrappers  : {"com.qualified.TypeName": { ... }} or unwrapped
 *   Array wrappers       : {"array": [ ... ]} or plain JSON array
 */
public class WorkdayFieldMapper {

    private static final Logger log = LogManager.getLogger();

    static final String NS_META      = "com.standardinsurance.eoi.EventMetaData";
    static final String NS_DATA      = "com.standardinsurance.eoi.EventData";
    static final String NS_TRANS     = "com.standardinsurance.eoi.Transmission";
    static final String NS_UW_STATUS = "com.standardinsurance.eoi.UnderwritingStatus";

    /** Immutable result of a successful field extraction for one employer/employee/coverage combo. */
    public static final class MappedFields {
        public final String  messageVersion;
        public final String  correlationId;
        public final String  groupId;
        public final String  targetBentech;
        public final String  eventType;
        public final String  workerId;
        public final String  benefitPlanId;
        public final boolean approveForSelected;
        public final boolean denyForSelected;
        public final String  eoiDecisionDate;

        MappedFields(String messageVersion, String correlationId, String groupId,
                     String targetBentech, String eventType,
                     String workerId, String benefitPlanId,
                     boolean approveForSelected, boolean denyForSelected,
                     String eoiDecisionDate) {
            this.messageVersion     = messageVersion;
            this.correlationId      = correlationId;
            this.groupId            = groupId;
            this.targetBentech      = targetBentech;
            this.eventType          = eventType;
            this.workerId           = workerId;
            this.benefitPlanId      = benefitPlanId;
            this.approveForSelected = approveForSelected;
            this.denyForSelected    = denyForSelected;
            this.eoiDecisionDate    = eoiDecisionDate;
        }
    }

    /**
     * Iterates all employer → employee → coverage combinations in the event and
     * returns one {@link MappedFields} per combination.
     *
     * Throws {@link IllegalArgumentException} with the full JSON path if any
     * required field is absent or invalid.
     */
    public static List<MappedFields> mapAll(JsonNode root) {
        log.info("[WorkdayFieldMapper] mapAll — Process START");
        List<MappedFields> results = new ArrayList<>();

        // --- Metadata (shared across all coverages in this event) --------
        JsonNode meta = typeUnwrap(root.path("eventMetaData"), NS_META);
        String messageVersion = requireStr(meta, "messageVersion", "eventMetaData.messageVersion");
        String correlationId  = requireStr(meta, "correlationId",  "eventMetaData.correlationId");
        String groupId        = requireStr(meta, "groupId",        "eventMetaData.groupId");
        String targetBentech  = requireStr(meta, "targetBentech",  "eventMetaData.targetBentech");
        String eventType      = requireStr(meta, "eventType",      "eventMetaData.eventType");
        log.debug("[WorkdayFieldMapper] Metadata extracted — correlationId={}, groupId={}, eventType={}", correlationId, groupId, eventType);

        // --- Navigate to employer array ----------------------------------
        JsonNode eventData    = typeUnwrap(root.path("eventData"), NS_DATA);
        JsonNode rawTrans     = requireField(eventData, "transmission", "eventData.transmission");
        JsonNode transmission = typeUnwrap(rawTrans, NS_TRANS);

        JsonNode employerField = requireField(transmission, "employer", "eventData.transmission.employer");
        JsonNode employers     = toArray(employerField, "eventData.transmission.employer");
        log.debug("[WorkdayFieldMapper] Found {} employer(s) in transmission", employers.size());

        // --- Iterate employers → employees → coverages -------------------
        for (int ei = 0; ei < employers.size(); ei++) {
            JsonNode employer     = employers.get(ei);
            String   employerPath = "employer[" + ei + "]";

            JsonNode employeeField = requireField(employer, "employee", employerPath + ".employee");
            JsonNode employees     = toArray(employeeField, employerPath + ".employee");
            log.debug("[WorkdayFieldMapper] Employer[{}]: found {} employee(s)", ei, employees.size());

            for (int emi = 0; emi < employees.size(); emi++) {
                JsonNode employee     = employees.get(emi);
                String   employeePath = employerPath + ".employee[" + emi + "]";

                String workerId = requireStr(employee, "employeeIdentifier",
                        employeePath + ".employeeIdentifier");

                JsonNode coverageField = requireField(employee, "coverage", employeePath + ".coverage");
                JsonNode coverages     = toArray(coverageField, employeePath + ".coverage");
                log.debug("[WorkdayFieldMapper] Employee[{}] workerId={}: found {} coverage(s)", emi, workerId, coverages.size());

                for (int ci = 0; ci < coverages.size(); ci++) {
                    JsonNode coverage     = coverages.get(ci);
                    String   coveragePath = employeePath + ".coverage[" + ci + "]";

                    String benefitPlanId = requireStr(coverage, "benefitPlanIdentifier",
                            coveragePath + ".benefitPlanIdentifier");

                    JsonNode rawUwStatus = requireField(coverage, "underwritingStatus",
                            coveragePath + ".underwritingStatus");
                    JsonNode uwStatus = typeUnwrap(rawUwStatus, NS_UW_STATUS);

                    String decisionCode = requireStr(uwStatus, "underwritingDecisionCode",
                            coveragePath + ".underwritingStatus.underwritingDecisionCode");
                    log.debug("[WorkdayFieldMapper] Converting decisionCode='{}' for workerId={}, benefitPlanId={}", decisionCode, workerId, benefitPlanId);
                    boolean[] approveAndDeny = translateDecisionCode(decisionCode);

                    String eoiDecisionDate = requireStr(uwStatus, "underwritingDecisionEffectiveDate",
                            coveragePath + ".underwritingStatus.underwritingDecisionEffectiveDate");

                    results.add(new MappedFields(
                            messageVersion, correlationId, groupId, targetBentech, eventType,
                            workerId, benefitPlanId, approveAndDeny[0], approveAndDeny[1], eoiDecisionDate));
                    log.debug("[WorkdayFieldMapper] Mapped coverage — workerId={}, benefitPlanId={}, approve={}, deny={}", workerId, benefitPlanId, approveAndDeny[0], approveAndDeny[1]);
                }
            }
        }

        log.info("[WorkdayFieldMapper] mapAll — Process END — correlationId={}, totalCoverages={}", correlationId, results.size());
        return results;
    }

    /**
     * Translates UnderwritingDecisionCode → (approveForSelected, denyForSelected).
     *
     *   "Approved" → approveForSelected=true,  denyForSelected=false
     *   "Declined"   → approveForSelected=false, denyForSelected=true
     *
     * Throws {@link IllegalArgumentException} for any other value so unrecognised
     * decisions are routed to the DLQ rather than silently producing wrong XML.
     */
    static boolean[] translateDecisionCode(String code) {
        if (code == null) {
            log.warn("[WorkdayFieldMapper] underwritingDecisionCode is null");
            throw new IllegalArgumentException(
                "underwritingDecisionCode is null — expected 'Approved' or 'Declined'");
        }
        String normalized = code.trim();
        if (normalized.equalsIgnoreCase("Approved")) return new boolean[]{true, false};
        if (normalized.equalsIgnoreCase("Declined"))   return new boolean[]{false, true};
        log.warn("[WorkdayFieldMapper] Unrecognised underwritingDecisionCode: '{}'", code);
        throw new IllegalArgumentException(
            "Unrecognised underwritingDecisionCode: '" + code
            + "' — expected 'Approved' or 'Declined'");
    }

    // -------------------------------------------------------------------------
    // Navigation helpers
    // -------------------------------------------------------------------------

    /**
     * Unwraps an Avro named-type wrapper: node → node["qualifiedName"].
     * Falls back to the original node when no wrapper is present (defensive).
     */
    static JsonNode typeUnwrap(JsonNode node, String qualifiedName) {
        if (node == null || node.isMissingNode() || node.isNull()) return MissingNode.getInstance();
        JsonNode inner = node.get(qualifiedName);
        return (inner != null && !inner.isNull()) ? inner : node;
    }

    /**
     * Resolves an Avro array wrapper {"array": [...]} or a plain JSON array.
     * Throws {@link IllegalArgumentException} if absent or empty.
     */
    static JsonNode toArray(JsonNode arrayWrapper, String path) {
        if (arrayWrapper == null || arrayWrapper.isMissingNode() || arrayWrapper.isNull()) {
            throw new IllegalArgumentException("Missing array at '" + path + "'");
        }
        JsonNode arr = arrayWrapper.isArray() ? arrayWrapper : arrayWrapper.path("array");
        if (!arr.isArray() || arr.size() == 0) {
            throw new IllegalArgumentException("Empty or missing array at '" + path + "'");
        }
        return arr;
    }

    /**
     * Returns a required child node; throws if absent or null.
     */
    static JsonNode requireField(JsonNode parent, String field, String path) {
        if (parent == null || parent.isMissingNode() || parent.isNull()) {
            throw new IllegalArgumentException("Missing required field '" + path + "' (parent is absent)");
        }
        JsonNode child = parent.path(field);
        if (child.isMissingNode() || child.isNull()) {
            throw new IllegalArgumentException("Missing required field '" + path + "'");
        }
        return child;
    }

    /**
     * Extracts a required string from an Avro union field {"string": "value"} or a plain text node.
     * Throws {@link IllegalArgumentException} if absent, null, or not a string type.
     */
    static String requireStr(JsonNode parent, String field, String path) {
        if (parent == null || parent.isMissingNode() || parent.isNull()) {
            throw new IllegalArgumentException("Missing required field '" + path + "' (parent is absent)");
        }
        JsonNode f = parent.get(field);
        if (f == null || f.isMissingNode() || f.isNull()) {
            throw new IllegalArgumentException("Missing required field '" + path + "'");
        }
        // Avro union encoding: {"string": "actual value"}
        JsonNode avroStr = f.get("string");
        if (avroStr != null && !avroStr.isNull()) return avroStr.asText();
        // Plain text node
        if (f.isTextual()) return f.asText();
        throw new IllegalArgumentException(
            "Expected string at '" + path + "' but found node type: " + f.getNodeType());
    }
}
