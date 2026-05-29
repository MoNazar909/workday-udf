package com.standardinsurance.eoi.flink.udf;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.MissingNode;

/**
 * Extracts and maps fields from the nested Avro-encoded EOI event JSON to the
 * flat values needed to build the Workday Put_Evidence_of_Insurability SOAP payload.
 *
 * Source → Target mappings
 * ─────────────────────────────────────────────────────────────────────────────
 * eventMetaData.messageVersion
 *   → SOAP bsvc:version attribute
 * eventMetaData.correlationId / groupId / targetBentech / eventType
 *   → output envelope fields
 * eventData.transmission.employer[0].employee[0].employeeIdentifier
 *   → Worker_Reference ID (bsvc:type="Employee_ID")
 * eventData.transmission.employer[0].employee[0].coverage[0].benefitPlanIdentifier
 *   → Benefit_Plan_Reference ID (bsvc:type="Benefit_Plan_ID")
 * eventData.transmission.employer[0].employee[0].coverage[0]
 *     .underwritingStatus.underwritingDecisionCode
 *   → Approve_for_selected / Deny_for_selected (see translateDecisionCode)
 * eventData.transmission.employer[0].employee[0].coverage[0]
 *     .underwritingStatus.underwritingDecisionEffectiveDate
 *   → EOI_Approve_Or_Deny_Date
 *
 * Avro JSON encoding conventions handled here:
 *   Union string fields  : {"string": "value"}
 *   Union int fields     : {"int": 1}
 *   Named-type wrappers  : {"com.qualified.TypeName": { ... }}
 *   Array wrappers       : {"array": [ ... ]}
 *
 * Only the first employer / employee / coverage element is processed.
 */
public class WorkdayFieldMapper {

    static final String NS_META      = "com.standardinsurance.eoi.EventMetaData";
    static final String NS_DATA      = "com.standardinsurance.eoi.EventData";
    static final String NS_TRANS     = "com.standardinsurance.eoi.Transmission";
    static final String NS_UW_STATUS = "com.standardinsurance.eoi.UnderwritingStatus";

    /** Immutable result of a successful field extraction. */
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
     * Extracts and maps all fields required for the Workday SOAP payload.
     * Throws {@link IllegalArgumentException} with the full JSON path if a required field is absent.
     */
    public static MappedFields map(JsonNode root) {

        // --- Metadata --------------------------------------------------------
        JsonNode meta = typeUnwrap(root.path("eventMetaData"), NS_META);

        String messageVersion = requireStr(meta, "messageVersion", "eventMetaData.messageVersion");
        String correlationId  = requireStr(meta, "correlationId",  "eventMetaData.correlationId");
        String groupId        = requireStr(meta, "groupId",        "eventMetaData.groupId");
        String targetBentech  = requireStr(meta, "targetBentech",  "eventMetaData.targetBentech");
        String eventType      = requireStr(meta, "eventType",      "eventMetaData.eventType");

        // --- Navigate to employee --------------------------------------------
        JsonNode eventData    = typeUnwrap(root.path("eventData"), NS_DATA);
        JsonNode rawTrans     = requireField(eventData, "transmission", "eventData.transmission");
        JsonNode transmission = typeUnwrap(rawTrans, NS_TRANS);

        JsonNode employerArr  = requireField(transmission, "employer",
                "eventData.transmission.employer");
        JsonNode employer     = firstElement(employerArr,
                "eventData.transmission.employer");

        JsonNode employeeArr  = requireField(employer, "employee",
                "eventData.transmission.employer[0].employee");
        JsonNode employee     = firstElement(employeeArr,
                "eventData.transmission.employer[0].employee");

        String workerId = requireStr(employee, "employeeIdentifier",
                "eventData.transmission.employer[0].employee[0].employeeIdentifier");

        // --- Navigate to coverage --------------------------------------------
        JsonNode coverageArr = requireField(employee, "coverage",
                "eventData.transmission.employer[0].employee[0].coverage");
        JsonNode coverage    = firstElement(coverageArr,
                "eventData.transmission.employer[0].employee[0].coverage");

        String benefitPlanId = requireStr(coverage, "benefitPlanIdentifier",
                "eventData.transmission.employer[0].employee[0].coverage[0].benefitPlanIdentifier");

        // --- Underwriting status ---------------------------------------------
        JsonNode rawUwStatus = requireField(coverage, "underwritingStatus",
                "eventData.transmission.employer[0].employee[0].coverage[0].underwritingStatus");
        JsonNode uwStatus = typeUnwrap(rawUwStatus, NS_UW_STATUS);

        String decisionCode = requireStr(uwStatus, "underwritingDecisionCode",
                "eventData.transmission.employer[0].employee[0].coverage[0].underwritingStatus.underwritingDecisionCode");
        boolean[] approveAndDeny = translateDecisionCode(decisionCode);

        String eoiDecisionDate = requireStr(uwStatus, "underwritingDecisionEffectiveDate",
                "eventData.transmission.employer[0].employee[0].coverage[0].underwritingStatus.underwritingDecisionEffectiveDate");

        return new MappedFields(
                messageVersion, correlationId, groupId, targetBentech, eventType,
                workerId, benefitPlanId, approveAndDeny[0], approveAndDeny[1], eoiDecisionDate);
    }

    /**
     * Translates UnderwritingDecisionCode → (approveForSelected, denyForSelected).
     *
     *   "Approved" → approveForSelected=true,  denyForSelected=false
     *   "Denied"   → approveForSelected=false, denyForSelected=true
     *
     * Throws {@link IllegalArgumentException} for any other value so unrecognised
     * decisions are routed to the DLQ rather than silently producing wrong XML.
     */
    static boolean[] translateDecisionCode(String code) {
        if (code == null) {
            throw new IllegalArgumentException(
                "underwritingDecisionCode is null — expected 'Approved' or 'Denied'");
        }
        switch (code.trim()) {
            case "Approved": return new boolean[]{true, false};
            case "Denied":   return new boolean[]{false, true};
            default:
                throw new IllegalArgumentException(
                    "Unrecognised underwritingDecisionCode: '" + code
                    + "' — expected 'Approved' or 'Denied'");
        }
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
     * Returns the first element from an Avro array node {"array": [...]} or a plain JSON array.
     * Throws {@link IllegalArgumentException} if absent or empty.
     */
    static JsonNode firstElement(JsonNode arrayWrapper, String path) {
        if (arrayWrapper == null || arrayWrapper.isMissingNode() || arrayWrapper.isNull()) {
            throw new IllegalArgumentException("Missing array at '" + path + "'");
        }
        JsonNode arr = arrayWrapper.isArray() ? arrayWrapper : arrayWrapper.path("array");
        if (!arr.isArray() || arr.size() == 0) {
            throw new IllegalArgumentException("Empty or missing array at '" + path + "'");
        }
        return arr.get(0);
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
