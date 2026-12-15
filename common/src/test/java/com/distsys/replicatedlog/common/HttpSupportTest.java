package com.distsys.replicatedlog.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

public class HttpSupportTest {

    @Test 
    void parsePortPassValidNumber() {
        assertEquals(8080, HttpSupport.parsePort("8080"));
    }
 
    @Test 
    void parsePortRejectsCharLiterals() {
        assertThrows(IllegalArgumentException.class, () -> HttpSupport.parsePort("qwerty"));

        assertThrows(IllegalArgumentException.class, () -> HttpSupport.parsePort("_1"));
    }

    @Test
    void parsePortRejectsNumberOutOfRange() {
        assertThrows(IllegalArgumentException.class, () -> HttpSupport.parsePort("65536"));

        assertThrows(IllegalArgumentException.class, () -> HttpSupport.parsePort("0"));
    }

    @Test
    void parseSecondariesReadsLogicalNamesInConfigurationOrder() {
        Map<String, String> secondaries = HttpSupport.parseSecondaries(
                "secondary2=http://secondary2:8080, secondary1=http://secondary1:8080");

        assertEquals(List.of("secondary2", "secondary1"), List.copyOf(secondaries.keySet()));
        assertEquals("http://secondary1:8080", secondaries.get("secondary1"));
    }

    @Test
    void parseSecondariesNamesUnnamedEntriesByPosition() {
        Map<String, String> secondaries = HttpSupport.parseSecondaries("http://localhost:8081,http://localhost:8082");

        assertEquals(Map.of("secondary1", "http://localhost:8081", "secondary2", "http://localhost:8082"), secondaries);
    }

    @Test
    void parseSecondariesRejectsInvalidConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> HttpSupport.parseSecondaries(" , "));
        assertThrows(IllegalArgumentException.class, () -> HttpSupport.parseSecondaries("=http://localhost:8081"));
        assertThrows(IllegalArgumentException.class, () -> HttpSupport.parseSecondaries("secondary1="));
        assertThrows(IllegalArgumentException.class,
                () -> HttpSupport.parseSecondaries("s1=http://localhost:8081,s1=http://localhost:8082"));
    }



    /* ---- parseWriteConcern (Milestone 9, design doc section 1) ---- */

    /* Master + 2 secondaries, as in Docker: valid w is 1, 2 or 3 */
    private static final int MAX_W = 3;

    @Test
    void writeConcernDefaultsToOneWhenAbsent() {
        assertEquals(1, HttpSupport.parseWriteConcern(body("{\"message\":\"m\"}"), MAX_W));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3})
    void writeConcernAcceptsEveryValueFromOneToMax(int w) {
        assertEquals(w, HttpSupport.parseWriteConcern(body("{\"message\":\"m\",\"w\":" + w + "}"), MAX_W));
    }

    /* Strict: only integer literals. 3.0 and 3e0 have an integral value, but are rejected like 2.5 */
    @ParameterizedTest(name = "w={0}")
    @ValueSource(strings = {"3.0", "3e0", "3E0", "30e-1"})
    void writeConcernRejectsIntegralValuesWrittenAsDecimals(String w) {
        IllegalArgumentException e = rejected(w);
        assertTrue(e.getMessage().contains("integer literal"), e.getMessage());
    }

    @ParameterizedTest(name = "w={0}")
    @ValueSource(strings = {"0", "-1", "4", "1000"})
    void writeConcernRejectsValuesOutsideOneToMax(String w) {
        IllegalArgumentException e = rejected(w);
        assertTrue(e.getMessage().contains("between 1 and 3"), e.getMessage());
    }

    /* Gson's getAsInt would truncate 2.5 to 2 and wrap huge values; neither may become a valid w */
    @ParameterizedTest(name = "w={0}")
    @ValueSource(strings = {"2.5", "1e30", "4294967298", "-4294967295"})
    void writeConcernRejectsNumbersThatAreNotSmallIntegers(String w) {
        rejected(w);
    }

    @ParameterizedTest(name = "w={0}")
    @ValueSource(strings = {"\"2\"", "true", "{}", "[]", "[2]"})
    void writeConcernRejectsNonNumbers(String w) {
        IllegalArgumentException e = rejected(w);
        assertTrue(e.getMessage().contains("must be a JSON number"), e.getMessage());
    }

    /* Present but null is not "absent": it usually hides a client bug (design doc, section 1) */
    @Test
    void writeConcernRejectsExplicitNull() {
        rejected("null");
    }

    @Test
    void writeConcernErrorNamesTheValueSent() {
        IllegalArgumentException e = rejected("\"two\"");
        assertTrue(e.getMessage().contains("\"two\""), e.getMessage());
    }

    private static IllegalArgumentException rejected(String w) {
        return assertThrows(IllegalArgumentException.class,
                () -> HttpSupport.parseWriteConcern(body("{\"message\":\"m\",\"w\":" + w + "}"), MAX_W));
    }

    private static JsonObject body(String json) {
        return JsonParser.parseString(json).getAsJsonObject();
    }

    /* ---- delay configuration (Milestone 9, design doc section 11) ---- */

    @Test
    void delayRangeDefaultsToTheFixedDefaultWhenNothingIsSet() {
        assertEquals(DelayRange.fixed(5000), HttpSupport.parseDelayRange(null, null, null, "5000"));
    }

    @Test
    void delayRangeReadsTheIteration1FixedVariable() {
        DelayRange delay = HttpSupport.parseDelayRange(null, null, "250", "5000");

        assertEquals(DelayRange.fixed(250), delay);
        assertTrue(delay.isFixed());
    }

    @Test
    void delayRangeReadsMinAndMax() {
        DelayRange delay = HttpSupport.parseDelayRange("5000", " 10000 ", null, "0");

        assertEquals(new DelayRange(5000, 10000), delay);
        assertEquals("5000..10000ms", delay.toString());
    }

    @Test
    void delayRangeRejectsHalfARange() {
        assertThrows(IllegalArgumentException.class, () -> HttpSupport.parseDelayRange("5000", null, null, "0"));
        assertThrows(IllegalArgumentException.class, () -> HttpSupport.parseDelayRange(null, "10000", null, "0"));
    }

    @Test
    void delayRangeRejectsMixingFixedAndRange() {
        assertThrows(IllegalArgumentException.class, () -> HttpSupport.parseDelayRange("1", "2", "3", "0"));
    }

    @Test
    void delayRangeRejectsInvalidValues() {
        assertThrows(IllegalArgumentException.class, () -> HttpSupport.parseDelayRange("10000", "5000", null, "0"), "min > max");
        assertThrows(IllegalArgumentException.class, () -> HttpSupport.parseDelayRange("-1", "5", null, "0"), "negative");
        assertThrows(IllegalArgumentException.class, () -> HttpSupport.parseDelayRange("a", "5", null, "0"), "not a number");
        assertThrows(IllegalArgumentException.class, () -> HttpSupport.parseDelayRange(null, null, "-5", "0"), "negative fixed");
    }

    @Test
    void delayRangeRecordValidatesItself() {
        assertThrows(IllegalArgumentException.class, () -> new DelayRange(-1, 5));
        assertThrows(IllegalArgumentException.class, () -> new DelayRange(10, 5));
        assertEquals("0ms", DelayRange.fixed(0).toString());
    }
}
