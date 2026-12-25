/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The JSON reader and writer: what Kibana sends is read whole, so how deep it nests has a limit. */
class JsonTests {

    @Test
    void readsAndWritesBack() {
        String json = "{\"a\":[1,-2.5,\"x\\n\\\"y\\\"\",true,false,null,{\"b\":{}},[]],\"big\":\"12345678901234567890\"}";
        Object parsed = Json.parse(" " + json.replace(",", " ,\n") + " ");
        assertEquals(json, Json.write(parsed));
        assertEquals(Map.of("k", List.of(1L, 2L)), Json.parse("{\"k\":1,\"k\":2}"));
        assertEquals("12345678901234567890", Json.parse("12345678901234567890"));
        assertEquals("é", Json.parse("\"\\u00e9\""));
        for (String bad : List.of("", "{", "[1,", "{\"a\"}", "tru", "[1] 2", "\"open", "{\"a\":1,}")) {
            assertThrows(IllegalArgumentException.class, () -> Json.parse(bad), bad);
        }
    }

    @Test
    void nestingUpToTheLimitIsRead() {
        Object lists = Json.parse("[".repeat(200) + "]".repeat(200));
        assertEquals("[".repeat(200) + "]".repeat(200), Json.write(lists));
        String objects = "{\"a\":".repeat(199) + "{}" + "}".repeat(199);
        assertEquals(objects, Json.write(Json.parse(objects)));
        // siblings don't count, only what is open at once
        assertEquals(1000, ((List<?>) Json.parse("[" + "[[1]],".repeat(999) + "[[1]]]")).size());
    }

    @Test
    void nestingPastTheLimitIsAnErrorNotAStackOverflow() {
        for (String json : List.of(
            "[".repeat(201) + "]".repeat(201),
            "{\"a\":".repeat(200) + "{}" + "}".repeat(200),
            "[".repeat(100_000),
            "{\"a\":".repeat(100_000),
            "[{\"a\":".repeat(50_000)
        )) {
            String message = assertThrows(IllegalArgumentException.class, () -> Json.parse(json)).getMessage();
            assertTrue(message.contains("nested deeper than 200"), message);
        }
    }

    @Test
    void writingPastTheLimitIsAnErrorNotAStackOverflow() {
        for (int depth : new int[] { 201, 100_000 }) {
            Object list = new ArrayList<>();
            Object map = new HashMap<>();
            for (int i = 1; i < depth; i++) {
                List<Object> outerList = new ArrayList<>();
                outerList.add(list);
                list = outerList;
                Map<String, Object> outerMap = new HashMap<>();
                outerMap.put("a", map);
                map = outerMap;
            }
            for (Object deep : new Object[] { list, map }) {
                String message = assertThrows(IllegalArgumentException.class, () -> Json.write(deep)).getMessage();
                assertTrue(message.contains("nested deeper than 200"), message);
            }
        }
    }
}
