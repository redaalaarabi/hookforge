package io.hookforge.server;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/** The JSON body of every delivery. Built once at fan-out, so retries send identical bytes. */
final class Envelope {
  static final ObjectMapper JSON = JsonMapper.builder().build();

  private Envelope() {}

  static String event(String type, String eventId, String lane, long seq, String entityId, long entityVersion, String dataJson) {
    ObjectNode n = JSON.createObjectNode();
    n.put("type", type);
    n.put("event_id", eventId);
    n.put("lane", lane);
    n.put("seq", seq);
    n.put("entity_id", entityId);
    n.put("entity_version", entityVersion);
    n.set("data", JSON.readTree(dataJson));
    return JSON.writeValueAsString(n);
  }

  static JsonNode parse(String json) {
    return JSON.readTree(json);
  }
}
