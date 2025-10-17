package domain;

import java.util.List;

/**
 * Info about a building (used in JSON responses)
 */
public record BuildingInfo(String buildingId, String buildingName, List<String> rooms) {}