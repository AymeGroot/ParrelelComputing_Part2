package domain;

public record ReservationRequest(String buildingName, String clientId, int numberOfRooms) {}