package domain;

public record CancelRequest(String reservationId, String clientId) {}