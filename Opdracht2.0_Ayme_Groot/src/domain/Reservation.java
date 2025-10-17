package domain;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Represents a reservation of meeting rooms in a building.
 * JSON-serializable with Jackson.
 */
public class Reservation {
    private String reservationId;
    private String buildingId;
    private String customerId;
    private int numberOfRooms;
    private ReservationStatus status;

    // No-arg constructor for Jackson
    public Reservation() {}

    @JsonCreator
    public Reservation(
            @JsonProperty("reservationId") String reservationId,
            @JsonProperty("buildingId") String buildingId,
            @JsonProperty("customerId") String customerId,
            @JsonProperty("numberOfRooms") int numberOfRooms,
            @JsonProperty("status") ReservationStatus status) {
        this.reservationId = reservationId;
        this.buildingId = buildingId;
        this.customerId = customerId;
        this.numberOfRooms = numberOfRooms;
        this.status = status;
    }

    public String getReservationId() { return reservationId; }
    public String getBuildingId() { return buildingId; }
    public String getCustomerId() { return customerId; }
    public int getNumberOfRooms() { return numberOfRooms; }
    public ReservationStatus getStatus() { return status; }

    public void setReservationId(String reservationId) { this.reservationId = reservationId; }
    public void setBuildingId(String buildingId) { this.buildingId = buildingId; }
    public void setCustomerId(String customerId) { this.customerId = customerId; }
    public void setNumberOfRooms(int numberOfRooms) { this.numberOfRooms = numberOfRooms; }
    public void setStatus(ReservationStatus status) { this.status = status; }
}