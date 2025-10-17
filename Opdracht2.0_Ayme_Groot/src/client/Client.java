package client;

import domain.*;
import util.Constants;
import client.RPCClient;

import java.util.ArrayList;
import java.util.List;
import java.util.Scanner;

public class Client {
    private final List<String> reservationIds = new ArrayList<>();
    private final Scanner scanner = new Scanner(System.in);
    private String clientId;

    // request list of buildings from server and print them
    public void requestBuildingsList() {
        try (RPCClient rpc = new RPCClient()) {
            List<BuildingInfo> buildings = rpc.getBuildings();
            System.out.println("\n=== Registered Buildings ===");
            for (var building : buildings) {
                System.out.printf("Name: %s, ID: %s%n", building.buildingName(), building.buildingId());
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }


    // get building name and number of rooms to reserve
    public void reserveRoom() {
        System.out.print("Enter Building name: ");
        String buildingName = scanner.next();
        System.out.print("Enter number of rooms: ");
        int numberOfRooms = scanner.nextInt();

        try (RPCClient rpc = new RPCClient()) {
            Reservation reservation = rpc.reserveRooms(buildingName, clientId, numberOfRooms);
            if (reservation.getStatus() == ReservationStatus.PENDING) {
                reservationIds.add(reservation.getReservationId());
                System.out.println("✓ Reservation successful! ID: " + reservation.getReservationId());
                System.out.println("  Please confirm to finalize.");
            } else {
                System.out.println("✗ Reservation failed: " + reservation.getStatus());
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    // make list of pending reservations and confirm one
    public void confirmReservation() {
        if (reservationIds.isEmpty()) {
            System.out.println("No reservations to confirm.");
            return;
        }
        System.out.println("Select reservation:");
        for (int i = 0; i < reservationIds.size(); i++) {
            System.out.println((i + 1) + ") " + reservationIds.get(i));
        }
        int choice = scanner.nextInt() - 1;
        String resId = reservationIds.get(choice);

        try (RPCClient rpc = new RPCClient()) {
            ActionResult result = rpc.confirmReservation(resId, clientId);
            System.out.println((result.success() ? "✓ " : "✗ ") + result.message());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }


    // make list of reservations and select one to cancel
    public void cancelReservation() {
        if (reservationIds.isEmpty()) {
            System.out.println("No reservations to cancel.");
            return;
        }
        System.out.println("Select reservation:");
        for (int i = 0; i < reservationIds.size(); i++) {
            System.out.println((i + 1) + ") " + reservationIds.get(i));
        }
        int choice = scanner.nextInt() - 1;
        String resId = reservationIds.get(choice);

        try (RPCClient rpc = new RPCClient()) {
            ActionResult result = rpc.cancelReservation(resId, clientId);
            System.out.println((result.success() ? "✓ " : "✗ ") + result.message());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public static void main(String[] args) {
        Client client = new Client();
        System.out.print("Enter your Client ID: ");
        client.clientId = client.scanner.next();

        while (true) {
            System.out.println("\n1) Request Buildings List");
            System.out.println("2) Reserve a room");
            System.out.println("3) Confirm reservation");
            System.out.println("4) Cancel a reservation");
            System.out.println("5) Exit");
            System.out.print("Choose option: ");
            int number = client.scanner.nextInt();

            switch (number) {
                case 1 -> client.requestBuildingsList();
                case 2 -> client.reserveRoom();
                case 3 -> client.confirmReservation();
                case 4 -> client.cancelReservation();
                case 5 -> { System.out.println("Exiting..."); return; }
                default -> System.out.println("Invalid option.");
            }
        }
    }
}