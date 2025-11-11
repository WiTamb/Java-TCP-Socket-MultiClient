/*
 * Click nbfs://nbhost/SystemFileSystem/Templates/Licenses/license-default.txt to change this license
 * Click nbfs://nbhost/SystemFileSystem/Templates/Classes/Class.java to edit this template
 */
package ServerClients;
import java.io.*;
import java.net.*;

public class Client {
    public static void main(String[] args) {
        String host = "127.0.0.1";
        int port = 5000;

        try (Socket socket = new Socket(host, port);
             DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
             DataOutputStream out = new DataOutputStream(socket.getOutputStream());
             BufferedReader console = new BufferedReader(new InputStreamReader(System.in))) {

            System.out.println("Connected to server " + host + ":" + port);

            // Thread qui lit ce que le serveur envoie
            Thread readThread = new Thread(() -> {
                try {
                    String msg;
                    while ((msg = in.readUTF()) != null) {
                        System.out.println("[Server] " + msg);
                    }
                } catch (IOException e) {
                    System.out.println("Disconnected from server.");
                }
            });
            readThread.start();

            // boucle principale : envoie des messages tapés
            String line;
            while ((line = console.readLine()) != null) {
                out.writeUTF(line);
                if ("Over".equalsIgnoreCase(line.trim())) {
                    break;
                }
            }

            System.out.println("Client closing...");
        } catch (IOException e) {
            e.printStackTrace();
        }
    }
}

