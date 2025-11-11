package ServerClients;

/*
 * Click nbfs://nbhost/SystemFileSystem/Templates/Licenses/license-default.txt to change this license
 * Click nbfs://nbhost/SystemFileSystem/Templates/Classes/Class.java to edit this template
 */

import java.io.*;
import java.net.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class Server {
    private static final ConcurrentMap<Integer, ClientHandler> clients = new ConcurrentHashMap<>();
    private static final AtomicInteger nextId = new AtomicInteger(1);
    private static volatile boolean running = true;

    public static void main(String[] args) {
        int port = 5000;

        try (ServerSocket serverSocket = new ServerSocket(port)) {
            System.out.println("Server started on port " + port);

            // Thread qui accepte les connexions entrantes
            Thread acceptThread = new Thread(() -> {
                while (running) {
                    try {
                        Socket clientSocket = serverSocket.accept();
                        int id = nextId.getAndIncrement();
                        ClientHandler handler = new ClientHandler(id, clientSocket);
                        clients.put(id, handler);
                        new Thread(handler).start();
                        System.out.println("Client " + id + " connected.");
                    } catch (IOException e) {
                        if (running) {
                            System.out.println("Accept error: " + e.getMessage());
                        }
                        // si running==false, serverSocket.close() a été appelé pour arrêter
                    }
                }
            });
            acceptThread.start();

            // Boucle console pour l'opérateur serveur : commandes
            try (BufferedReader console = new BufferedReader(new InputStreamReader(System.in))) {
                String line;
                printHelp();
                while ((line = console.readLine()) != null) {
                    line = line.trim();
                    if (line.isEmpty()) continue;

                    if ("list".equalsIgnoreCase(line)) {
                        System.out.println("Clients connected: " + clients.keySet());
                    } else if (line.startsWith("send ")) {
                        // format: send <id> <message>
                        String[] parts = line.split(" ", 3);
                        if (parts.length < 3) {
                            System.out.println("Usage: send <id> <message>");
                            continue;
                        }
                        int id = Integer.parseInt(parts[1]);
                        ClientHandler ch = clients.get(id);
                        if (ch != null) {
                            ch.sendMessage("[Server -> you] " + parts[2]);
                        } else {
                            System.out.println("Client " + id + " not found.");
                        }
                    } else if (line.startsWith("broadcast ")) {
                        String msg = line.substring("broadcast ".length());
                        broadcast("[Server broadcast] " + msg);
                    } else if ("help".equalsIgnoreCase(line)) {
                        printHelp();
                    } else if ("quit".equalsIgnoreCase(line) || "exit".equalsIgnoreCase(line)) {
                        System.out.println("Shutting down server...");
                        running = false;
                        // fermer tous les clients
                        for (ClientHandler ch : clients.values()) {
                            ch.close();
                        }
                        // fermer server socket en quittant le try-with-resources
                        break;
                    } else {
                        System.out.println("Unknown command. Type 'help' for commands.");
                    }
                }
            } catch (IOException e) {
                e.printStackTrace();
            }

            // attendre la fin de l'acceptThread (serverSocket.close() déclenchera une exception dedans)
            try {
                acceptThread.join();
            } catch (InterruptedException ignored) {}

            System.out.println("Server stopped.");
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    private static void broadcast(String message) {
        for (ClientHandler ch : clients.values()) {
            ch.sendMessage(message);
        }
    }

    private static void printHelp() {
        System.out.println("Commands:");
        System.out.println("  list                 -> show connected client ids");
        System.out.println("  send <id> <message>  -> send a private message to client <id>");
        System.out.println("  broadcast <message>  -> send message to all clients");
        System.out.println("  help                 -> show this help");
        System.out.println("  quit                 -> stop server");
    }

    // ----- ClientHandler -----
    private static class ClientHandler implements Runnable {
        private final int id;
        private final Socket socket;
        private final DataInputStream in;
        private final DataOutputStream out;
        private volatile boolean active = true;

        ClientHandler(int id, Socket socket) throws IOException {
            this.id = id;
            this.socket = socket;
            this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
            this.out = new DataOutputStream(socket.getOutputStream());
        }

        @Override
        public void run() {
            try {
                String msg;
                while (active) {
                    try {
                        msg = in.readUTF(); // bloque jusqu'à réception
                    } catch (EOFException eof) {
                        break;
                    }
                    if (msg == null) break;
                    if ("Over".equalsIgnoreCase(msg.trim())) {
                        System.out.println("Client " + id + " sent Over -> disconnecting.");
                        break;
                    }
                    // afficher le message côté serveur avec l'id du client
                    System.out.println("[Client " + id + "] " + msg);
                    // Optionnel: répondre automatiquement (echo) — ici on n'envoie rien automatiquement
                }
            } catch (IOException e) {
                System.out.println("Connection error with client " + id + ": " + e.getMessage());
            } finally {
                close();
            }
        }

        // méthode appelée par le serveur pour envoyer un message à ce client
        public synchronized void sendMessage(String message) {
            if (!active) return;
            try {
                out.writeUTF(message);
            } catch (IOException e) {
                System.out.println("Failed to send to client " + id + ": " + e.getMessage());
                close();
            }
        }

        // ferme proprement cette connexion
        public synchronized void close() {
            if (!active) return;
            active = false;
            try {
                in.close();
            } catch (IOException ignored) {}
            try {
                out.close();
            } catch (IOException ignored) {}
            try {
                socket.close();
            } catch (IOException ignored) {}
            clients.remove(id);
            System.out.println("Client " + id + " disconnected and removed.");
        }
    }
}

