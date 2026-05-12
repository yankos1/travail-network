package be.ephec.network.sender;

import be.ephec.network.protocol.Paquet;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.net.*;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;

public class Sender {

    private static final int CHUNK_SIZE = 512;
    private static final int MAX_ATTEMPTS = 3;
    private DatagramSocket socket;
    private InetAddress receiverAddress;
    private int receiverPort;
    private int currentSeqNum;

    private static final int windowSize = 256;
    Map<Integer, Paquet> paquetNonAck = new HashMap<>();

    private int baseSeqNum;

    private int lastAckNum = -1;
    private int retransmissionAttempts = 0;
    private int duplicateAckCount = 0;
    private int lastAckPacketSeq = -1;


    static void main(String[] args) {
        if (args.length != 3) {
            System.err.println("Usage: Emetteur <ip> <port> <fichier>");
            return;
        }
        String ip = args[0];
        int port = Integer.parseInt(args[1]);
        String filePath = args[2];

        new Sender().start(ip, port, filePath);
    }

    public void start(String ip, int port, String fichier) {

        try {
            this.socket = new DatagramSocket();
            this.receiverAddress = InetAddress.getByName(ip);
            this.receiverPort = port;
            this.currentSeqNum = new Random().nextInt(65536);

            //ouverture
            if (!performHandShake()) {
                System.err.println("Erreur de connexion : apres 3 tentatives");
                return;
            }

            // envoie du fichier
            boolean succes = sendFile(fichier);

            //fermeture
            if (succes){
                performClosing();
            }

        } catch (IOException e) {
            System.err.println(e.getMessage());
        } finally {
            if (socket != null && !socket.isClosed()) {
                socket.close();
                System.out.println("Socket sender fermé");
            }
        }

    }

    private boolean  sendFile(String filePath) throws IOException {
        File file = new File(filePath);
        try (FileInputStream fis = new FileInputStream(file)) {
            byte[] buffer = new byte[CHUNK_SIZE];

            boolean endOfFile = false;
            socket.setSoTimeout(2000);

            while (!endOfFile || !paquetNonAck.isEmpty()) {
                //remplir la window
                while (!endOfFile && paquetNonAck.size() < windowSize) {
                    int bytesRead =  fis.read(buffer);

                    if (bytesRead == -1) {
                        endOfFile = true;
                        break;
                    }

                    byte[] data = Arrays.copyOf(buffer, bytesRead);
                    Paquet paquet = new Paquet(currentSeqNum, false, false, false, false, data);

                    sendPacket(paquet);

                    paquetNonAck.put(currentSeqNum, paquet);
                    System.out.println("[SEND DATA] seq=" + currentSeqNum);
                    currentSeqNum = Paquet.nextSeq(currentSeqNum);
                }
                //attendre ack
                try {

                    Paquet ack = receivePacket();

                    if (ack.isAck() &&
                            ack.getData() != null &&
                            ack.getData().length == 2) {
                        //ack valide = connexion fonctionne donc compteur timeout reset
                        retransmissionAttempts = 0;

                        int ackNum = ((ack.getData()[0] & 0xFF) << 8) | (ack.getData()[1] & 0xFF);

                        //3 ack dupliqués
                        if (ackNum == lastAckNum && ack.getSeqNum() != lastAckPacketSeq) {
                            duplicateAckCount++;
                        } else {
                            lastAckNum = ackNum;
                            duplicateAckCount = 1;
                        }

                        lastAckPacketSeq = ack.getSeqNum();

                        if (duplicateAckCount == MAX_ATTEMPTS) {
                            System.err.println("3 duplicate ACK -> retransmission");

                            retransmitUnackedPackets();
                            duplicateAckCount = 0;
                        }

                        System.out.println("[ACK] " + ackNum);

                        //supprimer paquets confirmés
                        paquetNonAck.entrySet().removeIf(
                                entry -> entry.getKey() <= ackNum
                        );

                        baseSeqNum = Paquet.nextSeq(ackNum);
                    }

                    //si aucun ack recu avant le timeout on considere que le pacquet est perdus, les paquets non confirmés sont retransmis
                } catch (SocketTimeoutException e) {
                    retransmissionAttempts++;

                    System.err.println("Timeout : tentative " + retransmissionAttempts);

                    if (retransmissionAttempts >= MAX_ATTEMPTS) {
                        System.err.println("Echec de transmission après 3 tentatives");
                        return false;
                    }
                    retransmitUnackedPackets();
                }
            }
        }
        return true;
    }

    private boolean performHandShake() throws IOException {
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            System.out.println("Envoie SYN (tentative " + (attempt) + ")");

            //envoyer SYN
            Paquet syn = new Paquet(currentSeqNum, true, false, false, false, null);
            sendPacket(syn);

            socket.setSoTimeout(3000);
            try {
                //attendre SYN+ACK
                Paquet reponse = receivePacket();

                //verifier SYN +ACK
                if (reponse.isSyn() && reponse.isAck()) {

                    currentSeqNum = Paquet.nextSeq(currentSeqNum);

                    //envoyer ACK final
                    Paquet ack = new Paquet(currentSeqNum, false, true, false, false, null);
                    sendPacket(ack);
                    currentSeqNum = Paquet.nextSeq(currentSeqNum);

                    socket.setSoTimeout(0);
                    System.out.println("connexion établie");
                    return true;
                }
            } catch (SocketTimeoutException e) {
                System.out.println("tentative " + attempt + " échouée");
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
        return false;
    }

    private void performClosing() throws IOException {
        //envoyer FIN
        Paquet fin = new Paquet(currentSeqNum, false, false, true, false, null);
        sendPacket(fin);
        currentSeqNum = Paquet.nextSeq(currentSeqNum);
        System.out.println("[SEND] FIN");

        try {
            Paquet finAck = receivePacket();
            if (finAck.isAck() && finAck.isFin()) {
                Paquet ack = new Paquet(currentSeqNum, false, true, false, false, null);
                sendPacket(ack);
                System.out.println("connexion fermée normalement");
            } else {
                System.err.println("Reponse de fermeture inattendue : " + finAck);
            }
        } catch (IOException e) {
            System.err.println("Erreur lors de la fermeture -");
        }
    }

    private void sendPacket(Paquet p) throws IOException {
            byte[] bytes = p.toBytes();

            DatagramPacket dp = new DatagramPacket(bytes, bytes.length, receiverAddress, receiverPort);
            socket.send(dp);
    }

    private Paquet receivePacket() throws IOException {
        byte[] buf = new byte[65536];
        DatagramPacket dp = new DatagramPacket(buf, buf.length);
        socket.receive(dp);

        Paquet paquet = Paquet.fromBytes(Arrays.copyOf(dp.getData(), dp.getLength()));

        System.out.println(
                "[RECU] " +
                        dp.getAddress().getHostAddress() +
                        ":" +
                        dp.getPort() +
                        " | seq=" + paquet.getSeqNum() +
                        " SYN=" + paquet.isSyn() +
                        " ACK=" + paquet.isAck() +
                        " FIN=" + paquet.isFin() +
                        " RST=" + paquet.isRst()
        );

        return paquet;
    }

    private void retransmitUnackedPackets() throws IOException {
        for (Paquet p : paquetNonAck.values()) {

            System.out.println("[RETRANSMISSION] seq=" + p.getSeqNum());

            sendPacket(p);
        }
    }
}


