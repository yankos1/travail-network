package be.ephec.network.sender;

import be.ephec.network.protocol.Paquet;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.net.*;
import java.util.Arrays;
import java.util.Random;

public class Sender {

    private static final int CHUNK_SIZE = 512;
    private static final int MAX_ATTEMPTS = 3;
    private DatagramSocket socket;
    private InetAddress receiverAddress;
    private int receiverPort;
    private int currentSeqNum;

    int windowSize = 256;

    private int lastAckNum = -1;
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
            sendFile(fichier);

            //fermeture
            performClosing();

        } catch (IOException e) {
            System.err.println(e.getMessage());
        } finally {
            if (socket != null && !socket.isClosed()) {
                socket.close();
                System.out.println("Socket sender fermé");
            }
        }

    }

    private void sendFile(String filePath) throws IOException {
        File file = new File(filePath);
        try (FileInputStream fis = new FileInputStream(file)) {
            byte[] buffer = new byte[CHUNK_SIZE];
            int bytesRead;

            while ((bytesRead = fis.read(buffer)) != -1) {
                byte[] data = new byte[bytesRead];
                System.arraycopy(buffer, 0, data, 0, bytesRead);
                Paquet paquet = new Paquet(currentSeqNum, false, false, false, false, data);

                //fiable
                sendAndWaitAck(paquet);
                currentSeqNum = Paquet.nextSeq(currentSeqNum);
            }
        }
    }

    private boolean performHandShake() throws SocketException {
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

    private void sendPacket(Paquet p) {
        try {
            byte[] bytes = p.toBytes();
            DatagramPacket dp = new DatagramPacket(bytes, bytes.length, receiverAddress, receiverPort);
            socket.send(dp);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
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

    private void sendAndWaitAck(Paquet p) {
        boolean ackRecu = false;

        while (!ackRecu) {
            System.out.println("[SEND DATA] seq=" + p.getSeqNum());
            sendPacket(p);

            try {
                socket.setSoTimeout(3000);

                while (true) {
                    Paquet ack = receivePacket();
                    if (ack.isAck() && ack.getData() != null && ack.getData().length == 2) {
                        int ackNum = ((ack.getData()[0] & 0xFF) << 8) | (ack.getData()[1] & 0xFF);

                        if (ackNum == p.getSeqNum()) {
                            System.out.println("ACK valide pour " + ackNum);
                            ackRecu = true;

                            duplicateAckCount = 0;
                            lastAckNum = -1;
                            lastAckPacketSeq = 1;
                            break;
                        }

                        if (ackNum == lastAckNum && ack.getSeqNum() != lastAckPacketSeq) {
                            duplicateAckCount++;
                        } else {
                            lastAckNum = ackNum;
                            duplicateAckCount = 1;
                        }

                        lastAckPacketSeq = ack.getSeqNum();

                        if (duplicateAckCount >=3){
                            System.out.println("3 ACK d'affilée pour meme num => retransmission");
                            sendPacket(p);
                            duplicateAckCount = 0;
                        }
                    }
                }
            } catch (SocketTimeoutException e) {

                System.out.println("Timeout ACK => retransmission");

            } catch (IOException e) {

                e.printStackTrace();
            }
        }
    }

}


