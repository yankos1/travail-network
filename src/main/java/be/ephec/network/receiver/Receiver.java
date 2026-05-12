package be.ephec.network.receiver;

import be.ephec.network.protocol.Paquet;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.util.*;

public class Receiver {
    private DatagramSocket socket;
    private InetAddress senderAdress;
    private int senderPort;

    private int currentSeqNum; //seq des paquets sortants
    private int expectedSeqNum; //prochain seq attendu de l'emetteur

    private final TreeMap<Integer, byte[]> buffer = new TreeMap<>();
    private final Set<Integer> receivedSeqs = new HashSet<>();

    static void main(String[] args){
        if (args.length != 2) {
            System.err.println("Usage: Récepteur <port> <fichier>");
            return;
        }
        int port = Integer.parseInt(args[0]);
        String file = args[1];

        new Receiver().start(port, file);
    }

    private void start(int port, String file){
        try{
            this.socket = new DatagramSocket(port);

            currentSeqNum = new Random().nextInt(65536); //num de sequence initial (recepteur)

            //handshake
            if (!performHandshake()) {
                System.err.println("Erreur du handshake");
                return;
            }

            //réception du fichier
            receiveFile(file);
            System.out.println("Chemin fichier: " + new File(file).getAbsolutePath());
        } catch (Exception e) {
            System.err.println(e.getMessage());
        } finally {
            if (socket != null && !socket.isClosed()) {
                socket.close();
                System.out.println("Socket receiver fermé");
            }
        }

    }

    private boolean performHandshake() throws Exception {
        //attendre SYN
        Paquet syn = receivePacket();
        if (!syn.isSyn()) {
            System.err.println("paquet syn attendu, recu : " + syn);
            return false;
        }

        //envoyer SYN+ACK
        Paquet synAck = new Paquet(currentSeqNum, true, true, false, false, null);

        sendPacket(synAck);
        System.out.println("[SEND] SYN+ACK");

        currentSeqNum = Paquet.nextSeq(currentSeqNum); //prochain paquet envoyé utilisera le seq suivant

        //timeout si pas ACK final
        socket.setSoTimeout(3000);

        Paquet finalAck;
        try {
        //attendre ACK final
        finalAck = receivePacket();

        }catch (Exception e) {
            System.err.println("Timeout ACK final handshake");
            return false;
        }

        if (!finalAck.isAck()) {
            System.err.println("paquet ack attendu, recu : " + finalAck);
            return false;
        }

        expectedSeqNum = finalAck.getSeqNum();
        expectedSeqNum = Paquet.nextSeq(expectedSeqNum);
        socket.setSoTimeout(0);
        System.out.println("Connection établie avec " + senderAdress);
        return true;
    }

    private void receiveFile(String file) throws Exception {
        try (FileOutputStream fos = new FileOutputStream(file)) {

            while (true) {
                Paquet p = receivePacket();

                //RST
                if (p.isRst()) {
                    System.err.println("RST recu : arret");
                    break;
                }

                //FIN
                if (p.isFin()) {
                    performClosing(p);
                    break;
                }

                //DATA
                int seq = p.getSeqNum();
                byte[] data = p.getData();

                if (data == null || data.length == 0) continue;



                if (receivedSeqs.contains(seq)) {
                    //si la seq existe le paquet est un doublon
                    System.err.println("Doublon recu : " + seq);

                    sendAck((expectedSeqNum - 1) & 0xFFFF);//dernier ack

                    continue;
                }
                receivedSeqs.add(seq);

                //a : exactement paquet attendu
                if (seq == expectedSeqNum) {
                    fos.write(data);
                    receivedSeqs.remove(seq); //nettoyage memoire
                    expectedSeqNum = Paquet.nextSeq(expectedSeqNum);

                    //vider le buffer
                    while (buffer.containsKey(expectedSeqNum)) {
                        byte[] nextData = buffer.remove(expectedSeqNum);
                        fos.write(nextData);
                        receivedSeqs.remove(expectedSeqNum); //nettoyage memoire
                        expectedSeqNum = Paquet.nextSeq(expectedSeqNum);
                    }
                    sendAck((expectedSeqNum -1)& 0xFFFF);
                }
                //cas b : paquet est en avance
                else if (isAhead(seq, expectedSeqNum)) {
                    //buffer sans ecriture
                    buffer.putIfAbsent(seq, data);

                    sendAck((expectedSeqNum -1)& 0xFFFF);
                }
                //cas c : paquet en retard
                else {
                    sendAck((expectedSeqNum -1)& 0xFFFF);
                }
            }
        }
        System.out.println("fichier recu");
    }

    private void sendAck(int ackNum) {
        //envoie du num de sequence dans data
        byte[] ackData = new byte[2];
        ackData[0] = (byte) ((ackNum >> 8) & 0xFF);
        ackData[1] = (byte) (ackNum & 0xFF);

        Paquet ack = new Paquet(currentSeqNum, false, true, false, false, ackData);
        sendPacket(ack);
        System.out.println("[SEND ACK] " + ackNum);
        currentSeqNum = Paquet.nextSeq(currentSeqNum);
    }

    private boolean isAhead(int seq, int expectedSeqNum) {
        int diff = (seq - expectedSeqNum) & 0xFFFF;

        return diff > 0 && diff < (65536 / 2); // la diff est < a la moitié
    }

    private void performClosing(Paquet p) {
        System.out.println("FIN recu seq="+p.getSeqNum());
        //int ackNum = Paquet.nextSeq(p.getSeqNum());

        Paquet finAck = new Paquet(currentSeqNum, false, true, true, false, null);
        sendPacket(finAck);
        System.out.println("[SEND] FIN+ACK");

        currentSeqNum = Paquet.nextSeq(currentSeqNum);

        try {
            Paquet ack = receivePacket();
            if (ack.isAck()) {
                System.out.println("fermeture propre");
            }
            else {
                System.err.println("Reponse de fermeture inattendue : "+ack);
            }
        } catch (Exception e) {
            System.err.println("Erreur fermeture : " + e.getMessage());
        }
    }

    private Paquet receivePacket() throws IOException {
        byte[] buf = new byte[65536];
        DatagramPacket dp = new DatagramPacket(buf, buf.length);
        socket.receive(dp);

        senderAdress = dp.getAddress();
        senderPort = dp.getPort();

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


    private void sendPacket(Paquet p) {
        try {
            byte[] bytes = p.toBytes();
            DatagramPacket dp = new DatagramPacket(bytes, bytes.length, senderAdress, senderPort);
            socket.send(dp);
        } catch (IOException e) {
            System.err.println("erreur d'envoie"+ e.getMessage());
        }
    }
}
