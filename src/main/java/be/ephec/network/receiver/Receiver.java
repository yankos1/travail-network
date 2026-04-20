package be.ephec.network.receiver;

import be.ephec.network.protocol.Paquet;

import java.io.FileOutputStream;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.util.Arrays;
import java.util.Random;
import java.util.TreeMap;

public class Receiver {
    private DatagramSocket socket;
    private InetAddress senderAdress;
    private int senderPort;

    private int currentSeqNum;
    private int expectedSeqNum;

    private final TreeMap<Integer,byte[]> buffer = new TreeMap<>();

    static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: Récepteur <port> <fichier>");

        }
    int port = Integer.parseInt(args[0]);
    String file = args[1];

    new Receiver().start(port, file);
    }

    private void start(int port, String file) throws Exception {
        this.socket = new DatagramSocket(port);

        currentSeqNum = new Random().nextInt(65536); //num de sequence initial (recepteur)

       //handshake
        if (!performHandshake()){
            System.err.println("Erreur du handshake");
            return;
        }

        //réception du fichier
        receiveFile(file);
    }

    private boolean performHandshake() throws Exception {
        DatagramPacket dp = new DatagramPacket(new byte[1024], 1024);

        //attendre SYN
        Paquet syn = receivePacket();

        if (!syn.isSyn()){
            System.err.println("paquet syn attendu, recu : "+syn);
            return false;
        }
        expectedSeqNum = (syn.getSeqNum() + 1) & 0xFFFF;

        System.out.println("SYN recu");

        //envoyer SYN+ACK
        Paquet synAck = new Paquet(currentSeqNum, true, true, false, false, null);
        sendPacket(synAck);
        System.out.println("SYN+ACK envoyé");

        //attendre ACK final
        Paquet finalAck = receivePacket();
        if (!finalAck.isAck()){
            System.err.println("paquet ack attendu, recu : "+finalAck);
            return false;
        }
        System.out.println("Connection établie avec " + senderAdress);
        return true;
    }

    private void receiveFile(String file) throws Exception {
        try (FileOutputStream fos = new FileOutputStream(file)){

        while(true){
            Paquet p = receivePacket();
            //RST
            if(p.isRst()){
                System.err.println("RST recu : arret");
                break;
            }

            //FIN
            if(p.isFin()){
                System.out.println("Fin recu");
                performClosing(p);
                break;
            }

            //DATA
            int seq = p.getSeqNum();
            byte[] data = p.getData();

            if(data != null && data.length > 0){
                //a : exactement paquet attendu
                if (seq == expectedSeqNum){
                    fos.write(data);
                    expectedSeqNum = Paquet.nextSeq(expectedSeqNum);

                    while (buffer.containsKey(expectedSeqNum)){
                        byte[] nextData = buffer.remove(expectedSeqNum);
                        fos.write(nextData);
                        expectedSeqNum = Paquet.nextSeq(expectedSeqNum);
                    }
                }
                //cas b : paquet est en avance
                else if (isAhead(seq,expectedSeqNum)){
                    buffer.put(seq,data);
                }
                sendAck((expectedSeqNum -1)& 0xFFFF);
            }
        }
            System.out.println("fichier recu");
        }
    }

    private void sendAck(int ackNum) {
        //envoie du num de sequence dans data
        byte[] ackData = new byte[2];
        ackData[0] = (byte) ((ackNum >> 8)& 0xFF);
        ackData[1] = (byte) (ackNum & 0xFF);

        Paquet ack = new Paquet(currentSeqNum, false, true, false, false, ackData);
        sendPacket(ack);
        currentSeqNum = Paquet.nextSeq(currentSeqNum);
    }

    private boolean isAhead(int seq, int expectedSeqNum) {
        int diff = (seq - expectedSeqNum) & 0xFFFF;

        return diff < (65536/2); // la diff est < a la moitié
    }

    private void performClosing(Paquet p) {
        Paquet finalAck = new Paquet(currentSeqNum,false,true,true,false,null);
        sendPacket(finalAck);

        currentSeqNum = Paquet.nextSeq(currentSeqNum);
    }

    private Paquet receivePacket() throws IOException {
        byte[] buf = new byte[65536];
        DatagramPacket dp = new DatagramPacket(buf, buf.length);
        socket.receive(dp);

        senderAdress = dp.getAddress();
        senderPort = dp.getPort();

        return Paquet.fromBytes(Arrays.copyOf(dp.getData(),dp.getLength()));
    }



    private void sendPacket(Paquet p) {
        try {
            byte[] bytes = p.toBytes();
            DatagramPacket dp = new DatagramPacket(bytes, bytes.length, senderAdress, senderPort);
            socket.send(dp);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
