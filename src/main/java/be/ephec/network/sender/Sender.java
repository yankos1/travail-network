package be.ephec.network.sender;

import be.ephec.network.protocol.Paquet;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.net.*;
import java.util.Arrays;
import java.util.Random;

public class Sender {

    private static final int CHUNK_SIZE = 1024;
    private DatagramSocket socket;
    private InetAddress receiverAddress;
    private int receiverPort;
    private int currentSeqNum;

    int windowSize = 256;


    static void main(String[] args) throws SocketException {
        if (args.length != 3) {
            System.err.println("Usage: Emetteur <ip> <port> <fichier>");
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
            throw new RuntimeException(e);
        }

    }

    private void sendFile(String filePath) throws IOException {
        File file = new File(filePath);
        try (FileInputStream fis = new FileInputStream(file)){
            byte[] buffer = new byte[CHUNK_SIZE];
            int bytesRead;

            while ((bytesRead = fis.read(buffer)) != -1) {
                byte[] data = new byte[bytesRead];
                System.arraycopy(buffer, 0, data, 0, bytesRead);
                Paquet paquet = new Paquet(currentSeqNum, false, false, false, false, data);

                sendPacket(paquet);
                currentSeqNum = Paquet.nextSeq(currentSeqNum);
            }
            
        }
    }
    private boolean performHandShake() {
        int attempts = 0;

        try {
            while (attempts < 3) {
                System.out.println("Envoie SYN tentative "+ (attempts+1)+")");

                //envoyer SYN
                Paquet syn = new Paquet(currentSeqNum,true,false,false,false,null);
                sendPacket(syn);

                try{
                    socket.setSoTimeout(1000);
                    //attendre SYN+ACK
                    byte[] buffer = new byte[CHUNK_SIZE];
                    DatagramPacket dp = new DatagramPacket(buffer, buffer.length);

                    socket.receive(dp);

                    Paquet reponse = Paquet.fromBytes(Arrays.copyOf(dp.getData(), dp.getLength()));

                    //verifier SYN +ACK
                    if (reponse.isSyn() && reponse.isAck()) {
                        System.out.println("recu SYN+ACK");

                        //envoyer ACK final
                        currentSeqNum = Paquet.nextSeq(currentSeqNum);

                        Paquet ack = new Paquet(currentSeqNum,false,true,false,false,null);
                        sendPacket(ack);

                        System.out.println("connexion établie");
                        return true;
                    }
                } catch (SocketTimeoutException e) {
                    System.out.println("tentative "+attempts+" échouée");
                    attempts ++;
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }
        } catch (RuntimeException e) {
            throw new RuntimeException(e);
        }

        return false;
    }
    private void performClosing(){
        //envoyer FIN
        Paquet fin = new Paquet(currentSeqNum,false,false,true,false,null);
        sendPacket(fin);

        //TODO : attendre FIN+ACK
        System.out.println("Fermeture");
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

}


