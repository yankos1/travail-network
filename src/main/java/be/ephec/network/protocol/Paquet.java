package be.ephec.network.protocol;

public class Paquet {
    private int totalSIze; //16 bits
    private int seqNum; //16 bits
    private boolean syn;
    private boolean ack;
    private boolean fin;
    private boolean rst;
    private byte[] data;

    public static final int HEADER_SIZE = 5; //2 bytes (taille)+ 2 bytes (sequence) +1 bytes (flags)

    public Paquet(int seqNum, boolean syn, boolean ack, boolean fin, boolean rst, byte[] data) {
        this.seqNum = seqNum & 0xFFFF; //hexadecimal de la valeur max d'un int no signé
        this.syn = syn;
        this.ack = ack;
        this.fin = fin;
        this.rst = rst;
        this.data = (data != null) ? data : new byte[0];
    }

    // getter
    public int getSeqNum() {
        return seqNum;
    }

    public boolean isSyn() {
        return syn;
    }

    public boolean isAck() {
        return ack;
    }

    public boolean isFin() {
        return fin;
    }

    public boolean isRst() {
        return rst;
    }

    public byte[] getData() {
        return data;
    }

    @Override
    public String toString() {
        return "Paquet{" + "seq=" + seqNum + ", SYN=" + syn + ", ACK=" + ack + ", FIN=" + fin + ", RST=" + rst + "}" + ", data=" + data.length + " bytes" + "}";
    }

    //serialisation
    public byte[] toBytes() {
        int totalSize = data.length;
        byte[] bytes = new byte[HEADER_SIZE + totalSize];

        // taille (2 bytes)
        bytes[0] = (byte) ((totalSize >> 8) & 0xFF);
        bytes[1] = (byte) (totalSize & 0xFF);

        // seg (2 bytes)
        bytes[2] = (byte) ((seqNum >> 8) & 0xFF);
        bytes[3] = (byte) (seqNum & 0xFF);

        // flags (1 byte)
        byte flags = 0; //0000 0000
        //rempli les 4 bits de flags
        if (syn) flags |= (byte) 0b10000000;
        if (ack) flags |= (byte) 0b01000000;
        if (fin) flags |= (byte) 0b00100000;
        if (rst) flags |= (byte) 0b00010000;
        bytes[4] = flags;

        System.arraycopy(data, 0, bytes, 5, data.length);
        return bytes;
    }

    //deserialisation
    public static Paquet fromBytes(byte[] bytes) {
        //lis la taille (fusion de 2 octets)
        int totalSize = ((bytes[0] & 0xFF) << 8) | (bytes[1] & 0xFF);

        //lis le numéro de séquence
        int seqNum = ((bytes[2] & 0xFF) << 8) | (bytes[3] & 0xFF);

        //extrais les flags via des masques (bitmask)
        byte f = bytes[4];
        boolean syn = (f & 0b10000000) != 0;
        boolean ack = (f & 0b01000000) != 0;
        boolean fin = (f & 0b00100000) != 0;
        boolean rst = (f & 0b00010000) != 0;

        //extraire les données
        byte[] data = new byte[totalSize];
        System.arraycopy(bytes, HEADER_SIZE, data, 0, totalSize);

        return new Paquet(seqNum, syn, ack, fin, rst, data);
    }

    //incrementer la séquence de 1
    public static int nextSeq(int seqNum){
        return (seqNum+1) & 0xFFFF;
    }
}
