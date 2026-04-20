import be.ephec.network.protocol.Paquet;
import org.junit.Test;


import static org.junit.Assert.*;

public class PaquetTest {

    @Test
    public void testSerialisation(){
        byte[] data1 = "Hello World".getBytes();
        int seq1 = 12345;

        Paquet paqOriginal = new Paquet(seq1,true,true,false,false,data1);

        byte[] serialized = paqOriginal.toBytes();
        Paquet paqDeserialised = Paquet.fromBytes(serialized);

        assertEquals(seq1,paqOriginal.getSeqNum());
        assertTrue(paqDeserialised.isSyn());
        assertTrue(paqDeserialised.isAck());
        assertFalse(paqDeserialised.isFin());
        assertArrayEquals(data1,paqDeserialised.getData());
    }

    @Test
    public void testFlags(){
        Paquet p = new Paquet(0,false,false,false,true,new byte[0]);
        byte[] bytes = p.toBytes();

        //verifier que seul RST est true (tous bien placé)
        Paquet paq = Paquet.fromBytes(bytes);
        assertFalse(paq.isSyn());
        assertFalse(paq.isAck());
        assertFalse(paq.isFin());
        assertTrue(paq.isRst());
    }

    @Test
    public void testMasque(){
        //65535 est le max de 16 bits, 65536 devrait redevenir 0
        Paquet p = new Paquet(65536,false,false,false,false,new byte[0]);
        Paquet paq = Paquet.fromBytes(p.toBytes());

        assertEquals(0,paq.getSeqNum());
    }
}
